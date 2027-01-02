//! `mcp://` virtual scheme exposing read-only MCP resources and resource templates.

use std::sync::{Arc, Weak};

use async_trait::async_trait;
use axo::{Scheme, SchemeContext, SchemeRead, SchemeUrl, Target};
use axo_agent::ToolError;
use base64::Engine as _;
use rmcp::model::{ReadResourceResult, ResourceContents};

use super::pool::{ManagerInner, TargetRef};

/// Maximum decoded binary blob size accepted from an MCP resource or image (20 MiB).
const MAX_MCP_BLOB_BYTES: usize = 20 * 1024 * 1024;

/// Returns true for MCP Apps UI resources (`ui://` or `text/html;profile=mcp-app`) which are
/// omitted from model-facing resource listings.
pub(crate) fn is_mcp_app_resource(uri: &str, mime_type: Option<&str>) -> bool {
    if uri.starts_with("ui://") {
        return true;
    }
    let Some(mime) = mime_type else {
        return false;
    };
    mime.split(';').any(|part| {
        part.split_once('=').is_some_and(|(k, v)| {
            k.trim().eq_ignore_ascii_case("profile")
                && v.trim().trim_matches('"').eq_ignore_ascii_case("mcp-app")
        })
    })
}

/// Read-only `mcp://` scheme registered in the `"mcp"` session layer.
pub(crate) struct McpScheme {
    pub(crate) manager: Weak<ManagerInner>,
    pub(crate) session_id: Arc<str>,
}

#[async_trait]
impl Scheme for McpScheme {
    fn name(&self) -> &str {
        "mcp"
    }

    fn prompt_doc(&self) -> &str {
        "`mcp://<server>/<uri>`: read-only MCP server resources (`mcp://` lists servers with resources, `mcp://<server>/` lists resources and URI templates for that server)."
    }

    async fn resolve(&self, _url: &SchemeUrl, _cx: &SchemeContext) -> Result<Target, ToolError> {
        Ok(Target::Virtual)
    }

    async fn read(&self, url: &SchemeUrl, cx: &SchemeContext) -> Result<SchemeRead, ToolError> {
        if cx.root_session_id != *self.session_id {
            return Err(ToolError(
                "MCP resources are not attached to this session".into(),
            ));
        }
        let manager = self
            .manager
            .upgrade()
            .ok_or_else(|| ToolError("MCP manager shut down".into()))?;

        // `mcp://` -> list servers that advertise resources or templates.
        if url.path.is_empty() {
            let mut lines = Vec::new();
            for (name, cat) in manager.session_catalogs(&self.session_id) {
                let res_count = cat
                    .resources
                    .iter()
                    .filter(|r| !is_mcp_app_resource(&r.uri, r.mime_type.as_deref()))
                    .count();
                let tmpl_count = cat
                    .resource_templates
                    .iter()
                    .filter(|t| !is_mcp_app_resource(&t.uri_template, t.mime_type.as_deref()))
                    .count();
                if cat.supports_resources || res_count > 0 || tmpl_count > 0 {
                    lines.push(format!(
                        "- {name} ({res_count} resources, {tmpl_count} templates) — read mcp://{name}/"
                    ));
                }
            }
            if lines.is_empty() {
                return Ok(SchemeRead::Text(
                    "No connected/cached MCP servers advertise resources.".into(),
                ));
            }
            return Ok(SchemeRead::Text(format!(
                "MCP resource servers:\n{}",
                lines.join("\n")
            )));
        }

        // Split `<server>/<rest>` (or `<server>` with empty rest).
        let (server, uri) = match url.path.split_once('/') {
            Some((s, rest)) => (s, rest),
            None => (url.path.as_str(), ""),
        };

        // `mcp://<server>/` or `mcp://<server>` -> list resources & templates for that server.
        if uri.is_empty() {
            // Lazy connect if catalog hasn't been fetched yet.
            let cat = match manager.session_catalog(&self.session_id, server) {
                None => return Err(ToolError(format!("Unknown MCP server '{server}'"))),
                Some(Some(cat)) => cat,
                Some(None) => {
                    manager
                        .ensure_connected(TargetRef::Session(&self.session_id), server, None)
                        .await
                        .map_err(|err| ToolError(err.to_string()))?;
                    match manager.session_catalog(&self.session_id, server) {
                        None => return Err(ToolError(format!("Unknown MCP server '{server}'"))),
                        Some(Some(cat)) => cat,
                        Some(None) => {
                            return Ok(SchemeRead::Text(format!(
                                "No resources available from MCP server '{server}'."
                            )));
                        }
                    }
                }
            };

            let mut out = format!("Resources on MCP server '{server}':");
            let mut count = 0usize;
            for r in &cat.resources {
                if is_mcp_app_resource(&r.uri, r.mime_type.as_deref()) {
                    continue;
                }
                count += 1;
                let label = r.title.as_deref().unwrap_or(r.name.as_str());
                let desc = r
                    .description
                    .as_deref()
                    .map(|d| format!(" — {d}"))
                    .unwrap_or_default();
                let mime = r
                    .mime_type
                    .as_deref()
                    .map(|m| format!(" [{m}]"))
                    .unwrap_or_default();
                out.push_str(&format!(
                    "\n- mcp://{server}/{} ({label}){mime}{desc}",
                    r.uri
                ));
            }
            for t in &cat.resource_templates {
                if is_mcp_app_resource(&t.uri_template, t.mime_type.as_deref()) {
                    continue;
                }
                count += 1;
                let label = t.title.as_deref().unwrap_or(t.name.as_str());
                let desc = t
                    .description
                    .as_deref()
                    .map(|d| format!(" — {d}"))
                    .unwrap_or_default();
                out.push_str(&format!(
                    "\n- template mcp://{server}/{} ({label}){desc}",
                    t.uri_template
                ));
            }
            if count == 0 {
                return Ok(SchemeRead::Text(format!(
                    "MCP server '{server}' advertises no model-readable resources."
                )));
            }
            return Ok(SchemeRead::Text(out));
        }

        // Reject MCP Apps `ui://` URIs explicitly.
        if is_mcp_app_resource(uri, None) {
            return Err(ToolError(format!(
                "MCP UI app resource '{uri}' is not model-readable"
            )));
        }

        let result = manager
            .read_resource(&self.session_id, server, uri)
            .await
            .map_err(ToolError)?;

        convert_read_resource_result(server, uri, result)
    }
}

pub(crate) fn convert_read_resource_result(
    server: &str,
    requested_uri: &str,
    result: ReadResourceResult,
) -> Result<SchemeRead, ToolError> {
    if result.contents.is_empty() {
        return Ok(SchemeRead::Text(String::new()));
    }
    if result.contents.len() == 1 {
        let item = result.contents.into_iter().next().unwrap();
        return single_resource_content(item);
    }

    // Multiple items: join text parts with URI headers; if only one image blob exists (and no text
    // items), return it as Binary without cloning so `read` attaches it cleanly.
    let mut text_parts: Vec<String> = Vec::new();
    let mut image_blobs: Vec<(String, Vec<u8>, Option<String>)> = Vec::new();

    for item in result.contents {
        match item {
            ResourceContents::TextResourceContents {
                uri,
                mime_type,
                text,
                ..
            } => {
                if is_mcp_app_resource(&uri, mime_type.as_deref()) {
                    continue;
                }
                text_parts.push(format!("--- {uri} ---\n{text}"));
            }
            ResourceContents::BlobResourceContents {
                uri,
                mime_type,
                blob,
                ..
            } => {
                if is_mcp_app_resource(&uri, mime_type.as_deref()) {
                    continue;
                }
                let bytes = decode_bounded_blob(&uri, &blob)?;
                if axo::detect_image_mime(&bytes).is_some() {
                    image_blobs.push((uri, bytes, mime_type));
                } else {
                    let mime = mime_type.as_deref().unwrap_or("application/octet-stream");
                    text_parts.push(format!(
                        "[binary resource mcp://{server}/{uri} ({} bytes, {mime})]",
                        bytes.len()
                    ));
                }
            }
            _ => {
                text_parts.push(format!(
                    "[unsupported resource content in mcp://{server}/{requested_uri}]"
                ));
            }
        }
    }

    if text_parts.is_empty() && image_blobs.len() == 1 {
        let (_, bytes, mime_type) = image_blobs.pop().expect("single image blob");
        return Ok(SchemeRead::Binary { bytes, mime_type });
    }
    for (uri, bytes, mime_type) in image_blobs {
        let mime = mime_type.as_deref().unwrap_or("application/octet-stream");
        text_parts.push(format!(
            "[image resource mcp://{server}/{uri} ({} bytes, {mime})]",
            bytes.len()
        ));
    }
    Ok(SchemeRead::Text(text_parts.join("\n\n")))
}

fn single_resource_content(item: ResourceContents) -> Result<SchemeRead, ToolError> {
    match item {
        ResourceContents::TextResourceContents {
            uri,
            mime_type,
            text,
            ..
        } => {
            if is_mcp_app_resource(&uri, mime_type.as_deref()) {
                return Err(ToolError(format!(
                    "MCP UI app resource '{uri}' is not model-readable"
                )));
            }
            Ok(SchemeRead::Text(text))
        }
        ResourceContents::BlobResourceContents {
            uri,
            mime_type,
            blob,
            ..
        } => {
            if is_mcp_app_resource(&uri, mime_type.as_deref()) {
                return Err(ToolError(format!(
                    "MCP UI app resource '{uri}' is not model-readable"
                )));
            }
            let bytes = decode_bounded_blob(&uri, &blob)?;
            Ok(SchemeRead::Binary { bytes, mime_type })
        }
        _ => Err(ToolError("Unsupported MCP resource content variant".into())),
    }
}

/// Decodes base64 with a 20 MiB upper bound on the decoded payload.
pub(crate) fn decode_bounded_base64(encoded: &str) -> Result<Vec<u8>, String> {
    let trimmed = encoded.trim();
    // Base64 expands 3 bytes to 4 chars; check rough upper bound before decoding.
    let approx = trimmed.len().saturating_mul(3) / 4;
    if approx > MAX_MCP_BLOB_BYTES + 1024 {
        return Err(format!(
            "exceeds maximum binary decode size ({MAX_MCP_BLOB_BYTES} bytes)"
        ));
    }
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(trimmed)
        .map_err(|err| format!("invalid base64: {err}"))?;
    if bytes.len() > MAX_MCP_BLOB_BYTES {
        return Err(format!(
            "is {} bytes, exceeding maximum ({MAX_MCP_BLOB_BYTES} bytes)",
            bytes.len()
        ));
    }
    Ok(bytes)
}

fn decode_bounded_blob(uri: &str, b64: &str) -> Result<Vec<u8>, ToolError> {
    decode_bounded_base64(b64).map_err(|err| ToolError(format!("MCP resource '{uri}' {err}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    const TINY_PNG_B64: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNkYAAAAAYAAjCB0C8AAAAASUVORK5CYII=";

    #[test]
    fn multi_item_single_image_resource_returns_binary_directly() {
        let multi = ReadResourceResult::new(vec![
            ResourceContents::text("<html>ignored</html>", "ui://widget/panel")
                .with_mime_type("text/html;profile=mcp-app"),
            ResourceContents::blob(TINY_PNG_B64, "mem://logo.png").with_mime_type("image/png"),
        ]);
        match convert_read_resource_result("srv", "mem://bundle", multi).unwrap() {
            SchemeRead::Binary { bytes, mime_type } => {
                assert!(!bytes.is_empty());
                assert_eq!(mime_type.as_deref(), Some("image/png"));
            }
            other => panic!(
                "expected SchemeRead::Binary for single-image multi-item result, got {other:?}"
            ),
        }
    }
}
