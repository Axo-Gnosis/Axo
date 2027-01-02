//! `McpTool`: `axo_agent::Tool` wrapper around an external MCP server's tool.

use std::sync::{Arc, Weak};
use std::time::Duration;

use async_trait::async_trait;
use axo::{Exposure, HostTool, SessionTools, ToolFactory, detect_image_mime, process_image};
use axo_agent::{ExecutionMode, Tool, ToolContext, ToolError, ToolOutput};
use axo_ai::UserBlock;
use rmcp::model::{CallToolRequestParams, CallToolResult, ContentBlock, ResourceContents};
use serde_json::Value;

use super::naming::NormalizedTool;
use super::pool::ManagerInner;
use super::resources::decode_bounded_base64;

/// Normalized representation of one MCP `ContentBlock`, shared between tool results and prompts.
pub(crate) enum RenderedMcpBlock {
    Text(String),
    Image { bytes: Vec<u8>, mime: &'static str },
}

/// Converts one MCP `ContentBlock` into either text or decoded image bytes with a validated MIME.
pub(crate) fn render_mcp_content_block(
    server_name: &str,
    block: ContentBlock,
) -> Option<RenderedMcpBlock> {
    match block {
        ContentBlock::Text(text) => {
            (!text.text.is_empty()).then_some(RenderedMcpBlock::Text(text.text))
        }
        ContentBlock::Image(img) => {
            if let Ok(bytes) = decode_bounded_base64(&img.data)
                && let Some(mime) = detect_image_mime(&bytes)
            {
                Some(RenderedMcpBlock::Image { bytes, mime })
            } else {
                Some(RenderedMcpBlock::Text(format!(
                    "[image omitted (unsupported or invalid {})]",
                    img.mime_type
                )))
            }
        }
        ContentBlock::Audio(audio) => Some(RenderedMcpBlock::Text(format!(
            "[audio output omitted ({})]",
            audio.mime_type
        ))),
        ContentBlock::Resource(embedded) => match embedded.resource {
            ResourceContents::TextResourceContents {
                uri,
                mime_type,
                text,
                ..
            } => {
                let mime = mime_type.as_deref().unwrap_or("text/plain");
                Some(RenderedMcpBlock::Text(format!(
                    "[embedded resource {uri} ({mime})]\n{text}"
                )))
            }
            ResourceContents::BlobResourceContents {
                uri,
                mime_type,
                blob,
                ..
            } => {
                let mime = mime_type.as_deref().unwrap_or("application/octet-stream");
                let approx_bytes = blob.len() * 3 / 4;
                Some(RenderedMcpBlock::Text(format!(
                    "[embedded binary resource mcp://{server_name}/{uri} ({approx_bytes} bytes, {mime})]"
                )))
            }
            _ => Some(RenderedMcpBlock::Text(
                "[unsupported embedded MCP resource omitted]".into(),
            )),
        },
        ContentBlock::ResourceLink(link) => {
            let label = link.title.as_deref().unwrap_or(link.name.as_str());
            Some(RenderedMcpBlock::Text(format!(
                "[resource: mcp://{server_name}/{} — {label}]",
                link.uri
            )))
        }
        _ => Some(RenderedMcpBlock::Text(
            "[unsupported MCP content block omitted]".into(),
        )),
    }
}

/// Builds `HostTool` registrations for all normalized tools of one MCP server.
pub(crate) fn build_host_tools(
    server_name: &str,
    session_id: &Arc<str>,
    tools: &[Arc<NormalizedTool>],
    execution_mode: ExecutionMode,
    timeout: Option<Duration>,
    manager: &Weak<ManagerInner>,
) -> Vec<HostTool> {
    let server_arc: Arc<str> = Arc::from(server_name);
    let origin = format!("mcp:{server_name}");
    let group = server_name.to_owned();
    tools
        .iter()
        .map(|spec| {
            let mgr = manager.clone();
            let sid = Arc::clone(session_id);
            let srv = Arc::clone(&server_arc);
            let spec_clone = Arc::clone(spec);
            let factory: ToolFactory = Arc::new(move |st: &Arc<SessionTools>| {
                Arc::new(McpTool {
                    manager: mgr.clone(),
                    session_id: Arc::clone(&sid),
                    session_tools: Arc::downgrade(st),
                    server_name: Arc::clone(&srv),
                    spec: Arc::clone(&spec_clone),
                    execution_mode,
                    timeout,
                }) as Arc<dyn Tool>
            });
            let host_tool = match spec.exposure {
                Exposure::Direct => HostTool::direct(factory),
                Exposure::Deferred => HostTool::deferred(factory),
                Exposure::Hidden => HostTool::hidden(factory),
            };
            host_tool
                .with_origin(origin.clone())
                .with_group(group.clone())
        })
        .collect()
}

/// `axo_agent::Tool` implementation forwarding execution to an MCP server via [`super::McpManager`].
struct McpTool {
    manager: Weak<ManagerInner>,
    session_id: Arc<str>,
    session_tools: Weak<SessionTools>,
    server_name: Arc<str>,
    spec: Arc<NormalizedTool>,
    execution_mode: ExecutionMode,
    timeout: Option<Duration>,
}

#[async_trait]
impl Tool for McpTool {
    fn name(&self) -> &str {
        &self.spec.normalized_name
    }

    fn description(&self) -> &str {
        &self.spec.description
    }

    fn parameters(&self) -> &Value {
        &self.spec.parameters
    }

    fn output_schema(&self) -> Option<&Value> {
        self.spec.output_schema.as_ref()
    }

    fn top_level_output_schema(&self) -> Option<&Value> {
        self.spec.output_schema.as_ref()
    }

    fn execution_mode(&self) -> ExecutionMode {
        self.execution_mode
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        let manager = self.manager.upgrade().ok_or_else(|| {
            ToolError(format!(
                "MCP manager shut down (server '{}')",
                self.server_name
            ))
        })?;
        let session_tools = self
            .session_tools
            .upgrade()
            .ok_or_else(|| ToolError("Session closed".into()))?;

        if cx.cancel.is_cancelled() {
            return Err(ToolError("Cancelled".into()));
        }

        let params = CallToolRequestParams::new(self.spec.raw_name.clone())
            .with_arguments(cx.call.arguments.clone());

        let result = manager
            .call_tool(
                &self.session_id,
                &self.server_name,
                params,
                self.timeout,
                &cx.cancel,
                cx.updates.clone(),
            )
            .await
            .map_err(ToolError)?;

        Ok(convert_call_tool_result(&self.server_name, result, Some(&session_tools)).await)
    }
}

/// Converts an MCP `CallToolResult` into an `axo_agent::ToolOutput`, spilling oversized text
/// to `out://` and preserving `codemode`'s `is_error` rejection invariant.
async fn convert_call_tool_result(
    server_name: &str,
    result: CallToolResult,
    session_tools: Option<&SessionTools>,
) -> ToolOutput {
    let is_error = result.is_error == Some(true);
    let mut text_parts: Vec<String> = Vec::new();
    let mut images: Vec<UserBlock> = Vec::new();

    for block in result.content {
        match render_mcp_content_block(server_name, block) {
            Some(RenderedMcpBlock::Text(text)) => text_parts.push(text),
            Some(RenderedMcpBlock::Image { bytes, mime }) => {
                match tokio::task::spawn_blocking(move || process_image(&bytes, mime)).await {
                    Ok(Ok(processed)) => {
                        for hint in processed.hints {
                            text_parts.push(hint);
                        }
                        images.push(UserBlock::Image {
                            data: processed.data.into(),
                            mime_type: processed.mime_type.to_owned(),
                        });
                    }
                    Ok(Err(reason)) => {
                        text_parts.push(reason.to_owned());
                    }
                    Err(_) => {
                        text_parts.push("[image omitted: processing failed]".into());
                    }
                }
            }
            None => {}
        }
    }

    // `codemode` (`crates/axo/src/session/codemode.rs:290-292`) resolves `Ok(value)` whenever
    // `structured_content` is `Some(_)`, even if `is_error == true`. When MCP sets `isError: true`,
    // fold `structured_content` into error text and clear `structured_content` so scripts reject cleanly.
    let structured_content = if is_error {
        if let Some(val) = result.structured_content
            && let Ok(rendered) = serde_json::to_string(&val)
        {
            text_parts.push(rendered);
        }
        None
    } else {
        if text_parts.is_empty()
            && images.is_empty()
            && let Some(val) = &result.structured_content
            && let Ok(rendered) = serde_json::to_string(val)
        {
            text_parts.push(rendered);
        }
        result.structured_content
    };

    let mut content: Vec<UserBlock> = Vec::new();
    let combined = text_parts.join("\n");
    if !combined.is_empty() {
        let final_text = match session_tools {
            Some(tools) => tools.spill_output(combined, "mcp.txt").await,
            None => combined,
        };
        content.push(UserBlock::Text { text: final_text });
    }
    content.extend(images);
    if content.is_empty() {
        content.push(UserBlock::Text {
            text: if is_error {
                "MCP tool returned an error with no output.".into()
            } else {
                "(no output)".into()
            },
        });
    }

    ToolOutput {
        content,
        is_error,
        structured_content,
        ..ToolOutput::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine as _;

    #[tokio::test]
    async fn convert_call_tool_result_processes_bmp_and_omits_corrupt_images() {
        // Standard 1x1 24-bit red BMP (58 bytes).
        #[rustfmt::skip]
        const TINY_BMP: &[u8] = &[
            b'B', b'M', 58, 0, 0, 0, 0, 0, 0, 0, 54, 0, 0, 0,
            40, 0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0, 1, 0, 24, 0,
            0, 0, 0, 0, 4, 0, 0, 0, 0x13, 0x0b, 0, 0, 0x13, 0x0b, 0, 0,
            0, 0, 0, 0, 0, 0, 0, 0,
            0x00, 0x00, 0xff, 0x00,
        ];
        let bmp_b64 = base64::engine::general_purpose::STANDARD.encode(TINY_BMP);

        let result = CallToolResult::success(vec![
            ContentBlock::image(bmp_b64, "image/bmp"),
            ContentBlock::image(
                base64::engine::general_purpose::STANDARD.encode(b"not-a-valid-png"),
                "image/png",
            ),
        ]);
        let out = convert_call_tool_result("srv", result, None).await;
        let has_png_image = out.content.iter().any(|b| match b {
            UserBlock::Image { mime_type, .. } => mime_type == "image/png",
            _ => false,
        });
        assert!(
            has_png_image,
            "BMP image must be transcoded to PNG via axo::process_image"
        );
        let text: String = out
            .content
            .iter()
            .filter_map(|b| match b {
                UserBlock::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            text.contains("omitted"),
            "corrupt PNG payload must be omitted as safe text, got: {text}"
        );
    }
}
