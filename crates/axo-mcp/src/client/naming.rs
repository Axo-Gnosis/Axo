//! MCP tool/skill naming normalization, collision disambiguation, and schema sanitization.

use std::collections::HashSet;
use std::sync::Arc;

use axo::Exposure;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use super::cache::CachedTool;
use super::config::{McpDiagnostic, McpProblemKind, hex_prefix};

/// Maximum UTF-8 length of a normalized tool name (matches `axo::valid_tool_name`).
const MAX_TOOL_NAME_LEN: usize = 64;
/// Maximum JSON Schema byte size before verbose property descriptions are compacted.
const MAX_SCHEMA_BYTES: usize = 5_000;
/// Maximum description chars for direct/upfront tools.
const MAX_DIRECT_DESCRIPTION_CHARS: usize = 4_096;
/// Maximum description chars for `tool://` hidden/deferred tools.
const MAX_CATALOG_DESCRIPTION_CHARS: usize = 16_384;

/// Validated, normalized MCP tool specification shared across `McpTool` instances.
#[derive(Clone)]
pub(crate) struct NormalizedTool {
    pub(crate) normalized_name: String,
    pub(crate) raw_name: String,
    pub(crate) description: String,
    pub(crate) parameters: Value,
    pub(crate) output_schema: Option<Value>,
    pub(crate) exposure: Exposure,
}

/// Normalizes and validates every tool in `tools` for `server_name`.
pub(crate) fn normalize_catalog_tools(
    server_name: &str,
    default_exposure: Exposure,
    tools: &[CachedTool],
    used_names: &mut HashSet<String>,
) -> (Vec<Arc<NormalizedTool>>, Vec<McpDiagnostic>) {
    let mut out = Vec::new();
    let mut diagnostics = Vec::new();
    let desc_cap = if default_exposure == Exposure::Direct {
        MAX_DIRECT_DESCRIPTION_CHARS
    } else {
        MAX_CATALOG_DESCRIPTION_CHARS
    };

    for raw in tools {
        let (parameters, combinator_note) = match sanitize_and_validate_schema(&raw.input_schema) {
            Ok(pair) => pair,
            Err(reason) => {
                diagnostics.push(McpDiagnostic {
                    server: Some(server_name.to_owned()),
                    source: None,
                    kind: McpProblemKind::InvalidSchema,
                    message: format!(
                        "Skipped MCP tool '{}' from server '{server_name}': {reason}",
                        raw.raw_name
                    ),
                });
                continue;
            }
        };
        let normalized_name = normalize_mcp_tool_name(server_name, &raw.raw_name, used_names);
        let mut description = raw.description.as_deref().unwrap_or("").trim().to_owned();
        if let Some(note) = combinator_note {
            if !description.is_empty() {
                description.push('\n');
            }
            description.push_str(&note);
        }
        description = cap_text_chars(&description, desc_cap);
        let output_schema = raw.output_schema.as_ref().map(|m| Value::Object(m.clone()));

        out.push(Arc::new(NormalizedTool {
            normalized_name,
            raw_name: raw.raw_name.clone(),
            description,
            parameters,
            output_schema,
            exposure: default_exposure,
        }));
    }

    (out, diagnostics)
}

fn sanitize_segment(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        if ch.is_ascii_alphanumeric() || ch == '_' {
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    if out.is_empty() {
        out.push('x');
    }
    out
}

/// Normalizes `(server, raw_tool)` into `mcp__<server>__<tool>` satisfying `axo::valid_tool_name`
/// (ASCII `[A-Za-z0-9_]`, JS-identifier-safe for `codemode`, <= 64 bytes) and disambiguates
/// collisions using an 8-hex-char SHA-256 suffix.
pub(crate) fn normalize_mcp_tool_name(
    server: &str,
    raw_tool: &str,
    used: &mut HashSet<String>,
) -> String {
    let srv = sanitize_segment(server);
    let tool = sanitize_segment(raw_tool);
    let base = format!("mcp__{srv}__{tool}");
    if base.len() <= MAX_TOOL_NAME_LEN && !used.contains(&base) {
        used.insert(base.clone());
        return base;
    }

    let mut attempt: u32 = 0;
    loop {
        let mut hasher = Sha256::new();
        hasher.update(server.as_bytes());
        hasher.update(b"\0");
        hasher.update(raw_tool.as_bytes());
        if attempt > 0 {
            hasher.update(b"\0");
            hasher.update(attempt.to_le_bytes());
        }
        let suffix = hex_prefix(&hasher.finalize(), 4); // 8 hex chars
        let max_prefix = MAX_TOOL_NAME_LEN - 1 - suffix.len(); // 55 bytes
        let prefix = &base[..base.len().min(max_prefix)];
        let candidate = format!("{prefix}_{suffix}");
        debug_assert!(axo::valid_tool_name(&candidate));
        debug_assert!(candidate.starts_with("mcp__"));
        if used.insert(candidate.clone()) {
            return candidate;
        }
        attempt += 1;
    }
}

/// Normalizes a server name into a valid skill namespace segment (`[a-z0-9-]`, non-empty).
fn normalize_skill_segment(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut prev_dash = true;
    for ch in raw.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
            prev_dash = false;
        } else if !prev_dash {
            out.push('-');
            prev_dash = true;
        }
    }
    while out.ends_with('-') {
        out.pop();
    }
    if out.is_empty() {
        "mcp".to_owned()
    } else {
        out
    }
}

/// Normalizes `(server, skill_name)` into a namespaced axo skill name `<server>:<skill>`.
pub(crate) fn normalize_mcp_skill_name(server: &str, raw_skill: &str) -> String {
    let s = normalize_skill_segment(server);
    let k = normalize_skill_segment(raw_skill);
    format!("{s}:{k}")
}

/// Sanitizes, compacts, and validates an MCP tool's `inputSchema` for cross-provider safety.
///
/// Returns `(sanitized_schema, optional_description_note)` or an error reason if the schema
/// is fundamentally invalid (e.g. broken `$ref` or invalid JSON Schema keywords) so the
/// caller can skip the tool with an `McpDiagnostic`.
pub(crate) fn sanitize_and_validate_schema(
    raw_schema: &Map<String, Value>,
) -> Result<(Value, Option<String>), String> {
    let mut obj = raw_schema.clone();
    // Ensure root is a JSON object schema.
    if !obj.contains_key("type") {
        obj.insert("type".into(), Value::String("object".into()));
    }
    if obj.get("type").and_then(Value::as_str) == Some("object") && !obj.contains_key("properties")
    {
        obj.insert("properties".into(), Value::Object(Map::new()));
    }

    let mut root_combinator_note = None;
    for kw in ["anyOf", "oneOf", "allOf"] {
        if obj.contains_key(kw) {
            root_combinator_note = Some(format!(
                "Note: tool input schema uses top-level `{kw}`; check tool:// schema for exact required combinations."
            ));
            break;
        }
    }

    let mut value = Value::Object(obj);
    // Fix contradicting `const` + `enum` (crashes Gemini whole-request validation): remove `const`
    // and replace `enum` with `[const_val]`.
    walk_schemas(&mut value, true, false, &mut |map, _| {
        if let Some(const_val) = map.get("const").cloned()
            && map.contains_key("enum")
        {
            map.remove("const");
            map.insert("enum".into(), json!([const_val]));
        }
    });

    // Compact verbose nested descriptions if serialized schema exceeds 5 KB.
    for max_chars in [160usize, 48usize] {
        if serialized_len(&value) > MAX_SCHEMA_BYTES {
            walk_schemas(&mut value, true, false, &mut |map, _| {
                if let Some(Value::String(desc)) = map.get_mut("description") {
                    let capped = cap_text_chars(desc, max_chars);
                    if capped != *desc {
                        *desc = capped;
                    }
                }
            });
        }
    }
    if serialized_len(&value) > MAX_SCHEMA_BYTES {
        walk_schemas(&mut value, true, false, &mut |map, is_root| {
            if !is_root {
                map.remove("description");
            }
        });
    }

    // Validate with jsonschema so invalid external `$ref` or bad schemas are caught at load time.
    jsonschema::validator_for(&value).map_err(|err| format!("invalid JSON Schema: {err}"))?;

    Ok((value, root_combinator_note))
}

fn serialized_len(value: &Value) -> usize {
    serde_json::to_vec(value).map_or(0, |v| v.len())
}

/// Keys whose object value maps arbitrary user-defined names (such as property or `$defs` names)
/// to child JSON Schemas — never treat keywords like `"description"`, `"const"`, or `"enum"`
/// inside these maps as schema keywords.
fn is_schema_map_key(key: &str) -> bool {
    matches!(
        key,
        "properties" | "patternProperties" | "$defs" | "definitions" | "dependentSchemas"
    )
}

/// Keywords holding literal JSON values (not child schemas); never recurse into them.
fn is_literal_value_key(key: &str) -> bool {
    matches!(
        key,
        "description" | "const" | "enum" | "default" | "examples"
    )
}

fn walk_schemas(
    value: &mut Value,
    is_root: bool,
    inside_name_map: bool,
    f: &mut impl FnMut(&mut Map<String, Value>, bool),
) {
    match value {
        Value::Array(arr) => {
            for item in arr {
                walk_schemas(item, false, false, f);
            }
        }
        Value::Object(map) => {
            if !inside_name_map {
                f(map, is_root);
            }
            for (k, child) in map.iter_mut() {
                if !inside_name_map && is_literal_value_key(k) {
                    continue;
                }
                let child_is_name_map = !inside_name_map && is_schema_map_key(k);
                walk_schemas(child, false, child_is_name_map, f);
            }
        }
        _ => {}
    }
}

/// Truncates `text` cleanly at a UTF-8 char boundary to at most `max_chars` characters.
pub(crate) fn cap_text_chars(text: &str, max_chars: usize) -> String {
    if max_chars == 0 {
        return String::new();
    }
    if max_chars == 1 {
        return if text.chars().nth(1).is_some() {
            "…".to_owned()
        } else {
            text.to_owned()
        };
    }
    let Some((cut, ch)) = text.char_indices().nth(max_chars - 1) else {
        return text.to_owned();
    };
    if cut + ch.len_utf8() == text.len() {
        return text.to_owned();
    }
    let mut out = String::with_capacity(cut + '…'.len_utf8());
    out.push_str(&text[..cut]);
    out.push('…');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_name_normalizes_disambiguates_and_caps_at_64_bytes() {
        let mut used = HashSet::new();
        let a = normalize_mcp_tool_name("my-server", "get.issue", &mut used);
        assert_eq!(a, "mcp__my_server__get_issue");
        assert!(axo::valid_tool_name(&a));

        // Collision due to hyphen/underscore collapse gets a deterministic hash suffix.
        let b = normalize_mcp_tool_name("my_server", "get_issue", &mut used);
        assert_ne!(a, b);
        assert!(b.starts_with("mcp__"));
        assert!(b.len() <= MAX_TOOL_NAME_LEN);
        assert!(axo::valid_tool_name(&b));

        // Overlong name is truncated and hashed to <= 64 bytes.
        let long = normalize_mcp_tool_name(&"s".repeat(40), &"t".repeat(40), &mut used);
        assert!(long.starts_with("mcp__"));
        assert!(long.len() <= MAX_TOOL_NAME_LEN);
        assert!(axo::valid_tool_name(&long));
    }

    #[test]
    fn schema_sanitizer_fixes_const_enum_and_compacts_large_schemas() {
        let mut raw = Map::new();
        raw.insert("type".into(), json!("object"));
        let mut props = Map::new();
        props.insert(
            "mode".into(),
            json!({"type": "string", "const": "fast", "enum": ["slow", "other"]}),
        );
        for i in 0..40 {
            props.insert(
                format!("field_{i}"),
                json!({"type": "string", "description": "x".repeat(300)}),
            );
        }
        raw.insert("properties".into(), Value::Object(props));

        let (sanitized, _) = sanitize_and_validate_schema(&raw).unwrap();
        assert_eq!(sanitized["properties"]["mode"]["enum"], json!(["fast"]));
        assert!(sanitized["properties"]["mode"].get("const").is_none());
        assert!(serde_json::to_vec(&sanitized).unwrap().len() <= MAX_SCHEMA_BYTES);
    }

    #[test]
    fn schema_sanitizer_preserves_description_const_and_enum_property_names() {
        let mut props = Map::new();
        props.insert(
            "description".into(),
            json!({ "type": "string", "description": "Issue body description text." }),
        );
        props.insert(
            "const".into(),
            json!({ "type": "string", "description": "Constant parameter." }),
        );
        props.insert(
            "enum".into(),
            json!({ "type": "string", "description": "Enum parameter." }),
        );
        for i in 0..80 {
            props.insert(
                format!("field_{i}"),
                json!({ "type": "string", "description": "verbose nested doc ".repeat(15) }),
            );
        }
        let raw = json!({
            "type": "object",
            "required": ["description", "const", "enum"],
            "properties": props
        })
        .as_object()
        .unwrap()
        .clone();

        let (sanitized, _) = sanitize_and_validate_schema(&raw).unwrap();
        assert_eq!(
            sanitized["properties"]["description"]["type"],
            json!("string"),
            "parameter literally named 'description' must survive >5 KiB schema compaction"
        );
        assert_eq!(
            sanitized["properties"]["const"]["type"],
            json!("string"),
            "parameter literally named 'const' must not be removed when 'enum' also exists"
        );
        assert_eq!(
            sanitized["properties"]["enum"]["type"],
            json!("string"),
            "parameter literally named 'enum' must not be rewritten into a single-element array"
        );
    }

    #[test]
    fn schema_sanitizer_skips_default_and_examples_literal_values() {
        let raw = json!({
            "type": "object",
            "properties": {
                "payload": {
                    "type": "object",
                    "default": { "const": "a", "enum": ["b"], "description": "keep me" },
                    "examples": [{ "const": 1, "enum": [2], "description": "keep me too" }]
                }
            }
        })
        .as_object()
        .unwrap()
        .clone();

        let (sanitized, _) = sanitize_and_validate_schema(&raw).unwrap();
        assert_eq!(
            sanitized["properties"]["payload"]["default"],
            json!({ "const": "a", "enum": ["b"], "description": "keep me" })
        );
        assert_eq!(
            sanitized["properties"]["payload"]["examples"],
            json!([{ "const": 1, "enum": [2], "description": "keep me too" }])
        );
    }

    #[test]
    fn cap_text_chars_handles_multibyte_and_boundaries() {
        assert_eq!(cap_text_chars("abcde", 5), "abcde");
        assert_eq!(cap_text_chars("abcdef", 5), "abcd…");
        assert_eq!(cap_text_chars("abc", 5), "abc");
        assert_eq!(cap_text_chars("ééé", 3), "ééé");
        assert_eq!(cap_text_chars("éééé", 3), "éé…");
        assert_eq!(cap_text_chars("a", 1), "a");
        assert_eq!(cap_text_chars("ab", 1), "…");
        assert_eq!(cap_text_chars("a", 0), "");
    }
}
