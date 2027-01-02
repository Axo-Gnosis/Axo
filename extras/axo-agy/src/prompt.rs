//! Compact system-prompt rendering for `_meta.antigravity.systemPrompt.append` and
//! `agy` agent version checks.

use std::fmt::Write as _;

use axo::{
    DeliveryMode, Exposure, GuidanceOptions, SessionGuidance, SessionToolInfo, ToolInvocationStyle,
};
use axo_acp::AgentVersionInfo;
use tracing::warn;

use crate::binary::{MIN_AGY_VERSION, version_meets_minimum};

/// Default [`GuidanceOptions`] used when rendering `axo` guidance for `agy acp`.
pub(crate) fn guidance_options() -> GuidanceOptions {
    GuidanceOptions {
        delivery: DeliveryMode::Push,
        invocation: ToolInvocationStyle::CallEnvelope,
        include_tools: true,
        include_system: true,
    }
}

/// Logs a warning when `agent_info.version` is older than [`MIN_AGY_VERSION`] or has
/// drifted away from `1.x`.
pub(crate) fn check_agent_version(agent_info: &AgentVersionInfo) {
    let version = agent_info.version.trim();
    if version.is_empty() {
        return;
    }

    if !version_meets_minimum(version, MIN_AGY_VERSION) {
        warn!(
            agent = %agent_info.name,
            version,
            minimum = MIN_AGY_VERSION,
            "agy version is older than the minimum supported version; systemPrompt.append or hook behavior may be incomplete"
        );
    }

    let major = version
        .trim_start_matches(['v', 'V'])
        .split('.')
        .next()
        .and_then(|segment| {
            let digits: String = segment.chars().take_while(|c| c.is_ascii_digit()).collect();
            (!digits.is_empty()).then(|| digits.parse::<u64>().ok())
        })
        .flatten();

    if let Some(major) = major
        && major != 1
    {
        warn!(
            agent = %agent_info.name,
            version,
            "agy major version drifted from 1.x; ACP _meta extensions or hook payloads may differ"
        );
    }
}

/// Renders [`SessionGuidance`] and a compact `call_mcp_tool` tool catalog for
/// `_meta.antigravity.systemPrompt.append`.
pub fn render_append(
    guidance: &SessionGuidance,
    tools: &[SessionToolInfo],
    mcp_server_name: &str,
) -> String {
    let mut sections = Vec::new();

    let rendered_guidance = guidance.render();
    if !rendered_guidance.trim().is_empty() {
        sections.push(rendered_guidance);
    }

    let catalog = render_tool_catalog(tools, mcp_server_name);
    if !catalog.is_empty() {
        sections.push(catalog);
    }

    if let Some(mode) = &guidance.mode
        && let Some(schema) = &mode.result_schema
        && let Ok(compact) = serde_json::to_string(schema)
    {
        let mut note = String::new();
        let _ = writeln!(
            note,
            "<mode_yield mode=\"{}\">\nCall `call_mcp_tool(ServerName=\"{mcp_server_name}\", ToolName=\"call\", Arguments={{\"tool\": \"yield\", \"args\": ...}})` when ready to submit the mode result.\nResult schema: {compact}\n</mode_yield>",
            mode.name
        );
        sections.push(note.trim_end().to_owned());
    }

    sections.join("\n\n")
}

/// Renders a compact mid-turn update notice when `setup_dirty` fires without an automatic
/// mode or deferred-catalog notice from `axo`.
pub(crate) fn render_setup_update(
    guidance: &SessionGuidance,
    tools: &[SessionToolInfo],
    mcp_server_name: &str,
) -> Option<String> {
    let mut out = String::from("Session setup updated.");
    if let Some(mode) = &guidance.mode {
        let _ = write!(out, "\nActive mode: {}", mode.name);
        if let Some(allow) = &mode.tools.allow {
            let _ = write!(out, "\nAllowed tools in mode: {}", allow.join(", "));
        }
        if !mode.tools.deny.is_empty() {
            let _ = write!(
                out,
                "\nBlocked tools in mode: {}",
                mode.tools.deny.join(", ")
            );
        }
    } else {
        out.push_str("\nActive mode: none");
    }

    let direct: Vec<&str> = tools
        .iter()
        .filter(|t| t.exposure == Exposure::Direct || t.promoted)
        .filter(|t| t.allowed_in_mode)
        .map(|t| t.name.as_str())
        .collect();
    if !direct.is_empty() {
        let _ = write!(
            out,
            "\nDirect axo tools (via call_mcp_tool ServerName=\"{mcp_server_name}\"): {}",
            direct.join(", ")
        );
    }

    let deferred: Vec<&str> = tools
        .iter()
        .filter(|t| t.exposure == Exposure::Deferred && !t.promoted)
        .filter(|t| t.allowed_in_mode)
        .map(|t| t.name.as_str())
        .collect();
    if !deferred.is_empty() {
        let _ = write!(
            out,
            "\nDeferred axo tools (read tool://<name>, invoke via call): {}",
            deferred.join(", ")
        );
    }

    let (hidden_groups, ungrouped_hidden) = hidden_group_counts(tools, true);
    if !hidden_groups.is_empty() || ungrouped_hidden > 0 {
        let mut summary: Vec<String> = hidden_groups
            .into_iter()
            .map(|(group, count)| format!("{group}/ ({count})"))
            .collect();
        if ungrouped_hidden > 0 {
            summary.push(format!("{ungrouped_hidden} ungrouped (read tool://)"));
        }
        let _ = write!(
            out,
            "\nHidden axo tools (read tool://<group>/ or tool://, invoke via call): {}",
            summary.join(", ")
        );
    }

    Some(out)
}

fn hidden_group_counts(
    tools: &[SessionToolInfo],
    only_allowed: bool,
) -> (Vec<(String, usize)>, usize) {
    let mut groups: Vec<(String, usize)> = Vec::new();
    let mut ungrouped = 0usize;
    for tool in tools {
        if tool.exposure != Exposure::Hidden || tool.promoted {
            continue;
        }
        if only_allowed && !tool.allowed_in_mode {
            continue;
        }
        let Some(key) = tool.group.as_deref() else {
            ungrouped += 1;
            continue;
        };
        if let Some((_, count)) = groups.iter_mut().find(|(name, _)| name == key) {
            *count += 1;
        } else {
            groups.push((key.to_owned(), 1));
        }
    }
    (groups, ungrouped)
}

fn render_tool_catalog(tools: &[SessionToolInfo], mcp_server_name: &str) -> String {
    let direct: Vec<&SessionToolInfo> = tools
        .iter()
        .filter(|t| t.exposure == Exposure::Direct || t.promoted)
        .collect();
    let deferred: Vec<&SessionToolInfo> = tools
        .iter()
        .filter(|t| t.exposure == Exposure::Deferred && !t.promoted)
        .collect();
    let (hidden_groups, ungrouped_hidden) = hidden_group_counts(tools, false);

    let mut out = String::new();
    let _ = writeln!(out, "<axo_mcp_tools server=\"{mcp_server_name}\">");
    let _ = writeln!(
        out,
        "Invoke every axo tool via `call_mcp_tool(ServerName=\"{mcp_server_name}\", ToolName=\"<name>\", Arguments={{...}})`."
    );

    if !direct.is_empty() {
        out.push_str("\n## Direct Tools\n");
        for tool in direct {
            let _ = write!(out, "\n### {}", tool.name);
            if !tool.allowed_in_mode {
                out.push_str(" (disabled in active mode)");
            }
            out.push('\n');

            let desc = tool.description.trim();
            if !desc.is_empty() {
                out.push_str(desc);
                out.push('\n');
            }

            if let Ok(schema) = serde_json::to_string(&tool.parameters) {
                let _ = writeln!(out, "Parameters: {schema}");
            }

            if !tool.prompt_guidelines.is_empty() {
                out.push_str("Guidelines:\n");
                for line in &tool.prompt_guidelines {
                    let trimmed = line.trim();
                    if !trimmed.is_empty() {
                        let _ = writeln!(out, "- {trimmed}");
                    }
                }
            }
        }
    }

    if !deferred.is_empty() {
        out.push_str("\n## Deferred Tools\n");
        let _ = writeln!(
            out,
            "Read `tool://<name>` via `call_mcp_tool(ServerName=\"{mcp_server_name}\", ToolName=\"read\", Arguments={{\"path\": \"tool://<name>\"}})` to inspect parameters, then invoke via `call_mcp_tool(ServerName=\"{mcp_server_name}\", ToolName=\"call\", Arguments={{\"tool\": \"<name>\", \"args\": {{...}}}})`."
        );
        for tool in deferred {
            let summary = tool.summary.trim();
            if tool.allowed_in_mode {
                let _ = writeln!(out, "- {}: {}", tool.name, summary);
            } else {
                let _ = writeln!(
                    out,
                    "- {} (disabled in active mode): {}",
                    tool.name, summary
                );
            }
        }
    }

    if !hidden_groups.is_empty() || ungrouped_hidden > 0 {
        out.push_str("\n## Hidden Tools\n");
        let _ = writeln!(
            out,
            "Read `tool://<group>/` (or `tool://` for ungrouped hidden tools) via `call_mcp_tool(ServerName=\"{mcp_server_name}\", ToolName=\"read\", Arguments={{\"path\": \"tool://<group>/\"}})` to list tools, then `tool://<name>` for parameters and `call` to run one."
        );
        for (group, count) in hidden_groups {
            let _ = writeln!(out, "- {group} ({count} tools): read tool://{group}/");
        }
        if ungrouped_hidden > 0 {
            let _ = writeln!(
                out,
                "- {ungrouped_hidden} ungrouped hidden tools: read tool://"
            );
        }
    }

    out.push_str("</axo_mcp_tools>");
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn hidden_tool(name: &str, group: Option<&str>, origin: Option<&str>) -> SessionToolInfo {
        SessionToolInfo {
            name: name.into(),
            summary: "summary".into(),
            description: "desc".into(),
            parameters: json!({"type": "object"}),
            exposure: Exposure::Hidden,
            promoted: false,
            allowed_in_mode: true,
            origin: origin.map(str::to_owned),
            group: group.map(str::to_owned),
            prompt_guidelines: Vec::new(),
            output_schema: None,
            nested_output_schema: None,
            execution_mode: axo_agent::ExecutionMode::Parallel,
        }
    }

    #[test]
    fn hidden_tools_prompt_handles_grouped_and_ungrouped_separately() {
        let tools = vec![
            hidden_tool("mcp__gh__list", Some("gh"), Some("mcp:gh")),
            hidden_tool("ungrouped_tool", None, Some("ext:foo")),
        ];
        let rendered = render_tool_catalog(&tools, "axo");
        assert!(rendered.contains("- gh (1 tools): read tool://gh/"));
        assert!(rendered.contains("- 1 ungrouped hidden tools: read tool://"));
        assert!(!rendered.contains("tool://ext:foo/"));
        assert!(!rendered.contains("tool://hidden/"));
    }
}
