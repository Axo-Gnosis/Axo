//! [`AgyAdapter`]: the [`axo_acp::AcpAdapter`] that launches and talks to `agy acp` for
//! driver sessions. Account services live on [`crate::Agy`].

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::Path;
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use axo::{DeliveryMode, DriverInitContext, DriverModel};
use axo_acp::adapter::{default_parse_prompt_usage, default_unwrap_tool_call};
use axo_acp::{
    AcpAdapter, AcpLaunchSpec, AcpMcpEndpoint, AgentVersionInfo, BuiltinToolPolicy, HookBridge,
    ParsedToolCall, ParsedUsage,
};
use axo_ai::JsonMap;
use serde_json::{Value, json};

use crate::agy::{Agy, DRIVER_ID};
use crate::bridge::AgyHookBridge;
use crate::{models, plugin, prompt};

const DISPLAY_NAME: &str = "Google Antigravity";
const LOG_KEEP_COUNT: usize = 10;
const MIN_TURN_FORK_VERSION: &str = "1.5.28";
/// Hardcoded 3-minute per-call MCP timeout enforced by `agy` (`McpClientSessionInstance.callToolMCP`).
const MCP_TOOL_CALL_TIMEOUT: Duration = Duration::from_secs(180);

/// Protocol adapter for `agy acp`; reads options and binary from the [`Agy`] it serves.
pub(crate) struct AgyAdapter {
    pub(crate) agy: Agy,
}

pub(crate) fn agy_acp_args(gemini_dir: &Path, agent: &str) -> Vec<OsString> {
    vec![
        OsString::from("acp"),
        OsString::from("--stdio"),
        OsString::from("--disable-telemetry"),
        OsString::from("--include-default-customizations=false"),
        OsString::from("--gemini-dir"),
        gemini_dir.as_os_str().to_os_string(),
        OsString::from("--agent"),
        OsString::from(agent),
    ]
}

#[async_trait]
impl AcpAdapter for AgyAdapter {
    fn id(&self) -> &str {
        DRIVER_ID
    }

    fn display_name(&self) -> &str {
        DISPLAY_NAME
    }

    fn builtin_policy(&self) -> BuiltinToolPolicy {
        self.agy.inner().opts.builtin_policy.clone()
    }

    fn models(&self) -> Vec<DriverModel> {
        self.agy.cached_models()
    }

    fn accepts_model(&self, model_id: &str) -> bool {
        !models::is_blocked_model(model_id)
    }

    async fn refresh_models(&self) -> Result<Vec<DriverModel>, axo::Error> {
        Ok(self.agy.refresh_models().await?)
    }

    async fn discard_session(&self, external_session_id: &str) -> Result<(), axo::Error> {
        Ok(plugin::cleanup_conversation(&self.agy.inner().gemini_dir, external_session_id).await?)
    }

    async fn start_hook_bridge(
        &self,
        _cx: &DriverInitContext,
    ) -> Result<Option<Arc<dyn HookBridge>>, axo::Error> {
        let bridge = AgyHookBridge::start(
            self.mcp_server_name().to_owned(),
            &self.agy.inner().opts.builtin_policy,
        )
        .await?;
        Ok(Some(Arc::new(bridge)))
    }

    fn deliver_tool_images_via_prompt(&self) -> bool {
        true
    }

    fn mcp_inline_text_limit(&self) -> Option<usize> {
        Some(8 * 1024)
    }

    fn mcp_tool_call_timeout(&self) -> Option<Duration> {
        Some(MCP_TOOL_CALL_TIMEOUT)
    }

    fn turn_usage_is_cumulative(&self) -> bool {
        true
    }

    fn supports_compaction(&self) -> bool {
        true
    }

    async fn prepare_launch(
        &self,
        cx: &DriverInitContext,
        _mcp: &AcpMcpEndpoint,
        hook_env: &BTreeMap<String, String>,
    ) -> Result<AcpLaunchSpec, axo::Error> {
        let opts = &self.agy.inner().opts;
        let resolved = self.agy.binary().await?;
        let staged = plugin::stage_for(
            &opts.data_dir,
            opts.credentials,
            opts.hook_binary.as_deref(),
            &opts.builtin_policy,
        )?;
        plugin::prune_logs(&staged.gemini_dir, LOG_KEEP_COUNT);

        let mut env = BTreeMap::new();
        for (key, value) in &self.agy.inner().env_overrides {
            if let (Some(k), Some(v)) = (key.to_str(), value.to_str()) {
                env.insert(k.to_owned(), v.to_owned());
            }
        }
        // Hook bridge coordinates go to the child process only.
        env.extend(hook_env.iter().map(|(k, v)| (k.clone(), v.clone())));

        Ok(AcpLaunchSpec {
            program: resolved.path,
            args: agy_acp_args(&staged.gemini_dir, "axo")
                .into_iter()
                .map(|arg| arg.to_string_lossy().into_owned())
                .collect(),
            env,
            cwd: cx.cwd().to_path_buf(),
            session_cwd: Some(staged.empty_ws),
        })
    }

    fn session_new_meta(
        &self,
        cx: &DriverInitContext,
        agent_info: &AgentVersionInfo,
    ) -> Option<Value> {
        build_session_meta(cx, agent_info, self.mcp_server_name())
    }

    fn session_resume_meta(
        &self,
        cx: &DriverInitContext,
        agent_info: &AgentVersionInfo,
    ) -> Option<Value> {
        build_session_meta(cx, agent_info, self.mcp_server_name())
    }

    fn fork_message_id(&self, message_id: &str) -> Option<String> {
        parse_agy_step_id(message_id).map(str::to_owned)
    }

    fn session_fork_meta(&self, message_id: &str, agent_info: &AgentVersionInfo) -> Option<Value> {
        build_fork_meta(message_id, agent_info)
    }

    fn seeds_context_in_session_meta(&self) -> bool {
        true
    }

    fn unwrap_tool_call(&self, title: &str, raw_input: Option<&Value>) -> Option<ParsedToolCall> {
        unwrap_agy_tool_call(self.mcp_server_name(), title, raw_input)
    }

    fn parse_usage_update(&self, used: u64, size: u64, meta: Option<&Value>) -> ParsedUsage {
        parse_agy_usage_update(used, size, meta)
    }

    fn on_session_meta(&self, meta: Option<&Value>) {
        if let Some(plan) = meta
            .and_then(|m| m.get("antigravity"))
            .and_then(|ag| ag.get("tier"))
            .and_then(|tier| tier.get("name"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|name| !name.is_empty())
        {
            *self
                .agy
                .inner()
                .cached_plan
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some(plan.to_owned());
        }
    }
}

fn build_session_meta(
    cx: &DriverInitContext,
    agent_info: &AgentVersionInfo,
    mcp_server_name: &str,
) -> Option<Value> {
    prompt::check_agent_version(agent_info);
    let opts = prompt::guidance_options();
    let guidance = cx.guidance(opts);
    let tools = cx.tool_catalog_for(DeliveryMode::Push);
    let mut append = prompt::render_append(&guidance, &tools, mcp_server_name);
    if let Some(seed) = cx.history_seed() {
        if !append.trim().is_empty() {
            append.push_str("\n\n");
        }
        append.push_str(&seed);
    }
    if append.trim().is_empty() {
        return None;
    }
    Some(json!({
        "antigravity": {
            "systemPrompt": {
                "append": append,
            }
        }
    }))
}

/// Validates an `agy` step identifier (`"step-<digits>"`) carried on ACP `ContentChunk.message_id`.
pub(crate) fn parse_agy_step_id(raw: &str) -> Option<&str> {
    let rest = raw.strip_prefix("step-")?;
    if !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()) {
        Some(raw)
    } else {
        None
    }
}

/// Returns `true` when the `agy` binary reports a version that supports per-turn `session/fork`
/// via `_meta.jetbrains.air.fork.messageId` (`>= 1.5.28`).
pub(crate) fn supports_turn_fork(agent_info: &AgentVersionInfo) -> bool {
    let version = agent_info.version.trim();
    !version.is_empty() && crate::binary::version_meets_minimum(version, MIN_TURN_FORK_VERSION)
}

pub(crate) fn build_fork_meta(message_id: &str, agent_info: &AgentVersionInfo) -> Option<Value> {
    if !supports_turn_fork(agent_info) {
        return None;
    }
    let step_id = parse_agy_step_id(message_id)?;
    Some(json!({
        "jetbrains": {
            "air": {
                "fork": {
                    "messageId": step_id,
                }
            }
        }
    }))
}

/// Unwraps `agy`'s `call_mcp_tool(ServerName, ToolName, Arguments)` envelopes and
/// `MCP Tool <name>` titles into [`ParsedToolCall`].
pub(crate) fn unwrap_agy_tool_call(
    mcp_server_name: &str,
    title: &str,
    raw_input: Option<&Value>,
) -> Option<ParsedToolCall> {
    if let Some((server, tool, arguments)) = unwrap_call_mcp_envelope(raw_input)
        && !server.is_empty()
        && !tool.is_empty()
    {
        let normalized_server = if server.eq_ignore_ascii_case(mcp_server_name) {
            mcp_server_name.to_owned()
        } else {
            server
        };
        return Some(ParsedToolCall {
            server: Some(normalized_server),
            tool,
            arguments,
        });
    }

    let trimmed = title.trim();
    if let Some(rest) = trimmed
        .strip_prefix("MCP Tool ")
        .or_else(|| trimmed.strip_prefix("MCP Tool: "))
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let arguments = extract_mcp_title_arguments(raw_input);
        for sep in ['/', ':', '.'] {
            if let Some((server, tool)) = rest.split_once(sep)
                && !server.is_empty()
                && !tool.is_empty()
            {
                let normalized_server = if server.eq_ignore_ascii_case(mcp_server_name) {
                    mcp_server_name.to_owned()
                } else {
                    server.to_owned()
                };
                return Some(ParsedToolCall {
                    server: Some(normalized_server),
                    tool: tool.to_owned(),
                    arguments,
                });
            }
        }
        return Some(ParsedToolCall {
            server: Some(mcp_server_name.to_owned()),
            tool: rest.to_owned(),
            arguments,
        });
    }

    default_unwrap_tool_call(mcp_server_name, title, raw_input)
}

/// Parses ACP `usage_update` plus `_meta.antigravity.turnUsage` into [`ParsedUsage`].
pub(crate) fn parse_agy_usage_update(used: u64, size: u64, meta: Option<&Value>) -> ParsedUsage {
    let turn_usage = meta
        .and_then(|m| m.get("antigravity"))
        .and_then(|ag| ag.get("turnUsage"))
        .and_then(|u| default_parse_prompt_usage(Some(u)));

    ParsedUsage {
        used: (used > 0 || size > 0).then_some(used),
        window: (size > 0).then_some(size),
        turn_usage,
    }
}

fn extract_mcp_title_arguments(raw_input: Option<&Value>) -> JsonMap {
    let Some(map) = parse_json_object(raw_input) else {
        return JsonMap::new();
    };
    if let Some(nested) = map.get("Arguments").or_else(|| map.get("arguments"))
        && let Some(obj) = parse_json_object(Some(nested))
    {
        return obj;
    }
    map
}

pub(crate) fn unwrap_call_mcp_envelope(
    raw_input: Option<&Value>,
) -> Option<(String, String, JsonMap)> {
    let input_map = parse_json_object(raw_input)?;
    let server = input_map
        .get("ServerName")
        .or_else(|| input_map.get("serverName"))
        .or_else(|| input_map.get("server_name"))
        .and_then(Value::as_str)?;
    let tool = input_map
        .get("ToolName")
        .or_else(|| input_map.get("toolName"))
        .or_else(|| input_map.get("tool_name"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let arguments = input_map
        .get("Arguments")
        .or_else(|| input_map.get("arguments"))
        .and_then(|v| parse_json_object(Some(v)))
        .unwrap_or_default();
    Some((server.to_owned(), tool.to_owned(), arguments))
}

pub(crate) fn parse_json_object(raw: Option<&Value>) -> Option<JsonMap> {
    match raw? {
        Value::Object(map) => Some(map.clone()),
        Value::String(text) => serde_json::from_str::<Value>(text)
            .ok()
            .and_then(|v| v.as_object().cloned()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axo_ai::Usage;

    #[test]
    fn unwrap_agy_tool_call_handles_envelopes_and_titles() {
        // Object Arguments; server name normalized to ours.
        assert_eq!(
            unwrap_agy_tool_call(
                "axo",
                "call_mcp_tool",
                Some(&json!({
                    "ServerName": "AXO",
                    "ToolName": "read",
                    "Arguments": { "path": "Cargo.toml" }
                })),
            ),
            Some(ParsedToolCall {
                server: Some("axo".into()),
                tool: "read".into(),
                arguments: json!({"path": "Cargo.toml"}).as_object().unwrap().clone(),
            })
        );

        // Stringified JSON Arguments.
        let unwrapped = unwrap_agy_tool_call(
            "axo",
            "call_mcp_tool",
            Some(&json!({
                "ServerName": "axo",
                "ToolName": "edit",
                "Arguments": "{\"path\":\"a.rs\",\"old\":\"1\",\"new\":\"2\"}"
            })),
        )
        .expect("unwrap call_mcp_tool string args");
        assert_eq!(unwrapped.tool, "edit");
        assert_eq!(unwrapped.arguments["path"], "a.rs");

        // A foreign MCP server keeps its own name.
        let foreign = unwrap_agy_tool_call(
            "axo",
            "call_mcp_tool",
            Some(&json!({ "ServerName": "other", "ToolName": "read", "Arguments": {} })),
        )
        .expect("unwrap foreign");
        assert_eq!(foreign.server.as_deref(), Some("other"));

        // `MCP Tool <name>` title.
        let titled =
            unwrap_agy_tool_call("axo", "MCP Tool bash", Some(&json!({"command": "echo hi"})))
                .expect("unwrap MCP Tool title");
        assert_eq!(titled.server.as_deref(), Some("axo"));
        assert_eq!(titled.tool, "bash");
        assert_eq!(titled.arguments["command"], "echo hi");

        // A non-MCP built-in is not an axo tool call.
        assert!(
            unwrap_agy_tool_call("axo", "run_command", Some(&json!({"CommandLine": "ls"})))
                .is_none()
        );
    }

    #[test]
    fn parse_agy_usage_update_reads_turn_usage() {
        let usage = parse_agy_usage_update(
            12_345,
            1_048_576,
            Some(&json!({
                "antigravity": {
                    "turnUsage": {
                        "inputTokens": 1000,
                        "outputTokens": 250,
                        "cachedReadTokens": 400,
                        "cachedWriteTokens": 50,
                        "thoughtTokens": 120,
                        "totalTokens": 1820
                    }
                }
            })),
        );
        assert_eq!(
            usage,
            ParsedUsage {
                used: Some(12_345),
                window: Some(1_048_576),
                turn_usage: Some(Usage {
                    input: 1000,
                    output: 250,
                    cache_read: 400,
                    cache_write: 50,
                    cache_write_1h: None,
                    reasoning: Some(120),
                    total_tokens: 1820,
                    cost: None,
                }),
            }
        );
    }

    #[test]
    fn session_meta_caches_plan_on_agy() {
        let dir = tempfile::tempdir().unwrap();
        let supervisor = axo::ProcessSupervisor::new(axo::Supervision::ProcessGroup);
        let agy = Agy::new(
            supervisor,
            reqwest::Client::new(),
            crate::AgyOptions::new(dir.path()),
        )
        .unwrap();
        let adapter = AgyAdapter { agy: agy.clone() };
        assert!(
            adapter
                .models()
                .iter()
                .any(|m| m.id == "gemini-helium" && m.context_window == Some(1_048_576))
        );
        assert!(adapter.models().iter().any(|m| m.id == "claude-opus-5-5"));
        adapter.on_session_meta(Some(&json!({
            "antigravity": { "tier": { "name": "Google AI Pro" } }
        })));
        assert_eq!(agy.cached_plan().as_deref(), Some("Google AI Pro"));
    }

    #[test]
    fn parse_agy_step_id_accepts_step_digits_only() {
        assert_eq!(parse_agy_step_id("step-0"), Some("step-0"));
        assert_eq!(parse_agy_step_id("step-42"), Some("step-42"));
        assert_eq!(parse_agy_step_id("step-123456"), Some("step-123456"));

        assert_eq!(parse_agy_step_id(""), None);
        assert_eq!(parse_agy_step_id("step-"), None);
        assert_eq!(parse_agy_step_id("step-abc"), None);
        assert_eq!(parse_agy_step_id("step-12a"), None);
        assert_eq!(parse_agy_step_id("step--1"), None);
        assert_eq!(parse_agy_step_id("msg-1"), None);
        assert_eq!(parse_agy_step_id(" step-1"), None);
    }

    #[test]
    fn supports_turn_fork_checks_minimum_version() {
        let info = |version: &str| AgentVersionInfo {
            name: "antigravity".into(),
            version: version.into(),
        };
        assert!(!supports_turn_fork(&info("")));
        assert!(!supports_turn_fork(&info("1.5.27")));
        assert!(!supports_turn_fork(&info("1.4.99")));
        assert!(!supports_turn_fork(&info("unknown")));
        assert!(supports_turn_fork(&info("1.5.28")));
        assert!(supports_turn_fork(&info("1.5.29")));
        assert!(supports_turn_fork(&info("1.6.2")));
        assert!(supports_turn_fork(&info("v1.5.28-rc1")));
    }

    #[test]
    fn session_fork_meta_builds_jetbrains_air_fork_payload() {
        let dir = tempfile::tempdir().unwrap();
        let supervisor = axo::ProcessSupervisor::new(axo::Supervision::ProcessGroup);
        let agy = Agy::new(
            supervisor,
            reqwest::Client::new(),
            crate::AgyOptions::new(dir.path()),
        )
        .unwrap();
        let adapter = AgyAdapter { agy };

        let ok_info = AgentVersionInfo {
            name: "antigravity".into(),
            version: "1.6.2".into(),
        };
        let old_info = AgentVersionInfo {
            name: "antigravity".into(),
            version: "1.5.27".into(),
        };

        assert_eq!(adapter.fork_message_id("step-17"), Some("step-17".into()));
        assert_eq!(adapter.fork_message_id("not-a-step"), None);

        assert_eq!(
            adapter.session_fork_meta("step-17", &ok_info),
            Some(json!({
                "jetbrains": {
                    "air": {
                        "fork": {
                            "messageId": "step-17"
                        }
                    }
                }
            }))
        );
        assert_eq!(adapter.session_fork_meta("step-17", &old_info), None);
        assert_eq!(adapter.session_fork_meta("not-a-step", &ok_info), None);
    }
}
