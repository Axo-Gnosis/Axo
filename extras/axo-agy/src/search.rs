//! The web-search request types and the [`axo::HostTool`] returned by [`crate::Agy::search_tool`].

use std::sync::Arc;

use async_trait::async_trait;
use axo::{Exposure, HostTool, ToolFactory};
use axo_acp::schema::v1::{RequestPermissionRequest, ToolKind};
use axo_agent::{ExecutionMode, Replay, Tool, ToolContext, ToolError, ToolOutput};
use axo_ai::{ThinkingLevel, ToolCall, Usage, UserBlock};
use serde_json::{Value, json};

use crate::agy::Agy;

/// Model [`Agy::search`] uses when a request names none.
pub(crate) const DEFAULT_SEARCH_MODEL: &str = "gemini-helium";
/// Thinking level [`Agy::search`] uses when a request names none.
pub(crate) const DEFAULT_SEARCH_THINKING: ThinkingLevel = ThinkingLevel::Low;

/// One web-search query for [`Agy::search`]; `None` fields take the defaults
/// (`gemini-helium`, low thinking).
#[derive(Debug, Clone)]
pub struct SearchRequest {
    pub query: String,
    pub model: Option<String>,
    pub thinking: Option<ThinkingLevel>,
}

/// Answer text and billed token usage returned by [`Agy::search`].
#[derive(Debug, Clone)]
pub struct SearchResult {
    pub text: String,
    pub usage: Usage,
}

/// Registration options for the tool built by [`Agy::search_tool`]; `None` model or thinking
/// take [`Agy::search`]'s defaults.
#[derive(Debug, Clone)]
pub struct SearchToolOptions {
    pub name: String,
    pub description: String,
    pub model: Option<String>,
    pub thinking: Option<ThinkingLevel>,
    pub exposure: Exposure,
}

impl Default for SearchToolOptions {
    fn default() -> Self {
        Self {
            name: "web_search".into(),
            description: "Search the web using Antigravity's web search specialist and return a concise, cited answer.".into(),
            model: None,
            thinking: None,
            exposure: Exposure::Direct,
        }
    }
}

/// Whether the `axo-search` agent may run the tool in `req`: search, fetch, and think tools
/// only.
pub(crate) fn is_search_tool_allowed(req: &RequestPermissionRequest) -> bool {
    if matches!(
        req.tool_call.fields.kind,
        Some(ToolKind::Search | ToolKind::Fetch | ToolKind::Think)
    ) {
        return true;
    }
    if req.tool_call.fields.kind.is_some()
        && !matches!(req.tool_call.fields.kind, Some(ToolKind::Other))
    {
        return false;
    }
    let matches_web_tool = |s: &str| {
        let lower = s.to_ascii_lowercase();
        lower.contains("web_search")
            || lower.contains("web_fetch")
            || lower.contains("google_search")
    };
    req.tool_call
        .fields
        .name
        .as_deref()
        .is_some_and(matches_web_tool)
        || req
            .tool_call
            .fields
            .title
            .as_deref()
            .is_some_and(matches_web_tool)
}

struct WebSearchTool {
    agy: Agy,
    name: String,
    description: String,
    model: Option<String>,
    thinking: Option<ThinkingLevel>,
    parameters: Value,
}

fn search_parameters() -> Value {
    json!({
        "type": "object",
        "properties": {
            "query": { "type": "string" }
        },
        "required": ["query"],
        "additionalProperties": false
    })
}

#[async_trait]
impl Tool for WebSearchTool {
    fn name(&self) -> &str {
        &self.name
    }

    fn description(&self) -> &str {
        &self.description
    }

    fn parameters(&self) -> &Value {
        &self.parameters
    }

    fn nestable(&self) -> bool {
        true
    }

    fn execution_mode(&self) -> ExecutionMode {
        ExecutionMode::Parallel
    }

    fn replay(&self, _call: &ToolCall) -> Replay {
        Replay::Safe
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        let query = cx
            .call
            .arguments
            .get("query")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|q| !q.is_empty())
            .ok_or_else(|| ToolError("missing non-empty `query` string".into()))?
            .to_owned();

        let req = SearchRequest {
            query,
            model: self.model.clone(),
            thinking: self.thinking,
        };
        let result = self
            .agy
            .search(req, cx.cancel)
            .await
            .map_err(|err| ToolError(err.to_string()))?;

        Ok(ToolOutput {
            content: vec![UserBlock::Text { text: result.text }],
            details: Some(json!({ "usage": result.usage })),
            ..ToolOutput::default()
        })
    }
}

/// Builds the search [`HostTool`] over `agy`, so binary updates and shutdowns stay coherent.
pub(crate) fn build_search_tool(agy: Agy, opts: SearchToolOptions) -> HostTool {
    let tool: Arc<dyn Tool> = Arc::new(WebSearchTool {
        agy,
        name: opts.name,
        description: opts.description,
        model: opts.model,
        thinking: opts.thinking,
        parameters: search_parameters(),
    });
    let factory: ToolFactory = Arc::new(move |_session_tools| Arc::clone(&tool));
    let host_tool = match opts.exposure {
        Exposure::Direct => HostTool::direct(factory),
        Exposure::Deferred => HostTool::deferred(factory),
        Exposure::Hidden => HostTool::hidden(factory).with_group("axo-agy"),
    };
    host_tool.with_origin("axo-agy")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsString;
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;
    use std::time::Duration;

    use axo::{DriverCompleteRequest, EnvMap, ProcessSupervisor};
    use axo_agent::{Calls, SteerSignal, ToolInvocationId, ToolUpdates};
    use tokio_util::sync::CancellationToken;

    use crate::agy::AgyOptions;
    use crate::binary::BinaryPolicy;
    use crate::worker::{WarmAcpWorker, WarmProfile, WarmPromptRequest};

    fn write_fake_agy_acp_script(dir: &Path) -> PathBuf {
        let script = dir.join("fake-agy-search");
        // Pure POSIX sh fake ACP server (no python/jq dependencies).
        let body = r#"#!/bin/sh
set -eu
LOG_FILE="$FAKE_ACP_LOG"
printf 'START pid=%s args=%s\n' "$$" "$*" >> "$LOG_FILE"
gemini_dir=""
prev=""
for arg in "$@"; do
    if [ "$prev" = "--gemini-dir" ]; then
        gemini_dir="$arg"
    fi
    prev="$arg"
done
session_seq=0
exit_after_close=0
while IFS= read -r line; do
    [ -z "$line" ] && continue
    id=""
    case "$line" in
        *'"id":'*)
            rest=${line#*\"id\":}
            id=${rest%%[!0-9]*}
            ;;
    esac
    case "$line" in
        *'"method":"initialize"'*)
            printf 'METHOD initialize\n' >> "$LOG_FILE"
            printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentInfo":{"name":"fake-agy","version":"1.0.0"},"agentCapabilities":{"sessionCapabilities":{"close":{}}}}}\n' "$id"
            ;;
        *'"method":"session/new"'*)
            session_seq=$((session_seq + 1))
            sid="search-sess-$session_seq"
            if [ -n "$gemini_dir" ]; then
                mkdir -p "$gemini_dir/antigravity-cli/conversations"
                printf 'pb' > "$gemini_dir/antigravity-cli/conversations/$sid.pb"
            fi
            printf 'METHOD session/new line=%s\n' "$line" >> "$LOG_FILE"
            printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"%s"}}\n' "$id" "$sid"
            ;;
        *'"method":"session/set_config_option"'*)
            printf 'METHOD session/set_config_option line=%s\n' "$line" >> "$LOG_FILE"
            printf '{"jsonrpc":"2.0","id":%s,"result":{"configOptions":[]}}\n' "$id"
            ;;
        *'"method":"session/prompt"'*)
            printf 'METHOD session/prompt line=%s\n' "$line" >> "$LOG_FILE"
            rest=${line#*\"sessionId\":\"}
            sid=${rest%%\"*}
            case "$line" in
                *'CANCEL_ME'*)
                    while IFS= read -r next_line; do
                        case "$next_line" in
                            *'"method":"session/cancel"'*)
                                printf 'METHOD session/cancel line=%s\n' "$next_line" >> "$LOG_FILE"
                                printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"cancelled"}}\n' "$id"
                                break
                                ;;
                        esac
                    done
                    ;;
                *'EXIT_AFTER_CLOSE'*)
                    exit_after_close=1
                    printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%s","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Expiring[%s]"}}}}\n' "$sid" "$sid"
                    printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn","usage":{"inputTokens":10,"outputTokens":5,"totalTokens":15}}}\n' "$id"
                    ;;
                *'TRY_PERM'*)
                    printf '{"jsonrpc":"2.0","id":999,"method":"session/request_permission","params":{"sessionId":"%s","toolCall":{"toolCallId":"tc1","title":"run_shell","kind":"execute"},"options":[{"optionId":"allow","name":"Allow","kind":"allow_once"},{"optionId":"reject","name":"Reject","kind":"reject_once"}]}}\n' "$sid"
                    IFS= read -r perm_reply
                    printf 'PERM_REPLY %s\n' "$perm_reply" >> "$LOG_FILE"
                    printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%s","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Done["}}}}\n' "$sid"
                    printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%s","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"%s]"}}}}\n' "$sid" "$sid"
                    printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn","usage":{"inputTokens":20,"outputTokens":10,"totalTokens":30}}}\n' "$id"
                    ;;
                *)
                    printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%s","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Answer["}}}}\n' "$sid"
                    printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"%s","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"%s]"}}}}\n' "$sid" "$sid"
                    printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn","usage":{"inputTokens":120,"outputTokens":45,"cachedReadTokens":10,"cachedWriteTokens":5,"thoughtTokens":20,"totalTokens":200}}}\n' "$id"
                    ;;
            esac
            ;;
        *'"method":"session/cancel"'*)
            printf 'METHOD session/cancel line=%s\n' "$line" >> "$LOG_FILE"
            ;;
        *'"method":"session/close"'*)
            printf 'METHOD session/close line=%s\n' "$line" >> "$LOG_FILE"
            printf '{"jsonrpc":"2.0","id":%s,"result":{}}\n' "$id"
            if [ "$exit_after_close" -eq 1 ]; then
                printf 'CRASH pid=%s\n' "$$" >> "$LOG_FILE"
                exit 0
            fi
            ;;
    esac
done
printf 'EOF pid=%s\n' "$$" >> "$LOG_FILE"
"#;
        std::fs::write(&script, body).unwrap();
        let mut perms = std::fs::metadata(&script).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&script, perms).unwrap();
        script
    }

    fn test_env(log_path: &Path) -> EnvMap {
        EnvMap::from([(
            OsString::from("FAKE_ACP_LOG"),
            log_path.as_os_str().to_os_string(),
        )])
    }

    struct FakeAgy {
        agy: Agy,
        binary: PathBuf,
        log: PathBuf,
        gemini_dir: PathBuf,
        empty_ws: PathBuf,
    }

    /// An [`Agy`] over the fake ACP script in `dir`.
    fn fake_agy(dir: &Path) -> FakeAgy {
        let binary = write_fake_agy_acp_script(dir);
        let log = dir.join("acp.log");
        let data_dir = dir.join("data");
        let mut opts = AgyOptions::new(&data_dir);
        opts.binary = BinaryPolicy::System(binary.clone());
        opts.env = test_env(&log);
        let supervisor = ProcessSupervisor::new(axo::Supervision::ProcessGroup);
        let agy = Agy::new(supervisor, reqwest::Client::new(), opts).unwrap();
        FakeAgy {
            agy,
            binary,
            log,
            gemini_dir: std::fs::canonicalize(data_dir.join("home/.gemini")).unwrap(),
            empty_ws: std::fs::canonicalize(data_dir.join("empty-ws")).unwrap(),
        }
    }

    fn query(text: &str) -> SearchRequest {
        SearchRequest {
            query: text.into(),
            model: None,
            thinking: None,
        }
    }

    #[test]
    fn search_tool_metadata_and_schema() {
        let dir = tempfile::tempdir().unwrap();
        let fake = fake_agy(dir.path());

        let default_opts = SearchToolOptions::default();
        assert_eq!(default_opts.name, "web_search");
        assert_eq!(default_opts.model, None);
        assert_eq!(default_opts.thinking, None);
        assert_eq!(default_opts.exposure, Exposure::Direct);

        let direct = fake.agy.search_tool(default_opts.clone());
        assert_eq!(direct.exposure, Exposure::Direct);
        assert_eq!(direct.origin.as_deref(), Some("axo-agy"));

        let deferred = fake.agy.search_tool(SearchToolOptions {
            exposure: Exposure::Deferred,
            ..default_opts
        });
        assert_eq!(deferred.exposure, Exposure::Deferred);

        let tool = WebSearchTool {
            agy: fake.agy.clone(),
            name: "web_search".into(),
            description: SearchToolOptions::default().description,
            model: None,
            thinking: None,
            parameters: search_parameters(),
        };
        let dummy_call = ToolCall {
            id: "c1".into(),
            name: "web_search".into(),
            arguments: Default::default(),
            arguments_error: None,
            thought_signature: None,
        };
        assert_eq!(tool.name(), "web_search");
        assert!(tool.nestable());
        assert_eq!(tool.execution_mode(), ExecutionMode::Parallel);
        assert_eq!(tool.replay(&dummy_call), Replay::Safe);
        assert_eq!(
            tool.parameters(),
            &json!({
                "type": "object",
                "properties": {
                    "query": { "type": "string" }
                },
                "required": ["query"],
                "additionalProperties": false
            })
        );
    }

    #[tokio::test]
    async fn search_reuses_warm_process_cleans_up_and_shuts_down_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let fake = fake_agy(dir.path());

        let r1 = fake
            .agy
            .search(query("rust edition 2024"), CancellationToken::new())
            .await
            .expect("first search succeeds");
        assert_eq!(r1.text, "Answer[search-sess-1]");
        assert_eq!(r1.usage.input, 120);
        assert_eq!(r1.usage.output, 45);
        assert_eq!(r1.usage.cache_read, 10);
        assert_eq!(r1.usage.cache_write, 5);
        assert_eq!(r1.usage.reasoning, Some(20));
        assert_eq!(r1.usage.total_tokens, 200);

        let conv_dir = fake.gemini_dir.join("antigravity-cli/conversations");
        assert!(
            !conv_dir.join("search-sess-1.pb").exists(),
            "ephemeral search session .pb must be cleaned up after close"
        );

        // Second query through the tool: warm reuse + ToolOutput contract.
        let tool = WebSearchTool {
            agy: fake.agy.clone(),
            name: "web_search".into(),
            description: SearchToolOptions::default().description,
            model: Some("gemini-pro".into()),
            thinking: Some(ThinkingLevel::High),
            parameters: search_parameters(),
        };
        let mut args = axo_ai::JsonMap::new();
        args.insert("query".into(), json!("second query"));
        let cx = ToolContext {
            call: Arc::new(ToolCall {
                id: "call_2".into(),
                name: "web_search".into(),
                arguments: args,
                arguments_error: None,
                thought_signature: None,
            }),
            cancel: CancellationToken::new(),
            updates: ToolUpdates::sink(),
            steer: SteerSignal::never(),
            invocation: ToolInvocationId(1),
            parent: None,
            calls: Calls::none(),
        };
        let out = tool.execute(cx).await.expect("tool execute succeeds");
        assert_eq!(
            out.content,
            vec![UserBlock::Text {
                text: "Answer[search-sess-2]".into()
            }]
        );
        let usage_detail = out
            .details
            .as_ref()
            .and_then(|d| d.get("usage"))
            .expect("details.usage present");
        assert_eq!(usage_detail["totalTokens"], 200);
        assert!(!conv_dir.join("search-sess-2.pb").exists());

        fake.agy.shutdown().await;

        let log = std::fs::read_to_string(&fake.log).expect("read log");
        let lines: Vec<&str> = log.lines().collect();

        // Warm process started exactly once across both queries and exited cleanly on stdin EOF.
        let starts: Vec<&&str> = lines.iter().filter(|l| l.starts_with("START ")).collect();
        assert_eq!(starts.len(), 1, "expected 1 warm process, log:\n{log}");
        let expected_args = format!(
            "acp --stdio --disable-telemetry --include-default-customizations=false --gemini-dir {} --agent axo-search",
            fake.gemini_dir.display()
        );
        assert!(
            starts[0].contains(&expected_args),
            "unexpected args line: {}",
            starts[0]
        );
        assert!(
            lines.iter().any(|l| l.starts_with("EOF ")),
            "expected clean EOF exit on shutdown, log:\n{log}"
        );

        // Exact RPC order: initialize -> (new, set_config x2, prompt, close) x2.
        let methods: Vec<&str> = lines
            .iter()
            .filter_map(|l| l.strip_prefix("METHOD "))
            .map(|rest| rest.split_whitespace().next().unwrap_or(""))
            .collect();
        assert_eq!(
            methods,
            vec![
                "initialize",
                "session/new",
                "session/set_config_option",
                "session/set_config_option",
                "session/prompt",
                "session/close",
                "session/new",
                "session/set_config_option",
                "session/set_config_option",
                "session/prompt",
                "session/close",
            ],
            "unexpected method sequence:\n{log}"
        );

        let new_lines: Vec<&&str> = lines
            .iter()
            .filter(|l| l.starts_with("METHOD session/new "))
            .collect();
        assert_eq!(new_lines.len(), 2);
        for line in new_lines {
            assert!(
                line.contains(r#""mcpServers":[]"#),
                "session/new must pass empty mcpServers: {line}"
            );
            assert!(
                line.contains(&fake.empty_ws.to_string_lossy().into_owned()),
                "session/new must use empty_ws cwd: {line}"
            );
        }

        // The first search took Agy::search's defaults; the tool passed its own.
        let cfg_lines: Vec<&&str> = lines
            .iter()
            .filter(|l| l.starts_with("METHOD session/set_config_option "))
            .collect();
        assert!(cfg_lines[0].contains(r#""configId":"model""#));
        assert!(cfg_lines[0].contains(r#""value":"gemini-helium""#));
        assert!(cfg_lines[1].contains(r#""configId":"thought_level""#));
        assert!(cfg_lines[1].contains(r#""value":"low""#));
        assert!(cfg_lines[2].contains(r#""configId":"model""#));
        assert!(cfg_lines[2].contains(r#""value":"gemini-pro""#));
        assert!(cfg_lines[3].contains(r#""configId":"thought_level""#));
        assert!(cfg_lines[3].contains(r#""value":"high""#));
    }

    #[tokio::test]
    async fn complete_streams_deltas_rejects_tools_and_cleans_up() {
        let dir = tempfile::tempdir().unwrap();
        let fake = fake_agy(dir.path());

        let deltas = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&deltas);
        let ans = fake
            .agy
            .complete(
                DriverCompleteRequest {
                    system: Some("Be brief.".into()),
                    prompt: "TRY_PERM".into(),
                    model_id: Some("gemini-helium".into()),
                    thinking: Some(ThinkingLevel::Low),
                },
                Arc::new(move |chunk| sink.lock().unwrap().push(chunk)),
                CancellationToken::new(),
            )
            .await
            .expect("completion succeeds");

        assert_eq!(ans.text, "Done[search-sess-1]");
        assert_eq!(*deltas.lock().unwrap(), vec!["Done[", "search-sess-1]"]);
        assert_eq!(ans.model_id.as_deref(), Some("gemini-helium"));
        assert_eq!(ans.usage.total_tokens, 30);

        let conv_dir = fake.gemini_dir.join("antigravity-cli/conversations");
        assert!(
            !conv_dir.join("search-sess-1.pb").exists(),
            "ephemeral completion session .pb must be cleaned up after close"
        );

        fake.agy.shutdown().await;

        let log = std::fs::read_to_string(&fake.log).expect("read log");
        assert!(
            log.contains("--agent axo-complete"),
            "expected axo-complete agent flag:\n{log}"
        );
        assert!(
            log.contains(r#"Be brief.\n\nTRY_PERM"#),
            "expected system + prompt formatting:\n{log}"
        );
        assert!(
            log.contains(r#""optionId":"reject""#),
            "expected completion worker to reject tool permission:\n{log}"
        );
    }

    #[tokio::test]
    async fn warm_worker_cancel_and_idle_reap() {
        let dir = tempfile::tempdir().unwrap();
        let fake = fake_agy(dir.path());
        let mut env: EnvMap = std::env::vars_os().collect();
        env.extend(test_env(&fake.log));
        let worker = WarmAcpWorker::new(
            &WarmProfile::SEARCH,
            fake.binary.clone(),
            fake.gemini_dir.clone(),
            fake.empty_ws.clone(),
            ProcessSupervisor::new(axo::Supervision::ProcessGroup),
            env,
            Duration::from_millis(120),
        );

        // 1. Cancellation sends session/cancel and session/close.
        let cancel = CancellationToken::new();
        let trigger = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(80)).await;
            trigger.cancel();
        });
        let err = worker
            .run_prompt(
                WarmPromptRequest {
                    prompt: "CANCEL_ME".into(),
                    model: None,
                    thinking: None,
                },
                None,
                cancel,
            )
            .await
            .expect_err("cancelled search must return Err");
        assert!(
            err.to_string().contains("search cancelled"),
            "unexpected cancel error: {err}"
        );

        // 2. The idle reaper stops the warm child after 120ms of inactivity.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let log = std::fs::read_to_string(&fake.log).expect("read log");
        assert!(
            log.contains("METHOD session/cancel "),
            "expected session/cancel in log:\n{log}"
        );
        assert!(
            log.contains("METHOD session/close "),
            "expected session/close in log:\n{log}"
        );
        assert!(
            log.contains("EOF pid="),
            "expected idle reaper to stop warm child cleanly:\n{log}"
        );

        worker.shutdown().await;
    }

    #[tokio::test]
    async fn warm_worker_drop_cleans_up_and_rearms_reaper() {
        let dir = tempfile::tempdir().unwrap();
        let fake = fake_agy(dir.path());
        let mut env: EnvMap = std::env::vars_os().collect();
        env.extend(test_env(&fake.log));
        let worker = WarmAcpWorker::new(
            &WarmProfile::SEARCH,
            fake.binary.clone(),
            fake.gemini_dir.clone(),
            fake.empty_ws.clone(),
            ProcessSupervisor::new(axo::Supervision::ProcessGroup),
            env,
            Duration::from_millis(120),
        );

        // Dropping `run_prompt` via an outer timeout (without cancelling the token) must still
        // send session/cancel + session/close AND re-arm the idle reaper so the child exits.
        let timed_out = tokio::time::timeout(
            Duration::from_millis(80),
            worker.run_prompt(
                WarmPromptRequest {
                    prompt: "CANCEL_ME".into(),
                    model: None,
                    thinking: None,
                },
                None,
                CancellationToken::new(),
            ),
        )
        .await;
        assert!(timed_out.is_err(), "expected outer timeout to drop prompt");

        tokio::time::sleep(Duration::from_millis(350)).await;
        let log = std::fs::read_to_string(&fake.log).expect("read log");
        assert!(
            log.contains("METHOD session/cancel "),
            "expected drop guard to send session/cancel:\n{log}"
        );
        assert!(
            log.contains("METHOD session/close "),
            "expected drop guard to send session/close:\n{log}"
        );
        assert!(
            log.contains("EOF pid="),
            "expected drop guard to re-arm idle reaper and stop warm child:\n{log}"
        );

        worker.shutdown().await;
    }

    #[tokio::test]
    async fn search_auto_restarts_after_child_exit() {
        let dir = tempfile::tempdir().unwrap();
        let fake = fake_agy(dir.path());

        let first = fake
            .agy
            .search(query("EXIT_AFTER_CLOSE"), CancellationToken::new())
            .await
            .expect("first search succeeds before child exits");
        assert_eq!(first.text, "Expiring[search-sess-1]");

        // The second search restarts once and gets session-1 on the new process.
        let second = fake
            .agy
            .search(query("after crash"), CancellationToken::new())
            .await
            .expect("second search auto-restarts warm child");
        assert_eq!(second.text, "Answer[search-sess-1]");

        fake.agy.shutdown().await;

        let log = std::fs::read_to_string(&fake.log).expect("read log");
        let starts: Vec<&str> = log.lines().filter(|l| l.starts_with("START ")).collect();
        assert_eq!(
            starts.len(),
            2,
            "expected 2 process starts after exit:\n{log}"
        );
    }
}
