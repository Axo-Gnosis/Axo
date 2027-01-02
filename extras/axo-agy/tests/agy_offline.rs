//! Offline integration tests for `axo-agy-hook`, `AgyHookBridge`, `plugin::stage`,
//! and `prompt::render_append`.

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axo::{
    Axo, ConfigLayer, ConfigSource, DeliveryMode, DriverInitContext, DriverModel, Exposure,
    HostDelivery, HostMessage, HostTool, JsonlStore, ModeGuidance, ProjectAccess, PromptInput,
    PromptPart, Registrations, SessionGuidance, SessionOptions, SessionToolInfo, StaticEnv,
    ToolInvocationStyle, ToolLimits, UserConfig,
};
use axo_acp::{
    AcpAdapter, AcpDriverFactory, AcpLaunchSpec, AcpMcpEndpoint, BuiltinToolPolicy,
    ConversationRole, HookBridge,
};
use axo_agent::{
    AgentMessage, ExecutionMode, Replay, SteerSignal, Tool, ToolContext, ToolError, ToolOutput,
};
use axo_agy::{AgyHookBridge, plugin, prompt};
use axo_ai::{
    ApiKind, AssistantBlock, AssistantMessage, FileCredentialStore, Message, Models, ModelsConfig,
    ModelsOptions, ServiceTier, StopReason, ThinkingLevel, ToolCall, Usage, UserBlock, now_ms,
};
use serde_json::{Value, json};
use tokio::sync::oneshot;

const HOOK_BIN: &str = env!("CARGO_BIN_EXE_axo-agy-hook");

struct MinimalConfig;

impl ConfigSource for MinimalConfig {
    fn user(&self) -> Result<UserConfig, axo::Error> {
        Ok(UserConfig {
            layer: ConfigLayer {
                origin: "test".into(),
                settings: Some(json!({})),
                ..Default::default()
            },
            context_files: Vec::new(),
        })
    }

    fn project(&self, _cwd: &Path) -> Result<ConfigLayer, axo::Error> {
        Ok(ConfigLayer::default())
    }
}

fn run_hook_binary(event: &str, env: &BTreeMap<String, String>, stdin_bytes: &[u8]) -> Value {
    let mut cmd = Command::new(HOOK_BIN);
    cmd.arg(event)
        .env_remove("AXO_BRIDGE_URL")
        .env_remove("AXO_BRIDGE_TOKEN")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (k, v) in env {
        cmd.env(k, v);
    }

    let mut child = cmd.spawn().expect("spawn axo-agy-hook");
    {
        let mut stdin = child.stdin.take().expect("piped stdin");
        stdin
            .write_all(stdin_bytes)
            .expect("axo-agy-hook must drain full stdin without broken pipe");
    }
    let output = child.wait_with_output().expect("wait axo-agy-hook");
    assert!(
        output.status.success(),
        "axo-agy-hook must always exit 0, got {:?} (stderr={})",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).expect("UTF-8 stdout");
    assert!(
        !stdout.trim().is_empty(),
        "axo-agy-hook must never print empty stdout"
    );
    serde_json::from_str(stdout.trim()).expect("axo-agy-hook must output valid JSON")
}

#[test]
fn hook_binary_noop_without_env_and_drains_large_stdin() {
    // 256 KiB exceeds the default Linux pipe buffer (64 KiB), so returning early without
    // draining stdin would fail the writer with EPIPE.
    let big_payload = format!(
        r#"{{"conversationId":"conv-1","padding":"{}"}}"#,
        "x".repeat(256 * 1024)
    );
    let reply = run_hook_binary("PreToolUse", &BTreeMap::new(), big_payload.as_bytes());
    assert_eq!(reply, json!({}));
}

#[test]
fn hook_binary_decodes_chunked_response_and_falls_back_on_error() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
    let addr = listener.local_addr().unwrap();

    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept");
        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
        let mut req = [0u8; 4096];
        let n = stream.read(&mut req).expect("read request");
        let req_text = String::from_utf8_lossy(&req[..n]);
        assert!(req_text.starts_with("POST /v1/hook/PreToolUse HTTP/1.1\r\n"));
        assert!(req_text.contains("X-Axo-Token: secret-tok\r\n"));

        let body = r#"{"decision":"allow"}"#;
        let part1 = &body[..10];
        let part2 = &body[10..];
        let resp = format!(
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{}\r\n{:x}\r\n{}\r\n0\r\n\r\n",
            part1.len(),
            part1,
            part2.len(),
            part2
        );
        stream.write_all(resp.as_bytes()).expect("write chunked");
    });

    let env = BTreeMap::from([
        ("AXO_BRIDGE_URL".to_owned(), format!("http://{addr}")),
        ("AXO_BRIDGE_TOKEN".to_owned(), "secret-tok".to_owned()),
    ]);
    let reply = run_hook_binary("PreToolUse", &env, br#"{"conversationId":"c1"}"#);
    server.join().expect("server thread");
    assert_eq!(reply, json!({ "decision": "allow" }));

    // Closed port must cleanly return {} and exit 0.
    let dead_reply = run_hook_binary("PreToolUse", &env, br#"{"conversationId":"c1"}"#);
    assert_eq!(dead_reply, json!({}));
}

#[test]
fn plugin_stage_writes_isolated_layout_copied_binary_and_exact_hooks() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("agy-data");

    let staged = plugin::stage(
        &data_dir,
        Some(Path::new(HOOK_BIN)),
        &BuiltinToolPolicy::BlockAll,
    )
    .expect("stage plugin");

    assert!(staged.gemini_dir.is_absolute());
    assert!(staged.empty_ws.is_absolute());
    assert!(staged.empty_ws.is_dir());
    assert_eq!(
        fs::read_dir(&staged.empty_ws).unwrap().count(),
        0,
        "empty-ws must stay empty"
    );

    let expected_plugin = staged.gemini_dir.join("config/plugins/axo-bridge");
    assert_eq!(staged.plugin_dir, expected_plugin);

    // plugin.json
    let plugin_json: Value =
        serde_json::from_str(&fs::read_to_string(staged.plugin_dir.join("plugin.json")).unwrap())
            .unwrap();
    assert_eq!(plugin_json["name"], "axo-bridge");
    assert_eq!(plugin_json["version"], "0.1.0");

    // agents/axo.md & agents/axo-search.md
    let axo_md = fs::read_to_string(staged.plugin_dir.join("agents/axo.md")).unwrap();
    assert!(axo_md.contains("name: axo\n"));
    assert!(axo_md.contains("excludeDefaultComponents: true\n"));
    assert!(axo_md.contains("inheritMcp: true\n"));
    assert!(axo_md.contains("tools: []\n"));
    assert!(axo_md.contains("call_mcp_tool(ServerName=\"axo\""));

    let search_md = fs::read_to_string(staged.plugin_dir.join("agents/axo-search.md")).unwrap();
    assert!(search_md.contains("name: axo-search\n"));
    assert!(search_md.contains("excludeDefaultComponents: true\n"));
    assert!(search_md.contains("inheritMcp: false\n"));
    assert!(search_md.contains("- search_web\n"));

    // Hook binary must be a real copied file (NEVER a symlink) matching source bytes.
    let meta = fs::symlink_metadata(&staged.hook_binary).unwrap();
    assert!(
        meta.file_type().is_file() && !meta.file_type().is_symlink(),
        "hook binary must be a real regular file copy, never a symlink"
    );
    assert_eq!(
        fs::read(&staged.hook_binary).unwrap(),
        fs::read(HOOK_BIN).unwrap()
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_ne!(meta.permissions().mode() & 0o111, 0);
    }

    // Re-staging with identical source is a no-op (keeps file intact).
    let mtime_before = meta.modified().unwrap();
    let staged_again = plugin::stage(
        &data_dir,
        Some(Path::new(HOOK_BIN)),
        &BuiltinToolPolicy::BlockAll,
    )
    .expect("re-stage");
    assert_eq!(staged_again.hook_binary, staged.hook_binary);
    assert_eq!(
        fs::symlink_metadata(&staged_again.hook_binary)
            .unwrap()
            .modified()
            .unwrap(),
        mtime_before
    );

    // hooks.json registers PreToolUse (matcher "*"), PreInvocation, PostInvocation, and Stop, timeout 3.
    let hooks_json: Value =
        serde_json::from_str(&fs::read_to_string(staged.plugin_dir.join("hooks.json")).unwrap())
            .unwrap();
    let bridge_hooks = hooks_json["axo-bridge"]
        .as_object()
        .expect("axo-bridge hook table");
    let mut event_keys: Vec<&str> = bridge_hooks.keys().map(String::as_str).collect();
    event_keys.sort();
    assert_eq!(
        event_keys,
        vec!["PostInvocation", "PreInvocation", "PreToolUse", "Stop"]
    );
    assert_eq!(bridge_hooks["PreToolUse"][0]["matcher"], "*");
    assert_eq!(bridge_hooks["PreToolUse"][0]["hooks"][0]["timeout"], 3);
    assert_eq!(bridge_hooks["PreInvocation"][0]["timeout"], 3);
    assert_eq!(bridge_hooks["PostInvocation"][0]["timeout"], 3);
    assert_eq!(bridge_hooks["Stop"][0]["timeout"], 3);

    // AllowList populates tools in agents/axo.md.
    plugin::stage(
        &data_dir,
        Some(Path::new(HOOK_BIN)),
        &BuiltinToolPolicy::AllowList(vec!["search_web".into(), "read_url".into()]),
    )
    .expect("stage allowlist");
    let allow_md = fs::read_to_string(staged.plugin_dir.join("agents/axo.md")).unwrap();
    assert!(allow_md.contains("tools:\n  - search_web\n  - read_url\n"));
}

#[test]
fn prompt_render_append_and_adapter_parsers() {
    let sections = [
        ("system".to_owned(), "Be concise.".to_owned()),
        ("cwd".to_owned(), "/workspace".to_owned()),
    ]
    .into_iter()
    .collect();
    let guidance = SessionGuidance {
        sections,
        mode: Some(ModeGuidance {
            name: "review".into(),
            body: "Review carefully.".into(),
            tools: ToolLimits {
                allow: Some(vec!["read".into(), "call".into()]),
                deny: vec![],
            },
            result_schema: Some(
                json!({"type": "object", "properties": {"ok": {"type": "boolean"}}}),
            ),
            review: true,
        }),
        delivery: DeliveryMode::Push,
        invocation: ToolInvocationStyle::CallEnvelope,
    };

    let tools = vec![
        SessionToolInfo {
            name: "read".into(),
            summary: "Read a file".into(),
            description: "Read file contents from disk or URL.".into(),
            parameters: json!({"type": "object", "properties": {"path": {"type": "string"}}}),
            exposure: Exposure::Direct,
            promoted: false,
            allowed_in_mode: true,
            origin: None,
            group: None,
            prompt_guidelines: vec!["Prefer read over bash cat.".into()],
            output_schema: None,
            nested_output_schema: None,
            execution_mode: ExecutionMode::Parallel,
        },
        SessionToolInfo {
            name: "deploy".into(),
            summary: "Deploy a release".into(),
            description: "Deploy a release artifact.".into(),
            parameters: json!({"type": "object"}),
            exposure: Exposure::Deferred,
            promoted: false,
            allowed_in_mode: false,
            origin: Some("host".into()),
            group: None,
            prompt_guidelines: vec![],
            output_schema: None,
            nested_output_schema: None,
            execution_mode: ExecutionMode::Sequential,
        },
        SessionToolInfo {
            name: "mcp__github__list_issues".into(),
            summary: "List GitHub issues".into(),
            description: "List GitHub issues.".into(),
            parameters: json!({"type": "object"}),
            exposure: Exposure::Hidden,
            promoted: false,
            allowed_in_mode: true,
            origin: Some("mcp:github".into()),
            group: Some("github".into()),
            prompt_guidelines: vec![],
            output_schema: None,
            nested_output_schema: None,
            execution_mode: ExecutionMode::Sequential,
        },
    ];

    let rendered = prompt::render_append(&guidance, &tools, "axo");
    assert!(rendered.contains("<system>\nBe concise.\n</system>"));
    assert!(rendered.contains("<mode name=\"review\">"));
    assert!(rendered.contains("call_mcp_tool(ServerName=\"axo\""));
    assert!(rendered.contains("### read"));
    assert!(rendered.contains("Prefer read over bash cat."));
    assert!(rendered.contains("tool://<name>"));
    assert!(rendered.contains("- deploy (disabled in active mode): Deploy a release"));
    assert!(rendered.contains("## Hidden Tools"));
    assert!(rendered.contains("- github (1 tools): read tool://github/"));
    assert!(rendered.contains("<mode_yield mode=\"review\">"));
}

// ============================================================================
// Live AgyHookBridge + axo-agy-hook + real Session/DriverRun isolation test
// ============================================================================

struct FinishRunTool;

#[async_trait]
impl Tool for FinishRunTool {
    fn name(&self) -> &str {
        "finish_now"
    }

    fn description(&self) -> &str {
        "Sets end_run on the active DriverRun."
    }

    fn parameters(&self) -> &Value {
        static SCHEMA: std::sync::LazyLock<Value> =
            std::sync::LazyLock::new(|| json!({"type": "object", "properties": {}}));
        &SCHEMA
    }

    fn replay(&self, _call: &ToolCall) -> Replay {
        Replay::Safe
    }

    async fn execute(&self, _cx: ToolContext) -> Result<ToolOutput, ToolError> {
        Ok(ToolOutput {
            content: vec![UserBlock::Text {
                text: "ending run".into(),
            }],
            end_run: true,
            ..ToolOutput::default()
        })
    }
}

struct CaptureSteerSignalTool {
    slot: Arc<std::sync::Mutex<Option<SteerSignal>>>,
}

#[async_trait]
impl Tool for CaptureSteerSignalTool {
    fn name(&self) -> &str {
        "capture_steer"
    }

    fn description(&self) -> &str {
        "Captures the live steering signal for test assertions"
    }

    fn parameters(&self) -> &Value {
        static SCHEMA: std::sync::LazyLock<Value> =
            std::sync::LazyLock::new(|| json!({"type": "object", "properties": {}}));
        &SCHEMA
    }

    fn replay(&self, _call: &ToolCall) -> Replay {
        Replay::Safe
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        *self.slot.lock().unwrap() = Some(cx.steer);
        Ok(ToolOutput::default())
    }
}

fn test_assistant_text(text: &str) -> AssistantMessage {
    AssistantMessage {
        content: vec![AssistantBlock::Text {
            text: text.into(),
            text_signature: None,
        }],
        api: ApiKind::ProviderEncoded,
        provider: "fake-agy".into(),
        model: "test-model".into(),
        response_model: None,
        response_id: None,
        provider_thinking_level: None,
        thinking_level: None,
        service_tier: ServiceTier::Standard,
        usage: Usage::default(),
        stop_reason: StopReason::Stop,
        error_message: None,
        failure: None,
        raw_stop_reason: None,
        timestamp: now_ms(),
        duration_ms: Some(1),
    }
}

fn message_text(msg: &AgentMessage) -> Option<String> {
    let blocks: &[UserBlock] = match msg {
        AgentMessage::Llm(Message::Assistant(a)) => {
            return a.content.iter().find_map(|b| match b {
                AssistantBlock::Text { text, .. } => Some(text.clone()),
                _ => None,
            });
        }
        AgentMessage::Llm(Message::User(u)) => &u.content,
        AgentMessage::Custom(c) => &c.content,
        _ => return None,
    };
    blocks.iter().find_map(|b| match b {
        UserBlock::Text { text } => Some(text.clone()),
        _ => None,
    })
}

struct ControlledAcpAdapter {
    script: PathBuf,
    gate_file: PathBuf,
    policy: BuiltinToolPolicy,
    bridge_tx: std::sync::Mutex<Option<oneshot::Sender<Arc<AgyHookBridge>>>>,
}

#[async_trait]
impl AcpAdapter for ControlledAcpAdapter {
    fn id(&self) -> &str {
        "fake-agy"
    }

    fn display_name(&self) -> &str {
        "Fake Agy"
    }

    fn builtin_policy(&self) -> BuiltinToolPolicy {
        self.policy.clone()
    }

    fn models(&self) -> Vec<DriverModel> {
        vec![DriverModel {
            driver: "fake-agy".into(),
            id: "test-model".into(),
            name: "Test Model".into(),
            context_window: Some(128_000),
            thinking_levels: vec![ThinkingLevel::Low],
        }]
    }

    async fn start_hook_bridge(
        &self,
        _cx: &DriverInitContext,
    ) -> Result<Option<Arc<dyn HookBridge>>, axo::Error> {
        let bridge = Arc::new(AgyHookBridge::start("axo".into(), &self.policy).await?);
        if let Some(tx) = self.bridge_tx.lock().unwrap().take() {
            let _ = tx.send(Arc::clone(&bridge));
        }
        Ok(Some(bridge))
    }

    async fn prepare_launch(
        &self,
        cx: &DriverInitContext,
        _mcp: &AcpMcpEndpoint,
        hook_env: &BTreeMap<String, String>,
    ) -> Result<AcpLaunchSpec, axo::Error> {
        let mut env = hook_env.clone();
        env.insert(
            "FAKE_GATE_FILE".to_owned(),
            self.gate_file.to_string_lossy().into_owned(),
        );
        Ok(AcpLaunchSpec {
            program: self.script.clone(),
            args: Vec::new(),
            env,
            cwd: cx.cwd().to_path_buf(),
            session_cwd: None,
        })
    }
}

fn write_gated_acp_script(dir: &Path) -> PathBuf {
    let path = dir.join("fake-acp.sh");
    let body = r#"#!/bin/sh
set -eu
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
            printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentInfo":{"name":"fake-agy","version":"1.6.1"},"agentCapabilities":{"mcpCapabilities":{"http":true},"sessionCapabilities":{"close":{}}}}}\n' "$id"
            ;;
        *'"method":"session/new"'*)
            printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"conv-main"}}\n' "$id"
            ;;
        *'"method":"session/prompt"'*)
            printf 'ready\n' > "${FAKE_GATE_FILE}.entered"
            while [ ! -f "$FAKE_GATE_FILE" ]; do
                sleep 0.02
            done
            printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}\n' "$id"
            ;;
        *'"method":"session/close"'*)
            printf '{"jsonrpc":"2.0","id":%s,"result":{}}\n' "$id"
            ;;
        *'"method":"session/set_config_option"'*)
            printf '{"jsonrpc":"2.0","id":%s,"result":{"configOptions":[]}}\n' "$id"
            ;;
    esac
done
"#;
    fs::write(&path, body).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    }
    path
}

#[tokio::test]
async fn hook_bridge_routes_main_side_unknown_and_two_phase_steers() {
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().join("work");
    fs::create_dir_all(&work).unwrap();
    let script = write_gated_acp_script(dir.path());
    let gate_file = dir.path().join("release.gate");
    let entered_file = dir.path().join("release.gate.entered");

    let (bridge_tx, bridge_rx) = oneshot::channel();
    let adapter = ControlledAcpAdapter {
        script,
        gate_file: gate_file.clone(),
        policy: BuiltinToolPolicy::AllowList(vec!["allowed_builtin".into()]),
        bridge_tx: std::sync::Mutex::new(Some(bridge_tx)),
    };

    let models_config = ModelsConfig::parse_jsonc(&json!({"providers": {}}).to_string()).unwrap();
    let models = Arc::new(
        Models::load(ModelsOptions {
            http_client: None,
            websocket_client: None,
            cache_dir: None,
            config: models_config,
            extended_context: false,
            credentials: Arc::new(FileCredentialStore::new(dir.path().join("auth.json"))),
        })
        .await
        .unwrap(),
    );

    let axo = Axo::builder(
        models,
        Arc::new(JsonlStore::new(dir.path().join("sessions"))),
    )
    .config(Arc::new(MinimalConfig))
    .driver(Arc::new(AcpDriverFactory::new(Arc::new(adapter))))
    .unwrap()
    .build();

    let finish_tool = HostTool::direct(Arc::new(|_| Arc::new(FinishRunTool)));
    let steer_slot = Arc::new(std::sync::Mutex::new(None));
    let capture_tool = {
        let slot = Arc::clone(&steer_slot);
        HostTool::direct(Arc::new(move |_| {
            Arc::new(CaptureSteerSignalTool {
                slot: Arc::clone(&slot),
            })
        }))
    };
    let session = Arc::new(
        axo.create_session(SessionOptions {
            cwd: work,
            model: Some("fake-agy/test-model".into()),
            project_access: Some(ProjectAccess::Trust),
            exec_env: Some(Arc::new(StaticEnv::host())),
            host: Registrations {
                tools: vec![finish_tool, capture_tool],
                ..Default::default()
            },
            ..Default::default()
        })
        .await
        .unwrap(),
    );

    let bridge = bridge_rx.await.expect("hook bridge started");
    bridge.register_conversation(
        "conv-side".to_owned(),
        ConversationRole::Side("conv-side".to_owned()),
    );
    let hook_env = bridge.env();

    // Start a real active turn on `conv-main` and wait until `session/prompt` is in-flight.
    let prompt_task = {
        let session = Arc::clone(&session);
        tokio::spawn(async move { session.prompt("hello main").await })
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        while !entered_file.exists() {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("fake ACP entered session/prompt");

    // 1. Unknown conversationId -> {} no-op for all events.
    let env_clone = hook_env.clone();
    let unknown_reply = tokio::task::spawn_blocking(move || {
        run_hook_binary(
            "PreToolUse",
            &env_clone,
            br#"{"conversationId":"conv-unknown","toolCall":{"id":"t0","name":"run_command","args":{}}}"#,
        )
    })
    .await
    .unwrap();
    assert_eq!(unknown_reply, json!({}));

    // 2. Side conversation denies even axo MCP calls, and never steals main steers.
    let run = session.active_driver_run().expect("active driver run");
    run.execute_tool(
        "tc_cap".into(),
        "capture_steer".into(),
        Default::default(),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    let steer_signal = steer_slot
        .lock()
        .unwrap()
        .clone()
        .expect("captured steer signal");

    session.steer("main text steer").await.unwrap();
    assert!(steer_signal.is_pending());
    assert_eq!(session.attach(None).await.live.queued.len(), 1);
    let env_clone = hook_env.clone();
    let (side_pre_tool, side_pre_inv, side_stop) = tokio::task::spawn_blocking(move || {
        let pre_tool = run_hook_binary(
            "PreToolUse",
            &env_clone,
            br#"{"conversationId":"conv-side","toolCall":{"id":"ts","name":"call_mcp_tool","args":{"ServerName":"axo","ToolName":"read","Arguments":{}}}}"#,
        );
        let pre_inv = run_hook_binary(
            "PreInvocation",
            &env_clone,
            br#"{"conversationId":"conv-side","invocationNum":1}"#,
        );
        let stop = run_hook_binary(
            "Stop",
            &env_clone,
            br#"{"conversationId":"conv-side","terminationReason":"NORMAL","continuationActive":false}"#,
        );
        (pre_tool, pre_inv, stop)
    })
    .await
    .unwrap();
    assert_eq!(side_pre_tool["decision"], "deny");
    assert_eq!(
        side_pre_tool["reason"],
        "Tools are disabled during side requests."
    );
    assert_eq!(side_pre_inv, json!({}));
    assert_eq!(side_stop, json!({}));

    // 3. Main PreToolUse: allows axo call_mcp_tool & allow-listed built-in; denies foreign & blocked built-ins.
    let env_clone = hook_env.clone();
    let (allow_axo, allow_builtin, deny_foreign, deny_builtin) =
        tokio::task::spawn_blocking(move || {
            let allow_axo = run_hook_binary(
                "PreToolUse",
                &env_clone,
                br#"{"conversationId":"conv-main","toolCall":{"id":"tc_1","name":"call_mcp_tool","args":{"ServerName":"axo","ToolName":"read","Arguments":"{\"path\":\"foo.txt\"}"}}}"#,
            );
            let allow_builtin = run_hook_binary(
                "PreToolUse",
                &env_clone,
                br#"{"conversationId":"conv-main","toolCall":{"id":"tc_2","name":"allowed_builtin","args":{}}}"#,
            );
            let deny_foreign = run_hook_binary(
                "PreToolUse",
                &env_clone,
                br#"{"conversationId":"conv-main","toolCall":{"id":"tc_3","name":"call_mcp_tool","args":{"ServerName":"other","ToolName":"read","Arguments":{}}}}"#,
            );
            let deny_builtin = run_hook_binary(
                "PreToolUse",
                &env_clone,
                br#"{"conversationId":"conv-main","toolCall":{"id":"tc_4","name":"list_resources","args":{}}}"#,
            );
            (allow_axo, allow_builtin, deny_foreign, deny_builtin)
        })
        .await
        .unwrap();
    assert_eq!(allow_axo, json!({ "decision": "allow" }));
    assert_eq!(allow_builtin, json!({ "decision": "allow" }));
    assert_eq!(deny_foreign["decision"], "deny");
    assert_eq!(deny_builtin["decision"], "deny");

    // 4. Text-only steer ACKs immediately on PreInvocation(1), survives exact retry, and PreInvocation(2) is empty.
    let env_clone = hook_env.clone();
    let inv1_first = tokio::task::spawn_blocking(move || {
        run_hook_binary(
            "PreInvocation",
            &env_clone,
            br#"{"conversationId":"conv-main","invocationNum":1}"#,
        )
    })
    .await
    .unwrap();
    assert_eq!(
        inv1_first,
        json!({ "injectSteps": [{ "userMessage": "main text steer" }] })
    );
    assert!(!steer_signal.is_pending());
    assert!(session.attach(None).await.live.queued.is_empty());
    assert!(run.peek_mid_turn().steers.is_empty());

    let env_clone = hook_env.clone();
    let (inv1_retry, inv2) = tokio::task::spawn_blocking(move || {
        let inv1_retry = run_hook_binary(
            "PreInvocation",
            &env_clone,
            br#"{"conversationId":"conv-main","invocationNum":1}"#,
        );
        let inv2 = run_hook_binary(
            "PreInvocation",
            &env_clone,
            br#"{"conversationId":"conv-main","invocationNum":2}"#,
        );
        (inv1_retry, inv2)
    })
    .await
    .unwrap();
    assert_eq!(inv1_retry, inv1_first);
    assert_eq!(inv2, json!({}));

    // 4b. Queue an image-bearing steer: invocationNum 0 does NOT terminate, while
    // invocationNum > 0 terminates to deliver it via ACP prompt continuation.
    let tiny_png = base64::Engine::decode(
        &base64::engine::general_purpose::STANDARD,
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==",
    )
    .expect("valid 1x1 PNG");
    session
        .steer(PromptInput {
            parts: vec![
                PromptPart::Text {
                    text: "look at this image".into(),
                },
                PromptPart::Content {
                    name: "dot.png".into(),
                    bytes: tiny_png,
                },
            ],
        })
        .await
        .unwrap();
    let env_clone = hook_env.clone();
    let (inv0_image, inv3_image) = tokio::task::spawn_blocking(move || {
        let inv0_image = run_hook_binary(
            "PreInvocation",
            &env_clone,
            br#"{"conversationId":"conv-main","invocationNum":0}"#,
        );
        let inv3_image = run_hook_binary(
            "PreInvocation",
            &env_clone,
            br#"{"conversationId":"conv-main","invocationNum":3}"#,
        );
        (inv0_image, inv3_image)
    })
    .await
    .unwrap();
    assert_eq!(inv0_image, json!({}));
    assert_eq!(inv3_image, json!({ "terminationBehavior": "terminate" }));

    // 5. Stop returns `continue` when a late text steer arrives, but `{}` on
    // `continuationActive: true` or `TERMINAL_CUSTOM_HOOK`.
    session.steer("late steer before stop").await.unwrap();
    let env_clone = hook_env.clone();
    let (stop_continue, stop_already_continuing, stop_terminal_hook) =
        tokio::task::spawn_blocking(move || {
            let stop_continue = run_hook_binary(
                "Stop",
                &env_clone,
                br#"{"conversationId":"conv-main","terminationReason":"NORMAL","continuationActive":false}"#,
            );
            let stop_already_continuing = run_hook_binary(
                "Stop",
                &env_clone,
                br#"{"conversationId":"conv-main","terminationReason":"NORMAL","continuationActive":true}"#,
            );
            let stop_terminal_hook = run_hook_binary(
                "Stop",
                &env_clone,
                br#"{"conversationId":"conv-main","terminationReason":"TERMINAL_CUSTOM_HOOK","continuationActive":false}"#,
            );
            (stop_continue, stop_already_continuing, stop_terminal_hook)
        })
        .await
        .unwrap();
    assert_eq!(stop_continue["decision"], "continue");
    assert_eq!(stop_already_continuing, json!({}));
    assert_eq!(stop_terminal_hook, json!({}));

    // 6. Execute a tool returning `end_run: true` -> PreInvocation returns `terminate`.
    run.execute_tool(
        "tc_end".into(),
        "finish_now".into(),
        Default::default(),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    assert!(run.end_run_requested());

    let env_clone = hook_env.clone();
    let (inv_terminate, stop_after_end_run) = tokio::task::spawn_blocking(move || {
        let inv_terminate = run_hook_binary(
            "PreInvocation",
            &env_clone,
            br#"{"conversationId":"conv-main","invocationNum":3}"#,
        );
        let stop_after_end_run = run_hook_binary(
            "Stop",
            &env_clone,
            br#"{"conversationId":"conv-main","terminationReason":"NORMAL","continuationActive":false}"#,
        );
        (inv_terminate, stop_after_end_run)
    })
    .await
    .unwrap();
    assert_eq!(inv_terminate, json!({ "terminationBehavior": "terminate" }));
    assert_eq!(stop_after_end_run, json!({}));

    // Release the fake ACP prompt and clean up cleanly.
    fs::write(&gate_file, "go\n").unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(5), prompt_task)
        .await
        .expect("prompt finished")
        .unwrap()
        .unwrap();
    assert_eq!(outcome, axo_agent::RunOutcome::Done);
    session.shutdown().await;
}

#[tokio::test]
async fn hook_bridge_post_invocation_immediate_ack_dedup_and_journal_order() {
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().join("work");
    fs::create_dir_all(&work).unwrap();
    let script = write_gated_acp_script(dir.path());
    let gate_file = dir.path().join("release.gate");
    let entered_file = dir.path().join("release.gate.entered");

    let (bridge_tx, bridge_rx) = oneshot::channel();
    let adapter = ControlledAcpAdapter {
        script,
        gate_file: gate_file.clone(),
        policy: BuiltinToolPolicy::AllowList(Vec::new()),
        bridge_tx: std::sync::Mutex::new(Some(bridge_tx)),
    };

    let models_config = ModelsConfig::parse_jsonc(&json!({"providers": {}}).to_string()).unwrap();
    let models = Arc::new(
        Models::load(ModelsOptions {
            http_client: None,
            websocket_client: None,
            cache_dir: None,
            config: models_config,
            extended_context: false,
            credentials: Arc::new(FileCredentialStore::new(dir.path().join("auth.json"))),
        })
        .await
        .unwrap(),
    );

    let axo = Axo::builder(
        models,
        Arc::new(JsonlStore::new(dir.path().join("sessions"))),
    )
    .config(Arc::new(MinimalConfig))
    .driver(Arc::new(AcpDriverFactory::new(Arc::new(adapter))))
    .unwrap()
    .build();

    let steer_slot = Arc::new(std::sync::Mutex::new(None));
    let capture_tool = {
        let slot = Arc::clone(&steer_slot);
        HostTool::direct(Arc::new(move |_| {
            Arc::new(CaptureSteerSignalTool {
                slot: Arc::clone(&slot),
            })
        }))
    };
    let session = Arc::new(
        axo.create_session(SessionOptions {
            cwd: work,
            model: Some("fake-agy/test-model".into()),
            project_access: Some(ProjectAccess::Trust),
            exec_env: Some(Arc::new(StaticEnv::host())),
            host: Registrations {
                tools: vec![capture_tool],
                ..Default::default()
            },
            ..Default::default()
        })
        .await
        .unwrap(),
    );

    let bridge = bridge_rx.await.expect("hook bridge started");
    let hook_env = bridge.env();

    let prompt_task = {
        let session = Arc::clone(&session);
        tokio::spawn(async move { session.prompt("hello post").await })
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        while !entered_file.exists() {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("fake ACP entered session/prompt");

    let run = session.active_driver_run().expect("active driver run");
    run.execute_tool(
        "tc_cap".into(),
        "capture_steer".into(),
        Default::default(),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    let steer_signal = steer_slot
        .lock()
        .unwrap()
        .clone()
        .expect("captured steer signal");

    // Commit Round N-1 before PostInvocation(1).
    run.commit_round(test_assistant_text("round 1"), Vec::new(), None)
        .await
        .unwrap();

    // Queue a quiet delivery AND a text steer.
    session
        .post(HostMessage {
            custom_type: "host_note".into(),
            text: "quiet delivery".into(),
            display: false,
            delivery: HostDelivery::Quiet,
        })
        .await
        .unwrap();
    session.steer("post steer").await.unwrap();
    assert!(steer_signal.is_pending());
    assert_eq!(session.attach(None).await.live.queued.len(), 1);

    // PostInvocation(1) injects delivery + steer with force_continue and ACKs immediately.
    let env_clone = hook_env.clone();
    let post1 = tokio::task::spawn_blocking(move || {
        run_hook_binary(
            "PostInvocation",
            &env_clone,
            br#"{"conversationId":"conv-main","invocationNum":1}"#,
        )
    })
    .await
    .unwrap();
    assert_eq!(
        post1,
        json!({
            "injectSteps": [
                { "systemMessage": { "systemMessage": "quiet delivery" } },
                { "userMessage": "post steer" }
            ],
            "terminationBehavior": "force_continue"
        })
    );
    assert!(!steer_signal.is_pending());
    assert!(session.attach(None).await.live.queued.is_empty());
    assert!(run.peek_mid_turn().is_empty());

    // Exact same retry returns identical injectSteps + force_continue; PreInvocation(2) returns {}.
    let env_clone = hook_env.clone();
    let (post1_retry, pre2) = tokio::task::spawn_blocking(move || {
        let post1_retry = run_hook_binary(
            "PostInvocation",
            &env_clone,
            br#"{"conversationId":"conv-main","invocationNum":1}"#,
        );
        let pre2 = run_hook_binary(
            "PreInvocation",
            &env_clone,
            br#"{"conversationId":"conv-main","invocationNum":2}"#,
        );
        (post1_retry, pre2)
    })
    .await
    .unwrap();
    assert_eq!(post1_retry, post1);
    assert_eq!(pre2, json!({}));

    // Commit Round N and verify strict journal order: [round 1, quiet delivery, post steer, round 2].
    run.commit_round(test_assistant_text("round 2"), Vec::new(), None)
        .await
        .unwrap();
    let texts: Vec<String> = session
        .attach(None)
        .await
        .live
        .messages
        .iter()
        .filter_map(message_text)
        .collect();
    let r1 = texts.iter().position(|t| t == "round 1").expect("round 1");
    let deliv = texts
        .iter()
        .position(|t| t == "quiet delivery")
        .expect("quiet delivery");
    let steer = texts
        .iter()
        .position(|t| t == "post steer")
        .expect("post steer");
    let r2 = texts.iter().position(|t| t == "round 2").expect("round 2");
    assert!(
        r1 < deliv && deliv < steer && steer < r2,
        "expected [round 1, quiet delivery, post steer, round 2], got {texts:?}"
    );

    // Late image steer arriving before a retry of PostInvocation(2) MUST still return the cached
    // injectSteps (preserving already-ACKed text), while leaving the image steer queued so the
    // next hook triggers `terminate`.
    session.steer("text before image retry").await.unwrap();
    let env_clone = hook_env.clone();
    let post2 = tokio::task::spawn_blocking(move || {
        run_hook_binary(
            "PostInvocation",
            &env_clone,
            br#"{"conversationId":"conv-main","invocationNum":2}"#,
        )
    })
    .await
    .unwrap();
    assert_eq!(
        post2,
        json!({
            "injectSteps": [{ "userMessage": "text before image retry" }],
            "terminationBehavior": "force_continue"
        })
    );
    assert!(!steer_signal.is_pending());

    let tiny_png = base64::Engine::decode(
        &base64::engine::general_purpose::STANDARD,
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==",
    )
    .expect("valid 1x1 PNG");
    session
        .steer(PromptInput {
            parts: vec![
                PromptPart::Text {
                    text: "late image".into(),
                },
                PromptPart::Content {
                    name: "dot.png".into(),
                    bytes: tiny_png,
                },
            ],
        })
        .await
        .unwrap();
    let env_clone = hook_env.clone();
    let (post2_retry_with_image, pre3_image_terminate) = tokio::task::spawn_blocking(move || {
        let retry = run_hook_binary(
            "PostInvocation",
            &env_clone,
            br#"{"conversationId":"conv-main","invocationNum":2}"#,
        );
        let next = run_hook_binary(
            "PreInvocation",
            &env_clone,
            br#"{"conversationId":"conv-main","invocationNum":3}"#,
        );
        (retry, next)
    })
    .await
    .unwrap();
    assert_eq!(post2_retry_with_image, post2);
    assert_eq!(
        pre3_image_terminate,
        json!({ "terminationBehavior": "terminate" })
    );
    assert!(steer_signal.is_pending());
    assert_eq!(session.attach(None).await.live.queued.len(), 1);

    fs::write(&gate_file, "go\n").unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(5), prompt_task)
        .await
        .expect("prompt finished")
        .unwrap()
        .unwrap();
    assert_eq!(outcome, axo_agent::RunOutcome::Done);
    session.shutdown().await;
}

#[tokio::test]
async fn hook_bridge_idle_post_invocation_preserves_active_round_for_finish_turn() {
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().join("work");
    fs::create_dir_all(&work).unwrap();
    let script = dir.path().join("fake-acp-usage.sh");
    fs::write(
        &script,
        r#"#!/bin/sh
set -eu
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
            printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentInfo":{"name":"fake-agy","version":"1.6.1"},"agentCapabilities":{"mcpCapabilities":{"http":true},"sessionCapabilities":{"close":{}}}}}\n' "$id"
            ;;
        *'"method":"session/new"'*)
            printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"conv-main"}}\n' "$id"
            ;;
        *'"method":"session/prompt"'*)
            printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"conv-main","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"final reply"}}}}\n'
            printf 'ready\n' > "${FAKE_GATE_FILE}.entered"
            while [ ! -f "$FAKE_GATE_FILE" ]; do
                sleep 0.02
            done
            printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"max_tokens","usage":{"inputTokens":123,"outputTokens":45}}}\n' "$id"
            ;;
        *'"method":"session/close"'*)
            printf '{"jsonrpc":"2.0","id":%s,"result":{}}\n' "$id"
            ;;
        *'"method":"session/set_config_option"'*)
            printf '{"jsonrpc":"2.0","id":%s,"result":{"configOptions":[]}}\n' "$id"
            ;;
    esac
done
"#,
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
    }

    let gate_file = dir.path().join("release.gate");
    let entered_file = dir.path().join("release.gate.entered");
    let (bridge_tx, bridge_rx) = oneshot::channel();
    let adapter = ControlledAcpAdapter {
        script,
        gate_file: gate_file.clone(),
        policy: BuiltinToolPolicy::AllowList(Vec::new()),
        bridge_tx: std::sync::Mutex::new(Some(bridge_tx)),
    };

    let models_config = ModelsConfig::parse_jsonc(&json!({"providers": {}}).to_string()).unwrap();
    let models = Arc::new(
        Models::load(ModelsOptions {
            http_client: None,
            websocket_client: None,
            cache_dir: None,
            config: models_config,
            extended_context: false,
            credentials: Arc::new(FileCredentialStore::new(dir.path().join("auth.json"))),
        })
        .await
        .unwrap(),
    );
    let axo = Axo::builder(
        models,
        Arc::new(JsonlStore::new(dir.path().join("sessions"))),
    )
    .config(Arc::new(MinimalConfig))
    .driver(Arc::new(AcpDriverFactory::new(Arc::new(adapter))))
    .unwrap()
    .build();
    let session = Arc::new(
        axo.create_session(SessionOptions {
            cwd: work,
            model: Some("fake-agy/test-model".into()),
            project_access: Some(ProjectAccess::Trust),
            exec_env: Some(Arc::new(StaticEnv::host())),
            ..Default::default()
        })
        .await
        .unwrap(),
    );

    let bridge = bridge_rx.await.expect("hook bridge started");
    let hook_env = bridge.env();
    let prompt_task = {
        let session = Arc::clone(&session);
        tokio::spawn(async move { session.prompt("hello idle post").await })
    };

    tokio::time::timeout(Duration::from_secs(5), async {
        while !entered_file.exists() || session.attach(None).await.live.streaming.is_none() {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("fake ACP streamed assistant chunk");

    // Idle PostInvocation(1) must return {} without flushing TurnCoordinator's active round.
    let env_clone = hook_env.clone();
    let post1 = tokio::task::spawn_blocking(move || {
        run_hook_binary(
            "PostInvocation",
            &env_clone,
            br#"{"conversationId":"conv-main","invocationNum":1}"#,
        )
    })
    .await
    .unwrap();
    assert_eq!(post1, json!({}));

    let mid_live = session.attach(None).await.live;
    assert!(
        mid_live.streaming.is_some(),
        "active round should remain streaming after idle PostInvocation"
    );
    assert!(
        !mid_live
            .messages
            .iter()
            .any(|m| matches!(m, AgentMessage::Llm(Message::Assistant(_)))),
        "idle PostInvocation must not commit assistant round early"
    );

    fs::write(&gate_file, "go\n").unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(5), prompt_task)
        .await
        .expect("prompt finished")
        .unwrap()
        .unwrap();
    assert_eq!(outcome, axo_agent::RunOutcome::Done);

    let final_messages = session.attach(None).await.live.messages;
    let assistant = final_messages
        .iter()
        .find_map(|m| match m {
            AgentMessage::Llm(Message::Assistant(msg)) => Some(msg),
            _ => None,
        })
        .expect("committed assistant message");
    assert_eq!(assistant.stop_reason, StopReason::Length);
    assert_eq!(assistant.usage.input, 123);
    assert_eq!(assistant.usage.output, 45);
    assert!(
        assistant
            .content
            .iter()
            .any(|b| matches!(b, AssistantBlock::Text { text, .. } if text == "final reply"))
    );

    session.shutdown().await;
}
