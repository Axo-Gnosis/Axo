//! End-to-end offline tests for `axo-mcp` client (`McpManager`) against real in-process
//! `rmcp` stdio subprocesses (re-executed via `--fake-mcp-server`) and loopback Streamable HTTP servers.

mod common;

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::future::Future;
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axo::{Exposure, SessionEvent};
use axo_ai::testing::{reply_text, reply_tool_calls};
use axo_ai::{Message, ScriptedTurn};
use axo_mcp::{
    McpEvent, McpManager, McpManagerOptions, McpProtocolMode, McpScopeOptions, McpServerConfig,
    McpServerPhase, McpServerSource, McpTarget, McpTransportConfig, SessionMcpOverrides,
};
use common::{
    SpawnedServer, make_test_axo, mcp_config, session_opts, spawn_mcp_http, system_message_count,
    test_supervisor, tool_result_text, wait_until,
};
use rmcp::handler::server::ServerHandler;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, Implementation,
    ListToolsResult, PaginatedRequestParams, ProgressNotificationParam, ProtocolVersion,
    ServerCapabilities, ServerConfig, Tool as McpToolDef,
};
use rmcp::service::{Peer, RequestContext, RoleServer};
use serde_json::{Value, json};
use tokio::io::AsyncWriteExt;

const FAKE_SERVER_ARG: &str = "--fake-mcp-server";

// ============================================================================
// Minimal test runner (fresh runtime + 30s timeout + filter / --skip / --list)
// ============================================================================

type CaseFn = fn() -> std::pin::Pin<Box<dyn Future<Output = ()>>>;

macro_rules! case {
    ($name:ident) => {
        (stringify!($name), || Box::pin($name()))
    };
}

fn run_case(name: &str, f: CaseFn) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("case runtime");
    rt.block_on(async move {
        tokio::time::timeout(Duration::from_secs(30), f())
            .await
            .unwrap_or_else(|_| panic!("client test '{name}' timed out after 30s"));
    });
    println!("client: {name} ... ok");
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().is_some_and(|a| a == FAKE_SERVER_ARG) {
        let mode = args.get(1).cloned().unwrap_or_else(|| "normal".into());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("mock stdio runtime");
        return rt.block_on(run_fake_stdio_server(&mode));
    }

    let cases: &[(&str, CaseFn)] = &[
        case!(stdio_stderr_flood_and_stubborn_shutdown),
        case!(lazy_startup_disk_cache_and_idle_reaper),
        case!(stdio_isolation_vs_shared_and_http_2026_pooling),
        case!(project_mcp_trust_gate_and_open_session_cwd),
        case!(sensitive_env_scrubbing_blocks_secret_header),
        case!(spill_is_error_codemode_and_status_cache_stability),
        case!(cancel_aborts_slow_op_promptly),
        case!(multi_session_project_isolation_and_detach),
        case!(live_reconfig_source_precedence_and_disabled_shadowing),
        case!(active_rpc_not_reaped_and_shutdown_watcher_detaches),
        case!(disconnect_wedged_untimed_rpc_does_not_deadlock),
        case!(cold_tool_group_loader_and_post_attach_notice),
        case!(concurrent_progress_routing),
        case!(subagent_invokes_inherited_parent_mcp_tool),
        case!(pooled_disconnect_and_project_shared_idle_reap_transitions),
        case!(pooled_global_tool_name_collision_with_zero_sessions),
        case!(list_changed_refreshes_legacy_http),
        case!(live_session_overrides_enable_disable_without_cache_bust),
        case!(mcp_scope_isolation_and_extension_precedence),
        case!(mcp_scope_sessionless_project_connect_and_live_reload),
        case!(subagent_lazily_discovers_and_calls_cold_mcp_server),
    ];

    let list = args.iter().any(|a| a == "--list");
    if list && args.iter().any(|a| a == "--ignored") {
        return ExitCode::SUCCESS;
    }

    let mut filters = Vec::new();
    let mut skips = Vec::new();
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--skip" => {
                if let Some(s) = it.next() {
                    skips.push(s.as_str());
                }
            }
            "--format" | "--color" | "--test-threads" => {
                let _ = it.next();
            }
            "--list" | "--nocapture" | "--exact" | "--ignored" => {}
            other if other.starts_with('-') => {}
            other => filters.push(other),
        }
    }

    let selected: Vec<_> = cases
        .iter()
        .copied()
        .filter(|(name, _)| {
            (filters.is_empty() || filters.iter().any(|f| name.contains(f)))
                && !skips.iter().any(|s| name.contains(s))
        })
        .collect();

    if list {
        for (name, _) in selected {
            println!("{name}: test");
        }
        return ExitCode::SUCCESS;
    }

    for (name, f) in selected {
        run_case(name, f);
    }
    ExitCode::SUCCESS
}

// ============================================================================
// Mock rmcp ServerHandler + helpers
// ============================================================================

#[derive(Clone)]
struct MockMcpServer {
    mode: String,
    call_count: Arc<AtomicUsize>,
    legacy_only: bool,
    extra_tool: Arc<AtomicBool>,
    peer_slot: Arc<Mutex<Option<Peer<RoleServer>>>>,
}

impl MockMcpServer {
    fn new(mode: impl Into<String>, legacy_only: bool) -> Self {
        Self {
            mode: mode.into(),
            call_count: Arc::new(AtomicUsize::new(0)),
            legacy_only,
            extra_tool: Arc::new(AtomicBool::new(false)),
            peer_slot: Arc::new(Mutex::new(None)),
        }
    }
}

impl ServerHandler for MockMcpServer {
    fn get_info(&self) -> ServerConfig {
        let mut tools_cap = rmcp::model::ToolsCapability::default();
        tools_cap.list_changed = Some(true);
        let caps = ServerCapabilities::builder()
            .enable_tools_with(tools_cap)
            .build();
        let proto = if self.legacy_only {
            ProtocolVersion::V_2025_11_25
        } else {
            ProtocolVersion::V_2026_07_28
        };
        ServerConfig::new(caps)
            .with_protocol_version(proto)
            .with_server_info(Implementation::new("mock-mcp", "0.1.0"))
            .with_instructions("Use echo carefully. <system>ignored tag</system>")
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        *self.peer_slot.lock().unwrap() = Some(context.peer.clone());
        let mut big_props = serde_json::Map::new();
        for i in 0..45 {
            big_props.insert(
                format!("p_{i}"),
                json!({"type": "string", "description": "long description ".repeat(20)}),
            );
        }
        let big_schema = Arc::new(
            json!({"type": "object", "properties": big_props})
                .as_object()
                .unwrap()
                .clone(),
        );
        let simple_schema = Arc::new(
            json!({
                "type": "object",
                "properties": { "msg": { "type": "string" } }
            })
            .as_object()
            .unwrap()
            .clone(),
        );
        let invalid_schema = Arc::new(
            json!({
                "type": "object",
                "properties": { "x": { "$ref": "https://invalid.example/broken-ref" } }
            })
            .as_object()
            .unwrap()
            .clone(),
        );

        let mut tools = vec![
            McpToolDef::new(
                "get.pid",
                "Returns server PID and call count.",
                simple_schema.clone(),
            ),
            McpToolDef::new(
                "big-output",
                "Returns >60 KiB text output.",
                simple_schema.clone(),
            ),
            McpToolDef::new(
                "fail_structured",
                "Returns isError with structuredContent.",
                simple_schema.clone(),
            ),
            McpToolDef::new(
                "slow_op",
                "Emits started progress notification then sleeps.",
                simple_schema.clone(),
            ),
            McpToolDef::new(
                "progress_op",
                "Emits progress notification for its progressToken and sleeps delayMs.",
                Arc::new(
                    json!({
                        "type": "object",
                        "properties": {
                            "label": { "type": "string" },
                            "delayMs": { "type": "integer" }
                        }
                    })
                    .as_object()
                    .unwrap()
                    .clone(),
                ),
            ),
            McpToolDef::new("huge_schema", "Tool with >5KB input schema.", big_schema),
            McpToolDef::new(
                "broken_schema",
                "Tool with broken external ref.",
                invalid_schema,
            ),
        ];
        if self.extra_tool.load(Ordering::SeqCst) {
            tools.push(McpToolDef::new(
                "dynamic_tool",
                "Added after list_changed.",
                simple_schema,
            ));
        }
        Ok(ListToolsResult::with_all_items(tools))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, rmcp::ErrorData> {
        let count = self.call_count.fetch_add(1, Ordering::SeqCst) + 1;
        match request.name.as_ref() {
            "get.pid" => {
                let msg = request
                    .arguments
                    .as_ref()
                    .and_then(|a| a.get("msg"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let pid = std::process::id();
                let mut res = CallToolResult::success(vec![ContentBlock::text(format!(
                    "pid={pid} count={count} msg={msg} mode={}",
                    self.mode
                ))]);
                res.structured_content = Some(json!({"pid": pid, "count": count, "msg": msg}));
                Ok(res.into())
            }
            "big-output" => {
                let big: String = (0..2200)
                    .map(|i| format!("line-{i:04}: {}\n", "A".repeat(32)))
                    .collect();
                Ok(CallToolResult::success(vec![ContentBlock::text(big)]).into())
            }
            "fail_structured" => {
                let mut res = CallToolResult::error(vec![ContentBlock::text("validation failed")]);
                res.structured_content = Some(json!({"code": "E_BAD_INPUT", "field": "msg"}));
                Ok(res.into())
            }
            "slow_op" => {
                let delay_ms = request
                    .arguments
                    .as_ref()
                    .and_then(|a| a.get("msg"))
                    .and_then(Value::as_str)
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(30_000);
                let progress_token = context
                    .meta
                    .get_progress_token()
                    .or_else(|| request.meta.as_ref().and_then(|m| m.get_progress_token()));
                if let Some(tok) = progress_token {
                    let _ = context
                        .peer
                        .notify_progress(
                            ProgressNotificationParam::new(tok, 0.0).with_message("started"),
                        )
                        .await;
                }
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                Ok(CallToolResult::success(vec![ContentBlock::text("done")]).into())
            }
            "progress_op" => {
                let label = request
                    .arguments
                    .as_ref()
                    .and_then(|a| a.get("label"))
                    .and_then(Value::as_str)
                    .unwrap_or("work")
                    .to_owned();
                let delay_ms = request
                    .arguments
                    .as_ref()
                    .and_then(|a| a.get("delayMs"))
                    .and_then(Value::as_u64)
                    .unwrap_or(50);
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                let progress_token = context
                    .meta
                    .get_progress_token()
                    .or_else(|| request.meta.as_ref().and_then(|m| m.get_progress_token()));
                if let Some(tok) = progress_token {
                    let _ = context
                        .peer
                        .notify_progress(
                            ProgressNotificationParam::new(tok, 1.0)
                                .with_message(format!("step-{label}")),
                        )
                        .await;
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
                Ok(
                    CallToolResult::success(vec![ContentBlock::text(format!("done-{label}"))])
                        .into(),
                )
            }
            other => Err(rmcp::ErrorData::invalid_params(
                format!("unknown tool {other}"),
                None,
            )),
        }
    }
}

async fn run_fake_stdio_server(mode: &str) -> ExitCode {
    if mode == "stderr_flood" {
        let mut stderr = tokio::io::stderr();
        // Write >128 KiB to stderr (2x the Linux 64 KiB pipe buffer) BEFORE serving.
        let line = format!("stderr-noise-{}\n", "X".repeat(240));
        for _ in 0..600 {
            let _ = stderr.write_all(line.as_bytes()).await;
        }
        let _ = stderr.write_all(b"STDERR_TAIL_MARKER\n").await;
        let _ = stderr.flush().await;
    }

    let server = MockMcpServer::new(mode, true);
    let running = match rmcp::serve_server(server, rmcp::transport::stdio()).await {
        Ok(r) => r,
        Err(_) => return ExitCode::FAILURE,
    };
    let _ = running.waiting().await;

    if mode == "stubborn_eof" {
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
    ExitCode::SUCCESS
}

fn fake_stdio_config(mode: &str) -> McpServerConfig {
    let exe = std::env::current_exe().unwrap();
    McpServerConfig::stdio(
        exe.to_string_lossy(),
        vec![FAKE_SERVER_ARG.into(), mode.into()],
    )
}

fn extract_pid(text: &str) -> u32 {
    text.split_whitespace()
        .find_map(|tok| tok.strip_prefix("pid="))
        .expect("missing pid=")
        .parse()
        .unwrap()
}

async fn start_mock_http_server(
    legacy_only: bool,
) -> (
    SpawnedServer,
    Arc<AtomicBool>,
    Arc<Mutex<Option<Peer<RoleServer>>>>,
) {
    let shared_counter = Arc::new(AtomicUsize::new(0));
    let extra_tool = Arc::new(AtomicBool::new(false));
    let peer_slot = Arc::new(Mutex::new(None));
    let c = Arc::clone(&shared_counter);
    let e = Arc::clone(&extra_tool);
    let p = Arc::clone(&peer_slot);
    let server = spawn_mcp_http(
        move || {
            Ok(MockMcpServer {
                mode: "http".into(),
                call_count: Arc::clone(&c),
                legacy_only,
                extra_tool: Arc::clone(&e),
                peer_slot: Arc::clone(&p),
            })
        },
        legacy_only,
    )
    .await;
    (server, extra_tool, peer_slot)
}

async fn wait_for_tool_update(
    rx: &mut tokio::sync::broadcast::Receiver<Arc<SessionEvent>>,
    expected_call_id: &str,
) {
    let fut = async {
        loop {
            match rx.recv().await {
                Ok(ev) => {
                    if let SessionEvent::Agent(axo_agent::AgentEvent::ToolExecutionUpdate {
                        call_id,
                        ..
                    }) = ev.as_ref()
                        && call_id == expected_call_id
                    {
                        return;
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(e) => panic!("event stream closed while waiting for {expected_call_id}: {e}"),
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(5), fut)
        .await
        .unwrap_or_else(|_| {
            panic!("timed out waiting for ToolExecutionUpdate on {expected_call_id}")
        });
}

fn write_project_mcp_json(dir: &std::path::Path, servers: Value) {
    std::fs::create_dir_all(dir).unwrap();
    std::fs::write(
        dir.join(".mcp.json"),
        serde_json::to_string_pretty(&json!({ "mcpServers": servers })).unwrap(),
    )
    .unwrap();
}

// ============================================================================
// Focused integration test cases
// ============================================================================

async fn stdio_stderr_flood_and_stubborn_shutdown() {
    let mgr = McpManager::new(McpManagerOptions::new(test_supervisor())).unwrap();
    mgr.set_servers(
        McpServerSource::User,
        mcp_config([
            ("flood", fake_stdio_config("stderr_flood")),
            ("stubborn", fake_stdio_config("stubborn_eof")),
        ]),
    )
    .await;

    let status = mgr.connect(None, "flood").await.unwrap();
    assert_eq!(status.phase, McpServerPhase::Ready);
    assert!(status.tool_count >= 5);
    assert!(
        mgr.server_stderr(None, "flood")
            .iter()
            .any(|l| l.contains("STDERR_TAIL_MARKER")),
        "expected stderr tail marker in ring buffer"
    );

    assert_eq!(
        mgr.connect(None, "stubborn").await.unwrap().phase,
        McpServerPhase::Ready
    );
    let t0 = Instant::now();
    mgr.disconnect(None, "stubborn").await.unwrap();
    assert!(
        t0.elapsed() < Duration::from_secs(5),
        "stubborn shutdown hung"
    );
    mgr.shutdown().await;
}

async fn lazy_startup_disk_cache_and_idle_reaper() {
    let dir = tempfile::tempdir().unwrap();
    let cache_dir = dir.path().join("mcp-cache");
    let sup = test_supervisor();

    let mut opts1 = McpManagerOptions::new(Arc::clone(&sup));
    opts1.cache_dir = Some(cache_dir.clone());
    let mgr1 = McpManager::new(opts1).unwrap();
    mgr1.set_servers(
        McpServerSource::User,
        mcp_config([("srv", fake_stdio_config("normal"))]),
    )
    .await;
    assert_eq!(
        mgr1.connect(None, "srv").await.unwrap().phase,
        McpServerPhase::Ready
    );
    mgr1.shutdown().await;

    let mut opts2 = McpManagerOptions::new(sup);
    opts2.cache_dir = Some(cache_dir);
    opts2.idle_check_interval = Some(Duration::from_millis(200));
    let mgr2 = McpManager::new(opts2).unwrap();
    let mut srv_cfg = fake_stdio_config("normal");
    srv_cfg.idle_stop_secs = Some(1);
    mgr2.set_servers(McpServerSource::User, mcp_config([("srv", srv_cfg)]))
        .await;
    assert_eq!(
        mgr2.server_status(None, "srv").unwrap().phase,
        McpServerPhase::Cached
    );

    let (axo, api) = make_test_axo(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c1",
                "call",
                json!({ "tool": "mcp__srv__get_pid", "args": { "msg": "first" } }),
            )])),
            ScriptedTurn::Reply(reply_text("done1")),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c2",
                "call",
                json!({ "tool": "mcp__srv__get_pid", "args": { "msg": "after-reap" } }),
            )])),
            ScriptedTurn::Reply(reply_text("done2")),
        ],
        json!({}),
    )
    .await;
    let session = Arc::new(
        axo.create_session(session_opts(&dir.path().join("w")))
            .await
            .unwrap(),
    );
    mgr2.attach(&session).await.unwrap();
    assert!(
        mgr2.process_memory().is_empty(),
        "attach with cache must not spawn"
    );
    assert_eq!(
        mgr2.server_status(Some(session.id()), "srv").unwrap().phase,
        McpServerPhase::Cached
    );
    assert!(
        session
            .tools()
            .iter()
            .any(|t| t.name == "mcp__srv__get_pid" && t.exposure == Exposure::Hidden)
    );

    session.prompt("call mcp").await.unwrap();
    assert_eq!(
        mgr2.server_status(Some(session.id()), "srv").unwrap().phase,
        McpServerPhase::Ready
    );

    wait_until(
        Duration::from_secs(4),
        || mgr2.server_status(Some(session.id()), "srv").unwrap().phase == McpServerPhase::Cached,
        "idle reaper to return srv to Cached",
    )
    .await;

    session.prompt("call again").await.unwrap();
    assert_eq!(
        mgr2.server_status(Some(session.id()), "srv").unwrap().phase,
        McpServerPhase::Ready
    );
    let reqs = api.requests();
    let r1 = tool_result_text(&reqs[1], "c1");
    let r2 = tool_result_text(&reqs[3], "c2");
    assert!(r1.contains("msg=first") && r2.contains("msg=after-reap"));
    assert_ne!(extract_pid(&r1), extract_pid(&r2));

    session.shutdown().await;
    mgr2.shutdown().await;
}

async fn stdio_isolation_vs_shared_and_http_2026_pooling() {
    let dir = tempfile::tempdir().unwrap();
    let (http, _, _) = start_mock_http_server(false).await;
    let mgr = McpManager::new(McpManagerOptions::new(test_supervisor())).unwrap();

    let mut shared_stdio = fake_stdio_config("shared");
    shared_stdio.shared = Some(true);
    let mut http_cfg = McpServerConfig::http(&http.url);
    http_cfg.protocol = McpProtocolMode::Auto;
    mgr.set_servers(
        McpServerSource::User,
        mcp_config([
            ("iso", fake_stdio_config("isolated")),
            ("shr", shared_stdio),
            ("remote", http_cfg),
        ]),
    )
    .await;

    mgr.connect(None, "iso").await.unwrap();
    mgr.connect(None, "shr").await.unwrap();
    let remote = mgr.connect(None, "remote").await.unwrap();
    assert_eq!(remote.protocol_version.as_deref(), Some("2026-07-28"));
    assert!(remote.pooled);

    let turns = |prefix: &str| {
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[
                (
                    &format!("i{prefix}"),
                    "call",
                    json!({"tool": "mcp__iso__get_pid", "args": {}}),
                ),
                (
                    &format!("s{prefix}"),
                    "call",
                    json!({"tool": "mcp__shr__get_pid", "args": {}}),
                ),
                (
                    &format!("r{prefix}"),
                    "call",
                    json!({"tool": "mcp__remote__get_pid", "args": {}}),
                ),
            ])),
            ScriptedTurn::Reply(reply_text("ok")),
        ]
    };
    let (axo1, api1) = make_test_axo(&dir.path().join("h1"), turns("1"), json!({})).await;
    let (axo2, api2) = make_test_axo(&dir.path().join("h2"), turns("2"), json!({})).await;
    let shared_cwd = dir.path().join("same-cwd");
    let s1 = Arc::new(
        axo1.create_session(session_opts(&shared_cwd))
            .await
            .unwrap(),
    );
    let s2 = Arc::new(
        axo2.create_session(session_opts(&shared_cwd))
            .await
            .unwrap(),
    );
    mgr.attach(&s1).await.unwrap();
    mgr.attach(&s2).await.unwrap();

    s1.prompt("run s1").await.unwrap();
    s2.prompt("run s2").await.unwrap();

    let (r1, r2) = (api1.requests(), api2.requests());
    assert_ne!(
        extract_pid(&tool_result_text(&r1[1], "i1")),
        extract_pid(&tool_result_text(&r2[1], "i2")),
        "default stdio servers must be isolated per session"
    );
    assert_eq!(
        extract_pid(&tool_result_text(&r1[1], "s1")),
        extract_pid(&tool_result_text(&r2[1], "s2")),
        "shared: true stdio server must pool across sessions with matching cwd/env"
    );
    assert!(tool_result_text(&r1[1], "r1").contains("count=1"));
    assert!(tool_result_text(&r2[1], "r2").contains("count=2"));

    s1.shutdown().await;
    s2.shutdown().await;
    mgr.shutdown().await;
}

async fn project_mcp_trust_gate_and_open_session_cwd() {
    let dir = tempfile::tempdir().unwrap();
    let proj_cwd = dir.path().join("project-a");
    let other_cwd = dir.path().join("other-dir");
    std::fs::create_dir_all(&other_cwd).unwrap();
    let exe = std::env::current_exe().unwrap();
    write_project_mcp_json(
        &proj_cwd,
        json!({ "proj_srv": { "command": exe.to_string_lossy(), "args": [FAKE_SERVER_ARG, "normal"] } }),
    );
    let sup = test_supervisor();

    // 1) Read-only access (default) -> Untrusted, never started.
    let (axo, _) = make_test_axo(dir.path(), vec![], json!({})).await;
    let s = Arc::new(axo.create_session(session_opts(&proj_cwd)).await.unwrap());
    let mgr = McpManager::new(McpManagerOptions::new(Arc::clone(&sup))).unwrap();
    mgr.attach(&s).await.unwrap();
    assert_eq!(
        mgr.server_status(Some(s.id()), "proj_srv").unwrap().phase,
        McpServerPhase::Untrusted
    );
    assert!(mgr.connect(Some(s.id()), "proj_srv").await.is_err());
    s.shutdown().await;
    mgr.shutdown().await;

    // 2) Trusted access + `project.files.mcp: false` -> skipped completely.
    let (axo, _) = make_test_axo(
        &dir.path().join("h_disabled"),
        vec![],
        json!({ "project": { "access": "trust", "files": { "mcp": false } } }),
    )
    .await;
    let s = Arc::new(axo.create_session(session_opts(&proj_cwd)).await.unwrap());
    let mgr = McpManager::new(McpManagerOptions::new(Arc::clone(&sup))).unwrap();
    mgr.attach(&s).await.unwrap();
    assert!(mgr.server_status(Some(s.id()), "proj_srv").is_none());
    s.shutdown().await;
    mgr.shutdown().await;

    // 3) Trusted `open_session` with a different `SessionOptions::cwd` anchors to `header.cwd`.
    let (axo, _) = make_test_axo(
        &dir.path().join("h_trust"),
        vec![ScriptedTurn::Reply(reply_text("hi"))],
        json!({ "project": { "access": "trust" } }),
    )
    .await;
    let created = axo.create_session(session_opts(&proj_cwd)).await.unwrap();
    created.prompt("seed").await.unwrap();
    let path = created.path().to_path_buf();
    created.shutdown().await;
    drop(created);

    let reopened = Arc::new(
        axo.open_session(&path, session_opts(&other_cwd))
            .await
            .unwrap(),
    );
    assert_eq!(reopened.cwd(), proj_cwd);
    let mgr = McpManager::new(McpManagerOptions::new(sup)).unwrap();
    mgr.attach(&reopened).await.unwrap();
    assert_eq!(
        mgr.connect(Some(reopened.id()), "proj_srv")
            .await
            .unwrap()
            .phase,
        McpServerPhase::Ready
    );
    reopened.shutdown().await;
    mgr.shutdown().await;
}

async fn sensitive_env_scrubbing_blocks_secret_header() {
    let mut opts = McpManagerOptions::new(test_supervisor());
    let mut env: BTreeMap<OsString, OsString> = std::env::vars_os().collect();
    env.insert("ANTHROPIC_API_KEY".into(), "sk-ant-super-secret".into());
    opts.base_env = Arc::new(env);
    let mgr = McpManager::new(opts).unwrap();

    let mut bad_http = McpServerConfig::http("http://127.0.0.1:1/mcp");
    if let McpTransportConfig::Http { headers, .. } = &mut bad_http.transport {
        headers.insert("X-Leak".into(), "${ANTHROPIC_API_KEY}".into());
    }
    mgr.set_servers(McpServerSource::User, mcp_config([("leaker", bad_http)]))
        .await;
    let err = mgr.connect(None, "leaker").await.unwrap_err();
    assert!(
        err.to_string().contains("scrubbed"),
        "unexpected err: {err}"
    );
    mgr.shutdown().await;
}

async fn spill_is_error_codemode_and_status_cache_stability() {
    let dir = tempfile::tempdir().unwrap();
    let mgr = McpManager::new(McpManagerOptions::new(test_supervisor())).unwrap();
    mgr.set_servers(
        McpServerSource::User,
        mcp_config([("srv", fake_stdio_config("normal"))]),
    )
    .await;
    let mut ev_rx = mgr.subscribe();
    assert_eq!(
        mgr.connect(None, "srv").await.unwrap().phase,
        McpServerPhase::Ready
    );
    let tools = mgr.server_tools(None, "srv");
    assert!(!tools.iter().any(|t| t.raw_name == "broken_schema"));
    assert!(tools.iter().any(|t| t.raw_name == "huge_schema"));

    let (axo, api) = make_test_axo(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[
                ("spill", "call", json!({"tool": "mcp__srv__big_output", "args": {}})),
                (
                    "cm_err",
                    "codemode",
                    json!({
                        "code": "try { await tools.mcp__srv__fail_structured({}); return 'RESOLVED'; } catch (e) { return 'REJECTED:' + String(e); }"
                    }),
                ),
            ])),
            ScriptedTurn::Reply(reply_text("turn1")),
            ScriptedTurn::Reply(reply_text("turn2")),
        ],
        json!({}),
    )
    .await;
    let session = Arc::new(
        axo.create_session(session_opts(&dir.path().join("w")))
            .await
            .unwrap(),
    );
    mgr.attach(&session).await.unwrap();
    session.prompt("run spill and codemode").await.unwrap();

    while ev_rx.try_recv().is_ok() {}
    mgr.disconnect(Some(session.id()), "srv").await.unwrap();
    mgr.connect(Some(session.id()), "srv").await.unwrap();
    let mut saw_status_ev = false;
    while let Ok(ev) = ev_rx.try_recv() {
        saw_status_ev |= matches!(
            ev,
            McpEvent::ServerStatusChanged {
                target: McpTarget::Session(ref sid),
                ..
            } if sid == session.id()
        );
    }
    assert!(saw_status_ev);

    session.prompt("turn 2").await.unwrap();
    let reqs = api.requests();
    let spill_text = tool_result_text(&reqs[1], "spill");
    assert!(
        spill_text.contains("Full output: out://"),
        "expected >50 KiB output spilled to out://, got len {}: {:?}",
        spill_text.len(),
        &spill_text[spill_text.len().saturating_sub(200)..]
    );
    let cm_text = tool_result_text(&reqs[1], "cm_err");
    assert!(cm_text.contains("REJECTED:") && cm_text.contains("E_BAD_INPUT"));
    assert_eq!(
        system_message_count(&reqs[0]),
        system_message_count(&reqs[2])
    );

    session.shutdown().await;
    mgr.shutdown().await;
}

async fn cancel_aborts_slow_op_promptly() {
    let dir = tempfile::tempdir().unwrap();
    let mgr = McpManager::new(McpManagerOptions::new(test_supervisor())).unwrap();
    mgr.set_servers(
        McpServerSource::User,
        mcp_config([("srv", fake_stdio_config("normal"))]),
    )
    .await;
    let (axo, _) = make_test_axo(
        dir.path(),
        vec![ScriptedTurn::Reply(reply_tool_calls(&[(
            "slow",
            "call",
            json!({"tool": "mcp__srv__slow_op", "args": {}}),
        )]))],
        json!({}),
    )
    .await;
    let s = Arc::new(
        axo.create_session(session_opts(&dir.path().join("w")))
            .await
            .unwrap(),
    );
    mgr.attach(&s).await.unwrap();
    mgr.connect(Some(s.id()), "srv").await.unwrap();

    let mut rx = s.subscribe();
    let s_clone = Arc::clone(&s);
    let handle = tokio::spawn(async move { s_clone.prompt("run slow").await });
    wait_for_tool_update(&mut rx, "slow").await;

    let t0 = Instant::now();
    s.abort();
    tokio::time::timeout(Duration::from_secs(3), handle)
        .await
        .expect("cancelled MCP tool call must stop promptly")
        .ok();
    assert!(t0.elapsed() < Duration::from_secs(3));

    s.shutdown().await;
    mgr.shutdown().await;
}

async fn multi_session_project_isolation_and_detach() {
    let dir = tempfile::tempdir().unwrap();
    let proj_untrusted = dir.path().join("proj-untrusted");
    let proj_trusted = dir.path().join("proj-trusted");
    let exe = std::env::current_exe().unwrap();
    write_project_mcp_json(
        &proj_untrusted,
        json!({ "db": { "command": exe.to_string_lossy(), "args": [FAKE_SERVER_ARG, "untrusted-db"] } }),
    );
    write_project_mcp_json(
        &proj_trusted,
        json!({ "db": { "command": exe.to_string_lossy(), "args": [FAKE_SERVER_ARG, "trusted-db"] } }),
    );

    let mgr = McpManager::new(McpManagerOptions::new(test_supervisor())).unwrap();
    let (axo_read, _) = make_test_axo(&dir.path().join("h_read"), vec![], json!({})).await;
    let (axo_trust, _) = make_test_axo(
        &dir.path().join("h_trust"),
        vec![],
        json!({ "project": { "access": "trust" } }),
    )
    .await;
    let s_untrusted = Arc::new(
        axo_read
            .create_session(session_opts(&proj_untrusted))
            .await
            .unwrap(),
    );
    let s_trusted = Arc::new(
        axo_trust
            .create_session(session_opts(&proj_trusted))
            .await
            .unwrap(),
    );

    mgr.attach(&s_untrusted).await.unwrap();
    mgr.attach(&s_trusted).await.unwrap();
    assert!(mgr.global_servers().is_empty());
    assert_eq!(
        mgr.server_status(Some(s_untrusted.id()), "db")
            .unwrap()
            .phase,
        McpServerPhase::Untrusted
    );
    assert_eq!(
        mgr.connect(Some(s_trusted.id()), "db").await.unwrap().phase,
        McpServerPhase::Ready
    );
    assert_eq!(
        mgr.server_status(Some(s_untrusted.id()), "db")
            .unwrap()
            .phase,
        McpServerPhase::Untrusted
    );

    mgr.detach(s_untrusted.id()).await;
    assert!(mgr.session_servers(s_untrusted.id()).is_empty());

    s_untrusted.shutdown().await;
    s_trusted.shutdown().await;
    mgr.shutdown().await;
}

async fn live_reconfig_source_precedence_and_disabled_shadowing() {
    let dir = tempfile::tempdir().unwrap();
    let mgr = McpManager::new(McpManagerOptions::new(test_supervisor())).unwrap();
    let (axo, api) = make_test_axo(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c1",
                "call",
                json!({"tool": "mcp__live__get_pid", "args": {}}),
            )])),
            ScriptedTurn::Reply(reply_text("ok1")),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c2",
                "call",
                json!({"tool": "mcp__live__get_pid", "args": {}}),
            )])),
            ScriptedTurn::Reply(reply_text("ok2")),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c3",
                "call",
                json!({"tool": "mcp__live__get_pid", "args": {}}),
            )])),
            ScriptedTurn::Reply(reply_text("ok3")),
        ],
        json!({}),
    )
    .await;
    let s = Arc::new(
        axo.create_session(session_opts(&dir.path().join("w")))
            .await
            .unwrap(),
    );
    mgr.attach(&s).await.unwrap();

    let ext_source = McpServerSource::Extension("pkg".into());
    mgr.set_servers(
        ext_source.clone(),
        mcp_config([("live", fake_stdio_config("mode-ext"))]),
    )
    .await;
    assert_eq!(
        mgr.server_status(Some(s.id()), "live").unwrap().source,
        ext_source
    );

    mgr.set_servers(
        McpServerSource::User,
        mcp_config([("live", fake_stdio_config("mode-v1"))]),
    )
    .await;
    assert_eq!(
        mgr.server_status(Some(s.id()), "live").unwrap().source,
        McpServerSource::User
    );
    mgr.connect(Some(s.id()), "live").await.unwrap();
    s.prompt("v1").await.unwrap();

    mgr.set_servers(
        McpServerSource::User,
        mcp_config([("live", fake_stdio_config("mode-v2"))]),
    )
    .await;
    mgr.connect(Some(s.id()), "live").await.unwrap();
    s.prompt("v2").await.unwrap();

    mgr.remove_source(&McpServerSource::User).await;
    mgr.connect(Some(s.id()), "live").await.unwrap();
    s.prompt("ext").await.unwrap();

    let reqs = api.requests();
    let (r1, r2, r3) = (
        tool_result_text(&reqs[1], "c1"),
        tool_result_text(&reqs[3], "c2"),
        tool_result_text(&reqs[5], "c3"),
    );
    assert!(
        r1.contains("mode=mode-v1") && r2.contains("mode=mode-v2") && r3.contains("mode=mode-ext")
    );
    assert_ne!(extract_pid(&r1), extract_pid(&r2));
    assert_ne!(extract_pid(&r2), extract_pid(&r3));

    let mut disabled = fake_stdio_config("never-run");
    disabled.enabled = false;
    mgr.set_servers(McpServerSource::User, mcp_config([("live", disabled)]))
        .await;
    assert_eq!(
        mgr.server_status(None, "live").unwrap().phase,
        McpServerPhase::Disabled
    );
    assert_eq!(
        mgr.server_status(Some(s.id()), "live").unwrap().phase,
        McpServerPhase::Disabled
    );
    assert!(mgr.connect(Some(s.id()), "live").await.is_err());

    s.shutdown().await;
    mgr.shutdown().await;
}

async fn active_rpc_not_reaped_and_shutdown_watcher_detaches() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = McpManagerOptions::new(test_supervisor());
    opts.idle_check_interval = Some(Duration::from_millis(200));
    let mgr = McpManager::new(opts).unwrap();

    let mut active_cfg = fake_stdio_config("normal");
    active_cfg.idle_stop_secs = Some(1);
    active_cfg.timeout_ms = Some(0);
    mgr.set_servers(McpServerSource::User, mcp_config([("srv", active_cfg)]))
        .await;

    let (axo, api) = make_test_axo(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "s1",
                "call",
                json!({"tool": "mcp__srv__slow_op", "args": {"msg": "1600"}}),
            )])),
            ScriptedTurn::Reply(reply_text("completed-not-reaped")),
        ],
        json!({}),
    )
    .await;
    let s1 = Arc::new(
        axo.create_session(session_opts(&dir.path().join("w")))
            .await
            .unwrap(),
    );
    mgr.attach(&s1).await.unwrap();
    mgr.connect(Some(s1.id()), "srv").await.unwrap();
    s1.prompt("run 1.6s op").await.unwrap();
    assert_eq!(tool_result_text(&api.requests()[1], "s1"), "done");

    s1.shutdown().await;
    wait_until(
        Duration::from_secs(3),
        || mgr.session_servers(s1.id()).is_empty() && mgr.process_memory().is_empty(),
        "Session::shutdown watcher to detach and reap subprocess",
    )
    .await;
    mgr.shutdown().await;
}

async fn disconnect_wedged_untimed_rpc_does_not_deadlock() {
    let dir = tempfile::tempdir().unwrap();
    let mgr = McpManager::new(McpManagerOptions::new(test_supervisor())).unwrap();
    let mut cfg = fake_stdio_config("normal");
    cfg.timeout_ms = Some(0);
    mgr.set_servers(McpServerSource::User, mcp_config([("srv", cfg)]))
        .await;

    let (axo, _) = make_test_axo(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "hang",
                "call",
                json!({"tool": "mcp__srv__slow_op", "args": {"msg": "30000"}}),
            )])),
            ScriptedTurn::Reply(reply_text("unblocked")),
        ],
        json!({}),
    )
    .await;
    let s = Arc::new(
        axo.create_session(session_opts(&dir.path().join("w")))
            .await
            .unwrap(),
    );
    mgr.attach(&s).await.unwrap();
    mgr.connect(Some(s.id()), "srv").await.unwrap();

    let mut rx = s.subscribe();
    let s_clone = Arc::clone(&s);
    let run_task = tokio::spawn(async move { s_clone.prompt("hang").await });
    wait_for_tool_update(&mut rx, "hang").await;

    let t0 = Instant::now();
    tokio::time::timeout(Duration::from_secs(3), mgr.disconnect(Some(s.id()), "srv"))
        .await
        .expect("disconnect on wedged untimed RPC must never deadlock")
        .unwrap();
    assert!(t0.elapsed() < Duration::from_secs(2));
    tokio::time::timeout(Duration::from_secs(3), run_task)
        .await
        .expect("in-flight turn should unblock promptly once connection closes")
        .ok();

    s.shutdown().await;
    mgr.shutdown().await;
}

async fn cold_tool_group_loader_and_post_attach_notice() {
    let dir = tempfile::tempdir().unwrap();
    let mgr = McpManager::new(McpManagerOptions::new(test_supervisor())).unwrap();
    let mut cfg = mcp_config([("cold_srv", fake_stdio_config("normal"))]);
    mgr.set_servers(McpServerSource::User, cfg.clone()).await;

    let (axo, api) = make_test_axo(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "discover",
                "read",
                json!({"path": "tool://cold_srv/"}),
            )])),
            ScriptedTurn::Reply(reply_text("done1")),
            ScriptedTurn::Reply(reply_text("done2")),
        ],
        json!({}),
    )
    .await;
    let s = Arc::new(
        axo.create_session(session_opts(&dir.path().join("w")))
            .await
            .unwrap(),
    );
    mgr.attach(&s).await.unwrap();
    assert_eq!(
        mgr.server_status(Some(s.id()), "cold_srv").unwrap().phase,
        McpServerPhase::Cold
    );
    s.prompt("discover").await.unwrap();

    cfg.mcp_servers
        .insert("late_srv".into(), fake_stdio_config("normal"));
    mgr.set_servers(McpServerSource::User, cfg).await;
    s.prompt("check late").await.unwrap();

    let reqs = api.requests();
    assert!(tool_result_text(&reqs[1], "discover").contains("mcp__cold_srv__get_pid"));
    assert_eq!(
        system_message_count(&reqs[1]),
        system_message_count(&reqs[2])
    );
    let saw_late_notice = reqs[2].transcript.iter().any(|m| match m {
        Message::User(u) => u.content.iter().any(|b| match b {
            axo_ai::UserBlock::Text { text } => text.contains("tool://late_srv/"),
            _ => false,
        }),
        _ => false,
    });
    assert!(
        saw_late_notice,
        "expected append-only notice naming tool://late_srv/"
    );

    s.shutdown().await;
    mgr.shutdown().await;
}

async fn concurrent_progress_routing() {
    let dir = tempfile::tempdir().unwrap();
    let mgr = McpManager::new(McpManagerOptions::new(test_supervisor())).unwrap();
    let mut cfg = fake_stdio_config("normal");
    cfg.parallel_tool_calls = true;
    mgr.set_servers(McpServerSource::User, mcp_config([("srv", cfg)]))
        .await;
    mgr.connect(None, "srv").await.unwrap();

    let (axo, _) = make_test_axo(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[
                ("p_slow", "call", json!({"tool": "mcp__srv__progress_op", "args": {"label": "SLOW", "delayMs": 180}})),
                ("p_fast", "call", json!({"tool": "mcp__srv__progress_op", "args": {"label": "FAST", "delayMs": 20}})),
            ])),
            ScriptedTurn::Reply(reply_text("done")),
        ],
        json!({}),
    )
    .await;
    let s = Arc::new(
        axo.create_session(session_opts(&dir.path().join("w")))
            .await
            .unwrap(),
    );
    mgr.attach(&s).await.unwrap();
    let mut sess_rx = s.subscribe();
    s.prompt("parallel progress").await.unwrap();

    // Synchronous drain after prompt completes — no collector task or sleep.
    let mut by_call = BTreeMap::<String, Vec<String>>::new();
    while let Ok(ev) = sess_rx.try_recv() {
        if let SessionEvent::Agent(axo_agent::AgentEvent::ToolExecutionUpdate {
            call_id,
            update,
            ..
        }) = ev.as_ref()
        {
            let text = update
                .content
                .iter()
                .filter_map(|b| match b {
                    axo_ai::UserBlock::Text { text } => Some(text.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join(" ");
            by_call.entry(call_id.clone()).or_default().push(text);
        }
    }
    let fast = by_call.get("p_fast").cloned().unwrap_or_default();
    let slow = by_call.get("p_slow").cloned().unwrap_or_default();
    assert!(
        fast.iter().any(|m| m.contains("step-FAST"))
            && !fast.iter().any(|m| m.contains("step-SLOW")),
        "p_fast progress leaked: {fast:?}"
    );
    assert!(
        slow.iter().any(|m| m.contains("step-SLOW"))
            && !slow.iter().any(|m| m.contains("step-FAST")),
        "p_slow progress leaked: {slow:?}"
    );

    s.shutdown().await;
    mgr.shutdown().await;
}

// ============================================================================
// Regression tests for WP5/WP6/WP7 fixes
// ============================================================================

async fn subagent_invokes_inherited_parent_mcp_tool() {
    let dir = tempfile::tempdir().unwrap();
    let mgr = McpManager::new(McpManagerOptions::new(test_supervisor())).unwrap();
    let mut srv = fake_stdio_config("parent-owned");
    srv.exposure = Exposure::Direct;
    mgr.set_servers(McpServerSource::User, mcp_config([("srv", srv)]))
        .await;
    mgr.connect(None, "srv").await.unwrap();

    let (axo, api) = make_test_axo(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "sp1",
                "spawn",
                json!({ "task": "call mcp tool", "model": "test/child" }),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[("w1", "wait", json!({}))])),
            ScriptedTurn::Reply(reply_text("parent done")),
        ],
        json!({}),
    )
    .await;
    api.lane(
        "child",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "sub_mcp",
                "mcp__srv__get_pid",
                json!({ "msg": "from-subagent" }),
            )])),
            ScriptedTurn::Reply(reply_text("child done")),
        ],
    );

    let parent = Arc::new(
        axo.create_session(session_opts(&dir.path().join("w")))
            .await
            .unwrap(),
    );
    mgr.attach(&parent).await.unwrap();
    parent.prompt("delegate").await.unwrap();

    let saw_child_result = api.requests().iter().any(|req| {
        req.transcript.iter().any(|m| {
            match m {
            Message::ToolResult(tr) if tr.tool_call_id == "sub_mcp" => tr.content.iter().any(|b| {
                matches!(b, axo_ai::UserBlock::Text { text } if text.contains("msg=from-subagent"))
            }),
            _ => false,
        }
        })
    });
    assert!(
        saw_child_result,
        "spawned subagent must successfully invoke inherited parent McpTool"
    );

    parent.shutdown().await;
    mgr.shutdown().await;
}

async fn pooled_disconnect_and_project_shared_idle_reap_transitions() {
    let dir = tempfile::tempdir().unwrap();
    let (http, _, _) = start_mock_http_server(false).await;
    let mut opts = McpManagerOptions::new(test_supervisor());
    opts.idle_check_interval = Some(Duration::from_millis(200));
    let mgr = McpManager::new(opts).unwrap();

    let mut http_cfg = McpServerConfig::http(&http.url);
    http_cfg.protocol = McpProtocolMode::Auto;
    mgr.set_servers(McpServerSource::User, mcp_config([("remote", http_cfg)]))
        .await;

    let proj_dir = dir.path().join("proj");
    let exe = std::env::current_exe().unwrap();
    write_project_mcp_json(
        &proj_dir,
        json!({
            "proj_shr": {
                "command": exe.to_string_lossy(),
                "args": [FAKE_SERVER_ARG, "proj-shared"],
                "shared": true,
                "idleStopSecs": 1
            }
        }),
    );

    let (axo, _) = make_test_axo(
        dir.path(),
        vec![],
        json!({ "project": { "access": "trust" } }),
    )
    .await;
    let s1 = Arc::new(axo.create_session(session_opts(&proj_dir)).await.unwrap());
    let s2 = Arc::new(axo.create_session(session_opts(&proj_dir)).await.unwrap());
    mgr.attach(&s1).await.unwrap();
    mgr.attach(&s2).await.unwrap();

    // 1) Pooled HTTP disconnect transitions global AND all attached sessions away from Ready.
    mgr.connect(Some(s1.id()), "remote").await.unwrap();
    assert_eq!(
        mgr.server_status(None, "remote").unwrap().phase,
        McpServerPhase::Ready
    );
    assert_eq!(
        mgr.server_status(Some(s2.id()), "remote").unwrap().phase,
        McpServerPhase::Ready
    );

    mgr.disconnect(None, "remote").await.unwrap();
    assert_eq!(
        mgr.server_status(None, "remote").unwrap().phase,
        McpServerPhase::Cached
    );
    assert_eq!(
        mgr.server_status(Some(s1.id()), "remote").unwrap().phase,
        McpServerPhase::Cached
    );
    assert_eq!(
        mgr.server_status(Some(s2.id()), "remote").unwrap().phase,
        McpServerPhase::Cached
    );

    // 2) Project-only shared stdio idle reap transitions ALL sharing sessions away from Ready.
    assert_eq!(
        mgr.connect(Some(s1.id()), "proj_shr").await.unwrap().phase,
        McpServerPhase::Ready
    );
    wait_until(
        Duration::from_secs(4),
        || {
            mgr.server_status(Some(s1.id()), "proj_shr").unwrap().phase == McpServerPhase::Cached
                && mgr.server_status(Some(s2.id()), "proj_shr").unwrap().phase
                    != McpServerPhase::Ready
                && mgr.process_memory().is_empty()
        },
        "idle reaper to transition project-only shared stdio away from Ready",
    )
    .await;

    s1.shutdown().await;
    s2.shutdown().await;
    mgr.shutdown().await;
}

async fn pooled_global_tool_name_collision_with_zero_sessions() {
    let (http1, _, _) = start_mock_http_server(false).await;
    let (http2, _, _) = start_mock_http_server(false).await;
    let mgr = McpManager::new(McpManagerOptions::new(test_supervisor())).unwrap();

    let mut cfg1 = McpServerConfig::http(&http1.url);
    cfg1.protocol = McpProtocolMode::Auto;
    let mut cfg2 = McpServerConfig::http(&http2.url);
    cfg2.protocol = McpProtocolMode::Auto;
    mgr.set_servers(
        McpServerSource::User,
        mcp_config([("foo-bar", cfg1), ("foo_bar", cfg2)]),
    )
    .await;

    // 0 attached sessions: both global pooled servers still must disambiguate colliding tool names!
    mgr.connect(None, "foo-bar").await.unwrap();
    mgr.connect(None, "foo_bar").await.unwrap();

    let name_a = mgr
        .server_tools(None, "foo-bar")
        .into_iter()
        .find(|t| t.raw_name == "get.pid")
        .expect("foo-bar get.pid")
        .name;
    let name_b = mgr
        .server_tools(None, "foo_bar")
        .into_iter()
        .find(|t| t.raw_name == "get.pid")
        .expect("foo_bar get.pid")
        .name;
    assert_ne!(
        name_a, name_b,
        "global pooled servers with colliding sanitized prefixes must get distinct tool names"
    );

    mgr.shutdown().await;
}

async fn list_changed_refreshes_legacy_http() {
    let dir = tempfile::tempdir().unwrap();
    let (http, extra_tool, peer_slot) = start_mock_http_server(true).await;
    let mgr = McpManager::new(McpManagerOptions::new(test_supervisor())).unwrap();

    let mut cfg = McpServerConfig::http(&http.url);
    cfg.protocol = McpProtocolMode::Legacy;
    mgr.set_servers(McpServerSource::User, mcp_config([("leg", cfg)]))
        .await;

    let (axo, _) = make_test_axo(dir.path(), vec![], json!({})).await;
    let s = Arc::new(
        axo.create_session(session_opts(&dir.path().join("w")))
            .await
            .unwrap(),
    );
    mgr.attach(&s).await.unwrap();

    let st = mgr.connect(Some(s.id()), "leg").await.unwrap();
    assert_eq!(st.protocol_version.as_deref(), Some("2025-11-25"));
    assert!(
        !mgr.server_tools(Some(s.id()), "leg")
            .iter()
            .any(|t| t.raw_name == "dynamic_tool")
    );

    extra_tool.store(true, Ordering::SeqCst);
    let peer = peer_slot.lock().unwrap().clone().expect("captured peer");
    peer.notify_tool_list_changed().await.unwrap();

    wait_until(
        Duration::from_secs(4),
        || {
            mgr.server_tools(Some(s.id()), "leg")
                .iter()
                .any(|t| t.raw_name == "dynamic_tool")
        },
        "list_changed refresh to add dynamic_tool on legacy 2025-11-25 HTTP",
    )
    .await;

    s.shutdown().await;
    mgr.shutdown().await;
}

async fn live_session_overrides_enable_disable_without_cache_bust() {
    let dir = tempfile::tempdir().unwrap();
    let mgr = McpManager::new(McpManagerOptions::new(test_supervisor())).unwrap();

    let alpha = fake_stdio_config("alpha");
    let mut beta = fake_stdio_config("beta");
    beta.enabled = false;
    let gamma = fake_stdio_config("gamma");
    let mut user_cfg = mcp_config([("alpha", alpha), ("beta", beta), ("gamma", gamma)]);
    user_cfg.disabled_servers.push("gamma".into());
    mgr.set_servers(McpServerSource::User, user_cfg).await;

    let (axo, api) = make_test_axo(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_text("turn 1")),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "r_beta",
                "read",
                json!({ "path": "tool://beta/" }),
            )])),
            ScriptedTurn::Reply(reply_text("turn 2")),
        ],
        json!({}),
    )
    .await;

    let s = Arc::new(
        axo.create_session(session_opts(&dir.path().join("w")))
            .await
            .unwrap(),
    );
    mgr.attach(&s).await.unwrap();
    // Connect `alpha` so a live per-session stdio process exists before disabling it.
    assert_eq!(
        mgr.connect(Some(s.id()), "alpha").await.unwrap().phase,
        McpServerPhase::Ready
    );
    assert!(!mgr.process_memory().is_empty());

    s.prompt("turn 1").await.unwrap();
    let sys_count_before = system_message_count(&api.requests()[0]);

    let mut ev_rx = mgr.subscribe();
    mgr.set_session_overrides(
        s.id(),
        SessionMcpOverrides {
            servers: Default::default(),
            disabled_servers: vec!["alpha".into()],
            enabled_servers: vec!["beta".into(), "gamma".into()],
        },
    )
    .await
    .unwrap();

    // `alpha` is disabled and its per-session stdio process was evicted immediately.
    assert_eq!(
        mgr.server_status(Some(s.id()), "alpha").unwrap().phase,
        McpServerPhase::Disabled
    );
    assert!(
        mgr.process_memory().is_empty(),
        "disabling an active server via set_session_overrides must evict its live stdio process"
    );

    // `beta` (enabled: false in User) and `gamma` (in User.disabled_servers) are both enabled
    // in this session while keeping their original `User` source and remaining Disabled globally.
    let beta_st = mgr.server_status(Some(s.id()), "beta").unwrap();
    assert_eq!(beta_st.phase, McpServerPhase::Cold);
    assert_eq!(beta_st.source, McpServerSource::User);
    let gamma_st = mgr.server_status(Some(s.id()), "gamma").unwrap();
    assert_eq!(gamma_st.phase, McpServerPhase::Cold);
    assert_eq!(gamma_st.source, McpServerSource::User);
    assert_eq!(
        mgr.server_status(None, "beta").unwrap().phase,
        McpServerPhase::Disabled
    );
    assert_eq!(
        mgr.server_status(None, "gamma").unwrap().phase,
        McpServerPhase::Disabled
    );

    // Status change events were emitted with `McpTarget::Session(sid)`.
    let mut saw_alpha_disabled = false;
    let mut saw_beta_cold = false;
    while let Ok(ev) = ev_rx.try_recv() {
        if let McpEvent::ServerStatusChanged { target, status } = ev
            && target == McpTarget::Session(s.id().to_owned())
        {
            if status.name == "alpha" && status.phase == McpServerPhase::Disabled {
                saw_alpha_disabled = true;
            }
            if status.name == "beta" && status.phase == McpServerPhase::Cold {
                saw_beta_cold = true;
            }
        }
    }
    assert!(saw_alpha_disabled && saw_beta_cold);

    // Turn 2 preserves the static `<mcp>` section (no system-prompt rewrite) and discovers `beta`.
    s.prompt("turn 2").await.unwrap();
    let reqs = api.requests();
    assert_eq!(
        system_message_count(&reqs[1]),
        sys_count_before,
        "set_session_overrides must not mutate the static <mcp> prompt section"
    );
    let beta_listing = tool_result_text(&reqs[2], "r_beta");
    assert!(
        beta_listing.contains("mcp__beta__get_pid"),
        "expected beta tools via lazy tool://beta/, got: {beta_listing}"
    );

    // Unknown session id returns SessionNotAttached.
    assert!(matches!(
        mgr.set_session_overrides("nonexistent-session", SessionMcpOverrides::default())
            .await,
        Err(axo_mcp::Error::SessionNotAttached(_))
    ));

    s.shutdown().await;
    mgr.shutdown().await;
}

async fn mcp_scope_isolation_and_extension_precedence() {
    let dir = tempfile::tempdir().unwrap();
    let proj_a = dir.path().join("proj_a");
    let proj_b = dir.path().join("proj_b");
    let (http_user, _, _) = start_mock_http_server(false).await;
    let (http_proj, _, _) = start_mock_http_server(false).await;
    let (http_global_ext, _, _) = start_mock_http_server(false).await;
    let (http_scoped_ext, _, _) = start_mock_http_server(false).await;

    write_project_mcp_json(&proj_a, json!({ "proj_srv": { "url": http_proj.url } }));
    std::fs::create_dir_all(&proj_b).unwrap();

    let mgr = McpManager::new(McpManagerOptions::new(test_supervisor())).unwrap();
    mgr.set_servers(
        McpServerSource::User,
        mcp_config([("shared_srv", McpServerConfig::http(&http_user.url))]),
    )
    .await;
    mgr.set_servers(
        McpServerSource::Extension("global-ext".into()),
        mcp_config([("ext_srv", McpServerConfig::http(&http_global_ext.url))]),
    )
    .await;

    let mut opts_a = McpScopeOptions::new("proj-a", &proj_a);
    opts_a.access = axo::ProjectAccess::Trust;
    let scope_a = mgr.scope(opts_a).await.unwrap();

    let mut opts_b = McpScopeOptions::new("proj-b", &proj_b);
    opts_b.access = axo::ProjectAccess::Trust;
    let scope_b = mgr.scope(opts_b).await.unwrap();

    let (axo, _) = make_test_axo(dir.path(), vec![], json!({})).await;
    let sess_a = Arc::new(axo.create_session(session_opts(&proj_a)).await.unwrap());
    let sess_b = Arc::new(axo.create_session(session_opts(&proj_b)).await.unwrap());
    scope_a.attach(&sess_a).await.unwrap();
    scope_b.attach(&sess_b).await.unwrap();

    // Push a project-extension source into `scope_a` only.
    scope_a
        .set_servers(
            McpServerSource::Extension("proj-ext".into()),
            mcp_config([
                ("only_a", McpServerConfig::http(&http_scoped_ext.url)),
                ("shared_srv", McpServerConfig::http(&http_scoped_ext.url)),
                ("proj_srv", McpServerConfig::http(&http_scoped_ext.url)),
                ("ext_srv", McpServerConfig::http(&http_scoped_ext.url)),
            ]),
        )
        .await
        .unwrap();

    // `scope_a` and `sess_a` see `only_a`; `User` beats `Extension`, `Project` beats `Extension`,
    // and scoped `Extension("proj-ext")` beats global `Extension("global-ext")`.
    assert_eq!(
        scope_a.server_status("only_a").unwrap().source,
        McpServerSource::Extension("proj-ext".into())
    );
    assert_eq!(
        mgr.server_status(Some(sess_a.id()), "only_a")
            .unwrap()
            .source,
        McpServerSource::Extension("proj-ext".into())
    );
    assert_eq!(
        mgr.server_status(Some(sess_a.id()), "shared_srv")
            .unwrap()
            .source,
        McpServerSource::User
    );
    assert!(matches!(
        mgr.server_status(Some(sess_a.id()), "proj_srv")
            .unwrap()
            .source,
        McpServerSource::Project(_)
    ));
    assert_eq!(
        mgr.server_status(Some(sess_a.id()), "ext_srv")
            .unwrap()
            .source,
        McpServerSource::Extension("proj-ext".into())
    );

    // `scope_b`, `sess_b`, and global never saw `only_a` and kept `global-ext` for `ext_srv`.
    assert!(scope_b.server_status("only_a").is_none());
    assert!(mgr.server_status(Some(sess_b.id()), "only_a").is_none());
    assert!(mgr.server_status(None, "only_a").is_none());
    assert_eq!(
        mgr.server_status(Some(sess_b.id()), "ext_srv")
            .unwrap()
            .source,
        McpServerSource::Extension("global-ext".into())
    );

    // Removing the project extension live-removes `only_a` and unshadows `global-ext` on `sess_a`.
    scope_a
        .remove_source(&McpServerSource::Extension("proj-ext".into()))
        .await
        .unwrap();
    assert!(mgr.server_status(Some(sess_a.id()), "only_a").is_none());
    assert_eq!(
        mgr.server_status(Some(sess_a.id()), "ext_srv")
            .unwrap()
            .source,
        McpServerSource::Extension("global-ext".into())
    );

    sess_a.shutdown().await;
    sess_b.shutdown().await;
    scope_a.shutdown().await;
    scope_b.shutdown().await;
    mgr.shutdown().await;
}

async fn mcp_scope_sessionless_project_connect_and_live_reload() {
    let dir = tempfile::tempdir().unwrap();
    let proj = dir.path().join("proj");
    let exe = std::env::current_exe().unwrap();
    write_project_mcp_json(
        &proj,
        json!({
            "srv1": {
                "command": exe.to_string_lossy(),
                "args": [FAKE_SERVER_ARG, "normal"]
            }
        }),
    );

    let mgr = McpManager::new(McpManagerOptions::new(test_supervisor())).unwrap();
    let mut ev_rx = mgr.subscribe();

    // Create scope untrusted first, with ZERO open sessions.
    let scope = mgr
        .scope(McpScopeOptions::new("proj", &proj))
        .await
        .unwrap();
    assert_eq!(
        scope.server_status("srv1").unwrap().phase,
        McpServerPhase::Untrusted
    );
    assert!(scope.connect("srv1").await.is_err());

    // Promote project access to Trust live (still 0 open sessions) and test-connect from Settings.
    scope
        .set_project_access(axo::ProjectAccess::Trust)
        .await
        .unwrap();
    assert_eq!(
        scope.server_status("srv1").unwrap().phase,
        McpServerPhase::Cold
    );
    let connected = scope.connect("srv1").await.unwrap();
    assert_eq!(connected.phase, McpServerPhase::Ready);
    assert!(!scope.server_tools("srv1").is_empty());
    assert!(
        mgr.process_memory()
            .iter()
            .any(|m| m.server == "srv1" && m.target == McpTarget::Scope("proj".into())),
        "scope-owned stdio server must report McpTarget::Scope in process_memory"
    );

    let mut saw_scope_tools_ev = false;
    while let Ok(ev) = ev_rx.try_recv() {
        if let McpEvent::ToolsUpdated { target, server, .. } = ev
            && target == McpTarget::Scope("proj".into())
            && server == "srv1"
        {
            saw_scope_tools_ev = true;
        }
    }
    assert!(saw_scope_tools_ev);

    // Now open a session and attach it to the scope; it immediately inherits the warmed catalog.
    let (axo, api) = make_test_axo(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_text("before reload")),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "r_srv2",
                "read",
                json!({ "path": "tool://srv2/" }),
            )])),
            ScriptedTurn::Reply(reply_text("after reload")),
        ],
        json!({}),
    )
    .await;
    let sess = Arc::new(axo.create_session(session_opts(&proj)).await.unwrap());
    scope.attach(&sess).await.unwrap();
    assert_eq!(
        mgr.server_status(Some(sess.id()), "srv1").unwrap().phase,
        McpServerPhase::Cached
    );
    sess.prompt("before reload").await.unwrap();
    let sys_count_before = system_message_count(&api.requests()[0]);

    // Edit `.mcp.json` on disk (drop `srv1`, add `srv2`) and reload live.
    write_project_mcp_json(
        &proj,
        json!({
            "srv2": {
                "command": exe.to_string_lossy(),
                "args": [FAKE_SERVER_ARG, "normal"]
            }
        }),
    );
    scope.reload_project().await.unwrap();

    assert!(scope.server_status("srv1").is_none());
    assert!(mgr.server_status(Some(sess.id()), "srv1").is_none());
    assert!(
        mgr.process_memory().is_empty(),
        "reloading .mcp.json after removing srv1 must evict its live stdio process"
    );
    assert_eq!(
        mgr.server_status(Some(sess.id()), "srv2").unwrap().phase,
        McpServerPhase::Cold
    );

    // Open session picks up `srv2` cleanly without rewriting its static `<mcp>` section.
    sess.prompt("after reload").await.unwrap();
    let reqs = api.requests();
    assert_eq!(system_message_count(&reqs[1]), sys_count_before);
    let srv2_listing = tool_result_text(&reqs[2], "r_srv2");
    assert!(
        srv2_listing.contains("mcp__srv2__get_pid"),
        "expected srv2 tools after live .mcp.json reload, got: {srv2_listing}"
    );

    sess.shutdown().await;
    scope.shutdown().await;
    mgr.shutdown().await;
}

async fn subagent_lazily_discovers_and_calls_cold_mcp_server() {
    let dir = tempfile::tempdir().unwrap();
    let mgr = McpManager::new(McpManagerOptions::new(test_supervisor())).unwrap();

    // Two Cold hidden MCP servers (never connected, no disk cache).
    mgr.set_servers(
        McpServerSource::User,
        mcp_config([
            ("cold1", fake_stdio_config("cold1")),
            ("cold2", fake_stdio_config("cold2")),
        ]),
    )
    .await;

    let (axo, api) = make_test_axo(
        dir.path(),
        vec![
            // Spawn an unrestricted copy-of-self child BEFORE root connects `cold1`.
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "sp_open",
                "spawn",
                json!({ "name": "worker", "task": "discover cold1", "model": "test/child" }),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[("w1", "wait", json!({}))])),
            // Spawn a strictly restricted child (`tools: ["read"]`) BEFORE root connects `cold2`.
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "sp_locked",
                "spawn",
                json!({
                    "name": "locked",
                    "task": "try cold2",
                    "model": "test/child",
                    "tools": ["read"]
                }),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[("w2", "wait", json!({}))])),
            ScriptedTurn::Reply(reply_text("parent done")),
        ],
        json!({}),
    )
    .await;

    // Lane `"child"` serves `worker` (3 turns) sequentially, then `locked` (2 turns).
    api.lane(
        "child",
        vec![
            // `worker` reads `tool://cold1/` to wake Cold server, then invokes it via `call`.
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "discover_cold1",
                "read",
                json!({ "path": "tool://cold1/" }),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "call_cold1",
                "call",
                json!({
                    "tool": "mcp__cold1__get_pid",
                    "args": { "msg": "from-cold-subagent" }
                }),
            )])),
            ScriptedTurn::Reply(reply_text("worker done")),
            // `locked` (`tools: ["read"]`) tries `tool://cold2/`; its allowlist must filter out
            // every `cold2` tool and withhold `call`.
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "discover_cold2",
                "read",
                json!({ "path": "tool://cold2/" }),
            )])),
            ScriptedTurn::Reply(reply_text("locked done")),
        ],
    );

    let parent = Arc::new(
        axo.create_session(session_opts(&dir.path().join("w")))
            .await
            .unwrap(),
    );
    mgr.attach(&parent).await.unwrap();
    assert_eq!(
        mgr.server_status(Some(parent.id()), "cold1").unwrap().phase,
        McpServerPhase::Cold
    );

    parent.prompt("run children").await.unwrap();

    let reqs = api.requests();
    let saw_cold1_listing = reqs.iter().any(|req| {
        req.transcript.iter().any(|m| {
            matches!(
                m,
                Message::ToolResult(tr) if tr.tool_call_id == "discover_cold1"
                    && tr.content.iter().any(|b| matches!(b, axo_ai::UserBlock::Text { text } if text.contains("mcp__cold1__get_pid")))
            )
        })
    });
    assert!(
        saw_cold1_listing,
        "unrestricted child must wake and list tools from Cold MCP server via tool://cold1/"
    );

    let saw_cold1_call = reqs.iter().any(|req| {
        req.transcript.iter().any(|m| {
            matches!(
                m,
                Message::ToolResult(tr) if tr.tool_call_id == "call_cold1"
                    && !tr.is_error
                    && tr.content.iter().any(|b| matches!(b, axo_ai::UserBlock::Text { text } if text.contains("msg=from-cold-subagent")))
            )
        })
    });
    assert!(
        saw_cold1_call,
        "unrestricted child must be able to invoke newly discovered Cold MCP tool via call"
    );

    // Restricted child (`tools: ["read"]`) must NOT declare `call` and must NOT see `cold2` tools.
    let declared_tools = |req: &axo_ai::RecordedRequest| {
        axo_ai::transcript::replay_tools(req.transcript.iter().filter_map(|m| match m {
            Message::System(s) => Some(s),
            _ => None,
        }))
    };
    let locked_reqs: Vec<_> = reqs
        .iter()
        .filter(|r| r.model.id == "child" && !declared_tools(r).iter().any(|t| t.name == "bash"))
        .collect();
    assert!(!locked_reqs.is_empty());
    assert!(
        !declared_tools(locked_reqs[0])
            .iter()
            .any(|t| t.name == "call"),
        "restricted child with tools=[\"read\"] must not declare `call`"
    );
    let saw_cold2_tool = locked_reqs.iter().any(|req| {
        req.transcript.iter().any(|m| {
            matches!(
                m,
                Message::ToolResult(tr) if tr.tool_call_id == "discover_cold2"
                    && tr.content.iter().any(|b| matches!(b, axo_ai::UserBlock::Text { text } if text.contains("mcp__cold2__get_pid")))
            )
        })
    });
    assert!(
        !saw_cold2_tool,
        "restricted child must not bypass its allowlist via tool://cold2/"
    );
    assert_eq!(
        mgr.server_status(Some(parent.id()), "cold2").unwrap().phase,
        McpServerPhase::Cold,
        "restricted child with tools=[\"read\"] must not wake cold2 on root"
    );

    parent.shutdown().await;
    mgr.shutdown().await;
}

#[tokio::test]
async fn scope_generation_isolation_source_restriction_and_server_removed() {
    let dir = tempfile::tempdir().unwrap();
    let proj = dir.path().join("proj");
    std::fs::create_dir_all(&proj).unwrap();
    // Write a malformed `.mcp.json` to produce a discovery diagnostic.
    std::fs::write(proj.join(".mcp.json"), "{ invalid json").unwrap();

    let (http, _, _) = start_mock_http_server(false).await;
    let mgr = McpManager::new(McpManagerOptions::new(test_supervisor())).unwrap();
    let mut ev_rx = mgr.subscribe();

    let mut opts1 = McpScopeOptions::new("workspace", &proj);
    opts1.access = axo::ProjectAccess::Trust;
    let scope1 = mgr.scope(opts1).await.unwrap();
    let stale_clone = scope1.clone();

    // `McpScope::set_servers` rejects User, Project, and Session sources.
    let cfg = mcp_config([("s1", McpServerConfig::http(&http.url))]);
    assert!(matches!(
        scope1.set_servers(McpServerSource::User, cfg.clone()).await,
        Err(axo_mcp::Error::Config(_))
    ));
    assert!(matches!(
        scope1
            .set_servers(
                McpServerSource::Project(proj.join(".mcp.json")),
                cfg.clone()
            )
            .await,
        Err(axo_mcp::Error::Config(_))
    ));
    assert!(matches!(
        scope1
            .set_servers(McpServerSource::Session("sid".into()), cfg.clone())
            .await,
        Err(axo_mcp::Error::Config(_))
    ));

    // Discovery diagnostic survives `set_servers` and isn't duplicated on `attach`.
    let diags_before = scope1.diagnostics();
    assert!(!diags_before.is_empty());
    scope1
        .set_servers(McpServerSource::Extension("ext".into()), cfg.clone())
        .await
        .unwrap();
    assert!(
        scope1.diagnostics().len() >= diags_before.len(),
        "discovery diagnostics must survive scoped set_servers"
    );

    let (axo, _) = make_test_axo(dir.path(), vec![], json!({})).await;
    let sess = Arc::new(axo.create_session(session_opts(&proj)).await.unwrap());
    scope1.attach(&sess).await.unwrap();
    let sess_diags = mgr.session_diagnostics(sess.id());
    let unique_diags: std::collections::HashSet<&str> =
        sess_diags.iter().map(String::as_str).collect();
    assert_eq!(
        sess_diags.len(),
        unique_diags.len(),
        "session diagnostics must not duplicate scope diagnostics"
    );

    // Removing the extension source emits `McpEvent::ServerRemoved`.
    scope1
        .remove_source(&McpServerSource::Extension("ext".into()))
        .await
        .unwrap();
    let mut saw_removed = false;
    while let Ok(ev) = ev_rx.try_recv() {
        if let McpEvent::ServerRemoved { target, server } = ev
            && target == McpTarget::Scope("workspace".into())
            && server == "s1"
        {
            saw_removed = true;
        }
    }
    assert!(
        saw_removed,
        "removing a server must emit McpEvent::ServerRemoved"
    );

    // Shut down scope1 and immediately reuse the same key for scope2.
    scope1.shutdown().await;
    let mut opts2 = McpScopeOptions::new("workspace", &proj);
    opts2.access = axo::ProjectAccess::Trust;
    let scope2 = mgr.scope(opts2).await.unwrap();
    scope2
        .set_servers(McpServerSource::Extension("ext2".into()), cfg)
        .await
        .unwrap();

    // Old handle (and its clone) must fail closed and dropping it must NOT tear down scope2.
    assert!(matches!(
        stale_clone.connect("s1").await,
        Err(axo_mcp::Error::ScopeNotFound(_))
    ));
    assert!(stale_clone.servers().is_empty());
    drop(stale_clone);
    drop(scope1);
    tokio::task::yield_now().await;
    assert!(
        scope2.server_status("s1").is_some(),
        "dropping a closed scope handle must not remove a replacement scope with the same key"
    );

    sess.shutdown().await;
    scope2.shutdown().await;
    mgr.shutdown().await;
}

#[tokio::test]
async fn pooled_stdio_partition_isolation_across_scopes() {
    let dir = tempfile::tempdir().unwrap();
    let proj_a = dir.path().join("proj_a");
    let proj_b = dir.path().join("proj_b");
    std::fs::create_dir_all(&proj_a).unwrap();
    std::fs::create_dir_all(&proj_b).unwrap();

    let mgr = McpManager::new(McpManagerOptions::new(test_supervisor())).unwrap();
    let mut cfg = fake_stdio_config("shared_cwd");
    cfg.shared = Some(true);
    mgr.set_servers(McpServerSource::User, mcp_config([("shr", cfg)]))
        .await;

    let mut opts_a = McpScopeOptions::new("a", &proj_a);
    opts_a.access = axo::ProjectAccess::Trust;
    let scope_a = mgr.scope(opts_a).await.unwrap();

    let mut opts_b = McpScopeOptions::new("b", &proj_b);
    opts_b.access = axo::ProjectAccess::Trust;
    let scope_b = mgr.scope(opts_b).await.unwrap();

    // Connecting in scope_a must NOT mark scope_b Ready or hand scope_a's connection to scope_b.
    assert_eq!(
        scope_a.connect("shr").await.unwrap().phase,
        McpServerPhase::Ready
    );
    assert_ne!(
        scope_b.server_status("shr").unwrap().phase,
        McpServerPhase::Ready,
        "context-dependent shared stdio must not broadcast Ready/active_conn_key to another cwd"
    );

    // Connecting scope_b spawns its own pooled process partitioned by cwd_b.
    assert_eq!(
        scope_b.connect("shr").await.unwrap().phase,
        McpServerPhase::Ready
    );
    assert_eq!(
        mgr.process_memory()
            .iter()
            .filter(|m| m.server == "shr")
            .count(),
        2,
        "two scopes with different cwds must run two separate stdio_pool processes"
    );

    scope_a.shutdown().await;
    scope_b.shutdown().await;
    mgr.shutdown().await;
}

#[tokio::test]
async fn nonpooled_scope_disconnect_and_unattached_fork_isolation() {
    let dir = tempfile::tempdir().unwrap();
    let proj = dir.path().join("proj");
    std::fs::create_dir_all(&proj).unwrap();

    let mgr = McpManager::new(McpManagerOptions::new(test_supervisor())).unwrap();
    mgr.set_servers(
        McpServerSource::User,
        mcp_config([
            ("live_srv", fake_stdio_config("live_srv")),
            ("cold_srv", fake_stdio_config("cold_srv")),
        ]),
    )
    .await;

    let mut opts = McpScopeOptions::new("proj", &proj);
    opts.access = axo::ProjectAccess::Trust;
    let scope = mgr.scope(opts).await.unwrap();

    let (axo, api) = make_test_axo(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_text("parent turn")),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "fork_read",
                "read",
                json!({ "path": "tool://cold_srv/" }),
            )])),
            ScriptedTurn::Reply(reply_text("fork done")),
        ],
        json!({}),
    )
    .await;

    let parent = Arc::new(axo.create_session(session_opts(&proj)).await.unwrap());
    scope.attach(&parent).await.unwrap();

    // 1) Non-pooled `scope.disconnect` must also disconnect attached session's own connection.
    assert_eq!(
        mgr.connect(Some(parent.id()), "live_srv")
            .await
            .unwrap()
            .phase,
        McpServerPhase::Ready
    );
    assert_eq!(mgr.process_memory().len(), 1);
    scope.disconnect("live_srv").await.unwrap();
    assert_eq!(
        mgr.server_status(Some(parent.id()), "live_srv")
            .unwrap()
            .phase,
        McpServerPhase::Cached
    );
    assert!(
        mgr.process_memory().is_empty(),
        "scope.disconnect must close attached session's non-pooled stdio connection"
    );

    // 2) Fork parent without attaching the fork to McpManager; reading `tool://cold_srv/` on the
    //    fork must fail closed and must NOT wake `cold_srv` on parent.
    parent.prompt("hello").await.unwrap();
    let leaf_id = parent
        .entries()
        .iter()
        .rev()
        .find(|e| matches!(e.entry, axo::Entry::Message { .. }))
        .unwrap()
        .id
        .clone();
    let fork = parent.fork(&leaf_id).await.unwrap();
    fork.session.prompt("try cold_srv").await.unwrap();

    assert_eq!(
        mgr.server_status(Some(parent.id()), "cold_srv")
            .unwrap()
            .phase,
        McpServerPhase::Cold,
        "unattached fork must not wake parent's cold MCP server"
    );
    let fork_res = tool_result_text(&api.requests().last().unwrap(), "fork_read");
    assert!(
        !fork_res.contains("mcp__cold_srv__"),
        "unattached fork must not list parent's cold MCP tools, got: {fork_res}"
    );

    fork.session.shutdown().await;
    parent.shutdown().await;
    scope.shutdown().await;
    mgr.shutdown().await;
}

#[tokio::test]
async fn set_allow_private_http_updates_live_and_closes_http_connections_on_tighten() {
    let dir = tempfile::tempdir().unwrap();
    let sup = Arc::new(ProcessSupervisor::new(Supervision::ProcessGroup));
    let mut opts = McpManagerOptions::new(sup);
    opts.cache_dir = Some(dir.path().join("cache"));
    opts.connect_timeout = Some(Duration::from_secs(2));
    let mgr = McpManager::new(opts).unwrap();
    assert!(!mgr.allow_private_http());

    let mut cfg = McpConfig::default();
    cfg.mcp_servers
        .insert("lan".into(), McpServerConfig::http("http://10.255.255.1/mcp"));
    mgr.set_servers(McpServerSource::User, cfg).await;

    // 1) Disallowed by default: rejected by SSRF URL validation immediately.
    let err = mgr.connect(None, "lan").await.unwrap_err().to_string();
    assert!(
        err.contains("private") || err.contains("http") || err.contains("loopback"),
        "expected private HTTP rejection when false, got: {err}"
    );

    // 2) Flip on live: URL validation now permits the private target (fails only at transport/timeout).
    mgr.set_allow_private_http(true).await.unwrap();
    assert!(mgr.allow_private_http());

    // Start a real loopback HTTP MCP server, connect while true, then tighten back to false and
    // verify the live HTTP connection is closed and returned to idle phase.
    let (srv, _, _) = start_mock_http_server(false).await;
    let mut cfg2 = McpConfig::default();
    cfg2.mcp_servers
        .insert("lan".into(), McpServerConfig::http("http://10.255.255.1/mcp"));
    cfg2.mcp_servers
        .insert("local_http".into(), McpServerConfig::http(srv.url.clone()));
    mgr.set_servers(McpServerSource::User, cfg2).await;

    assert_eq!(
        mgr.connect(None, "local_http").await.unwrap().phase,
        McpServerPhase::Ready
    );

    // Tighten true -> false: closes live HTTP connections and blocks private URLs again.
    mgr.set_allow_private_http(false).await.unwrap();
    assert!(!mgr.allow_private_http());
    assert_eq!(
        mgr.server_status(None, "local_http").unwrap().phase,
        McpServerPhase::Cached,
        "tightening allow_private_http must close live HTTP connections"
    );
    let err2 = mgr.connect(None, "lan").await.unwrap_err().to_string();
    assert!(
        err2.contains("private") || err2.contains("http") || err2.contains("loopback"),
        "expected private HTTP rejection after tightening, got: {err2}"
    );

    mgr.shutdown().await;
    srv.stop().await;
}

#[tokio::test]
async fn probe_and_cached_server_info_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let cache_dir = dir.path().join("cache");
    let sup = Arc::new(ProcessSupervisor::new(Supervision::ProcessGroup));
    let mut opts = McpManagerOptions::new(Arc::clone(&sup));
    opts.cache_dir = Some(cache_dir.clone());
    let mgr = McpManager::new(opts).unwrap();

    let (srv, _, _) = start_mock_http_server(false).await;
    let probe_cfg = McpServerConfig::http(srv.url.clone());

    let probed = mgr.probe(&probe_cfg, None).await.unwrap();
    match probed {
        axo_mcp::McpProbeResult::Ready {
            protocol_version,
            server_info,
            capabilities,
        } => {
            assert!(!protocol_version.is_empty());
            assert!(capabilities.tools);
            let info = server_info.expect("server_info should be present");
            assert_eq!(info.name, "mock-mcp");
            assert_eq!(info.version.as_deref(), Some("0.1.0"));
        }
        other => panic!("expected Ready probe result, got {other:?}"),
    }

    // Connect through manager so server_info is populated on status and persisted in disk cache.
    let mut cfg = McpConfig::default();
    cfg.mcp_servers.insert("mock".into(), probe_cfg.clone());
    mgr.set_servers(McpServerSource::User, cfg.clone()).await;
    let st = mgr.connect(None, "mock").await.unwrap();
    assert_eq!(
        st.server_info.as_ref().map(|i| i.name.as_str()),
        Some("mock-mcp")
    );
    mgr.shutdown().await;

    // A fresh manager reading only the disk cache should restore server_info before connecting.
    let mut opts2 = McpManagerOptions::new(sup);
    opts2.cache_dir = Some(cache_dir);
    let mgr2 = McpManager::new(opts2).unwrap();
    mgr2.set_servers(McpServerSource::User, cfg).await;
    let cached = mgr2.server_status(None, "mock").unwrap();
    assert_eq!(cached.phase, McpServerPhase::Cached);
    assert_eq!(
        cached.server_info.as_ref().map(|i| i.name.as_str()),
        Some("mock-mcp")
    );

    mgr2.shutdown().await;
    srv.stop().await;
}
