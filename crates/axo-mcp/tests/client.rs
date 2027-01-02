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
    McpEvent, McpManager, McpManagerOptions, McpProtocolMode, McpServerConfig, McpServerPhase,
    McpServerSource, McpTransportConfig,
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
        saw_status_ev |= matches!(ev, McpEvent::ServerStatusChanged(_));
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
