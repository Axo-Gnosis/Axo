#![cfg(feature = "server")]

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axo::{
    Axo, ConfigLayer, ConfigSource, DriverInitContext, DriverModel, DriverRun, Error as AxoError,
    HostTool, JsonlStore, ModeResult, ModeSpec, ProjectAccess, RunCancel, Session, SessionBackend,
    SessionCapabilities, SessionDriver, SessionDriverFactory, SessionOptions, StaticEnv,
    UserConfig,
};
use axo_agent::{QueuedMessage, RunOutcome, Tool, ToolContext, ToolError, ToolOutput};
use axo_ai::{FileCredentialStore, JsonMap, Models, ModelsConfig, ModelsOptions, UserBlock};
use axo_mcp::server::{
    CallIdResolver, McpServerOptions, McpSessionTarget, router, serve_io_with_cancel,
    serve_loopback,
};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

const TEST_TIMEOUT: Duration = Duration::from_secs(15);

struct MinimalConfig {
    user: UserConfig,
}

impl ConfigSource for MinimalConfig {
    fn user(&self) -> Result<UserConfig, AxoError> {
        Ok(self.user.clone())
    }

    fn project(&self, _cwd: &Path) -> Result<ConfigLayer, AxoError> {
        Ok(ConfigLayer::default())
    }
}

struct EchoStructuredTool {
    schema: Value,
    output_schema: Value,
    seen_call_ids: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl Tool for EchoStructuredTool {
    fn name(&self) -> &str {
        "echo_structured"
    }

    fn description(&self) -> &str {
        "Echoes structured arguments."
    }

    fn parameters(&self) -> &Value {
        &self.schema
    }

    fn top_level_output_schema(&self) -> Option<&Value> {
        Some(&self.output_schema)
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        self.seen_call_ids.lock().unwrap().push(cx.call.id.clone());
        let payload = Value::Object(cx.call.arguments.clone());
        Ok(ToolOutput {
            content: vec![UserBlock::Text {
                text: payload.to_string(),
            }],
            structured_content: Some(payload),
            ..ToolOutput::default()
        })
    }
}

struct BlockingTool {
    schema: Value,
    started: Arc<Notify>,
    release: Arc<Notify>,
    was_cancelled: Arc<AtomicBool>,
    cancelled_notify: Arc<Notify>,
}

#[async_trait]
impl Tool for BlockingTool {
    fn name(&self) -> &str {
        "blocker"
    }

    fn description(&self) -> &str {
        "Blocks until released or cancelled."
    }

    fn parameters(&self) -> &Value {
        &self.schema
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        self.started.notify_waiters();
        tokio::select! {
            () = cx.cancel.cancelled() => {
                self.was_cancelled.store(true, Ordering::Release);
                self.cancelled_notify.notify_waiters();
                Err(ToolError("cancelled by peer".into()))
            }
            () = self.release.notified() => {
                Ok(ToolOutput {
                    content: vec![UserBlock::Text {
                        text: "released".into(),
                    }],
                    ..ToolOutput::default()
                })
            }
        }
    }
}

struct StaticCallIdResolver {
    id: String,
}

impl CallIdResolver for StaticCallIdResolver {
    fn resolve(&self, _tool_name: &str, _arguments: &JsonMap) -> Option<String> {
        Some(self.id.clone())
    }
}

async fn make_test_axo(dir: &Path, driver: Option<Arc<dyn SessionDriverFactory>>) -> Axo {
    let models_config = ModelsConfig::parse_jsonc(
        &json!({
            "providers": {
                "test": {
                    "api": "openai-completions",
                    "baseUrl": "http://127.0.0.1:9/v1",
                    "models": [{ "id": "m" }]
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    let models = Arc::new(
        Models::load(ModelsOptions {
            http_client: None,
            websocket_client: None,
            cache_dir: None,
            config: models_config,
            extended_context: false,
            credentials: Arc::new(FileCredentialStore::new(dir.join("auth.json"))),
        })
        .await
        .unwrap(),
    );
    let context_file = dir.join("AGENTS.md");
    let context_files = if context_file.is_file() {
        vec![context_file]
    } else {
        Vec::new()
    };
    let config = Arc::new(MinimalConfig {
        user: UserConfig {
            layer: ConfigLayer {
                origin: "user".into(),
                settings: Some(json!({})),
                ..Default::default()
            },
            context_files,
        },
    });
    let mut builder = Axo::builder(models, Arc::new(JsonlStore::new(dir.join("sessions"))))
        .config(config)
        .cache_dir(dir.join("cache"));
    if let Some(factory) = driver {
        builder = builder.driver(factory).unwrap();
    }
    builder.build()
}

fn echo_tool_factory(
    schema: Value,
    output_schema: Value,
    seen_call_ids: Arc<Mutex<Vec<String>>>,
) -> HostTool {
    HostTool::direct(Arc::new(move |_tools| {
        Arc::new(EchoStructuredTool {
            schema: schema.clone(),
            output_schema: output_schema.clone(),
            seen_call_ids: Arc::clone(&seen_call_ids),
        })
    }))
}

async fn make_driven_session(
    dir: &Path,
    extra_tools: Vec<HostTool>,
    modes: Vec<ModeSpec>,
) -> (Arc<Session>, std::path::PathBuf) {
    let work = dir.join("work");
    std::fs::create_dir_all(&work).unwrap();
    std::fs::write(
        dir.join("AGENTS.md"),
        "Always consult the session guide before mutating files.\n",
    )
    .unwrap();
    let axo = make_test_axo(dir, None).await;
    let mut opts = SessionOptions {
        cwd: work.clone(),
        backend: Some(SessionBackend::Driven),
        model: None,
        project_access: Some(ProjectAccess::Trust),
        exec_env: Some(Arc::new(StaticEnv::host())),
        ..Default::default()
    };
    opts.host.tools = extra_tools;
    opts.host.definitions.modes = modes;
    let session = Arc::new(axo.create_session(opts).await.unwrap());
    (session, work)
}

fn parse_sse_jsonrpc(body: &str) -> Vec<Value> {
    let mut messages = Vec::new();
    for line in body.lines() {
        let Some(data) = line.strip_prefix("data:") else {
            continue;
        };
        let trimmed = data.trim();
        if trimmed.is_empty() {
            continue;
        }
        messages.push(serde_json::from_str(trimmed).expect("valid JSON-RPC in SSE data"));
    }
    messages
}

async fn post_mcp(
    client: &reqwest::Client,
    url: &str,
    token: Option<&str>,
    session_id: Option<&str>,
    payload: Value,
) -> (reqwest::StatusCode, Option<String>, Vec<Value>) {
    let mut req = client
        .post(url)
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream");
    if let Some(token) = token {
        req = req.header("authorization", format!("Bearer {token}"));
    }
    if let Some(session_id) = session_id {
        req = req.header("mcp-session-id", session_id);
    }
    let resp = req.json(&payload).send().await.unwrap();
    let status = resp.status();
    let sid = resp
        .headers()
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let content_type = resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    let text = resp.text().await.unwrap();
    let messages = if text.trim().is_empty() {
        Vec::new()
    } else if content_type.contains("text/event-stream") {
        parse_sse_jsonrpc(&text)
    } else if content_type.contains("application/json") {
        vec![serde_json::from_str(&text).expect("valid JSON-RPC body")]
    } else {
        Vec::new()
    };
    (status, sid, messages)
}

fn init_payload(id: i64) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-11-25",
            "capabilities": {},
            "clientInfo": { "name": "test-client", "version": "0.1.0" }
        }
    })
}

#[tokio::test]
async fn streamable_http_loopback_auth_tools_and_coercion() {
    let dir = tempfile::tempdir().unwrap();
    let seen_call_ids = Arc::new(Mutex::new(Vec::new()));
    let echo_factory = echo_tool_factory(
        json!({
            "type": "object",
            "properties": {
                "config": {
                    "type": "object",
                    "properties": {
                        "count": { "type": "integer" }
                    },
                    "required": ["count"]
                },
                "items": {
                    "type": "array",
                    "items": { "type": "object" }
                },
                "rawText": { "type": "string" },
                "unionField": {
                    "anyOf": [
                        { "type": "string" },
                        { "type": "object", "properties": { "k": { "type": "string" } } }
                    ]
                }
            },
            "allOf": [
                {
                    "properties": {
                        "extra": {
                            "type": "object",
                            "properties": { "nested": { "type": "boolean" } }
                        }
                    }
                }
            ],
            "required": ["config", "items", "rawText"]
        }),
        json!({
            "type": "object",
            "properties": {
                "config": { "type": "object" },
                "items": { "type": "array" },
                "rawText": { "type": "string" },
                "unionField": {},
                "extra": { "type": "object" }
            }
        }),
        Arc::clone(&seen_call_ids),
    );

    let (session, work) = make_driven_session(dir.path(), vec![echo_factory], Vec::new()).await;
    let existing = work.join("existing.txt");
    std::fs::write(&existing, "initial content\n").unwrap();

    let server = serve_loopback(Arc::clone(&session), McpServerOptions::driven())
        .await
        .unwrap();
    let client = reqwest::Client::new();

    // 1. Auth enforcement: missing token and wrong token both get 401.
    let (status, _, _) = post_mcp(&client, server.url(), None, None, init_payload(1)).await;
    assert_eq!(status, reqwest::StatusCode::UNAUTHORIZED);

    let (status, _, _) = post_mcp(
        &client,
        server.url(),
        Some("wrong-token"),
        None,
        init_payload(1),
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::UNAUTHORIZED);

    // 2. Initialize succeeds with bearer token, returning instructions & tools.listChanged.
    let (status, session_id, msgs) = post_mcp(
        &client,
        server.url(),
        Some(server.token()),
        None,
        init_payload(1),
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::OK);
    let mcp_sid = session_id.expect("Mcp-Session-Id header returned");
    let init_result = &msgs[0]["result"];
    let instructions = init_result["instructions"]
        .as_str()
        .expect("instructions set on InitializeResult");
    assert!(
        instructions.contains("Always consult the session guide before mutating files."),
        "instructions should carry session context: {instructions}"
    );
    assert_eq!(
        init_result["capabilities"]["tools"]["listChanged"],
        json!(true)
    );

    // Send notifications/initialized
    let (status, _, _) = post_mcp(
        &client,
        server.url(),
        Some(server.token()),
        Some(&mcp_sid),
        json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::ACCEPTED);

    // 3. tools/list under driven() includes `guide`, folds guidelines, and omits outputSchema on built-ins.
    let (status, _, msgs) = post_mcp(
        &client,
        server.url(),
        Some(server.token()),
        Some(&mcp_sid),
        json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }),
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::OK);
    let tools = msgs[0]["result"]["tools"].as_array().expect("tools array");
    assert_eq!(tools[0]["name"], "guide", "guide tool is prepended first");

    for builtin in ["read", "bash", "wait", "grep", "find"] {
        let tool = tools
            .iter()
            .find(|t| t["name"] == builtin)
            .unwrap_or_else(|| panic!("expected built-in tool {builtin} in tools/list"));
        assert!(
            tool.get("outputSchema").is_none(),
            "built-in tool {builtin} must NOT declare MCP outputSchema: {tool}"
        );
    }
    let read_tool = tools.iter().find(|t| t["name"] == "read").unwrap();
    assert!(
        read_tool["description"]
            .as_str()
            .unwrap()
            .contains("Guidelines:"),
        "driven() should fold tool prompt_guidelines into description"
    );
    let echo_tool = tools
        .iter()
        .find(|t| t["name"] == "echo_structured")
        .expect("echo_structured present");
    assert!(
        echo_tool.get("outputSchema").is_some(),
        "tool with top_level_output_schema should emit MCP outputSchema"
    );

    // 4. tools/call on `guide` returns rendered guidance.
    let (status, _, msgs) = post_mcp(
        &client,
        server.url(),
        Some(server.token()),
        Some(&mcp_sid),
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "guide", "arguments": {} }
        }),
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::OK);
    let guide_result = &msgs[0]["result"];
    assert_eq!(guide_result["isError"], json!(false));
    let guide_text = guide_result["content"][0]["text"].as_str().unwrap();
    assert!(guide_text.contains("Always consult the session guide before mutating files."));

    // 5. FileLedger freshness error on `write` over unread existing file returns CallToolResult { isError: true },
    //    NOT a JSON-RPC protocol error.
    let (status, _, msgs) = post_mcp(
        &client,
        server.url(),
        Some(server.token()),
        Some(&mcp_sid),
        json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "write",
                "arguments": {
                    "path": "existing.txt",
                    "content": "overwritten\n"
                }
            }
        }),
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::OK);
    assert!(
        msgs[0].get("error").is_none(),
        "freshness failure must be a CallToolResult error, not JSON-RPC error: {}",
        msgs[0]
    );
    assert_eq!(msgs[0]["result"]["isError"], json!(true));
    assert_eq!(
        std::fs::read_to_string(&existing).unwrap(),
        "initial content\n"
    );

    // 6. Reading the file first makes subsequent `write` succeed, and `read` observes new content.
    let (status, _, msgs) = post_mcp(
        &client,
        server.url(),
        Some(server.token()),
        Some(&mcp_sid),
        json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {
                "name": "read",
                "arguments": { "path": "existing.txt" }
            }
        }),
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::OK);
    assert_eq!(msgs[0]["result"]["isError"], json!(false));
    assert!(
        msgs[0]["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("initial content")
    );

    let (status, _, msgs) = post_mcp(
        &client,
        server.url(),
        Some(server.token()),
        Some(&mcp_sid),
        json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": {
                "name": "write",
                "arguments": {
                    "path": "existing.txt",
                    "content": "updated content\n"
                }
            }
        }),
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::OK);
    assert_eq!(msgs[0]["result"]["isError"], json!(false));
    assert_eq!(
        std::fs::read_to_string(&existing).unwrap(),
        "updated content\n"
    );

    // 7. Defensive JSON coercion: stringified object & array (including allOf) parsed cleanly;
    //    string field and anyOf string union left untouched.
    let (status, _, msgs) = post_mcp(
        &client,
        server.url(),
        Some(server.token()),
        Some(&mcp_sid),
        json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "tools/call",
            "params": {
                "name": "echo_structured",
                "arguments": {
                    "config": "{\"count\": 42}",
                    "items": "[{\"k\": \"v\"}]",
                    "rawText": "{\"stay\": \"string\"}",
                    "unionField": "{\"stay\": \"union\"}",
                    "extra": "{\"nested\": true}"
                }
            }
        }),
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::OK);
    assert_eq!(msgs[0]["result"]["isError"], json!(false));
    assert_eq!(
        msgs[0]["result"]["structuredContent"],
        json!({
            "config": { "count": 42 },
            "items": [{ "k": "v" }],
            "rawText": "{\"stay\": \"string\"}",
            "unionField": "{\"stay\": \"union\"}",
            "extra": { "nested": true }
        })
    );

    server.shutdown().await;

    // 8. Verify `driver()` options omit `guide` and `router()` works when nested under `/mcp`
    //    with a non-loopback `Host` header (remote/Tailscale host scenario).
    let driver_opts = McpServerOptions::driver();
    let mounted =
        axum::Router::new().nest_service("/mcp", router(Arc::clone(&session), driver_opts));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mount_task = tokio::spawn(async move {
        let _ = axum::serve(listener, mounted).await;
    });

    let mount_url = format!("http://{addr}/mcp");
    let resp = client
        .post(&mount_url)
        .header("host", "my-host.tailnet.ts.net")
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .json(&init_payload(10))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let acp_sid = resp
        .headers()
        .get("mcp-session-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    let _ = resp.text().await.unwrap();

    let (status, _, msgs) = post_mcp(
        &client,
        &mount_url,
        None,
        Some(&acp_sid),
        json!({ "jsonrpc": "2.0", "id": 11, "method": "tools/list", "params": {} }),
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::OK);
    let acp_tools = msgs[0]["result"]["tools"].as_array().unwrap();
    assert!(
        !acp_tools.iter().any(|t| t["name"] == "guide"),
        "acp() must omit the guide tool"
    );
    let acp_read = acp_tools.iter().find(|t| t["name"] == "read").unwrap();
    assert!(
        !acp_read["description"]
            .as_str()
            .unwrap()
            .contains("Guidelines:"),
        "acp() must not fold prompt_guidelines into descriptions"
    );

    mount_task.abort();
    session.shutdown().await;
}

async fn write_jsonrpc(writer: &mut tokio::io::WriteHalf<tokio::io::DuplexStream>, msg: Value) {
    let mut line = serde_json::to_string(&msg).unwrap();
    line.push('\n');
    writer.write_all(line.as_bytes()).await.unwrap();
    writer.flush().await.unwrap();
}

async fn read_jsonrpc(
    reader: &mut BufReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>,
) -> Value {
    let mut line = String::new();
    let n = tokio::time::timeout(TEST_TIMEOUT, reader.read_line(&mut line))
        .await
        .expect("timed out reading JSON-RPC message from MCP server")
        .unwrap();
    assert!(n > 0, "unexpected EOF from MCP server");
    serde_json::from_str(line.trim()).expect("valid JSON-RPC line")
}

#[tokio::test]
async fn duplex_io_progress_cancellation_and_tool_list_changed() {
    let dir = tempfile::tempdir().unwrap();
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let was_cancelled = Arc::new(AtomicBool::new(false));
    let cancelled_notify = Arc::new(Notify::new());

    let blocking_factory = {
        let started = Arc::clone(&started);
        let release = Arc::clone(&release);
        let was_cancelled = Arc::clone(&was_cancelled);
        let cancelled_notify = Arc::clone(&cancelled_notify);
        HostTool::direct(Arc::new(move |_tools| {
            Arc::new(BlockingTool {
                schema: json!({ "type": "object", "properties": {} }),
                started: Arc::clone(&started),
                release: Arc::clone(&release),
                was_cancelled: Arc::clone(&was_cancelled),
                cancelled_notify: Arc::clone(&cancelled_notify),
            })
        }))
    };

    let plan_mode = ModeSpec {
        name: "plan".into(),
        description: "Plan mode".into(),
        body: "Write a plan.".into(),
        result: Some(ModeResult {
            schema: json!({
                "type": "object",
                "properties": { "plan": { "type": "string" } },
                "required": ["plan"]
            }),
            review: true,
            then: None,
        }),
        ..Default::default()
    };

    let (session, _work) =
        make_driven_session(dir.path(), vec![blocking_factory], vec![plan_mode]).await;

    let (client_io, server_io) = tokio::io::duplex(64 * 1024);
    let (server_read, server_write) = tokio::io::split(server_io);
    let (client_read, mut client_write) = tokio::io::split(client_io);
    let mut client_lines = BufReader::new(client_read);

    let mut opts = McpServerOptions::driven();
    opts.progress_interval = Duration::from_millis(50);

    let server_cancel = CancellationToken::new();
    let server_task = tokio::spawn(serve_io_with_cancel(
        Arc::clone(&session),
        opts,
        server_read,
        server_write,
        server_cancel.clone(),
    ));

    // Handshake
    write_jsonrpc(&mut client_write, init_payload(1)).await;
    let init_resp = read_jsonrpc(&mut client_lines).await;
    assert_eq!(init_resp["id"], json!(1));
    assert_eq!(
        init_resp["result"]["capabilities"]["tools"]["listChanged"],
        json!(true)
    );

    write_jsonrpc(
        &mut client_write,
        json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await;

    // 1. Progress heartbeat fires repeatedly while blocking tool executes with `_meta.progressToken`.
    write_jsonrpc(
        &mut client_write,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "blocker",
                "arguments": {},
                "_meta": { "progressToken": "prog-42" }
            }
        }),
    )
    .await;

    let mut progress_values = Vec::new();
    while progress_values.len() < 2 {
        let msg = read_jsonrpc(&mut client_lines).await;
        assert_eq!(
            msg["method"], "notifications/progress",
            "expected progress notification while blocker is waiting, got {msg}"
        );
        assert_eq!(msg["params"]["progressToken"], "prog-42");
        progress_values.push(msg["params"]["progress"].as_f64().unwrap());
    }
    assert!(
        progress_values[1] > progress_values[0],
        "progress must strictly increase: {progress_values:?}"
    );

    // Release the blocker and drain any queued progress notifications until response id=2 arrives.
    release.notify_waiters();
    loop {
        let msg = read_jsonrpc(&mut client_lines).await;
        if msg.get("id") == Some(&json!(2)) {
            assert_eq!(msg["result"]["isError"], json!(false));
            assert_eq!(msg["result"]["content"][0]["text"], "released");
            break;
        }
        assert_eq!(msg["method"], "notifications/progress");
    }

    // 2. `notifications/cancelled` cancels an in-flight blocking tool call cleanly.
    let started_fut = started.notified();
    let cancelled_fut = cancelled_notify.notified();
    write_jsonrpc(
        &mut client_write,
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "blocker", "arguments": {} }
        }),
    )
    .await;
    tokio::time::timeout(TEST_TIMEOUT, started_fut)
        .await
        .expect("blocker started");

    write_jsonrpc(
        &mut client_write,
        json!({
            "jsonrpc": "2.0",
            "method": "notifications/cancelled",
            "params": { "requestId": 3, "reason": "user aborted" }
        }),
    )
    .await;

    tokio::time::timeout(TEST_TIMEOUT, cancelled_fut)
        .await
        .expect("in-flight tool cancelled via notifications/cancelled");
    assert!(was_cancelled.load(Ordering::Acquire));

    // 3. `Session::set_mode` triggers `notifications/tools/list_changed` on the connected peer.
    session.set_mode(Some("plan")).await.unwrap();
    let list_changed = loop {
        let msg = read_jsonrpc(&mut client_lines).await;
        if msg.get("method") == Some(&json!("notifications/tools/list_changed")) {
            break msg;
        }
    };
    assert_eq!(list_changed["method"], "notifications/tools/list_changed");

    // Verify `tools/list` now exposes `yield` from the active `plan` mode.
    write_jsonrpc(
        &mut client_write,
        json!({ "jsonrpc": "2.0", "id": 4, "method": "tools/list", "params": {} }),
    )
    .await;
    let tools_resp = loop {
        let msg = read_jsonrpc(&mut client_lines).await;
        if msg.get("id") == Some(&json!(4)) {
            break msg;
        }
    };
    let tools = tools_resp["result"]["tools"].as_array().unwrap();
    assert!(
        tools.iter().any(|t| t["name"] == "yield"),
        "expected yield tool after entering plan mode"
    );

    // Clean shutdown on client EOF.
    drop(client_write);
    drop(client_lines);
    tokio::time::timeout(TEST_TIMEOUT, server_task)
        .await
        .expect("server exits cleanly on client EOF")
        .unwrap()
        .unwrap();
    session.shutdown().await;
}

struct McpDriver {
    server: Mutex<Option<axo_mcp::server::LoopbackMcpServer>>,
}

#[async_trait]
impl SessionDriver for McpDriver {
    fn capabilities(&self) -> SessionCapabilities {
        SessionCapabilities::default()
    }

    async fn run(
        &self,
        _run: Arc<DriverRun>,
        _input: Vec<QueuedMessage>,
        _cancel: RunCancel,
    ) -> Result<RunOutcome, AxoError> {
        Ok(RunOutcome::Done)
    }

    async fn shutdown(&self) {
        let server = self.server.lock().unwrap().take();
        if let Some(server) = server {
            server.shutdown().await;
        }
    }
}

struct McpDriverFactory {
    endpoint: Arc<Mutex<Option<(String, String)>>>,
    call_id: String,
}

#[async_trait]
impl SessionDriverFactory for McpDriverFactory {
    fn id(&self) -> &str {
        "fake-acp"
    }

    fn display_name(&self) -> &str {
        "Fake ACP"
    }

    fn models(&self) -> Vec<DriverModel> {
        vec![DriverModel {
            driver: "fake-acp".into(),
            id: "demo".into(),
            name: "Demo".into(),
            context_window: Some(64_000),
            thinking_levels: Vec::new(),
        }]
    }

    async fn create(&self, cx: DriverInitContext) -> Result<Arc<dyn SessionDriver>, AxoError> {
        let mut opts = McpServerOptions::driver();
        opts.call_id_resolver = Some(Arc::new(StaticCallIdResolver {
            id: self.call_id.clone(),
        }));
        let server = serve_loopback(Arc::new(cx), opts)
            .await
            .map_err(|err| AxoError::InvalidInput(err.to_string()))?;
        *self.endpoint.lock().unwrap() = Some((server.url().to_owned(), server.token().to_owned()));
        Ok(Arc::new(McpDriver {
            server: Mutex::new(Some(server)),
        }))
    }

    async fn resume(
        &self,
        cx: DriverInitContext,
        _saved_state: Option<Value>,
    ) -> Result<Arc<dyn SessionDriver>, AxoError> {
        self.create(cx).await
    }
}

#[tokio::test]
async fn driver_init_context_target_and_call_id_resolver() {
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().join("work");
    std::fs::create_dir_all(&work).unwrap();

    let seen_call_ids = Arc::new(Mutex::new(Vec::new()));
    let echo_factory = echo_tool_factory(
        json!({
            "type": "object",
            "properties": { "tag": { "type": "string" } },
            "required": ["tag"]
        }),
        json!({
            "type": "object",
            "properties": { "tag": { "type": "string" } }
        }),
        Arc::clone(&seen_call_ids),
    );
    let endpoint = Arc::new(Mutex::new(None));
    let axo = make_test_axo(
        dir.path(),
        Some(Arc::new(McpDriverFactory {
            endpoint: Arc::clone(&endpoint),
            call_id: "pretool_call_777".into(),
        })),
    )
    .await;

    let mut opts = SessionOptions {
        cwd: work,
        backend: None,
        model: Some("fake-acp/demo".into()),
        project_access: Some(ProjectAccess::Trust),
        exec_env: Some(Arc::new(StaticEnv::host())),
        ..Default::default()
    };
    opts.host.tools = vec![echo_factory];
    let session = axo.create_session(opts).await.unwrap();

    let (url, token) = endpoint
        .lock()
        .unwrap()
        .clone()
        .expect("driver started MCP");
    let client = reqwest::Client::new();
    let (status, sid, _) = post_mcp(&client, &url, Some(&token), None, init_payload(1)).await;
    assert_eq!(status, reqwest::StatusCode::OK);
    let sid = sid.unwrap();

    let (status, _, msgs) = post_mcp(
        &client,
        &url,
        Some(&token),
        Some(&sid),
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "echo_structured",
                "arguments": { "tag": "hello" }
            }
        }),
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::OK);
    assert_eq!(msgs[0]["result"]["isError"], json!(false));
    assert_eq!(
        seen_call_ids.lock().unwrap().as_slice(),
        &["pretool_call_777".to_owned()],
        "CallIdResolver must attach the exact call id onto DriverInitContext::execute_tool"
    );

    session.shutdown().await;
}

#[tokio::test]
async fn loopback_enforces_origin_and_host_headers() {
    let dir = tempfile::tempdir().unwrap();
    let (session, _work) = make_driven_session(dir.path(), Vec::new(), Vec::new()).await;
    let server = serve_loopback(Arc::clone(&session), McpServerOptions::driven())
        .await
        .unwrap();
    let client = reqwest::Client::new();

    // Browser Origin header is rejected with 403 Forbidden.
    let resp = client
        .post(server.url())
        .header("authorization", format!("Bearer {}", server.token()))
        .header("origin", "https://evil.example")
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .json(&init_payload(1))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::FORBIDDEN);

    // Non-loopback Host header is rejected with 403 Forbidden.
    let resp = client
        .post(server.url())
        .header("authorization", format!("Bearer {}", server.token()))
        .header("host", "evil.example")
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .json(&init_payload(1))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::FORBIDDEN);

    // Non-browser client without Origin and with loopback Host succeeds with 200 OK.
    let (status, _, _) = post_mcp(
        &client,
        server.url(),
        Some(server.token()),
        None,
        init_payload(1),
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::OK);

    server.shutdown().await;
    session.shutdown().await;
}

struct ClosedTarget {
    tx: tokio::sync::broadcast::Sender<Arc<axo::SessionEvent>>,
}

#[async_trait]
impl McpSessionTarget for ClosedTarget {
    fn tools_for(&self, _delivery: axo::DeliveryMode) -> Vec<axo::SessionToolInfo> {
        Vec::new()
    }
    fn guidance(&self, opts: axo::GuidanceOptions) -> axo::SessionGuidance {
        axo::SessionGuidance {
            sections: Default::default(),
            mode: None,
            delivery: opts.delivery,
            invocation: opts.invocation,
        }
    }
    fn subscribe_events(&self) -> tokio::sync::broadcast::Receiver<Arc<axo::SessionEvent>> {
        self.tx.subscribe()
    }
    async fn execute_tool(
        &self,
        _call_id: Option<String>,
        _name: String,
        _arguments: JsonMap,
        _cancel: CancellationToken,
    ) -> Result<ToolOutput, AxoError> {
        Err(AxoError::SessionClosed)
    }
}

#[tokio::test]
async fn session_closed_returns_jsonrpc_internal_error() {
    let (tx, _) = tokio::sync::broadcast::channel(4);
    let target = Arc::new(ClosedTarget { tx });
    let server = serve_loopback(target, McpServerOptions::driver())
        .await
        .unwrap();
    let client = reqwest::Client::new();
    let (status, sid, _) = post_mcp(
        &client,
        server.url(),
        Some(server.token()),
        None,
        init_payload(1),
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::OK);
    let sid = sid.unwrap();
    let (status, _, msgs) = post_mcp(
        &client,
        server.url(),
        Some(server.token()),
        Some(&sid),
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "any", "arguments": {} }
        }),
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::OK);
    assert_eq!(msgs[0]["error"]["code"], json!(-32603));
    server.shutdown().await;
}

#[tokio::test]
async fn set_layer_emits_tools_list_changed() {
    let dir = tempfile::tempdir().unwrap();
    let (session, _work) = make_driven_session(dir.path(), Vec::new(), Vec::new()).await;

    let (client_io, server_io) = tokio::io::duplex(64 * 1024);
    let (server_read, server_write) = tokio::io::split(server_io);
    let (client_read, mut client_write) = tokio::io::split(client_io);
    let mut client_lines = BufReader::new(client_read);

    let server_cancel = CancellationToken::new();
    let server_task = tokio::spawn(serve_io_with_cancel(
        Arc::clone(&session),
        McpServerOptions::driven(),
        server_read,
        server_write,
        server_cancel.clone(),
    ));

    write_jsonrpc(&mut client_write, init_payload(1)).await;
    let _ = read_jsonrpc(&mut client_lines).await;
    write_jsonrpc(
        &mut client_write,
        json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await;

    let ids = Arc::new(Mutex::new(Vec::new()));
    let mut reg = axo::Registrations::default();
    reg.tools.push(echo_tool_factory(
        json!({ "type": "object", "properties": {} }),
        json!({ "type": "object", "properties": {} }),
        ids,
    ));
    session.set_layer("ext", reg).await.unwrap();
    let notif = loop {
        let msg = read_jsonrpc(&mut client_lines).await;
        if msg.get("method") == Some(&json!("notifications/tools/list_changed")) {
            break msg;
        }
    };
    assert_eq!(notif["method"], "notifications/tools/list_changed");

    drop(client_write);
    drop(client_lines);
    tokio::time::timeout(TEST_TIMEOUT, server_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    session.shutdown().await;
}

#[tokio::test]
async fn call_id_resolver_applies_to_session_target() {
    let dir = tempfile::tempdir().unwrap();
    let seen_call_ids = Arc::new(Mutex::new(Vec::new()));
    let echo = echo_tool_factory(
        json!({ "type": "object", "properties": { "tag": { "type": "string" } } }),
        json!({ "type": "object", "properties": { "tag": { "type": "string" } } }),
        Arc::clone(&seen_call_ids),
    );
    let (session, _work) = make_driven_session(dir.path(), vec![echo], Vec::new()).await;
    let mut opts = McpServerOptions::driver();
    opts.call_id_resolver = Some(Arc::new(StaticCallIdResolver {
        id: "session_resolved_42".into(),
    }));
    let server = serve_loopback(Arc::clone(&session), opts).await.unwrap();
    let client = reqwest::Client::new();
    let (_, sid, _) = post_mcp(
        &client,
        server.url(),
        Some(server.token()),
        None,
        init_payload(1),
    )
    .await;
    let sid = sid.unwrap();
    let (status, _, msgs) = post_mcp(
        &client,
        server.url(),
        Some(server.token()),
        Some(&sid),
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "echo_structured", "arguments": { "tag": "ok" } }
        }),
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::OK);
    assert_eq!(msgs[0]["result"]["isError"], json!(false));
    assert_eq!(
        seen_call_ids.lock().unwrap().as_slice(),
        &["session_resolved_42".to_owned()]
    );
    server.shutdown().await;
    session.shutdown().await;
}

#[tokio::test]
async fn list_mcp_tools_filters_hidden_tools_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let visible = echo_tool_factory(
        json!({ "type": "object", "properties": { "tag": { "type": "string" } } }),
        json!({ "type": "object", "properties": { "tag": { "type": "string" } } }),
        Arc::clone(&seen),
    );
    let hidden_factory = echo_tool_factory(
        json!({ "type": "object", "properties": { "tag": { "type": "string" } } }),
        json!({ "type": "object", "properties": { "tag": { "type": "string" } } }),
        seen,
    );
    let hidden = axo::HostTool::hidden(Arc::new(move |st| {
        struct HiddenTool(Arc<dyn axo_agent::Tool>);
        #[async_trait::async_trait]
        impl axo_agent::Tool for HiddenTool {
            fn name(&self) -> &str {
                "mcp__secret__op"
            }
            fn description(&self) -> &str {
                "Hidden MCP operation."
            }
            fn parameters(&self) -> &serde_json::Value {
                self.0.parameters()
            }
            async fn execute(
                &self,
                cx: axo_agent::ToolContext,
            ) -> Result<axo_agent::ToolOutput, axo_agent::ToolError> {
                self.0.execute(cx).await
            }
        }
        Arc::new(HiddenTool((hidden_factory.factory)(st)))
    }))
    .with_group("secret");

    let (session, _work) = make_driven_session(dir.path(), vec![visible, hidden], Vec::new()).await;

    // Default (include_hidden_tools = false) omits hidden tools.
    let server = serve_loopback(Arc::clone(&session), McpServerOptions::driven())
        .await
        .unwrap();
    let client = reqwest::Client::new();
    let (_, sid, _) = post_mcp(
        &client,
        server.url(),
        Some(server.token()),
        None,
        init_payload(1),
    )
    .await;
    let sid = sid.unwrap();
    let (status, _, msgs) = post_mcp(
        &client,
        server.url(),
        Some(server.token()),
        Some(&sid),
        json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }),
    )
    .await;
    assert_eq!(status, reqwest::StatusCode::OK);
    let names: Vec<&str> = msgs[0]["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(names.contains(&"echo_structured"));
    assert!(!names.contains(&"mcp__secret__op"));
    let direct_srv =
        axo_mcp::SessionMcpServer::new(Arc::clone(&session), McpServerOptions::driven());
    assert!(
        rmcp::handler::server::ServerHandler::get_tool(&direct_srv, "mcp__secret__op").is_none(),
        "get_tool must filter Exposure::Hidden when include_hidden_tools is false"
    );
    server.shutdown().await;

    // Opt-in include_hidden_tools = true includes them.
    let mut opts = McpServerOptions::driven();
    opts.include_hidden_tools = true;
    let direct_srv2 = axo_mcp::SessionMcpServer::new(Arc::clone(&session), opts.clone());
    assert!(
        rmcp::handler::server::ServerHandler::get_tool(&direct_srv2, "mcp__secret__op").is_some(),
        "get_tool must expose Exposure::Hidden when include_hidden_tools is true"
    );
    let server2 = serve_loopback(Arc::clone(&session), opts).await.unwrap();
    let (_, sid2, _) = post_mcp(
        &client,
        server2.url(),
        Some(server2.token()),
        None,
        init_payload(1),
    )
    .await;
    let sid2 = sid2.unwrap();
    let (status2, _, msgs2) = post_mcp(
        &client,
        server2.url(),
        Some(server2.token()),
        Some(&sid2),
        json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }),
    )
    .await;
    assert_eq!(status2, reqwest::StatusCode::OK);
    let names2: Vec<&str> = msgs2[0]["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(names2.contains(&"mcp__secret__op"));
    server2.shutdown().await;
    session.shutdown().await;
}
