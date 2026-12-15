//! Acceptance for the extension through real Bun and the pinned pi release: a host enables
//! it, pi lists a model from its `models.json`, and requests, a tool round trip, a provider
//! failure, host logins and both credential modes go through pi's own code. Model traffic
//! reaches only a loopback server; pi runs with `PI_OFFLINE`.
//!
//! Needs `AXO_TEST_BUN=/absolute/path/to/bun` and, the first time, the npm registry to
//! install pi. Harness-less: `--list` reports the test only when `AXO_TEST_BUN` is set, so a
//! list-then-run runner (`cargo nextest`) never shows a skip as a pass; unset, a direct run
//! prints a skip. Other libtest flags are ignored.

mod common;

use std::collections::VecDeque;
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axo_ai::testing::{http_header_values, read_http_request_parts, sse_response};
use axo_ai::{
    ApiKind, AssistantBlock, AssistantEvent, AssistantMessage, DeviceCode, Error, LoginInteraction,
    LoginPrompt, LoginSelect, Message, ModelPromptCache, ReasoningReplay, SimpleStreamOptions,
    StopReason, SystemMessage, TextBlock, ThinkingLevel, ToolResultMessage, ToolSpec, Transcript,
    UserBlock, UserMessage, is_retryable_error,
};
use axo_pi::{Credentials, EXTENSION_ID, Options, PROVIDER_ID};
use serde_json::{Value, json};
use std::io::Write;

use common::{Host, base_env};

/// A loopback provider: answers each request with the next queued response and keeps what it
/// was sent. A request with nothing queued gets a 500, which the test then sees.
#[derive(Clone)]
struct Server {
    url: String,
    responses: Arc<Mutex<VecDeque<String>>>,
    requests: Arc<Mutex<Vec<(String, Value)>>>,
}

impl Server {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let server = Self {
            url: format!("http://{}", listener.local_addr().unwrap()),
            responses: Arc::default(),
            requests: Arc::default(),
        };
        let serving = server.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let request = read_http_request_parts(&mut stream);
                serving.requests.lock().unwrap().push(request);
                let response = serving.responses.lock().unwrap().pop_front();
                let response = response.unwrap_or_else(|| status(500, "", "nothing queued"));
                stream.write_all(response.as_bytes()).unwrap();
            }
        });
        server
    }

    fn queue(&self, response: String) {
        self.responses.lock().unwrap().push_back(response);
    }

    fn requests(&self) -> Vec<(String, Value)> {
        self.requests.lock().unwrap().clone()
    }
}

/// A complete JSON error response; `headers` are whole `Name: value\r\n` lines.
fn status(code: u16, headers: &str, message: &str) -> String {
    let body = json!({ "error": { "message": message } }).to_string();
    format!(
        "HTTP/1.1 {code} Lab\r\nContent-Type: application/json\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

/// One Chat Completions stream chunk.
fn chunk(delta: Value, finish: Option<&str>) -> Value {
    json!({
        "id": "chatcmpl-lab",
        "object": "chat.completion.chunk",
        "created": 1,
        "model": "m",
        "choices": [{ "index": 0, "delta": delta, "finish_reason": finish }],
        "usage": finish.map(|_| json!({ "prompt_tokens": 5, "completion_tokens": 3, "total_tokens": 8 })),
    })
}

fn text(text: &str) -> UserBlock {
    UserBlock::Text { text: text.into() }
}

/// The reply of a stream that ended with `Done`.
fn done(events: &[AssistantEvent]) -> &AssistantMessage {
    match events.last() {
        Some(AssistantEvent::Done { message, .. }) => message,
        other => panic!("expected done, got {other:?}"),
    }
}

/// Answers the login menu with `choice` and every prompt with `answer`, keeping what was asked.
struct Scripted {
    choice: &'static str,
    answer: &'static str,
    menu: Mutex<Vec<LoginSelect>>,
    prompts: Mutex<Vec<LoginPrompt>>,
}

impl Scripted {
    fn new(choice: &'static str, answer: &'static str) -> Self {
        Self {
            choice,
            answer,
            menu: Mutex::default(),
            prompts: Mutex::default(),
        }
    }
}

#[async_trait]
impl LoginInteraction for Scripted {
    async fn open_url(&self, _url: &str, _instructions: Option<&str>) {}
    async fn device_code(&self, _code: &DeviceCode) {}
    async fn prompt(&self, prompt: &LoginPrompt) -> Result<String, Error> {
        self.prompts.lock().unwrap().push(prompt.clone());
        Ok(self.answer.into())
    }
    async fn select(&self, select: &LoginSelect) -> Result<String, Error> {
        self.menu.lock().unwrap().push(select.clone());
        Ok(self.choice.into())
    }
    async fn progress(&self, _message: &str) {}
}

fn json_file(path: PathBuf) -> Value {
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    serde_json::from_str(&text).unwrap()
}

/// Whether axo lists any model of pi provider `provider`.
fn lists(host: &Host, provider: &str) -> bool {
    let prefix = format!("{provider}/");
    host.models
        .all()
        .iter()
        .any(|model| model.provider == PROVIDER_ID && model.id.starts_with(&prefix))
}

const TEST: &str = "pi_serves_models_requests_and_logins";

fn main() -> std::process::ExitCode {
    let bun = std::env::var_os("AXO_TEST_BUN");
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|arg| arg == "--list") {
        if bun.is_some() && !args.iter().any(|arg| arg == "--ignored") {
            println!("{TEST}: test");
        }
        return std::process::ExitCode::SUCCESS;
    }
    let Some(bun) = bun else {
        println!("axo-pi bridge: SKIPPED, nothing ran (set AXO_TEST_BUN=/absolute/path/to/bun)");
        return std::process::ExitCode::SUCCESS;
    };
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime")
        .block_on(pi_serves_models_requests_and_logins(PathBuf::from(bun)));
    println!("{TEST}: ok");
    std::process::ExitCode::SUCCESS
}

async fn pi_serves_models_requests_and_logins(bun: PathBuf) {
    let server = Server::start();
    let host = Host::start(&bun, |temp| {
        let mut env = base_env(&temp.join("home"), &temp.join("tmp"));
        env.insert("PI_OFFLINE".into(), "1".into());
        env
    })
    .await;

    // pi's own configuration: a provider `lab` on the loopback server with a reasoning model,
    // and a priced one whose prompt cache has a known lifetime.
    let agent = host.path("home").join(".pi/agent");
    std::fs::create_dir_all(&agent).unwrap();
    let config = json!({ "providers": { "lab": {
        "baseUrl": format!("{}/v1", server.url),
        "api": "openai-completions",
        "apiKey": "k",
        "models": [
            { "id": "m", "name": "Lab", "reasoning": true },
            { "id": "cached", "promptCache": { "short": 300 },
              "cost": { "input": 1, "output": 2, "cacheRead": 0.1, "cacheWrite": 1.25 } },
        ],
    } } });
    std::fs::write(agent.join("models.json"), config.to_string()).unwrap();

    assert!(host.write(&Options::default()));
    host.enable().await;
    let model = host.wait_model("pi/lab/m", true).await.unwrap();
    assert_eq!(model.api, ApiKind::ProviderEncoded);
    assert_eq!((model.name.as_str(), model.reasoning), ("Lab", true));
    assert!(model.cost.is_none(), "{:?}", model.cost);

    // 1. A request with a tool: pi sends it, and its reply arrives as axo events.
    server.queue(sse_response(
        &[
            chunk(
                json!({ "role": "assistant", "reasoning_content": "why" }),
                None,
            ),
            chunk(json!({ "content": "hi" }), None),
            chunk(
                json!({ "tool_calls": [{ "index": 0, "id": "call_1", "type": "function",
                    "function": { "name": "read", "arguments": "{\"path\":\"a\"}" } }] }),
                None,
            ),
            chunk(json!({}), Some("tool_calls")),
        ],
        true,
    ));
    let mut messages = vec![
        Message::System(SystemMessage {
            content: vec![TextBlock {
                text: "lab prompt".into(),
            }],
            tools_added: vec![ToolSpec {
                name: "read".into(),
                description: "Reads a file".into(),
                parameters: json!({ "type": "object", "properties": { "path": { "type": "string" } } }),
                raw_input: None,
            }],
            ..Default::default()
        }),
        Message::User(UserMessage {
            content: vec![text("read a")],
            timestamp: 1,
        }),
    ];
    let options = SimpleStreamOptions {
        thinking: ThinkingLevel::High,
        ..Default::default()
    };
    let events = host
        .stream(&model, Transcript::new(messages.clone()), options.clone())
        .await;
    let reply = done(&events).clone();
    assert!(
        matches!(events.first(), Some(AssistantEvent::Start { .. })),
        "{events:?}"
    );
    assert_eq!(reply.stop_reason, StopReason::ToolUse);
    assert_eq!(
        (reply.api, reply.provider.as_str(), reply.model.as_str()),
        (ApiKind::ProviderEncoded, PROVIDER_ID, "lab/m")
    );
    assert_eq!((reply.usage.input, reply.usage.output), (5, 3));
    assert_eq!(reply.text(), "hi");
    let [call] = reply.tool_calls().collect::<Vec<_>>()[..] else {
        panic!("expected one tool call: {reply:?}");
    };
    assert_eq!((call.id.as_str(), call.name.as_str()), ("call_1", "read"));
    assert_eq!(
        Value::Object(call.arguments.clone()),
        json!({ "path": "a" })
    );
    let thinking = reply.content.iter().find_map(|block| match block {
        AssistantBlock::Thinking {
            thinking, replay, ..
        } => Some((thinking.as_str(), replay)),
        _ => None,
    });
    let Some(("why", Some(ReasoningReplay::ProviderOwned(_)))) = thinking else {
        panic!("pi's reasoning data did not come back as provider-owned: {thinking:?}");
    };
    let (head, body) = server.requests().pop().unwrap();
    assert_eq!(
        http_header_values(&head, "authorization").collect::<Vec<_>>(),
        ["Bearer k"]
    );
    let sent = body.to_string();
    for part in ["lab prompt", "read a", "Reads a file"] {
        assert!(sent.contains(part), "{part} missing from {sent}");
    }
    assert_eq!(body["tools"][0]["function"]["name"], "read");
    assert_eq!(body["model"], "m");

    // 2. The stored reply and a tool result go back to pi, which recognises its own reply.
    let stored: AssistantMessage =
        serde_json::from_str(&serde_json::to_string(&reply).unwrap()).unwrap();
    messages.push(Message::Assistant(stored));
    messages.push(Message::ToolResult(ToolResultMessage {
        tool_call_id: "call_1".into(),
        tool_name: "read".into(),
        content: vec![text("contents of a")],
        details: None,
        is_error: false,
        timestamp: 2,
        duration_ms: None,
    }));
    server.queue(sse_response(
        &[
            chunk(json!({ "role": "assistant", "content": "done" }), None),
            chunk(json!({}), Some("stop")),
        ],
        true,
    ));
    let events = host
        .stream(&model, Transcript::new(messages.clone()), options.clone())
        .await;
    assert_eq!(done(&events).text(), "done");
    let (_, body) = server.requests().pop().unwrap();
    let sent = body["messages"].as_array().unwrap();
    let assistant = sent.iter().find(|m| m["role"] == "assistant").unwrap();
    assert_eq!(assistant["tool_calls"][0]["id"], "call_1");
    assert_eq!(assistant["reasoning_content"], "why", "{assistant}");
    let result = sent.iter().find(|m| m["role"] == "tool").unwrap();
    assert_eq!(result["tool_call_id"], "call_1");
    assert!(result.to_string().contains("contents of a"));

    // 3. A provider failure: pi makes one attempt and axo gets what it needs to retry.
    server.queue(status(429, "retry-after: 7\r\n", "slow down"));
    let events = host
        .stream(&model, Transcript::new(messages), options)
        .await;
    let [AssistantEvent::Error { message, .. }] = &events[..] else {
        panic!("expected one error event, got {events:?}");
    };
    let failure = message.failure.clone().unwrap();
    assert_eq!(
        (failure.status, failure.retry_after_ms),
        (Some(429), Some(7000))
    );
    assert!(is_retryable_error(message), "{message:?}");
    assert_eq!(server.requests().len(), 3, "pi retried on its own");

    // A cache refresh: pi's one-token replay where the cache lifetime is known, and a refusal
    // axo reads as "this model cannot be warmed" where it is not.
    let cached = host.models.find("pi/lab/cached").unwrap();
    assert_eq!(cached.cost.as_ref().map(|cost| cost.input), Some(1.0));
    assert_eq!(
        cached.prompt_cache,
        Some(ModelPromptCache {
            short: Some(300),
            long: None,
            warm: true,
        })
    );
    let warm = SimpleStreamOptions {
        warm: true,
        ..Default::default()
    };
    let prompt = || {
        Transcript::new(vec![Message::User(UserMessage {
            content: vec![text("hello")],
            timestamp: 3,
        })])
    };
    server.queue(sse_response(
        &[
            chunk(json!({ "role": "assistant", "content": "h" }), None),
            chunk(json!({}), Some("length")),
        ],
        true,
    ));
    let events = host.stream(&cached, prompt(), warm.clone()).await;
    assert_eq!(done(&events).stop_reason, StopReason::Length);
    let (_, body) = server.requests().pop().unwrap();
    assert_eq!(body["model"], "cached");
    let cap = body.get("max_completion_tokens").or(body.get("max_tokens"));
    assert_eq!(cap, Some(&json!(1)), "{body}");
    let events = host.stream(&model, prompt(), warm).await;
    let [AssistantEvent::Error { message, .. }] = &events[..] else {
        panic!("expected one error event, got {events:?}");
    };
    assert_eq!(message.failure.as_ref().unwrap().status, Some(400));
    assert_eq!(
        server.requests().len(),
        4,
        "a refused warm reached the provider"
    );

    // 4. Signing in from the host: pi runs its own flow and keeps the key; axo keeps a marker.
    let shared_auth = agent.join("auth.json");
    let sign_in = Scripted::new("in:deepseek:api_key", "sk-test");
    host.models.login(PROVIDER_ID, &sign_in).await.unwrap();
    let menu = sign_in.menu.lock().unwrap()[0].clone();
    assert_eq!(menu.message, "pi accounts");
    let label = |id: &str| {
        menu.options
            .iter()
            .find(|o| o.id == id)
            .map(|o| o.label.as_str())
    };
    assert_eq!(
        label("in:deepseek:api_key"),
        Some("Sign in: DeepSeek (DeepSeek API key)")
    );
    assert!(label("in:openai-codex:oauth").is_some(), "{menu:?}");
    assert!(
        menu.options.iter().all(|o| !o.id.starts_with("out:")),
        "{menu:?}"
    );
    let asked = sign_in.prompts.lock().unwrap().clone();
    let [asked] = &asked[..] else {
        panic!("expected one prompt, got {asked:?}");
    };
    assert!(
        asked.secret && asked.message == "Enter DeepSeek API key",
        "{asked:?}"
    );
    assert_eq!(
        json_file(shared_auth.clone())["deepseek"],
        json!({ "type": "api_key", "key": "sk-test" })
    );
    let slot = host.models.credential_slot(PROVIDER_ID).unwrap();
    assert_eq!(
        json_file(host.path("auth.json"))[&slot],
        json!({ "type": "api_key", "key": "pi" })
    );
    host.wait_for("deepseek models", || lists(&host, "deepseek"))
        .await;

    // The same menu signs out.
    let sign_out = Scripted::new("out:deepseek", "");
    host.models.login(PROVIDER_ID, &sign_out).await.unwrap();
    let menu = sign_out.menu.lock().unwrap()[0].clone();
    let offered = menu
        .options
        .iter()
        .find(|o| o.id == "out:deepseek")
        .unwrap();
    assert_eq!(offered.label, "Sign out: DeepSeek");
    assert!(json_file(shared_auth.clone()).get("deepseek").is_none());
    host.wait_for("deepseek models to go", || !lists(&host, "deepseek"))
        .await;

    // 5. Separate credentials: pi's own files are neither read nor written.
    let before = std::fs::read(&shared_auth).unwrap();
    let separate = Options {
        credentials: Credentials::Separate,
    };
    assert!(host.write(&separate));
    host.extensions.reload(EXTENSION_ID).await.unwrap();
    host.models.relist(PROVIDER_ID).unwrap();
    host.wait_model("pi/lab/m", false).await;
    let sign_in = Scripted::new("in:deepseek:api_key", "sk-own");
    host.models.login(PROVIDER_ID, &sign_in).await.unwrap();
    assert_eq!(
        json_file(host.path("data").join(EXTENSION_ID).join("auth.json"))["deepseek"]["key"],
        "sk-own"
    );
    assert_eq!(std::fs::read(&shared_auth).unwrap(), before);
    host.wait_for("deepseek models", || lists(&host, "deepseek"))
        .await;

    host.close().await;
}
