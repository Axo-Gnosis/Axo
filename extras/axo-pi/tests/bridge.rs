//! Acceptance for `Pi::start` through real Bun and the embedded helper bundle: pi lists a
//! provider from its `models.json`, and requests, a tool round trip, provider failures,
//! sign-in and sign-out, file changes, both credential modes, a lost helper and a cached
//! restart go through pi's own code. Model traffic reaches only a loopback server; pi runs
//! with `PI_OFFLINE`, and the bundle is embedded, so nothing touches the network.
//!
//! Needs `AXO_TEST_BUN=/absolute/path/to/bun`. Harness-less: `--list` reports the tests only
//! when `AXO_TEST_BUN` is set, so a list-then-run runner (`cargo nextest`) never shows a skip
//! as a pass; unset, a direct run prints a skip. A bare argument selects the tests whose
//! name contains it; other libtest flags are ignored.

mod common;

use std::collections::VecDeque;
use std::io::Write;
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axo_ai::testing::{http_header_values, read_http_request_parts, sse_response};
use axo_ai::{
    ApiKind, AssistantBlock, AssistantEvent, AssistantMessage, AuthState, CredentialSource,
    DeviceCode, Error, LoginInteraction, LoginPrompt, LoginSelect, Message, ModelPromptCache,
    ReasoningReplay, SimpleStreamOptions, StopReason, SystemMessage, TextBlock, ThinkingLevel,
    ToolResultMessage, ToolSpec, Transcript, UserBlock, UserMessage, is_retryable_error,
};
use axo_pi::{Credentials, HelperState, Method, Options, Pi};
use futures::future::BoxFuture;
use serde_json::{Value, json};

use common::Host;

/// A queued reply that holds the connection open and never answers.
const HANG: &str = "";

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
            let mut held: Vec<TcpStream> = Vec::new();
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let request = read_http_request_parts(&mut stream);
                serving.requests.lock().unwrap().push(request);
                let response = serving.responses.lock().unwrap().pop_front();
                match response.unwrap_or_else(|| status(500, "", "nothing queued")) {
                    hang if hang == HANG => held.push(stream),
                    response => {
                        // The client may be gone already (a killed helper).
                        let _ = stream.write_all(response.as_bytes());
                    }
                }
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

/// A complete one-text reply.
fn says(text: &str) -> String {
    sse_response(
        &[
            chunk(json!({ "role": "assistant", "content": text }), None),
            chunk(json!({}), Some("stop")),
        ],
        true,
    )
}

fn text(text: &str) -> UserBlock {
    UserBlock::Text { text: text.into() }
}

fn prompt(words: &str) -> Transcript {
    Transcript::new(vec![Message::User(UserMessage {
        content: vec![text(words)],
        timestamp: 3,
    })])
}

/// The reply of a stream that ended with `Done`.
fn done(events: &[AssistantEvent]) -> &AssistantMessage {
    match events.last() {
        Some(AssistantEvent::Done { message, .. }) => message,
        other => panic!("expected done, got {other:?}"),
    }
}

/// The failed reply of a stream that ended with `Error`.
fn failed(events: &[AssistantEvent]) -> &AssistantMessage {
    match events.last() {
        Some(AssistantEvent::Error { message, .. }) => message,
        other => panic!("expected an error, got {other:?}"),
    }
}

/// Answers every prompt with `answer` and every choice with an empty string, keeping what was
/// asked.
struct Scripted {
    answer: &'static str,
    prompts: Mutex<Vec<LoginPrompt>>,
    selects: Mutex<Vec<LoginSelect>>,
}

impl Scripted {
    fn new(answer: &'static str) -> Self {
        Self {
            answer,
            prompts: Mutex::default(),
            selects: Mutex::default(),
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
        self.selects.lock().unwrap().push(select.clone());
        Ok(String::new())
    }
    async fn progress(&self, _message: &str) {}
}

fn json_file(path: &Path) -> Value {
    let text = std::fs::read_to_string(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    serde_json::from_str(&text).unwrap()
}

/// A host whose pi agent directory (`<temp>/agent`, through `PI_CODING_AGENT_DIR`) has a
/// `models.json` provider `lab` on `server`: a reasoning model and a priced one whose prompt
/// cache has a known lifetime. `configure` then changes the options as in `Host::start`.
async fn lab_host(
    bun: &Path,
    server: &Server,
    configure: impl FnOnce(&Path, &mut Options),
) -> Host {
    Host::start(bun, |temp, options| {
        let agent = temp.join("agent");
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
        options
            .env
            .insert("PI_CODING_AGENT_DIR".into(), agent.into());
        configure(temp, options);
    })
    .await
}

/// The pids of the helpers running `<dir>/pi-helper.js`, found through `/proc`.
fn helper_pids(dir: &Path) -> Vec<u32> {
    let bundle = dir.join("pi-helper.js");
    let bundle = bundle.to_str().unwrap();
    std::fs::read_dir("/proc")
        .unwrap()
        .filter_map(|entry| {
            let entry = entry.ok()?;
            let pid: u32 = entry.file_name().to_str()?.parse().ok()?;
            let cmdline = std::fs::read(entry.path().join("cmdline")).ok()?;
            let cmdline = String::from_utf8_lossy(&cmdline);
            cmdline.split('\0').any(|arg| arg == bundle).then_some(pid)
        })
        .collect()
}

type Test = fn(PathBuf) -> BoxFuture<'static, ()>;

const TESTS: &[(&str, Test)] = &[
    ("lab_requests_restarts_and_cache", |bun| {
        Box::pin(lab_requests_restarts_and_cache(bun))
    }),
    ("sign_in_sign_out_and_file_changes", |bun| {
        Box::pin(sign_in_sign_out_and_file_changes(bun))
    }),
    ("environment_keys_only_when_ambient", |bun| {
        Box::pin(environment_keys_only_when_ambient(bun))
    }),
    ("shared_without_pi_creates_nothing", |bun| {
        Box::pin(shared_without_pi_creates_nothing(bun))
    }),
    ("separate_credentials_leave_pi_alone", |bun| {
        Box::pin(separate_credentials_leave_pi_alone(bun))
    }),
];

fn main() -> std::process::ExitCode {
    let bun = std::env::var_os("AXO_TEST_BUN");
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|arg| arg == "--list") {
        if bun.is_some() && !args.iter().any(|arg| arg == "--ignored") {
            for (name, _) in TESTS {
                println!("{name}: test");
            }
        }
        return std::process::ExitCode::SUCCESS;
    }
    let Some(bun) = bun else {
        println!("axo-pi bridge: SKIPPED, nothing ran (set AXO_TEST_BUN=/absolute/path/to/bun)");
        return std::process::ExitCode::SUCCESS;
    };
    let filters: Vec<&String> = args.iter().filter(|arg| !arg.starts_with('-')).collect();
    for (name, test) in TESTS {
        if !filters.is_empty() && !filters.iter().any(|filter| name.contains(filter.as_str())) {
            continue;
        }
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("tokio runtime")
            .block_on(test(PathBuf::from(&bun)));
        println!("{name}: ok");
    }
    std::process::ExitCode::SUCCESS
}

/// The published provider, requests with a tool round trip, a provider failure, cache
/// warming, a lost helper, and a restart from the cache.
async fn lab_requests_restarts_and_cache(bun: PathBuf) {
    let server = Server::start();
    let host = lab_host(&bun, &server, |_, _| {}).await;

    // `pi-lab` with pi's name for it, provider-encoded models, and a sign-in held by pi
    // that axo cannot remove.
    let info = host.wait_provider("pi-lab").await;
    assert_eq!(info.name.as_deref(), Some("lab"));
    let model = host.models.find("pi-lab/m").unwrap();
    assert_eq!(model.api, ApiKind::ProviderEncoded);
    assert_eq!((model.name.as_str(), model.reasoning), ("Lab", true));
    assert!(model.cost.is_none(), "{:?}", model.cost);
    let auth = host.models.status("pi-lab").await.unwrap();
    assert_eq!(auth.state, AuthState::SignedIn);
    assert_eq!(auth.source, Some(CredentialSource::External("pi".into())));
    assert!(!auth.actions.logout, "{auth:?}");
    let [account] = &host.pi.accounts()[..] else {
        panic!("expected one account: {:?}", host.pi.accounts());
    };
    assert_eq!(
        (account.pi_provider.as_str(), account.method, account.models),
        ("lab", Method::Config, 2)
    );
    assert!(!account.can_sign_out);

    // A request with a tool: pi sends it, and its reply arrives as axo events.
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
        (ApiKind::ProviderEncoded, "pi-lab", "m")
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

    // The stored reply and a tool result go back to pi, which recognises its own reply.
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
    server.queue(says("done"));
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

    // A provider failure: pi makes one attempt and axo gets what it needs to retry.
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

    // A cache refresh: pi's one-token replay where the cache lifetime is known, and a
    // refusal axo reads as "this model cannot be warmed" where it is not.
    let cached = host.models.find("pi-lab/cached").unwrap();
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
    server.queue(sse_response(
        &[
            chunk(json!({ "role": "assistant", "content": "h" }), None),
            chunk(json!({}), Some("length")),
        ],
        true,
    ));
    let events = host.stream(&cached, prompt("hello"), warm.clone()).await;
    assert_eq!(done(&events).stop_reason, StopReason::Length);
    let (_, body) = server.requests().pop().unwrap();
    assert_eq!(body["model"], "cached");
    let cap = body.get("max_completion_tokens").or(body.get("max_tokens"));
    assert_eq!(cap, Some(&json!(1)), "{body}");
    let events = host.stream(&model, prompt("hello"), warm).await;
    let [AssistantEvent::Error { message, .. }] = &events[..] else {
        panic!("expected one error event, got {events:?}");
    };
    assert_eq!(message.failure.as_ref().unwrap().status, Some(400));
    assert_eq!(
        server.requests().len(),
        4,
        "a refused warm reached the provider"
    );

    // Killing the helper mid-request fails that request with a retryable error; the next
    // request starts a new helper.
    let pids = helper_pids(&host.options.dir);
    assert_eq!(pids.len(), 1, "expected one helper: {pids:?}");
    server.queue(HANG.into());
    // Boxed rather than `tokio::pin!`ed so the timeout below consumes it, ending its borrow
    // of `host` before `close`.
    let mut held = Box::pin(host.stream(&model, prompt("wait"), SimpleStreamOptions::default()));
    tokio::select! {
        events = &mut held => panic!("the held request ended before the kill: {events:?}"),
        () = host.wait_for("the held request", || server.requests().len() == 5) => {}
    }
    let killed = std::process::Command::new("kill")
        .args(["-KILL", &pids[0].to_string()])
        .status()
        .unwrap();
    assert!(killed.success());
    let events = tokio::time::timeout(Duration::from_secs(30), held)
        .await
        .expect("the stream outlived its helper");
    let lost = failed(&events);
    assert_eq!(
        lost.error_message.as_deref(),
        Some("pi helper exited"),
        "{lost:?}"
    );
    assert!(is_retryable_error(lost), "{lost:?}");
    server.queue(says("back"));
    let events = host
        .stream(&model, prompt("again"), SimpleStreamOptions::default())
        .await;
    assert_eq!(done(&events).text(), "back");
    let restarted = helper_pids(&host.options.dir);
    assert!(
        restarted.len() == 1 && restarted != pids,
        "{pids:?} -> {restarted:?}"
    );

    // A live but silent helper must respect the host's idle timeout.
    server.queue(HANG.into());
    let options = SimpleStreamOptions {
        idle_timeout: Some(Duration::from_millis(500)),
        ..Default::default()
    };
    let events = tokio::time::timeout(
        Duration::from_secs(10),
        host.stream(&model, prompt("stall"), options),
    )
    .await
    .expect("pi ignored the idle timeout");
    let timeout = failed(&events);
    assert!(
        timeout
            .error_message
            .as_deref()
            .unwrap()
            .contains("timed out")
    );
    assert!(is_retryable_error(timeout));

    // After `shutdown` the providers are gone and the helper is stopped; a second start
    // over the same directory publishes `pi-lab` from its cache before the helper connects.
    host.pi.shutdown().await;
    assert!(host.provider("pi-lab").is_none());
    assert_eq!(host.pi.status().helper, HelperState::Stopped);
    let after = host.pi.sign_in_options().await.unwrap_err();
    assert!(
        matches!(&after, Error::Auth(message) if message == "pi is shut down"),
        "{after:?}"
    );
    assert!(helper_pids(&host.options.dir).is_empty());
    let again = Pi::start(&host.models, host.supervisor.clone(), host.options.clone()).unwrap();
    assert_eq!(again.status().helper, HelperState::Starting);
    assert!(again.status().set_up, "a non-empty cache reads as set up");
    assert!(host.models.find("pi-lab/m").is_some());
    assert_eq!(again.accounts().len(), 1);
    again.shutdown().await;
    host.close().await;
}

/// Signing in with pi's own flow, signing out through `Models::logout`, and a credential
/// written into pi's file by someone else.
async fn sign_in_sign_out_and_file_changes(bun: PathBuf) {
    let server = Server::start();
    let host = lab_host(&bun, &server, |_, _| {}).await;
    host.wait_provider("pi-lab").await;
    let auth = host.path("agent").join("auth.json");

    // pi offers DeepSeek by API key; signing in asks for one secret, and pi keeps it.
    let options = host.pi.sign_in_options().await.unwrap();
    let deepseek = options
        .iter()
        .find(|option| option.pi_provider == "deepseek")
        .unwrap_or_else(|| panic!("no deepseek in {options:?}"));
    assert_eq!(deepseek.name, "DeepSeek");
    assert!(
        deepseek
            .methods
            .iter()
            .any(|(method, _)| *method == Method::ApiKey),
        "{deepseek:?}"
    );
    let ui = Scripted::new("sk-test");
    host.pi
        .sign_in("deepseek", Method::ApiKey, &ui)
        .await
        .unwrap();
    let asked = ui.prompts.lock().unwrap().clone();
    let [asked] = &asked[..] else {
        panic!("expected one prompt, got {asked:?}");
    };
    assert!(
        asked.secret && asked.message == "Enter DeepSeek API key",
        "{asked:?}"
    );
    assert!(ui.selects.lock().unwrap().is_empty());
    assert_eq!(
        json_file(&auth)["deepseek"],
        json!({ "type": "api_key", "key": "sk-test" })
    );
    let info = host
        .provider("pi-deepseek")
        .expect("published before sign_in returned");
    assert_eq!(info.name.as_deref(), Some("DeepSeek"));
    let account = host
        .pi
        .accounts()
        .into_iter()
        .find(|account| account.provider == "pi-deepseek")
        .unwrap();
    assert_eq!(
        (account.method, account.can_sign_out),
        (Method::ApiKey, true)
    );
    let status = host.models.status("pi-deepseek").await.unwrap();
    assert!(status.actions.logout && status.actions.login, "{status:?}");
    let slot = host.models.credential_slot("pi-deepseek").unwrap();
    let ours = host.path("auth.json");
    assert!(
        !ours.exists() || json_file(&ours).get(&slot).is_none(),
        "axo stored a credential for pi-deepseek"
    );

    // `Models::logout` reaches pi: the key leaves pi's file and the provider goes.
    host.models.logout("pi-deepseek").await.unwrap();
    assert!(json_file(&auth).get("deepseek").is_none());
    host.wait_gone("pi-deepseek").await;

    // A credential another program writes into pi's file is published with no host call.
    let mut file = json_file(&auth);
    file["groq"] = json!({ "type": "api_key", "key": "gsk-test" });
    std::fs::write(&auth, file.to_string()).unwrap();
    host.wait_provider("pi-groq").await;
    assert!(host.provider("pi-lab").is_some());
    host.close().await;
}

/// A key only in the environment publishes nothing unless `ambient` is set.
async fn environment_keys_only_when_ambient(bun: PathBuf) {
    let server = Server::start();
    let key = |options: &mut Options| {
        options.env.insert("GROQ_API_KEY".into(), "gsk-env".into());
    };
    let host = lab_host(&bun, &server, |_, options| key(options)).await;
    host.wait_provider("pi-lab").await;
    host.pi.refresh().await.unwrap();
    assert!(host.provider("pi-groq").is_none());
    host.close().await;

    let host = lab_host(&bun, &server, |_, options| {
        key(options);
        options.ambient = true;
    })
    .await;
    host.wait_provider("pi-groq").await;
    let account = host
        .pi
        .accounts()
        .into_iter()
        .find(|account| account.provider == "pi-groq")
        .unwrap();
    assert_eq!(
        (account.method, account.can_sign_out),
        (Method::Ambient, false)
    );
    host.close().await;
}

/// Shared credentials on a machine without pi create nothing.
async fn shared_without_pi_creates_nothing(bun: PathBuf) {
    let host = Host::start(&bun, |temp, options| {
        options
            .env
            .insert("PI_CODING_AGENT_DIR".into(), temp.join("missing").into());
    })
    .await;
    host.wait_running().await;
    host.pi.refresh().await.unwrap();
    assert!(!host.pi.status().set_up);
    assert!(host.pi.accounts().is_empty());
    let options = host.pi.sign_in_options().await.unwrap();
    assert!(
        options
            .iter()
            .any(|option| option.pi_provider == "deepseek")
    );
    assert!(
        !host
            .models
            .providers()
            .iter()
            .any(|p| p.id.starts_with(axo_pi::PREFIX))
    );
    assert!(!host.path("missing").exists());
    assert!(!host.path("home").join(".pi").exists());
    host.close().await;
}

/// Separate credentials keep pi's files under `Options::dir` and leave pi's own directory
/// alone.
async fn separate_credentials_leave_pi_alone(bun: PathBuf) {
    let server = Server::start();
    let host = lab_host(&bun, &server, |_, options| {
        options.credentials = Credentials::Separate;
    })
    .await;
    let shared = host.path("agent");
    let before = snapshot(&shared);
    host.wait_running().await;
    host.pi.refresh().await.unwrap();
    assert!(host.pi.status().set_up);
    assert!(host.provider("pi-lab").is_none(), "pi's models.json read");

    host.pi
        .sign_in("pi-deepseek", Method::ApiKey, &Scripted::new("sk-own"))
        .await
        .unwrap();
    assert_eq!(
        json_file(&host.options.dir.join("auth.json"))["deepseek"]["key"],
        "sk-own"
    );
    assert!(host.provider("pi-deepseek").is_some());
    assert_eq!(snapshot(&shared), before);
    host.close().await;
}

/// Every file name and its bytes in `dir`.
fn snapshot(dir: &Path) -> Vec<(String, Vec<u8>)> {
    let mut files: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let name = entry.file_name().to_string_lossy().into_owned();
            (name, std::fs::read(entry.path()).unwrap_or_default())
        })
        .collect();
    files.sort();
    files
}
