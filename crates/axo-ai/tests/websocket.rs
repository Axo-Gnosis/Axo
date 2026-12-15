//! The OpenAI Responses WebSocket mode against a local server: continuation, fallback to
//! HTTP, socket ownership, and the provider hooks.

use std::collections::VecDeque;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axo_ai::testing::{fixture_model, http_header_values};
use axo_ai::{
    Api, ApiKind, AssistantEvent, AssistantMessage, CacheRetention, Error, FileCredentialStore,
    Message, Model, ModelAuth, Models, ModelsConfig, ModelsOptions, ProviderRequest,
    ProviderResponse, ProviderTransport, RequestContext, RequestRewrite, ResponsesApi,
    SimpleStreamOptions, StopReason, StreamOptions, Streamer, ToolResultMessage, Transcript,
    UserBlock, UserMessage,
};
use futures::{SinkExt, StreamExt};
use reqwest::header::HeaderMap;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_util::sync::CancellationToken;

/// Every wait on the server or a request is bounded, so a hang fails the test.
const BOUND: Duration = Duration::from_secs(10);

/// What the server does with one WebSocket upgrade.
enum Conn {
    /// Answer the upgrade with this HTTP status.
    Refuse(u16),
    /// Answer each `response.create` with the next reply.
    Accept(Vec<Reply>),
}

enum Reply {
    /// Send these events; a JSON string is sent raw, so it can be invalid JSON.
    Events(Vec<Value>),
    /// Send these events, then close the socket.
    CloseAfter(Vec<Value>),
    /// Wait for the gate, then send these events.
    Gate(Arc<Notify>, Vec<Value>),
    /// Never answer.
    Hang,
}

/// What the server does with one HTTP POST; unscripted ones complete with "over http".
enum Http {
    /// This status and JSON body, asking for an immediate retry.
    Status(u16, Value),
    Hang,
    /// Complete with "over http", as unscripted ones do.
    Ok,
}

#[derive(Clone)]
struct Logged {
    headers: String,
    /// A socket's messages; a POST's single body.
    bodies: Vec<Value>,
}

#[derive(Default)]
struct Log {
    /// Every upgrade request, answered or not.
    upgrades: usize,
    /// The accepted upgrades, in order.
    sockets: Vec<Logged>,
    posts: Vec<Logged>,
    /// Server-side failures, checked when the server drops.
    errors: Vec<String>,
}

impl Log {
    fn received(&self, index: usize) -> bool {
        self.sockets
            .get(index)
            .is_some_and(|s| !s.bodies.is_empty())
    }
}

#[derive(Default)]
struct Shared {
    log: Mutex<Log>,
    changed: Notify,
    script: Mutex<VecDeque<Conn>>,
    http: Mutex<VecDeque<Http>>,
}

impl Shared {
    fn record<T>(&self, change: impl FnOnce(&mut Log) -> T) -> T {
        let result = change(&mut self.log.lock().unwrap());
        self.changed.notify_one();
        result
    }

    fn fail(&self, error: String) {
        self.record(|log| log.errors.push(error));
    }
}

struct Server {
    url: String,
    shared: Arc<Shared>,
}

impl Server {
    async fn start(script: Vec<Conn>, http: Vec<Http>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let shared = Arc::new(Shared {
            script: Mutex::new(script.into()),
            http: Mutex::new(http.into()),
            ..Default::default()
        });
        let accepting = shared.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                // A panic in a detached task would not fail the test: record it.
                let serving = tokio::spawn(serve(stream, accepting.clone()));
                let shared = accepting.clone();
                tokio::spawn(async move {
                    if let Err(error) = serving.await
                        && error.is_panic()
                    {
                        shared.fail(format!("server task panicked: {error}"));
                    }
                });
            }
        });
        Server { url, shared }
    }

    fn log<T>(&self, read: impl FnOnce(&Log) -> T) -> T {
        read(&self.shared.log.lock().unwrap())
    }

    /// Upgrade attempts and POSTs so far.
    fn counts(&self) -> (usize, usize) {
        self.log(|log| (log.upgrades, log.posts.len()))
    }

    fn sockets(&self) -> Vec<Logged> {
        self.log(|log| log.sockets.clone())
    }

    fn posts(&self) -> Vec<Logged> {
        self.log(|log| log.posts.clone())
    }

    async fn until(&self, what: &str, done: impl Fn(&Log) -> bool) {
        bounded(what, async {
            while !self.log(&done) {
                self.shared.changed.notified().await;
            }
        })
        .await;
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            let errors = self.log(|log| log.errors.clone());
            assert!(errors.is_empty(), "server errors: {errors:?}");
        }
    }
}

async fn bounded<T>(what: &str, future: impl Future<Output = T>) -> T {
    tokio::time::timeout(BOUND, future)
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {what}"))
}

// tungstenite's handshake callback returns its whole `ErrorResponse`.
#[allow(clippy::result_large_err)]
async fn serve(mut stream: TcpStream, shared: Arc<Shared>) {
    let head = match peek_head(&stream).await {
        Ok(head) => head,
        Err(error) => return shared.fail(error),
    };
    if !head.to_ascii_lowercase().contains("upgrade: websocket") {
        return post(&mut stream, head, &shared).await;
    }
    let upgrade = shared.record(|log| {
        log.upgrades += 1;
        log.upgrades - 1
    });
    let conn = shared.script.lock().unwrap().pop_front();
    let replies = match conn {
        None => return shared.fail(format!("unscripted upgrade {upgrade}")),
        Some(Conn::Refuse(status)) => {
            let _ = tokio_tungstenite::accept_hdr_async(stream, move |_: &Request, _| {
                let mut response = ErrorResponse::new(None);
                *response.status_mut() = status.try_into().unwrap();
                Err::<Response, _>(response)
            })
            .await;
            return;
        }
        Some(Conn::Accept(replies)) => replies,
    };
    let accepted =
        tokio_tungstenite::accept_hdr_async(stream, |_: &Request, mut response: Response| {
            let tag = upgrade.to_string().parse().unwrap();
            response.headers_mut().insert("x-upgrade", tag);
            Ok(response)
        })
        .await;
    let mut socket = match accepted {
        Ok(socket) => socket,
        Err(error) => return shared.fail(format!("upgrade {upgrade}: {error}")),
    };
    let index = shared.record(|log| {
        log.sockets.push(Logged {
            headers: head,
            bodies: Vec::new(),
        });
        log.sockets.len() - 1
    });
    for reply in replies {
        let message = loop {
            match socket.next().await {
                Some(Ok(WsMessage::Text(text))) => break text,
                Some(Ok(_)) => continue,
                _ => return,
            }
        };
        let message = serde_json::from_str(&message).unwrap();
        shared.record(|log| log.sockets[index].bodies.push(message));
        let (events, close) = match reply {
            Reply::Events(events) => (events, false),
            Reply::CloseAfter(events) => (events, true),
            Reply::Gate(gate, events) => {
                gate.notified().await;
                (events, false)
            }
            Reply::Hang => {
                let _ = socket.next().await;
                return;
            }
        };
        for event in events {
            let text = match event {
                Value::String(raw) => raw,
                event => event.to_string(),
            };
            let _ = socket.send(WsMessage::text(text)).await;
        }
        if close {
            let _ = socket.close(None).await;
            return;
        }
    }
    while let Some(Ok(message)) = socket.next().await {
        if let WsMessage::Text(text) = message {
            shared.fail(format!("unscripted message on socket {index}: {text}"));
        }
    }
}

/// The request head, left unread in the stream.
async fn peek_head(stream: &TcpStream) -> Result<String, String> {
    let mut buffer = vec![0; 64 * 1024];
    let peek = async {
        loop {
            let read = stream.peek(&mut buffer).await.map_err(|e| e.to_string())?;
            if read == 0 {
                return Err("connection closed before the request head".to_owned());
            }
            if let Some(end) = buffer[..read].windows(4).position(|w| w == b"\r\n\r\n") {
                return String::from_utf8(buffer[..end].to_vec()).map_err(|e| e.to_string());
            }
            if read == buffer.len() {
                return Err("request head over 64 KiB".to_owned());
            }
            tokio::task::yield_now().await;
        }
    };
    tokio::time::timeout(BOUND, peek)
        .await
        .unwrap_or_else(|_| Err("request head stalled".to_owned()))
}

fn header<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    http_header_values(head, name).next()
}

async fn post(stream: &mut TcpStream, head: String, shared: &Shared) {
    let length: usize = header(&head, "content-length").unwrap().parse().unwrap();
    let mut bytes = vec![0; head.len() + 4 + length];
    if !matches!(
        tokio::time::timeout(BOUND, stream.read_exact(&mut bytes)).await,
        Ok(Ok(_))
    ) {
        return shared.fail("POST body incomplete".to_owned());
    }
    let body = serde_json::from_slice(&bytes[head.len() + 4..]).unwrap();
    let index = shared.record(|log| {
        log.posts.push(Logged {
            headers: head,
            bodies: vec![body],
        });
        log.posts.len() - 1
    });
    let script = shared.http.lock().unwrap().pop_front();
    let (status, kind, body) = match script {
        Some(Http::Hang) => {
            // Until the client goes away.
            while matches!(stream.read(&mut [0; 4096]).await, Ok(1..)) {}
            return;
        }
        Some(Http::Status(status, body)) => (status, "application/json", body.to_string()),
        None | Some(Http::Ok) => {
            let sse = text_reply("resp_http", "over http")
                .iter()
                .map(|event| format!("data: {event}\n\n"))
                .collect();
            (200, "text/event-stream", sse)
        }
    };
    let response = format!(
        "HTTP/1.1 {status} Scripted\r\ncontent-type: {kind}\r\nretry-after-ms: 0\r\nx-post: {index}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes()).await;
}

fn text_reply(id: &str, text: &str) -> Vec<Value> {
    let item = json!({"type": "message", "id": format!("msg_{id}"), "role": "assistant",
        "content": [{"type": "output_text", "text": text}], "status": "completed"});
    vec![
        json!({"type": "response.created", "response": {"id": id}}),
        json!({"type": "response.output_item.added", "output_index": 0,
            "item": {"type": "message", "id": format!("msg_{id}"), "role": "assistant", "content": []}}),
        json!({"type": "response.output_text.delta", "output_index": 0, "delta": text}),
        json!({"type": "response.output_item.done", "output_index": 0, "item": item}),
        json!({"type": "response.completed", "response": {"id": id, "status": "completed"}}),
    ]
}

fn call_reply(id: &str) -> Vec<Value> {
    let arguments = r#"{"text":"hi"}"#;
    let reasoning =
        json!({"type": "reasoning", "id": "rs_1", "summary": [], "encrypted_content": "sealed"});
    vec![
        json!({"type": "response.created", "response": {"id": id}}),
        json!({"type": "response.output_item.added", "output_index": 0, "item": reasoning}),
        json!({"type": "response.output_item.done", "output_index": 0, "item": reasoning}),
        json!({"type": "response.output_item.added", "output_index": 1, "item":
            {"type": "function_call", "id": "fc_1", "call_id": "call_1", "name": "echo", "arguments": ""}}),
        json!({"type": "response.function_call_arguments.delta", "output_index": 1, "delta": arguments}),
        json!({"type": "response.output_item.done", "output_index": 1, "item":
            {"type": "function_call", "id": "fc_1", "call_id": "call_1", "name": "echo",
             "arguments": arguments, "status": "completed"}}),
        json!({"type": "response.completed", "response": {"id": id, "status": "completed"}}),
    ]
}

fn limit() -> Value {
    json!({"type": "error", "code": "websocket_connection_limit_reached"})
}

fn model(server: &Server) -> Model {
    let url = server.url.clone();
    let mut model = fixture_model(
        "lab",
        "gpt-test",
        "GPT",
        ApiKind::OpenAiResponses,
        url,
        200_000,
    );
    model.compat.websocket = Some(true);
    model
}

fn user(text: &str) -> Message {
    Message::User(UserMessage {
        content: vec![UserBlock::Text { text: text.into() }],
        timestamp: 0,
    })
}

/// The first turn's reply followed by its tool result.
fn tool_history(first: &AssistantMessage) -> Vec<Message> {
    let result = Message::ToolResult(ToolResultMessage {
        tool_call_id: "call_1|fc_1".into(),
        tool_name: "echo".into(),
        content: vec![UserBlock::Text { text: "hi".into() }],
        details: None,
        is_error: false,
        timestamp: 0,
        duration_ms: None,
    });
    vec![user("go"), Message::Assistant(first.clone()), result]
}

/// The reply followed by a new user turn.
fn follow_up(reply: &AssistantMessage) -> Vec<Message> {
    vec![user("go"), Message::Assistant(reply.clone()), user("more")]
}

fn options(key: &str) -> StreamOptions {
    StreamOptions {
        simple: SimpleStreamOptions {
            session_id: Some("session".into()),
            ..Default::default()
        },
        auth: ModelAuth {
            api_key: Some(key.into()),
            ..Default::default()
        },
        ..Default::default()
    }
}

fn terminal(events: Vec<AssistantEvent>) -> AssistantMessage {
    match events.into_iter().last().unwrap() {
        AssistantEvent::Done { message, .. } | AssistantEvent::Error { message, .. } => message,
        event => panic!("not terminal: {event:?}"),
    }
}

/// A request running until it ends or `cancel` fires.
fn spawn_turn(
    api: &ResponsesApi,
    model: &Model,
    messages: &[Message],
    opts: StreamOptions,
    cancel: &CancellationToken,
) -> tokio::task::JoinHandle<AssistantMessage> {
    let transcript = Transcript::new(messages.to_vec());
    let events = api.stream(model, transcript, opts, cancel.clone());
    tokio::spawn(async move { terminal(events.collect().await) })
}

async fn join(running: tokio::task::JoinHandle<AssistantMessage>) -> AssistantMessage {
    bounded("the request to end", running).await.unwrap()
}

async fn turn(
    api: &ResponsesApi,
    model: &Model,
    messages: &[Message],
    opts: StreamOptions,
) -> AssistantMessage {
    join(spawn_turn(
        api,
        model,
        messages,
        opts,
        &CancellationToken::new(),
    ))
    .await
}

/// Cancels `running` once the server has seen `what`.
async fn cancel_after(
    server: &Server,
    what: impl Fn(&Log) -> bool,
    cancel: CancellationToken,
    running: tokio::task::JoinHandle<AssistantMessage>,
) {
    server.until("the request", what).await;
    cancel.cancel();
    assert_eq!(join(running).await.stop_reason, StopReason::Aborted);
}

/// What `messages` sends over HTTP (same session, socket off), as a full `response.create`.
async fn full_create(messages: &[Message], opts: StreamOptions) -> Value {
    let server = Server::start(Vec::new(), Vec::new()).await;
    let mut model = model(&server);
    model.compat.websocket = Some(false);
    turn(
        &ResponsesApi::new(reqwest::Client::new()),
        &model,
        messages,
        opts,
    )
    .await;
    let mut body = server.posts().remove(0).bodies.remove(0);
    let fields = body.as_object_mut().unwrap();
    fields.retain(|name, _| !["stream", "stream_options", "background"].contains(&name.as_str()));
    fields.insert("type".into(), json!("response.create"));
    body
}

/// `full` continuing `response_id` with only the input from `start`.
fn delta_create(mut full: Value, response_id: &str, start: usize) -> Value {
    full["input"] = json!(full["input"].as_array().unwrap()[start..]);
    full["previous_response_id"] = json!(response_id);
    full
}

/// Records every hook call in order. The rewrite tags requests with their URL scheme and an
/// account; the transport forwards HTTP attempts; `observe` names the response it saw.
#[derive(Default)]
struct Hooks {
    calls: Mutex<Vec<String>>,
    account: Mutex<String>,
    socket: Mutex<SocketRewrite>,
    http: reqwest::Client,
}

#[derive(Clone, Default)]
enum SocketRewrite {
    #[default]
    Pass,
    Fail,
    /// Signal, then never finish.
    Hang(Arc<Notify>),
}

impl Hooks {
    fn call(&self, call: String) {
        self.calls.lock().unwrap().push(call);
    }

    /// Asserts the calls since the last check.
    fn assert(&self, expected: &[&str]) {
        let calls = std::mem::take(&mut *self.calls.lock().unwrap());
        assert_eq!(calls, expected);
    }

    fn options(self: &Arc<Self>) -> StreamOptions {
        let observer = self.clone();
        StreamOptions {
            rewrite: Some(self.clone()),
            transport: Some(self.clone()),
            observe: Some(Arc::new(move |status, headers: &HeaderMap| {
                let tag = |name| headers.get(name).map(|value| value.to_str().unwrap());
                let source = match (tag("x-upgrade"), tag("x-post")) {
                    (Some(index), _) => format!("ws#{index}"),
                    (_, Some(index)) => format!("http#{index}"),
                    _ => "?".to_owned(),
                };
                observer.call(format!("observe {status} {source}"));
            })),
            ..options("key")
        }
    }
}

#[async_trait::async_trait]
impl RequestRewrite for Hooks {
    async fn rewrite(
        &self,
        _: &Model,
        mut request: ProviderRequest,
    ) -> Result<ProviderRequest, Error> {
        let scheme = request.url.split_once("://").unwrap().0.to_owned();
        self.call(format!("rewrite {scheme}"));
        let mode = self.socket.lock().unwrap().clone();
        match mode {
            _ if scheme != "ws" => {}
            SocketRewrite::Pass => {}
            SocketRewrite::Fail => return Err(Error::Config("rewrite refused".into())),
            SocketRewrite::Hang(entered) => {
                entered.notify_one();
                std::future::pending::<()>().await;
            }
        }
        let account = self.account.lock().unwrap().parse().unwrap();
        request.headers.insert("x-scheme", scheme.parse().unwrap());
        request.headers.insert("x-account", account);
        Ok(request)
    }
}

#[async_trait::async_trait]
impl ProviderTransport for Hooks {
    async fn send(
        &self,
        _: &Model,
        request: &ProviderRequest,
        context: &RequestContext,
    ) -> Result<ProviderResponse, Error> {
        let scheme = request.url.split_once("://").unwrap().0;
        self.call(format!("transport {scheme} {}", context.attempt));
        let send = self
            .http
            .post(&request.url)
            .headers(request.headers.clone());
        Ok(send.body(request.body.to_string()).send().await?.into())
    }
}

#[tokio::test]
async fn follow_ups_send_only_new_input_and_resend_a_lost_response() {
    let lost = json!({"type": "error", "error": {"code": "previous_response_not_found"}});
    let server = Server::start(
        vec![Conn::Accept(vec![
            Reply::Events(call_reply("resp_1")),
            Reply::Events(text_reply("resp_2", "done")),
            Reply::Events(vec![lost]),
            Reply::Events(text_reply("resp_3", "resent")),
        ])],
        Vec::new(),
    )
    .await;
    let api = ResponsesApi::new(reqwest::Client::new());
    let model = model(&server);
    let hooks = Arc::new(Hooks::default());
    let first = turn(&api, &model, &[user("go")], hooks.options()).await;
    assert_eq!(first.response_id.as_deref(), Some("resp_1"));
    let history = tool_history(&first);
    let second = turn(&api, &model, &history, hooks.options()).await;
    assert_eq!(second.text(), "done");
    // Each turn rewrites the socket request; only the fresh upgrade is observed, and the
    // transport never sees it.
    hooks.assert(&["rewrite ws", "observe 101 ws#0", "rewrite ws"]);

    // A response the server lost: the same socket resends everything.
    let mut lost_history = history.clone();
    lost_history.extend([Message::Assistant(second), user("more")]);
    assert_eq!(
        turn(&api, &model, &lost_history, hooks.options())
            .await
            .text(),
        "resent"
    );
    hooks.assert(&["rewrite ws"]);

    assert_eq!(server.counts(), (1, 0));
    let Logged { headers, bodies } = &server.sockets()[0];
    assert_eq!(header(headers, "authorization"), Some("Bearer key"));
    assert_eq!(header(headers, "session-id"), Some("session"));
    assert_eq!(header(headers, "x-scheme"), Some("ws"));
    assert_ne!(header(headers, "accept"), Some("text/event-stream"));
    // The wire: the HTTP body without its streaming controls, then only the new items.
    assert_eq!(bodies[0], full_create(&[user("go")], options("key")).await);
    let full = full_create(&history, options("key")).await;
    assert_eq!(bodies[1], delta_create(full, "resp_1", 3));
    let function_output =
        json!({"type": "function_call_output", "call_id": "call_1", "output": "hi"});
    assert_eq!(bodies[1]["input"], json!([function_output]));
    let full = full_create(&lost_history, options("key")).await;
    assert_eq!(bodies[2], delta_create(full.clone(), "resp_2", 5));
    assert_eq!(bodies[3], full);
}

#[tokio::test]
async fn a_changed_history_or_options_sends_everything() {
    let replies = [call_reply("resp_1"), text_reply("resp_2", "edited")]
        .into_iter()
        .chain(["dropped", "options"].map(|text| text_reply(text, text)))
        .map(Reply::Events)
        .collect();
    let server = Server::start(vec![Conn::Accept(replies)], Vec::new()).await;
    let api = ResponsesApi::new(reqwest::Client::new());
    let model = model(&server);
    let first = turn(&api, &model, &[user("go")], options("key")).await;
    let mut edited = tool_history(&first);
    edited[0] = user("went");
    let dropped = [user("go"), user("again")];
    let reply = turn(&api, &model, &edited, options("key")).await;
    assert_eq!(reply.text(), "edited");
    let reply = turn(&api, &model, &dropped, options("key")).await;
    assert_eq!(reply.text(), "dropped");
    // The last request and its reply plus a turn, at another temperature.
    let mut warmer = options("key");
    warmer.simple.temperature = Some(0.5);
    let extended = [
        dropped.to_vec(),
        vec![Message::Assistant(reply), user("more")],
    ]
    .concat();
    assert_eq!(
        turn(&api, &model, &extended, warmer.clone()).await.text(),
        "options"
    );

    let bodies = &server.sockets()[0].bodies;
    assert_eq!(bodies[1], full_create(&edited, options("key")).await);
    assert_eq!(bodies[2], full_create(&dropped, options("key")).await);
    assert_eq!(bodies[3], full_create(&extended, warmer).await);
    assert_eq!(server.counts(), (1, 0));
}

#[tokio::test]
async fn the_connection_limit_shares_one_reconnect_with_a_stale_socket() {
    let server = Server::start(
        vec![
            // Retried once; the discarded upgrade is not observed.
            Conn::Accept(vec![Reply::Events(vec![limit()])]),
            Conn::Accept(vec![Reply::CloseAfter(text_reply("resp_1", "ok"))]),
            // The server closed that one while idle: reconnect, then the limit is final.
            Conn::Accept(vec![Reply::Events(vec![limit()])]),
            // A repeated limit on a fresh session is final too.
            Conn::Accept(vec![Reply::Events(vec![limit()])]),
            Conn::Accept(vec![Reply::Events(vec![limit()])]),
        ],
        Vec::new(),
    )
    .await;
    let api = ResponsesApi::new(reqwest::Client::new());
    let model = model(&server);
    let hooks = Arc::new(Hooks::default());
    let first = turn(&api, &model, &[user("go")], hooks.options()).await;
    assert_eq!(first.text(), "ok");
    hooks.assert(&["rewrite ws", "observe 101 ws#1"]);
    let limited = |reply: AssistantMessage| {
        let code = reply.failure.unwrap().code;
        assert_eq!(code.as_deref(), Some("websocket_connection_limit_reached"));
    };
    limited(turn(&api, &model, &follow_up(&first), hooks.options()).await);
    hooks.assert(&["rewrite ws", "observe 101 ws#2"]);
    let mut other = hooks.options();
    other.simple.session_id = Some("other".into());
    limited(turn(&api, &model, &[user("go")], other).await);
    hooks.assert(&["rewrite ws", "observe 101 ws#4"]);
    assert_eq!(server.counts(), (5, 0));
}

#[tokio::test]
async fn a_refused_upgrade_sends_the_session_over_http() {
    let busy = Http::Status(503, json!({"error": {"message": "busy"}}));
    let bad = json!({"error": {"message": "bad input", "code": "invalid_value"}});
    let server = Server::start(
        vec![Conn::Refuse(400), Conn::Refuse(400)],
        vec![busy, Http::Ok, Http::Status(400, bad), Http::Hang],
    )
    .await;
    let api = ResponsesApi::new(reqwest::Client::new());
    let model = model(&server);
    let hooks = Arc::new(Hooks::default());
    // An HTTP retry is neither rewritten nor observed again.
    let reply = turn(&api, &model, &[user("go")], hooks.options()).await;
    assert_eq!(reply.text(), "over http");
    let fallback = ["rewrite ws", "rewrite http", "transport http 0"];
    hooks.assert(&[&fallback[..], &["transport http 1", "observe 200 http#1"]].concat());
    // The session stays on HTTP, though its socket request is still rewritten first.
    let reply = turn(&api, &model, &[user("go")], hooks.options()).await;
    assert_eq!(reply.error_message.as_deref(), Some("bad input"));
    let failure = reply.failure.unwrap();
    assert_eq!(
        (failure.status, failure.code.as_deref()),
        (Some(400), Some("invalid_value"))
    );
    hooks.assert(&[&fallback[..], &["observe 400 http#2"]].concat());
    // A cancelled fallback observes nothing.
    let cancel = CancellationToken::new();
    let running = spawn_turn(&api, &model, &[user("go")], hooks.options(), &cancel);
    cancel_after(&server, |log| log.posts.len() == 4, cancel, running).await;
    hooks.assert(&fallback);
    assert_eq!(server.counts(), (1, 4));
    let post = &server.posts()[0];
    assert_eq!(
        (
            post.bodies[0]["stream"].clone(),
            header(&post.headers, "x-scheme")
        ),
        (json!(true), Some("http"))
    );

    // The socket identity is the rewritten request: another account tries its own socket.
    *hooks.account.lock().unwrap() = "other".into();
    assert_eq!(
        turn(&api, &model, &[user("go")], hooks.options())
            .await
            .text(),
        "over http"
    );
    hooks.assert(&[&fallback[..], &["observe 200 http#4"]].concat());
    assert_eq!(server.counts(), (2, 5));
}

#[tokio::test]
async fn a_failed_or_cancelled_socket_rewrite_sends_nothing() {
    let reply = Reply::Events(text_reply("resp_1", "socket"));
    let server = Server::start(vec![Conn::Accept(vec![reply])], Vec::new()).await;
    let api = ResponsesApi::new(reqwest::Client::new());
    let model = model(&server);
    let hooks = Arc::new(Hooks::default());
    *hooks.socket.lock().unwrap() = SocketRewrite::Fail;
    let reply = turn(&api, &model, &[user("go")], hooks.options()).await;
    assert_eq!(reply.error_message.as_deref(), Some("rewrite refused"));
    hooks.assert(&["rewrite ws"]);

    let entered = Arc::new(Notify::new());
    *hooks.socket.lock().unwrap() = SocketRewrite::Hang(entered.clone());
    let cancel = CancellationToken::new();
    let running = spawn_turn(&api, &model, &[user("go")], hooks.options(), &cancel);
    bounded("the rewrite", entered.notified()).await;
    cancel.cancel();
    assert_eq!(join(running).await.stop_reason, StopReason::Aborted);
    hooks.assert(&["rewrite ws"]);
    assert_eq!(server.counts(), (0, 0));

    // Neither sent the session over HTTP.
    *hooks.socket.lock().unwrap() = SocketRewrite::Pass;
    assert_eq!(
        turn(&api, &model, &[user("go")], hooks.options())
            .await
            .text(),
        "socket"
    );
    assert_eq!(server.counts(), (1, 0));
}

#[tokio::test]
async fn a_close_mid_response_is_not_replayed_and_sends_the_session_over_http() {
    let server = Server::start(
        vec![
            Conn::Accept(vec![Reply::CloseAfter(call_reply("resp_1")[..2].to_vec())]),
            Conn::Accept(vec![
                Reply::Events(text_reply("resp_2", "one")),
                Reply::CloseAfter(text_reply("resp_3", "two")[..3].to_vec()),
            ]),
        ],
        Vec::new(),
    )
    .await;
    let api = ResponsesApi::new(reqwest::Client::new());
    let model = model(&server);
    let closed = |reply: AssistantMessage| {
        let message = reply.error_message.unwrap();
        assert!(
            message.contains("closed before the response completed"),
            "{message}"
        );
    };
    // On a fresh socket.
    closed(turn(&api, &model, &[user("go")], options("a")).await);
    assert_eq!(server.counts(), (1, 0));
    assert_eq!(
        turn(&api, &model, &[user("go")], options("a")).await.text(),
        "over http"
    );
    assert_eq!(server.counts(), (1, 1));
    // On a reused one, another credential's: no reconnect after delivered events.
    let first = turn(&api, &model, &[user("go")], options("b")).await;
    closed(turn(&api, &model, &follow_up(&first), options("b")).await);
    assert_eq!(server.counts(), (2, 1));
    assert_eq!(
        turn(&api, &model, &follow_up(&first), options("b"))
            .await
            .text(),
        "over http"
    );
    assert_eq!(server.counts(), (2, 2));
    // Sockets are per credential.
    let sockets = server.sockets();
    let auth = |index: usize| header(&sockets[index].headers, "authorization").unwrap();
    assert_eq!((auth(0), auth(1)), ("Bearer a", "Bearer b"));
}

#[tokio::test]
async fn error_events_and_decoder_errors_fail_after_the_upgrade_is_observed() {
    let error =
        json!({"type": "error", "error": {"code": "rate_limit_exceeded", "message": "slow down"}});
    let server = Server::start(
        vec![
            Conn::Accept(vec![Reply::Events(vec![error])]),
            Conn::Accept(vec![Reply::Events(vec![json!("not json")])]),
        ],
        Vec::new(),
    )
    .await;
    let api = ResponsesApi::new(reqwest::Client::new());
    let model = model(&server);
    let hooks = Arc::new(Hooks::default());
    let reply = turn(&api, &model, &[user("go")], hooks.options()).await;
    assert_eq!(
        reply.error_message.as_deref(),
        Some("Responses error: slow down")
    );
    assert_eq!(
        reply.failure.unwrap().code.as_deref(),
        Some("rate_limit_exceeded")
    );
    hooks.assert(&["rewrite ws", "observe 101 ws#0"]);
    let reply = turn(&api, &model, &[user("go")], hooks.options()).await;
    let message = reply.error_message.unwrap();
    assert!(message.contains("Invalid Responses SSE JSON"), "{message}");
    hooks.assert(&["rewrite ws", "observe 101 ws#1"]);
    assert_eq!(server.counts(), (2, 0));
}

#[tokio::test]
async fn cancellation_and_idle_timeout_close_the_socket_without_falling_back() {
    let server = Server::start(
        vec![
            Conn::Accept(vec![Reply::Hang]),
            Conn::Accept(vec![Reply::Hang]),
            Conn::Accept(vec![
                Reply::Events(text_reply("resp_1", "fresh")),
                Reply::Events(text_reply("resp_2", "reused")),
            ]),
        ],
        Vec::new(),
    )
    .await;
    let api = ResponsesApi::new(reqwest::Client::new());
    let model = model(&server);
    let cancel = CancellationToken::new();
    let running = spawn_turn(&api, &model, &[user("go")], options("key"), &cancel);
    cancel_after(&server, |log| log.received(0), cancel, running).await;
    let mut impatient = options("key");
    impatient.simple.idle_timeout = Some(Duration::from_millis(200));
    let reply = turn(&api, &model, &[user("go")], impatient).await;
    assert_eq!(
        reply.error_message.as_deref(),
        Some("Provider request timed out: no data for 0.2 s")
    );
    assert_eq!(server.counts(), (2, 0));

    // The next turn opens a fresh socket, and the one after reuses it.
    let fresh = turn(&api, &model, &[user("go")], options("key")).await;
    assert_eq!(fresh.text(), "fresh");
    assert_eq!(
        turn(&api, &model, &follow_up(&fresh), options("key"))
            .await
            .text(),
        "reused"
    );
    assert_eq!(server.counts(), (3, 0));
    assert_eq!(
        server.sockets()[2].bodies[1]["previous_response_id"],
        "resp_1"
    );
}

#[tokio::test]
async fn a_concurrent_one_shot_never_touches_the_owners_socket() {
    let gates = [Arc::new(Notify::new()), Arc::new(Notify::new())];
    let server = Server::start(
        vec![
            Conn::Accept(vec![
                Reply::Gate(gates[0].clone(), text_reply("resp_1", "owner")),
                Reply::Events(text_reply("resp_3", "reused")),
            ]),
            Conn::Accept(vec![Reply::Events(text_reply("resp_2", "one-shot"))]),
            Conn::Accept(vec![Reply::Gate(
                gates[1].clone(),
                text_reply("resp_4", "owner"),
            )]),
            Conn::Refuse(400),
        ],
        Vec::new(),
    )
    .await;
    let api = ResponsesApi::new(reqwest::Client::new());
    let model = model(&server);
    // Each owner is held until its session's one-shot request finishes.
    for (index, (key, one_shot)) in [("a", "one-shot"), ("b", "over http")]
        .into_iter()
        .enumerate()
    {
        let owner = spawn_turn(
            &api,
            &model,
            &[user("go")],
            options(key),
            &CancellationToken::new(),
        );
        server
            .until("the owner's request", |log| log.received(2 * index))
            .await;
        assert_eq!(
            turn(&api, &model, &[user("go")], options(key)).await.text(),
            one_shot
        );
        gates[index].notify_one();
        let owner = join(owner).await;
        assert_eq!(owner.error_message, None);
        assert_eq!(owner.text(), "owner");
        let next = turn(&api, &model, &follow_up(&owner), options(key)).await;
        assert_eq!(next.text(), ["reused", "over http"][index]);
    }
    // A successful one-shot leaves the owner its socket. A failed one makes HTTP sticky
    // even though the owner returned an idle connection.
    assert_eq!(
        server.sockets()[0].bodies[1]["previous_response_id"],
        "resp_1"
    );
    assert_eq!(server.counts(), (4, 2));
}

#[tokio::test]
async fn sockets_need_a_session_but_not_the_cache() {
    let replies = vec![
        Reply::Events(call_reply("resp_1")),
        Reply::Events(text_reply("resp_2", "done")),
    ];
    let server = Server::start(vec![Conn::Accept(replies)], Vec::new()).await;
    let api = ResponsesApi::new(reqwest::Client::new());
    let model = model(&server);
    let mut uncached = options("key");
    uncached.simple.cache_retention = CacheRetention::None;
    let first = turn(&api, &model, &[user("go")], uncached.clone()).await;
    assert_eq!(
        turn(&api, &model, &tool_history(&first), uncached)
            .await
            .text(),
        "done"
    );
    let Logged { headers, bodies } = &server.sockets()[0];
    // No cache routing: neither affinity headers nor a cache key.
    assert_eq!(header(headers, "session-id"), None);
    assert!(bodies[0].get("prompt_cache_key").is_none());
    assert_eq!(bodies[1]["previous_response_id"], "resp_1");

    let mut sessionless = options("key");
    sessionless.simple.session_id = None;
    assert_eq!(
        turn(&api, &model, &[user("go")], sessionless).await.text(),
        "over http"
    );
    assert_eq!(server.counts(), (1, 1));
}

#[tokio::test]
async fn models_upgrade_with_the_injected_client_across_reloads() {
    let replies = vec![
        Reply::Events(call_reply("resp_1")),
        Reply::Events(text_reply("resp_2", "done")),
    ];
    let server = Server::start(vec![Conn::Accept(replies)], Vec::new()).await;
    let dir = tempfile::tempdir().unwrap();
    let config = || {
        let config = json!({"providers": {"lab": {
            "api": "openai-responses", "baseUrl": server.url, "apiKey": "key",
            "models": [{"id": "gpt-test", "compat": {"websocket": true}}]
        }}});
        ModelsConfig::parse_jsonc(&config.to_string()).unwrap()
    };
    let mut injected = HeaderMap::new();
    injected.insert("x-upgrade-client", "injected".parse().unwrap());
    let websocket = reqwest::Client::builder()
        .http1_only()
        .default_headers(injected);
    let models = Models::load(ModelsOptions {
        cache_dir: None,
        extended_context: false,
        config: config(),
        credentials: Arc::new(FileCredentialStore::new(dir.path().join("auth.json"))),
        http_client: Some(reqwest::Client::new()),
        websocket_client: Some(websocket.build().unwrap()),
    })
    .await
    .unwrap();
    let stream = |messages: Vec<Message>| {
        let model = models.find("lab/gpt-test").unwrap();
        let opts = SimpleStreamOptions {
            session_id: Some("session".into()),
            ..Default::default()
        };
        let cancel = CancellationToken::new();
        let events = Streamer::stream(&models, &model, Transcript::new(messages), opts, cancel);
        async { terminal(bounded("a turn", events.collect()).await) }
    };
    let first = stream(vec![user("go")]).await;
    assert_eq!(first.error_message, None);
    // A reload keeps the adapter, and with it the session's socket.
    models.reload(config(), false).await.unwrap();
    assert_eq!(stream(tool_history(&first)).await.text(), "done");
    assert_eq!(server.counts(), (1, 0));
    let Logged { headers, bodies } = &server.sockets()[0];
    assert_eq!(header(headers, "x-upgrade-client"), Some("injected"));
    assert_eq!(bodies[1]["previous_response_id"], "resp_1");
}
