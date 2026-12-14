//! A deterministic [`Streamer`] that replays scripted turns, for tests.

use std::collections::{HashMap, VecDeque};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Mutex;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use futures::StreamExt;
use futures::stream::{self, BoxStream};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::api::{ABORTED, ProviderStream, ProviderStreamRequest, SimpleStreamOptions, Streamer};
use crate::auth::provider::Provider;
use crate::event::AssistantEvent;
use crate::model::{ApiKind, Compat, Cost, InputKind, Model};
use crate::models::Models;
use crate::transcript::Transcript;
use crate::types::{
    AssistantBlock, AssistantMessage, ServiceTier, StopReason, ToolCall, Usage, now_ms,
};

/// `streamer` (such as a [`ScriptedApi`]) as a provider's own stream.
pub fn scripted_stream(
    streamer: std::sync::Arc<dyn Streamer>,
) -> std::sync::Arc<dyn ProviderStream> {
    std::sync::Arc::new(Scripted(streamer))
}

struct Scripted(std::sync::Arc<dyn Streamer>);

impl ProviderStream for Scripted {
    fn stream(
        &self,
        model: &Model,
        transcript: Transcript,
        request: ProviderStreamRequest,
        cancel: CancellationToken,
    ) -> BoxStream<'static, AssistantEvent> {
        self.0.stream(model, transcript, request.options, cancel)
    }
}

/// Answers every model `models` lists now from `streamer` instead of the network: each
/// provider is registered again as a keyless runtime provider (owner `script`) with the
/// same models and `streamer` as its stream. A registration hides later `Models::reload`
/// changes to its provider; `Models::unregister` it and call this again to pick them up.
pub fn serve_scripted(models: &Models, streamer: std::sync::Arc<dyn Streamer>) {
    let mut providers: HashMap<String, Vec<Model>> = HashMap::new();
    for model in models.all().iter() {
        providers
            .entry(model.provider.clone())
            .or_default()
            .push(Model::clone(model));
    }
    for (id, models_) in providers {
        let provider = Provider {
            id,
            models: models_,
            env: Vec::new(),
            requires_key: false,
            oauth_only: false,
            request_metadata_keys: Vec::new(),
            login: None,
            rewrite: None,
            transport: None,
            stream: Some(scripted_stream(streamer.clone())),
            list_models: None,
            usage: None,
        };
        models
            .register("script", provider)
            .expect("listed models are valid");
    }
}

/// A keyless model with stable limits for deterministic scripted sessions.
pub fn scripted_model() -> Model {
    fixture_model(
        "scripted",
        "scripted-model",
        "Scripted",
        ApiKind::AnthropicMessages,
        String::new(),
        100_000,
    )
}

/// Shared model defaults for scripted sessions and HTTP adapter fixtures.
pub fn fixture_model(
    provider: &str,
    id: &str,
    name: &str,
    api: ApiKind,
    base_url: String,
    context_window: u64,
) -> Model {
    Model {
        prompt_cache: None,
        tool_changes: None,
        rank: None,
        label: None,
        id: id.into(),
        name: name.into(),
        api,
        provider: provider.into(),
        base_url,
        reasoning: false,
        provider_options: None,
        thinking_level_map: None,
        input: vec![InputKind::Text],
        cost: Some(Cost::default()),
        service_tiers: Default::default(),
        context_window,
        max_tokens: 4096,
        compat: Compat::default(),
    }
}

/// One scripted response.
#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)] // test scripts are tiny; boxing would only add noise at call sites
pub enum ScriptedTurn {
    /// Stream this message block by block, then `Done` with its stop reason.
    Reply(AssistantMessage),
    /// `Start`, then `Error` with `StopReason::Error` and this error message.
    Error(String),
    /// `Start`, a text block with one `"partial"` delta, then wait for cancellation and end
    /// with `Error` / `StopReason::Aborted`, keeping the partial text.
    HangUntilCancel,
    /// Stream this message's blocks like `Reply`, then wait for cancellation and end with
    /// `Error` / `StopReason::Aborted`, keeping the streamed blocks.
    HangAfter(AssistantMessage),
}

/// One request captured by [`ScriptedApi`].
#[derive(Debug, Clone)]
pub struct RecordedRequest {
    pub model: Model,
    pub transcript: Transcript,
    pub options: SimpleStreamOptions,
}

/// Replays [`ScriptedTurn`]s in order, one per `stream` call, and records every request's
/// transcript. Running out of turns behaves as `ScriptedTurn::Error("script exhausted")`.
#[derive(Debug, Default)]
pub struct ScriptedApi {
    turns: Mutex<VecDeque<ScriptedTurn>>,
    lanes: Mutex<HashMap<String, VecDeque<ScriptedTurn>>>,
    requests: Mutex<Vec<RecordedRequest>>,
}

impl ScriptedApi {
    pub fn new(turns: Vec<ScriptedTurn>) -> Self {
        Self {
            turns: Mutex::new(turns.into()),
            lanes: Mutex::new(HashMap::new()),
            requests: Mutex::new(Vec::new()),
        }
    }

    /// Serves `turns`, in order, to requests for model id `model_id` only; requests for
    /// other models keep using the shared queue. A lane that runs out behaves as
    /// `ScriptedTurn::Error("script exhausted")`.
    pub fn lane(&self, model_id: &str, turns: Vec<ScriptedTurn>) {
        self.lanes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(model_id.to_owned())
            .or_default()
            .extend(turns);
    }

    /// Complete requests, including the actual model and options, in call order.
    pub fn requests(&self) -> Vec<RecordedRequest> {
        self.requests
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

/// Read a JSON HTTP request from a finite test-server connection.
pub fn read_http_request(stream: &mut TcpStream) -> serde_json::Value {
    read_http_request_parts(stream).1
}

/// Read an HTTP request from a finite test-server connection: the head (request line and
/// headers, as text) and the JSON body.
pub fn read_http_request_parts(stream: &mut TcpStream) -> (String, serde_json::Value) {
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut bytes = Vec::new();
    let (head_end, length) = loop {
        let mut chunk = [0; 4096];
        let count = stream.read(&mut chunk).unwrap();
        assert_ne!(count, 0);
        bytes.extend_from_slice(&chunk[..count]);
        if let Some(end) = bytes.windows(4).position(|window| window == b"\r\n\r\n") {
            let headers = std::str::from_utf8(&bytes[..end]).unwrap();
            let length = headers
                .lines()
                .find_map(|line| {
                    let (key, value) = line.split_once(':')?;
                    key.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().unwrap())
                })
                .unwrap();
            break (end, length);
        }
    };
    let body_start = head_end + 4;
    while bytes.len() < body_start + length {
        let mut chunk = [0; 4096];
        let count = stream.read(&mut chunk).unwrap();
        assert_ne!(count, 0);
        bytes.extend_from_slice(&chunk[..count]);
    }
    (
        String::from_utf8(bytes[..head_end].to_vec()).unwrap(),
        serde_json::from_slice(&bytes[body_start..body_start + length]).unwrap(),
    )
}

/// A complete HTTP response whose body is `frames` as server-sent `data:` events, closed
/// by `data: [DONE]` when `done`. For [`serve_http`].
pub fn sse_response(frames: &[Value], done: bool) -> String {
    let body: String = frames
        .iter()
        .map(|frame| format!("data: {frame}\n\n"))
        .chain(done.then(|| "data: [DONE]\n\n".to_owned()))
        .collect();
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

/// Serve a finite sequence of complete HTTP responses and capture requests in order.
pub fn serve_http(
    responses: impl ExactSizeIterator<Item = String> + Send + 'static,
) -> (String, JoinHandle<Vec<(String, Value)>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let count = responses.len();
    let thread = std::thread::spawn(move || {
        responses
            .enumerate()
            .map(|(index, response)| {
                let ordinal = index + 1;
                let deadline = Instant::now() + Duration::from_secs(10);
                let mut stream = loop {
                    match listener.accept() {
                        Ok((stream, _)) => break stream,
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            assert!(
                                Instant::now() < deadline,
                                "timed out waiting for provider request {ordinal}/{count}"
                            );
                            std::thread::sleep(Duration::from_millis(10));
                        }
                        Err(error) => panic!("accept failed: {error}"),
                    }
                };
                stream.set_nonblocking(false).unwrap();
                let request = read_http_request_parts(&mut stream);
                stream.write_all(response.as_bytes()).unwrap();
                request
            })
            .collect()
    });
    (url, thread)
}

/// Iterate over the trimmed values of a header in capture order.
pub fn http_header_values<'a, 'n>(
    head: &'a str,
    name: &'n str,
) -> impl Iterator<Item = &'a str> + use<'a, 'n> {
    head.lines()
        .filter_map(|line| line.split_once(':'))
        .filter(move |(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.trim())
}

impl Streamer for ScriptedApi {
    fn stream(
        &self,
        model: &Model,
        transcript: Transcript,
        opts: SimpleStreamOptions,
        cancel: CancellationToken,
    ) -> BoxStream<'static, AssistantEvent> {
        self.requests
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(RecordedRequest {
                model: model.clone(),
                transcript,
                options: opts,
            });
        let lane_turn = self
            .lanes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_mut(&model.id)
            .map(VecDeque::pop_front);
        let turn = lane_turn
            .unwrap_or_else(|| {
                self.turns
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .pop_front()
            })
            .unwrap_or_else(|| ScriptedTurn::Error("script exhausted".into()));

        match turn {
            ScriptedTurn::Reply(mut message) => {
                message.api = model.api;
                message.provider = model.provider.clone();
                message.model = model.id.clone();
                stream::iter(reply_events(message)).boxed()
            }
            ScriptedTurn::HangAfter(mut message) => {
                message.api = model.api;
                message.provider = model.provider.clone();
                message.model = model.id.clone();
                let mut events = reply_events(message.clone());
                events.pop(); // `Done`
                message.stop_reason = StopReason::Aborted;
                message.error_message = Some(ABORTED.into());
                let aborted = stream::once(async move {
                    cancel.cancelled().await;
                    AssistantEvent::Error {
                        reason: StopReason::Aborted,
                        message,
                    }
                });
                stream::iter(events).chain(aborted).boxed()
            }
            ScriptedTurn::Error(error) => {
                let partial = AssistantMessage::empty(model);
                let mut message = partial.clone();
                message.stop_reason = StopReason::Error;
                message.error_message = Some(error);
                stream::iter([
                    AssistantEvent::Start { partial },
                    AssistantEvent::Error {
                        reason: StopReason::Error,
                        message,
                    },
                ])
                .boxed()
            }
            ScriptedTurn::HangUntilCancel => {
                let partial = AssistantMessage::empty(model);
                let mut message = partial.clone();
                message.content.push(AssistantBlock::Text {
                    text: "partial".into(),
                    text_signature: None,
                });
                message.stop_reason = StopReason::Aborted;
                message.error_message = Some(ABORTED.into());
                let prefix = stream::iter([
                    AssistantEvent::Start { partial },
                    AssistantEvent::TextStart { content_index: 0 },
                    AssistantEvent::TextDelta {
                        content_index: 0,
                        delta: "partial".into(),
                    },
                ]);
                let aborted = stream::once(async move {
                    cancel.cancelled().await;
                    AssistantEvent::Error {
                        reason: StopReason::Aborted,
                        message,
                    }
                });
                prefix.chain(aborted).boxed()
            }
        }
    }
}

/// The full event sequence of a `Reply` turn.
fn reply_events(message: AssistantMessage) -> Vec<AssistantEvent> {
    let mut partial = message.clone();
    partial.content.clear();
    let mut events = vec![AssistantEvent::Start { partial }];
    for (content_index, block) in message.content.iter().enumerate() {
        match block {
            AssistantBlock::Text { text, .. } => {
                events.push(AssistantEvent::TextStart { content_index });
                for delta in halves(text) {
                    events.push(AssistantEvent::TextDelta {
                        content_index,
                        delta: delta.to_owned(),
                    });
                }
                events.push(AssistantEvent::TextEnd {
                    content_index,
                    block: block.clone(),
                });
            }
            AssistantBlock::Thinking { thinking, .. } => {
                events.push(AssistantEvent::ThinkingStart { content_index });
                for delta in halves(thinking) {
                    events.push(AssistantEvent::ThinkingDelta {
                        content_index,
                        delta: delta.to_owned(),
                    });
                }
                events.push(AssistantEvent::ThinkingEnd {
                    content_index,
                    block: block.clone(),
                });
            }
            AssistantBlock::ToolCall(call) => {
                events.push(AssistantEvent::ToolCallStart {
                    content_index,
                    id: call.id.clone(),
                    name: call.name.clone(),
                });
                events.push(AssistantEvent::ToolCallDelta {
                    content_index,
                    delta: serde_json::to_string(&call.arguments)
                        .expect("a JSON map always serializes"),
                });
                events.push(AssistantEvent::ToolCallEnd {
                    content_index,
                    block: block.clone(),
                });
            }
        }
    }
    let reason = message.stop_reason;
    events.push(match reason {
        StopReason::Error | StopReason::Aborted => AssistantEvent::Error { reason, message },
        _ => AssistantEvent::Done { reason, message },
    });
    events
}

/// Split `text` in two at the first char boundary at or after its middle byte.
fn halves(text: &str) -> [&str; 2] {
    let mut mid = text.len() / 2;
    while !text.is_char_boundary(mid) {
        mid += 1;
    }
    let (head, tail) = text.split_at(mid);
    [head, tail]
}

/// A message with these blocks and stop reason; `api`/`provider`/`model` are placeholders
/// that `ScriptedApi::stream` replaces with the requested model's.
fn scripted_message(content: Vec<AssistantBlock>, stop_reason: StopReason) -> AssistantMessage {
    AssistantMessage {
        content,
        api: ApiKind::AnthropicMessages,
        provider: "scripted".into(),
        model: "scripted".into(),
        response_model: None,
        response_id: None,
        provider_thinking_level: None,
        thinking_level: None,
        service_tier: ServiceTier::Standard,
        usage: Usage::default(),
        stop_reason,
        error_message: None,
        failure: None,
        raw_stop_reason: None,
        timestamp: now_ms(),
        duration_ms: None,
    }
}

/// A reply with one text block, stop reason `Stop`.
pub fn reply_text(text: &str) -> AssistantMessage {
    scripted_message(
        vec![AssistantBlock::Text {
            text: text.to_owned(),
            text_signature: None,
        }],
        StopReason::Stop,
    )
}

/// A reply with one tool call per `(id, name, arguments)`, stop reason `ToolUse`.
/// Non-object `arguments` become `{}`.
pub fn reply_tool_calls(calls: &[(&str, &str, Value)]) -> AssistantMessage {
    let content = calls
        .iter()
        .map(|(id, name, arguments)| {
            AssistantBlock::ToolCall(ToolCall {
                id: (*id).to_owned(),
                name: (*name).to_owned(),
                arguments: match arguments {
                    Value::Object(map) => map.clone(),
                    _ => Default::default(),
                },
                arguments_error: None,
                thought_signature: None,
            })
        })
        .collect();
    scripted_message(content, StopReason::ToolUse)
}

/// A reply with a thinking block (no replay data) followed by a text block, stop reason
/// `Stop`.
pub fn reply_thinking_then_text(thinking: &str, text: &str) -> AssistantMessage {
    scripted_message(
        vec![
            AssistantBlock::Thinking {
                thinking: thinking.to_owned(),
                replay: None,
                redacted: false,
            },
            AssistantBlock::Text {
                text: text.to_owned(),
                text_signature: None,
            },
        ],
        StopReason::Stop,
    )
}
