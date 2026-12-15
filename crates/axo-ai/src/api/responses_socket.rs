//! The OpenAI Responses WebSocket mode (`compat.websocket`): one socket per session and
//! credential, kept between requests. The server keeps each socket's last response in
//! memory, so a request that only appends to the previous request and its response sends
//! `previous_response_id` and the new input items instead of the whole conversation.
//!
//! Port of pi `openai-codex-responses.ts` (socket cache, continuation, fallback) with omp
//! `openai-responses-session.ts`'s body handling. The adapter decodes the socket's events
//! exactly as SSE `data`, and sends over HTTP whenever the socket cannot be used before the
//! first event.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use reqwest::header::{ACCEPT, CONTENT_LENGTH, CONTENT_TYPE, HeaderMap};
use reqwest_websocket::{Message, Upgrade, WebSocket};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::ProviderRequest;
use super::http::idle_error;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
/// pi `CACHED_WEBSOCKET_IDLE_TTL_MS`: an idle socket is closed after this.
const IDLE_TTL: Duration = Duration::from_secs(5 * 60);
/// The server closes a socket at 60 minutes, mid-response or not; reuse stops well before.
const MAX_AGE: Duration = Duration::from_secs(45 * 60);
/// HTTP streaming controls, dropped from `response.create` (omp).
const HTTP_FIELDS: [&str; 3] = ["stream", "stream_options", "background"];
/// [`HTTP_FIELDS`] and the input a delta's new items replace, so it is never cloned.
const DELTA_FIELDS: [&str; 4] = [HTTP_FIELDS[0], HTTP_FIELDS[1], HTTP_FIELDS[2], "input"];
/// Fields a follow-up may change and still continue: the input, and the output cap, which
/// clamping to the context window changes as the input grows (pi).
const PER_REQUEST_FIELDS: [&str; 3] = ["input", "previous_response_id", "max_output_tokens"];
const PREVIOUS_RESPONSE_NOT_FOUND: &str = "previous_response_not_found";
const CONNECTION_LIMIT_REACHED: &str = "websocket_connection_limit_reached";

/// A session's socket identity: the session id, URL and every request header, hashed. A
/// changed credential or header gets its own socket.
type Key = [u8; 32];

/// The sockets of one adapter instance.
pub(crate) struct Sockets {
    /// HTTP/1.1 only (`ModelsOptions::websocket_client`).
    http: reqwest::Client,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    slots: HashMap<Key, Slot>,
    /// Sessions whose socket failed; they use HTTP from then on.
    // ponytail: never pruned, one entry per failed session and credential.
    http_only: HashSet<Key>,
}

enum Slot {
    /// A request is using the session's socket.
    Busy,
    Idle(Box<Idle>),
}

struct Idle {
    socket: WebSocket,
    opened: Instant,
    since: Instant,
    last: Option<Continuation>,
}

/// What the server holds after a response, to continue from.
struct Continuation {
    /// The request body without its [`PER_REQUEST_FIELDS`].
    rest: Map<String, Value>,
    /// The request's input followed by the replay of its response: the input a follow-up
    /// must start with.
    prefix: Vec<Value>,
    response_id: String,
}

impl Sockets {
    pub(crate) fn new(http: reqwest::Client) -> Self {
        Self {
            http,
            state: Mutex::default(),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Sends `request` (a `ws://` or `wss://` URL, its headers and Responses body) over the
    /// session's socket and reads the first event. `Ok(None)`: the socket could not be used,
    /// so send over HTTP. `Err` is cancellation or an idle timeout.
    pub(crate) async fn open(
        self: &Arc<Self>,
        request: &ProviderRequest,
        session: &str,
        idle: Option<Duration>,
        cancel: &CancellationToken,
    ) -> Result<Option<Exchange>, String> {
        let Some(body) = request.body.as_object() else {
            return Ok(None);
        };
        let key = key(request, session);
        let now = Instant::now();
        let (reservation, cached) = {
            let mut state = self.state();
            if state.http_only.contains(&key) {
                return Ok(None);
            }
            // ponytail: idle sockets close on the next request, not on a timer.
            state.slots.retain(|_, slot| match slot {
                Slot::Busy => true,
                Slot::Idle(idle) => now - idle.opened < MAX_AGE && now - idle.since < IDLE_TTL,
            });
            let (cached, owns_slot) = match state.slots.insert(key, Slot::Busy) {
                Some(Slot::Idle(idle)) => (Some(idle), true),
                // Another request of this session holds the socket (still `Busy`): use a
                // one-shot one, leaving the owner's slot alone.
                Some(Slot::Busy) => (None, false),
                None => (None, true),
            };
            let reservation = Reservation {
                sockets: Arc::clone(self),
                key,
                owns_slot,
            };
            (reservation, cached)
        };
        let rest = without(body, &PER_REQUEST_FIELDS);
        let input = body
            .get("input")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let (mut socket, mut opened, mut delta) = match cached {
            Some(idle) => {
                let delta = idle.last.and_then(|last| {
                    let start = continuation(&rest, &input, &last)?;
                    Some((last.response_id, start))
                });
                (Some(idle.socket), idle.opened, delta)
            }
            None => (None, now, None),
        };
        let mut headers = None;
        let mut reconnected = false;
        loop {
            let fresh = socket.is_none();
            let mut active = match socket.take() {
                Some(socket) => socket,
                None => match self.connect(request, cancel).await {
                    Ok((socket, upgrade)) => {
                        opened = Instant::now();
                        headers = Some(upgrade);
                        socket
                    }
                    Err(Failure::Stop(message)) => return Err(message),
                    Err(Failure::Broken(reason)) => {
                        reservation.fall_back(&reason);
                        return Ok(None);
                    }
                },
            };
            let delta_input = delta
                .as_ref()
                .map(|(response_id, start)| (response_id.as_str(), &input[*start..]));
            let message = create(body, delta_input);
            let first = match exchange_first(&mut active, message, idle, cancel).await {
                Ok(first) => first,
                Err(Failure::Stop(message)) => return Err(message),
                // A reused socket may have been closed by the server while idle.
                Err(Failure::Broken(_)) if !fresh => {
                    tracing::debug!("cached Responses WebSocket closed; reconnecting");
                    (delta, reconnected) = (None, true);
                    continue;
                }
                Err(Failure::Broken(reason)) => {
                    reservation.fall_back(&reason);
                    return Ok(None);
                }
            };
            match error_code(&first).as_deref() {
                Some(PREVIOUS_RESPONSE_NOT_FOUND) if delta.is_some() => {
                    tracing::debug!("Responses WebSocket lost the previous response; resending");
                    (socket, delta) = (Some(active), None);
                    continue;
                }
                Some(CONNECTION_LIMIT_REACHED) if !reconnected => {
                    (delta, reconnected) = (None, true);
                    continue;
                }
                _ => {}
            }
            match &delta {
                Some((_, start)) => tracing::debug!(
                    items = input.len() - start,
                    of = input.len(),
                    "Responses WebSocket delta request"
                ),
                None => tracing::debug!(items = input.len(), "Responses WebSocket full request"),
            }
            return Ok(Some(Exchange {
                reservation,
                socket: active,
                opened,
                rest,
                input,
                first: Some(first),
                headers,
            }));
        }
    }

    /// Opens a socket. `Failure::Stop` is cancellation; anything else is `Broken`.
    async fn connect(
        &self,
        request: &ProviderRequest,
        cancel: &CancellationToken,
    ) -> Result<(WebSocket, HeaderMap), Failure> {
        let mut headers = request.headers.clone();
        for name in [ACCEPT, CONTENT_TYPE, CONTENT_LENGTH] {
            headers.remove(name);
        }
        let connect = async {
            let response = self
                .http
                .get(&request.url)
                .headers(headers)
                .upgrade()
                .send()
                .await
                .map_err(|error| describe(&error))?;
            let status = response.status();
            if status != reqwest::StatusCode::SWITCHING_PROTOCOLS {
                return Err(format!("upgrade refused with status {}", status.as_u16()));
            }
            let headers = response.headers().clone();
            let socket = response
                .into_websocket()
                .await
                .map_err(|error| describe(&error))?;
            Ok((socket, headers))
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(Failure::Stop(super::ABORTED.to_owned())),
            result = tokio::time::timeout(CONNECT_TIMEOUT, connect) => {
                let result = result.unwrap_or_else(|_| Err("connect timed out".to_owned()));
                if result.is_ok() {
                    tracing::debug!("Responses WebSocket connected");
                }
                result.map_err(Failure::Broken)
            }
        }
    }
}

/// A request's claim on its session, from [`Sockets::open`] until the response completes.
/// Dropping an owning reservation frees the session's slot.
struct Reservation {
    sockets: Arc<Sockets>,
    key: Key,
    /// Whether this request holds the session's slot; a one-shot socket beside a busy one
    /// does not.
    owns_slot: bool,
}

impl Reservation {
    /// Sends the session over HTTP from now on.
    fn fall_back(&self, reason: &str) {
        tracing::warn!("Responses WebSocket unavailable, falling back to HTTP: {reason}");
        self.sockets.state().http_only.insert(self.key);
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.owns_slot {
            self.sockets.state().slots.remove(&self.key);
        }
    }
}

/// One response's use of a socket. Dropping it closes the socket; [`Exchange::keep`] hands
/// it back for the session's next request.
pub(crate) struct Exchange {
    reservation: Reservation,
    socket: WebSocket,
    opened: Instant,
    rest: Map<String, Value>,
    input: Vec<Value>,
    first: Option<String>,
    /// The upgrade response's headers, when this exchange opened the socket.
    pub(crate) headers: Option<HeaderMap>,
}

impl Exchange {
    /// The next event's JSON text. A socket that closes before the response completes is
    /// an error and sends the session over HTTP from then on.
    pub(crate) async fn next(
        &mut self,
        idle: Option<Duration>,
        cancel: &CancellationToken,
    ) -> Result<String, String> {
        if let Some(first) = self.first.take() {
            return Ok(first);
        }
        match read(&mut self.socket, idle, cancel).await {
            Ok(text) => Ok(text),
            Err(Failure::Stop(message)) => Err(message),
            Err(Failure::Broken(reason)) => {
                self.reservation.fall_back(&reason);
                Err(format!(
                    "Responses WebSocket closed before the response completed: {reason}"
                ))
            }
        }
    }

    /// Hands the socket back after a completed response. `replay` is the response as the
    /// next request's input will replay it; without a `response_id` there is nothing to
    /// continue from.
    pub(crate) fn keep(self, response_id: Option<&str>, replay: Vec<Value>) {
        let Self {
            mut reservation,
            socket,
            opened,
            rest,
            mut input,
            ..
        } = self;
        if !reservation.owns_slot {
            return;
        }
        let last = response_id.filter(|id| !id.is_empty()).map(|id| {
            input.extend(replay);
            Continuation {
                rest,
                prefix: input,
                response_id: id.to_owned(),
            }
        });
        let idle = Slot::Idle(Box::new(Idle {
            socket,
            opened,
            since: Instant::now(),
            last,
        }));
        let mut state = reservation.sockets.state();
        state.slots.insert(reservation.key, idle);
        reservation.owns_slot = false;
    }
}

enum Failure {
    /// Cancellation or an idle timeout: the request ends with this message.
    Stop(String),
    /// The socket failed.
    Broken(String),
}

/// Sends `message` and reads the first event.
async fn exchange_first(
    socket: &mut WebSocket,
    message: String,
    idle: Option<Duration>,
    cancel: &CancellationToken,
) -> Result<String, Failure> {
    let send = socket.send(Message::Text(message));
    tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err(Failure::Stop(super::ABORTED.to_owned())),
        sent = send => sent.map_err(|error| Failure::Broken(describe(&error)))?,
    }
    read(socket, idle, cancel).await
}

/// The next text or binary message.
async fn read(
    socket: &mut WebSocket,
    idle: Option<Duration>,
    cancel: &CancellationToken,
) -> Result<String, Failure> {
    loop {
        let next = async {
            match idle {
                Some(idle) => tokio::time::timeout(idle, socket.next())
                    .await
                    .map_err(|_| Failure::Stop(idle_error("data", idle))),
                None => Ok(socket.next().await),
            }
        };
        let message = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(Failure::Stop(super::ABORTED.to_owned())),
            message = next => message?,
        };
        match message {
            Some(Ok(Message::Text(text))) => return Ok(text),
            Some(Ok(Message::Binary(bytes))) => {
                return String::from_utf8(bytes.to_vec())
                    .map_err(|_| Failure::Broken("binary message is not UTF-8".to_owned()));
            }
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
            Some(Ok(Message::Close { code, reason })) => {
                return Err(Failure::Broken(format!("closed ({code:?}) {reason}")));
            }
            Some(Err(error)) => return Err(Failure::Broken(describe(&error))),
            None => return Err(Failure::Broken("closed".to_owned())),
        }
    }
}

/// The serialized `response.create` message for `body`, or with `delta`, one continuing
/// that response with those items in place of the body's input.
fn create(body: &Map<String, Value>, delta: Option<(&str, &[Value])>) -> String {
    let fields: &[&str] = match delta {
        None => &HTTP_FIELDS,
        Some(_) => &DELTA_FIELDS,
    };
    let mut message = without(body, fields);
    message.insert("type".into(), json!("response.create"));
    if let Some((response_id, items)) = delta {
        message.insert("previous_response_id".into(), json!(response_id));
        message.insert("input".into(), Value::Array(items.to_vec()));
    }
    Value::Object(message).to_string()
}

/// Where the new items start, when the request only appends to `last`'s prefix: everything
/// but the per-request fields is unchanged, and the input starts with the previous input
/// followed by the replay of its response. Matching our own replay proves the transcript
/// still holds that response; an edited, compacted or rewound one sends everything.
fn continuation(rest: &Map<String, Value>, input: &[Value], last: &Continuation) -> Option<usize> {
    // The small option comparison first, then the long input.
    if *rest != last.rest {
        return None;
    }
    let new = input.strip_prefix(last.prefix.as_slice())?;
    (!new.is_empty()).then_some(last.prefix.len())
}

fn without(body: &Map<String, Value>, fields: &[&str]) -> Map<String, Value> {
    body.iter()
        .filter(|(key, _)| !fields.contains(&key.as_str()))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

/// An `error` event's code: top-level `code`, else `error.code`.
fn error_code(text: &str) -> Option<String> {
    let event: Value = serde_json::from_str(text).ok()?;
    if event.get("type")?.as_str()? != "error" {
        return None;
    }
    let code = event.get("code").or_else(|| event.pointer("/error/code"))?;
    code.as_str().map(str::to_owned)
}

fn key(request: &ProviderRequest, session: &str) -> Key {
    let mut headers: Vec<_> = request
        .headers
        .iter()
        .map(|(name, value)| (name.as_str().as_bytes(), value.as_bytes()))
        .collect();
    headers.sort();
    let mut hash = Sha256::new();
    let parts = [session.as_bytes(), request.url.as_bytes()]
        .into_iter()
        .chain(headers.into_iter().flat_map(|(name, value)| [name, value]));
    for part in parts {
        hash.update((part.len() as u64).to_le_bytes());
        hash.update(part);
    }
    hash.finalize().into()
}

/// An error with its sources: `reqwest_websocket`'s own messages say only which layer failed.
fn describe(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(error) = source {
        text = format!("{text}: {error}");
        source = error.source();
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    fn object(value: Value) -> Map<String, Value> {
        value.as_object().unwrap().clone()
    }

    fn last() -> Continuation {
        Continuation {
            rest: object(json!({"model": "m", "tools": []})),
            prefix: vec![json!({"role": "user"}), json!({"type": "function_call"})],
            response_id: "resp_1".into(),
        }
    }

    #[test]
    fn continuation_appends_only() {
        let rest = object(json!({"model": "m", "tools": []}));
        let mut input = last().prefix;
        input.push(json!({"type": "function_call_output"}));
        assert_eq!(continuation(&rest, &input, &last()), Some(2));
        // Nothing new, a changed option, or a changed history sends everything.
        assert_eq!(continuation(&rest, &last().prefix, &last()), None);
        let changed = object(json!({"model": "m", "tools": [1]}));
        assert_eq!(continuation(&changed, &input, &last()), None);
        let mut edited = input.clone();
        edited[0] = json!({"role": "user", "content": "edited"});
        assert_eq!(continuation(&rest, &edited, &last()), None);
        let dropped = [input[0].clone(), input[2].clone()];
        assert_eq!(continuation(&rest, &dropped, &last()), None);
    }

    #[test]
    fn create_continues_and_drops_http_fields() {
        // The message `open` sends for `body` after `last`, parsed: key order may differ.
        let wire = |body: &Value, last: &Continuation| {
            let body = body.as_object().unwrap();
            let input = body["input"].as_array().unwrap();
            let start = continuation(&without(body, &PER_REQUEST_FIELDS), input, last);
            let delta = start.map(|start| (last.response_id.as_str(), &input[start..]));
            serde_json::from_str::<Value>(&create(body, delta)).unwrap()
        };
        let controls = json!({"stream": true, "stream_options": {}, "background": false});
        let body = |input: Value| {
            let mut body = object(json!({"model": "m", "tools": [], "input": input}));
            body.extend(object(controls.clone()));
            Value::Object(body)
        };
        let mut last = last();
        last.rest.extend(object(controls.clone()));
        let full = |input: Value| json!({"type": "response.create", "model": "m", "tools": [], "input": input});

        let appended = json!([{"role": "user"}, {"type": "function_call"}, 3]);
        assert_eq!(
            wire(&body(appended.clone()), &last),
            json!({"type": "response.create", "model": "m", "tools": [], "input": [3], "previous_response_id": "resp_1"})
        );
        // An edited history, or a changed HTTP control, sends everything without them.
        let edited = json!([{"role": "user", "content": "edited"}, {"type": "function_call"}, 3]);
        assert_eq!(wire(&body(edited.clone()), &last), full(edited));
        let mut changed = body(appended.clone());
        changed["stream"] = json!(false);
        assert_eq!(wire(&changed, &last), full(appended.clone()));
        // A lost previous response resends the same body in full.
        let body = body(appended.clone());
        let resend: Value = serde_json::from_str(&create(body.as_object().unwrap(), None)).unwrap();
        assert_eq!(resend, full(appended));
    }

    #[test]
    fn error_codes() {
        assert_eq!(
            error_code(r#"{"type":"error","code":"previous_response_not_found"}"#).as_deref(),
            Some(PREVIOUS_RESPONSE_NOT_FOUND)
        );
        assert_eq!(
            error_code(r#"{"type":"error","error":{"code":"websocket_connection_limit_reached"}}"#)
                .as_deref(),
            Some(CONNECTION_LIMIT_REACHED)
        );
        assert_eq!(
            error_code(r#"{"type":"response.created","code":"x"}"#),
            None
        );
    }
}
