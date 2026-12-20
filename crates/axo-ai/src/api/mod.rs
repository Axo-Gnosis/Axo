//! Provider APIs: the [`Api`] trait adapters implement and the [`Streamer`] trait the
//! agent loop calls.

pub mod anthropic;
pub mod completions;
pub mod google;
pub mod http;
pub mod openai_responses;
pub(crate) mod responses;
mod responses_socket;
pub(crate) mod sse;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use futures::channel::mpsc::{self, UnboundedSender};
use futures::stream::{self, BoxStream};
use futures::{StreamExt, future};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde_json::json;
use tokio_util::sync::CancellationToken;

use crate::auth::ModelAuth;
use crate::error::Error;
use crate::event::{AssistantEvent, parse_tool_args};
use crate::model::Model;
use crate::transcript::Transcript;
use crate::types::{AssistantMessage, ServiceTier, StopReason, ThinkingLevel};

/// The error message of a request the caller cancelled.
pub(crate) const ABORTED: &str = "Request was aborted";

/// One wire API. Receives a transcript already passed through `transform_messages`
/// and resolved auth. Never fails by returning `Err`: request, model and runtime failures
/// end the stream with an `AssistantEvent::Error`. An adapter may reject a transcript whose
/// tool results are not paired one-to-one with the preceding assistant's calls.
pub trait Api: Send + Sync {
    fn stream(
        &self,
        model: &Model,
        transcript: Transcript,
        opts: StreamOptions,
        cancel: CancellationToken,
    ) -> BoxStream<'static, AssistantEvent>;
}

/// What the agent loop calls: resolves auth, transforms the transcript and dispatches to
/// the model's [`Api`]. Auth failures end the stream with a single `Error` event and no
/// `Start`.
pub trait Streamer: Send + Sync {
    fn stream(
        &self,
        model: &Model,
        transcript: Transcript,
        opts: SimpleStreamOptions,
        cancel: CancellationToken,
    ) -> BoxStream<'static, AssistantEvent>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub enum ToolChoice {
    Auto,
    None,
}

impl ToolChoice {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::None => "none",
        }
    }
}

/// Prompt-cache breakpoints a request carries (pi `cacheRetention`).
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize, specta::Type,
)]
#[serde(rename_all = "lowercase")]
pub enum CacheRetention {
    /// 5-minute breakpoints.
    #[default]
    Short,
    /// 1-hour breakpoints.
    Long,
    /// No breakpoints.
    None,
}

impl CacheRetention {
    /// The Anthropic `cache_control` marker for this retention; `None` places no breakpoint.
    pub(crate) fn cache_control(self) -> Option<serde_json::Value> {
        match self {
            Self::Short => Some(json!({ "type": "ephemeral" })),
            Self::Long => Some(json!({ "type": "ephemeral", "ttl": "1h" })),
            Self::None => None,
        }
    }
}

/// Request options shared by every API.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct SimpleStreamOptions {
    pub thinking: ThinkingLevel,
    /// The chosen tier; adapters send `Model::effective_tier` of it.
    pub service_tier: ServiceTier,
    pub max_tokens: Option<u64>,
    pub temperature: Option<f64>,
    pub tool_choice: Option<ToolChoice>,
    /// Stable id for prompt-cache keys and affinity headers. A nonempty id also enables
    /// WebSocket reuse on eligible Responses models, even with caching off.
    pub session_id: Option<String>,
    /// Extra request headers; `None` deletes a default header, but not a resolved credential.
    pub headers: BTreeMap<String, Option<String>>,
    /// Cache breakpoints: 5-minute (default), 1-hour, or none, on Anthropic Messages
    /// and Anthropic-format Completions.
    pub cache_retention: CacheRetention,
    /// Refresh the cached prefix instead of requesting a reply (see `ModelPromptCache::warm`).
    /// Native Anthropic Messages uses `max_tokens: 0`, no streaming and no thinking.
    pub warm: bool,
    /// Longest silence before a request fails as timed out (retryable): waiting for the
    /// HTTP response headers, then between body chunks, or waiting for WebSocket data.
    /// Socket upgrades have a separate connect timeout; writes are cancellable but not
    /// idle-timed. `None` uses [`DEFAULT_IDLE_TIMEOUT`](http::DEFAULT_IDLE_TIMEOUT);
    /// `Duration::ZERO` disables it. Not part of the serialized options.
    #[serde(skip)]
    #[specta(skip)]
    pub idle_timeout: Option<Duration>,
}

/// The tier a provider's echoed tier or speed word means.
pub(crate) fn served_tier(echo: &str) -> ServiceTier {
    match echo {
        "priority" | "fast" => ServiceTier::Fast,
        "flex" => ServiceTier::Flex,
        "ultrafast" => ServiceTier::Ultrafast,
        _ => ServiceTier::Standard,
    }
}

#[derive(Clone, Default)]
pub struct StreamOptions {
    pub simple: SimpleStreamOptions,
    pub auth: ModelAuth,
    /// Rewrites each wire request before retries. HTTP fallback runs it again.
    pub rewrite: Option<Arc<dyn RequestRewrite>>,
    /// The provider's transport, sending each HTTP attempt instead of axo's HTTP client.
    pub transport: Option<Arc<dyn ProviderTransport>>,
    /// Sees final HTTP responses (including errors) and fresh upgrades handed to the
    /// decoder (101), not rejected or discarded upgrades or reused sockets.
    pub observe: Option<ResponseObserver>,
}

/// A `StreamOptions::observe` callback.
pub type ResponseObserver = Arc<dyn Fn(u16, &HeaderMap) + Send + Sync>;

impl std::fmt::Debug for StreamOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamOptions")
            .field("simple", &self.simple)
            .field("auth", &self.auth)
            .field("rewrite", &self.rewrite.is_some())
            .field("transport", &self.transport.is_some())
            .field("observe", &self.observe.is_some())
            .finish()
    }
}

impl StreamOptions {
    pub(crate) fn configured_headers(&self) -> BTreeMap<String, Option<String>> {
        let mut headers: BTreeMap<_, _> = self
            .auth
            .headers
            .iter()
            .map(|(name, value)| (name.to_ascii_lowercase(), Some(value.clone())))
            .collect();
        headers.extend(
            self.simple
                .headers
                .iter()
                .map(|(name, value)| (name.to_ascii_lowercase(), value.clone())),
        );
        headers
    }

    /// [`credential_headers`] over `defaults`, then configured headers, then `fixed`.
    pub(crate) fn request_headers(
        &self,
        defaults: impl IntoIterator<Item = (String, Option<String>)>,
        fixed: impl IntoIterator<Item = (String, Option<String>)>,
        credential_name: &'static str,
        encode_credential: impl FnOnce(&str) -> String,
    ) -> Result<HeaderMap, String> {
        credential_headers(
            self.auth.api_key.as_deref(),
            defaults
                .into_iter()
                .chain(self.configured_headers())
                .chain(fixed),
            credential_name,
            encode_credential,
        )
    }

    pub(crate) fn base_url<'a>(&'a self, model: &'a Model) -> &'a str {
        self.auth
            .base_url
            .as_deref()
            .unwrap_or(&model.base_url)
            .trim_end_matches('/')
    }
}

/// Merge header layers in order (`None` removes), keeping the credential header owned by
/// auth resolution whenever it selected a nonempty `key`; otherwise the layers can supply
/// it. The credential value is marked sensitive, as is a layer's `authorization` header
/// always and a layer's credential header when there is no key.
pub(crate) fn credential_headers(
    key: Option<&str>,
    layers: impl IntoIterator<Item = (String, Option<String>)>,
    credential_name: &'static str,
    encode_credential: impl FnOnce(&str) -> String,
) -> Result<HeaderMap, String> {
    let key = key.filter(|key| !key.is_empty());
    let mut headers = HeaderMap::new();
    for (name, value) in layers {
        if key.is_some() && name.eq_ignore_ascii_case(credential_name) {
            continue;
        }
        let sensitive = name.eq_ignore_ascii_case(credential_name)
            || name.eq_ignore_ascii_case("authorization");
        let name = HeaderName::from_bytes(name.as_bytes()).map_err(|error| error.to_string())?;
        if let Some(value) = value {
            let mut value = HeaderValue::from_str(&value).map_err(|error| error.to_string())?;
            value.set_sensitive(sensitive);
            headers.insert(name, value);
        } else {
            headers.remove(name);
        }
    }
    if let Some(key) = key {
        let mut value =
            HeaderValue::from_str(&encode_credential(key)).map_err(|error| error.to_string())?;
        value.set_sensitive(true);
        headers.insert(HeaderName::from_static(credential_name), value);
    }
    Ok(headers)
}

/// A provider request as the standard adapter built it, before it is sent.
#[derive(Debug, Clone)]
pub struct ProviderRequest {
    pub url: String,
    pub headers: HeaderMap,
    pub body: serde_json::Value,
}

/// The level-2 hook: rewrite the URL, headers and body of a provider request. axo still
/// handles delivery and parses the response. Responses rewrites the socket request
/// before cache lookup, even for keys marked HTTP-only. Fallback rewrites the original
/// HTTP request independently; HTTP retries reuse that result. An error or cancellation
/// prevents the pending send, not any earlier socket attempt.
#[async_trait::async_trait]
pub trait RequestRewrite: Send + Sync {
    async fn rewrite(
        &self,
        model: &Model,
        request: ProviderRequest,
    ) -> Result<ProviderRequest, Error>;
}

/// What axo knows about a request beyond the request itself.
#[derive(Clone, Default, PartialEq, Eq, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct RequestContext {
    /// `SimpleStreamOptions::session_id`.
    pub session_id: Option<String>,
    /// Provider-neutral thinking selection clamped to the model's supported levels.
    /// Stable across retries; it describes the selection before wire translation or rewrite,
    /// not necessarily what the request body encodes.
    pub thinking: ThinkingLevel,
    /// 0 for the first attempt; axo's transport retry increments it.
    pub attempt: u32,
    /// Provider-allowlisted, non-secret strings from the selected OAuth credential's extras.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub credential_metadata: BTreeMap<String, String>,
}

impl std::fmt::Debug for RequestContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RequestContext")
            .field("session_id", &self.session_id)
            .field("thinking", &self.thinking)
            .field("attempt", &self.attempt)
            .finish_non_exhaustive()
    }
}

/// One HTTP response as a transport returns it. axo treats it exactly as its own client's:
/// a retryable status is retried, another error status becomes the failure, a success
/// body is decoded as the model's wire.
pub struct ProviderResponse {
    pub status: u16,
    pub headers: HeaderMap,
    pub body: BoxStream<'static, Result<bytes::Bytes, String>>,
}

impl From<reqwest::Response> for ProviderResponse {
    fn from(response: reqwest::Response) -> Self {
        Self {
            status: response.status().as_u16(),
            headers: response.headers().clone(),
            body: response
                .bytes_stream()
                .map(|chunk| chunk.map_err(|error| error.to_string()))
                .boxed(),
        }
    }
}

impl std::fmt::Debug for ProviderResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProviderResponse")
            .field("status", &self.status)
            .field("headers", &self.headers)
            .finish_non_exhaustive()
    }
}

/// Owns the HTTP exchange for a provider's requests: axo builds the request in the model's
/// wire and decodes the response; the transport sends one attempt and returns the response.
/// WebSocket upgrades bypass this hook; HTTP fallback uses it. The transport may change
/// the request, call other endpoints first, or synthesize the response.
/// Return retryable statuses as responses and send errors as `Error::Http`; axo owns
/// retries and retries a send error only when it is a connect failure, never a timeout,
/// request error or body failure. Dropping the returned future or body cancels the attempt.
#[async_trait::async_trait]
pub trait ProviderTransport: Send + Sync {
    async fn send(
        &self,
        model: &Model,
        request: &ProviderRequest,
        context: &RequestContext,
    ) -> Result<ProviderResponse, Error>;
}

/// What a [`ProviderStream`] receives besides the model and the transcript.
#[derive(Debug, Clone, Default)]
pub struct ProviderStreamRequest {
    pub options: SimpleStreamOptions,
    /// The provider's resolved credential; empty for a keyless provider.
    pub auth: ModelAuth,
}

/// Owns a provider's whole exchange: it receives the transcript (already through
/// `transform_messages`) and returns normalized events. axo does not encode, send, retry
/// at the HTTP level, decode, or observe response headers for it, so the provider's
/// `RequestRewrite`, `ProviderTransport` and `ProviderUsage::observe` never run.
///
/// The stream follows the order `AssistantEvent` documents. axo stamps the model identity
/// on `Start` and the terminal message, ends the stream with an error when the order is
/// broken or the stream stops without a terminal event, and ends it as aborted when
/// `cancel` fires. A terminal `Error` without content is given the content streamed
/// before it. The provider enforces `SimpleStreamOptions::idle_timeout` (see
/// [`idle_events`]). Advertise `ModelPromptCache::warm` only if the provider handles
/// `SimpleStreamOptions::warm` as a bounded cache refresh, never a normal generation.
///
/// Report a failure as a terminal `Error` with `AssistantMessage::failure` filled, so turn
/// retry and overflow recovery can classify it. Dropping the stream cancels the request.
pub trait ProviderStream: Send + Sync {
    fn stream(
        &self,
        model: &Model,
        transcript: Transcript,
        request: ProviderStreamRequest,
        cancel: CancellationToken,
    ) -> BoxStream<'static, AssistantEvent>;
}

/// `stream` ending with a retryable timeout error once no event arrives within `timeout`.
/// `None` uses [`DEFAULT_IDLE_TIMEOUT`](http::DEFAULT_IDLE_TIMEOUT); `Duration::ZERO`
/// disables the guard. For `ProviderStream` implementations.
pub fn idle_events(
    model: &Model,
    stream: BoxStream<'static, AssistantEvent>,
    timeout: Option<Duration>,
) -> BoxStream<'static, AssistantEvent> {
    let Some(timeout) = http::idle_timeout(timeout) else {
        return stream;
    };
    let mut message = AssistantMessage::empty(model);
    message.stop_reason = StopReason::Error;
    message.error_message = Some(format!(
        "Provider stream timed out after {} s without an event",
        timeout.as_secs_f64()
    ));
    http::idle_guard(stream, timeout, move || AssistantEvent::Error {
        reason: StopReason::Error,
        message,
    })
}

/// `error` as the terminal event of a stream that produced nothing, with
/// `Error::provider_failure` so an unavailable provider is never retried.
pub fn error_event(model: &Model, error: &Error) -> AssistantEvent {
    let mut message = AssistantMessage::empty(model);
    message.stop_reason = StopReason::Error;
    message.error_message = Some(error.to_string());
    message.failure = error.provider_failure();
    AssistantEvent::Error {
        reason: StopReason::Error,
        message,
    }
}

pub(crate) struct Reply {
    tx: UnboundedSender<AssistantEvent>,
    pub message: AssistantMessage,
    tool_args: HashMap<usize, String>,
}

impl Reply {
    pub(crate) fn emit(&self, event: AssistantEvent) {
        let _ = self.tx.unbounded_send(event);
    }

    pub(crate) fn start(&self) {
        self.emit(AssistantEvent::Start {
            partial: self.message.clone(),
        });
    }

    pub(crate) fn end_block(&self, index: usize) {
        self.emit(AssistantEvent::end_block(
            index,
            self.message.content[index].clone(),
        ));
    }

    pub(crate) fn push_tool_args(&mut self, index: usize, delta: &str) {
        self.tool_args.entry(index).or_default().push_str(delta);
        self.emit(AssistantEvent::ToolCallDelta {
            content_index: index,
            delta: delta.to_owned(),
        });
    }

    pub(crate) fn take_tool_args(&mut self, index: usize) -> String {
        self.tool_args.remove(&index).unwrap_or_default()
    }

    pub(crate) fn set_tool_args(&mut self, index: usize, arguments: String) {
        self.tool_args.insert(index, arguments);
    }
}

/// The returned stream owns the request future, so dropping it cancels the request.
pub(crate) fn respond<F>(
    model: &Model,
    tier: ServiceTier,
    cancel: CancellationToken,
    run: impl FnOnce(Reply, CancellationToken) -> F + Send + 'static,
) -> BoxStream<'static, AssistantEvent>
where
    F: Future<Output = (Reply, Result<StopReason, String>)> + Send + 'static,
{
    let (tx, rx) = mpsc::unbounded();
    let reply = Reply {
        tx,
        message: AssistantMessage {
            service_tier: tier,
            ..AssistantMessage::empty(model)
        },
        tool_args: HashMap::new(),
    };
    let producer = stream::once(async move {
        let (mut reply, result) = run(reply, cancel.clone()).await;
        let event = match result {
            Ok(reason)
                if !cancel.is_cancelled()
                    && !matches!(reason, StopReason::Error | StopReason::Aborted) =>
            {
                reply.message.stop_reason = reason;
                AssistantEvent::Done {
                    reason,
                    message: reply.message,
                }
            }
            result => {
                let reason = if cancel.is_cancelled() {
                    StopReason::Aborted
                } else {
                    StopReason::Error
                };
                parse_tool_args(&mut reply.message, &reply.tool_args);
                reply.message.stop_reason = reason;
                reply.message.error_message = Some(
                    result
                        .err()
                        .filter(|message| !message.is_empty())
                        .or(reply
                            .message
                            .error_message
                            .filter(|message| !message.is_empty()))
                        .unwrap_or_else(|| "An unknown error occurred".to_owned()),
                );
                AssistantEvent::Error {
                    reason,
                    message: reply.message,
                }
            }
        };
        let _ = reply.tx.unbounded_send(event);
    })
    .filter_map(|()| future::ready(None));
    stream::select(rx, producer).boxed()
}
