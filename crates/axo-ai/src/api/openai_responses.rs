//! OpenAI Responses API over SSE (`POST {base}/responses`), authenticated with a bearer API
//! key, or over a per-session WebSocket for models with `compat.websocket`. Port of pi
//! `api/openai-responses.ts` with the event mapping of `openai-codex-responses.ts`, so
//! providers that rename the terminal events (Codex) decode too.

use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::Arc;

use futures::stream::BoxStream;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::api::http::{dispatch, idle_timeout, read_sse, rewrite};
use crate::api::responses::{
    ConvertOptions, ResponsesStream, convert_messages, convert_tools, raw_tool_inputs,
};
use crate::api::responses_socket::{Exchange, Sockets};
use crate::api::{
    Api, CacheRetention, ProviderRequest, ProviderResponse, Reply, StreamOptions, respond,
};
use crate::event::AssistantEvent;
use crate::model::{ApiKind, Model, PromptCacheKeyMode, SessionAffinityFormat, tier_wire};
use crate::thinking::clamp_level;
use crate::transcript::{Transcript, resolve_transcript_tools, system_message_text};
use crate::types::{AssistantMessage, Message, ServiceTier, StopReason, ThinkingLevel};

/// The fixed `reasoning.effort` while `configuration_update` items carry the level.
const CONFIGURATION_UPDATE_REQUEST_EFFORT: &str = "medium";
/// pi `OPENAI_PROMPT_CACHE_KEY_MAX_LENGTH`.
const PROMPT_CACHE_KEY_MAX_CHARS: usize = 64;
/// Statuses kept on terminal responses; anything else is treated as absent.
const RESPONSE_STATUSES: [&str; 6] = [
    "completed",
    "incomplete",
    "failed",
    "cancelled",
    "queued",
    "in_progress",
];

/// Streams OpenAI Responses replies. It owns the WebSocket of each session of a
/// `compat.websocket` model, so one instance should serve a host's requests.
pub struct ResponsesApi {
    http: reqwest::Client,
    sockets: Arc<Sockets>,
}

impl ResponsesApi {
    /// Upgrades WebSockets with `api::http::websocket_client`.
    pub fn new(http: reqwest::Client) -> Self {
        Self::with_websocket_client(http, super::http::websocket_client())
    }

    /// `websocket` serves the upgrades; it must be HTTP/1.1 only
    /// (`ModelsOptions::websocket_client`).
    pub fn with_websocket_client(http: reqwest::Client, websocket: reqwest::Client) -> Self {
        Self {
            http,
            sockets: Arc::new(Sockets::new(websocket)),
        }
    }
}

impl Api for ResponsesApi {
    fn stream(
        &self,
        model: &Model,
        transcript: Transcript,
        opts: StreamOptions,
        cancel: CancellationToken,
    ) -> BoxStream<'static, AssistantEvent> {
        let tier = model.effective_tier(opts.simple.service_tier);
        let request = build_request(model, &transcript, &opts, tier);
        let http = self.http.clone();
        let sockets = Arc::clone(&self.sockets);
        let owned_model = model.clone();
        respond(model, tier, cancel, move |mut reply, cancel| async move {
            let result = async {
                let (request, raw_inputs, level) = request?;
                reply.message.provider_thinking_level = level;
                let model = &owned_model;
                let session = opts
                    .simple
                    .session_id
                    .as_deref()
                    .filter(|id| !id.is_empty() && model.compat.websocket == Some(true));
                if let Some(session) = session
                    && let Some(socket_request) = socket_request(&request)
                {
                    let socket_request =
                        rewrite(&opts, model, socket_request, &cancel, &mut reply).await?;
                    let idle = idle_timeout(opts.simple.idle_timeout);
                    if let Some(exchange) = sockets
                        .open(&socket_request, session, idle, &cancel)
                        .await?
                    {
                        return drive_socket(
                            model, exchange, raw_inputs, &opts, &cancel, &mut reply,
                        )
                        .await;
                    }
                }
                let response =
                    dispatch(&http, &opts, model, request, &cancel, &mut reply, describe).await?;
                drive(model, response, raw_inputs, &cancel, &mut reply).await
            }
            .await;
            (reply, result)
        })
    }
}

/// `request` with its URL on the WebSocket scheme, before the provider's rewrite, which
/// tells the two apart by it.
fn socket_request(request: &ProviderRequest) -> Option<ProviderRequest> {
    let url = if let Some(rest) = request.url.strip_prefix("https://") {
        format!("wss://{rest}")
    } else {
        format!("ws://{}", request.url.strip_prefix("http://")?)
    };
    Some(ProviderRequest {
        url,
        ..request.clone()
    })
}

/// Decodes a response arriving over the session's socket, then hands the socket back with
/// what continues it.
async fn drive_socket(
    model: &Model,
    mut exchange: Exchange,
    raw_inputs: HashMap<String, String>,
    opts: &StreamOptions,
    cancel: &CancellationToken,
    reply: &mut Reply,
) -> Result<StopReason, String> {
    if let (Some(observe), Some(headers)) = (&opts.observe, &exchange.headers) {
        observe(101, headers);
    }
    let idle = idle_timeout(opts.simple.idle_timeout);
    reply.start();
    let mut stream = ResponsesStream::new(model, raw_inputs.clone());
    loop {
        let data = exchange.next(idle, cancel).await?;
        if map_event(&mut stream, &data, reply)?.is_break() {
            break;
        }
    }
    stream.finish(reply)?;
    let replay = replay(model, &reply.message, &raw_inputs);
    exchange.keep(reply.message.response_id.as_deref(), replay);
    Ok(reply.message.stop_reason)
}

/// The input items the next request will replay `message` as, without the
/// `configuration_update` items that sit around it.
fn replay(
    model: &Model,
    message: &AssistantMessage,
    raw_inputs: &HashMap<String, String>,
) -> Vec<Value> {
    let raw_inputs = raw_inputs
        .iter()
        .map(|(name, property)| (name.as_str(), property.as_str()))
        .collect();
    let message = [Message::Assistant(message.clone())];
    convert_messages(model, &message, &convert_options(model, None), &raw_inputs)
}

/// How the transcript converts for `model`.
fn convert_options<'a>(
    model: &Model,
    configuration_update_effort: Option<&'a str>,
) -> ConvertOptions<'a> {
    let compat = &model.compat;
    ConvertOptions {
        configuration_update_effort,
        supports_mid_convo_system_messages: compat
            .supports_mid_convo_system_messages
            .unwrap_or(false),
        supports_strict_mode: compat.supports_strict_mode.unwrap_or(true),
        supports_custom_tools: compat
            .supports_custom_tools
            .unwrap_or(model.provider == "openai"),
    }
}

/// The request, the raw-input property of each custom tool, and the effort sent in
/// `configuration_update` items, if any (for `provider_thinking_level`).
type Built = (ProviderRequest, HashMap<String, String>, Option<String>);

fn build_request(
    model: &Model,
    transcript: &Transcript,
    opts: &StreamOptions,
    tier: ServiceTier,
) -> Result<Built, String> {
    let compat = &model.compat;
    // No cache, no session: the id only serves cache routing.
    let session_id = opts
        .simple
        .session_id
        .as_deref()
        .filter(|_| opts.simple.cache_retention != CacheRetention::None);
    let cache_key: Option<String> = session_id
        .filter(|_| compat.prompt_cache_key_mode != Some(PromptCacheKeyMode::Disabled))
        .map(|id| id.chars().take(PROMPT_CACHE_KEY_MAX_CHARS).collect());
    let effort = configuration_update_effort(model, opts);
    let (body, raw_inputs) = build_request_body(
        model,
        transcript,
        opts,
        cache_key.as_deref(),
        tier,
        effort.as_deref(),
    );
    let open_router = crate::cost::is_open_router(&model.provider, opts.base_url(model));
    let format = compat.session_affinity_format.unwrap_or(if open_router {
        SessionAffinityFormat::Openrouter
    } else {
        SessionAffinityFormat::Openai
    });
    let affinity: &[&str] = match format {
        SessionAffinityFormat::Openrouter => &["x-session-id"],
        SessionAffinityFormat::Openai => &["session-id", "x-client-request-id"],
        _ => &["x-client-request-id"],
    };
    let affinity = session_id.into_iter().flat_map(|id| {
        affinity
            .iter()
            .map(move |name| ((*name).to_owned(), Some(id.to_owned())))
    });
    let headers = opts.request_headers(
        [
            ("accept".to_owned(), Some("text/event-stream".to_owned())),
            (
                "content-type".to_owned(),
                Some("application/json".to_owned()),
            ),
        ]
        .into_iter()
        .chain(affinity),
        [],
        "authorization",
        |key| format!("Bearer {key}"),
    )?;
    let request = ProviderRequest {
        url: format!("{}/responses", opts.base_url(model)),
        headers,
        body,
    };
    Ok((request, raw_inputs, effort))
}

/// The effort to send in `configuration_update` items, or `None` to send it as
/// `reasoning.effort` (pi `getConfigurationUpdateEffort`).
fn configuration_update_effort(model: &Model, opts: &StreamOptions) -> Option<String> {
    let level = clamp_level(model, opts.simple.thinking);
    // Sign in with ChatGPT sends an access token, not an `sk-` key, straight to OpenAI and
    // rejects these items.
    let chatgpt_sign_in = model.provider == "openai"
        && model.base_url == "https://api.openai.com/v1"
        && opts
            .auth
            .api_key
            .as_deref()
            .is_some_and(|key| !key.starts_with("sk-"));
    if model.compat.supports_mid_convo_effort != Some(true)
        || level == ThinkingLevel::Off
        || chatgpt_sign_in
    {
        return None;
    }
    crate::thinking::provider_value(model, level)
}

/// pi `buildRequestBody`, with `streamSimple`'s thinking-level handling.
fn build_request_body(
    model: &Model,
    transcript: &Transcript,
    opts: &StreamOptions,
    prompt_cache_key: Option<&str>,
    tier: ServiceTier,
    configuration_update_effort: Option<&str>,
) -> (Value, HashMap<String, String>) {
    let options = convert_options(model, configuration_update_effort);
    let raw_inputs = if options.supports_custom_tools {
        raw_tool_inputs(transcript)
    } else {
        HashMap::new()
    };
    let resolved = transcript.resolve(options.supports_mid_convo_system_messages);
    let support = model.tool_support();
    let request_tools = resolve_transcript_tools(&resolved, support).request_tools;
    let input = convert_messages(model, &resolved, &options, &raw_inputs);

    let mut body = json!({
        "model": model.id,
        "store": false,
        "stream": true,
        "input": input,
        "include": ["reasoning.encrypted_content"],
    });
    // Flagged rows carry the prompt as the leading input item instead (`convert_messages`).
    if !options.supports_mid_convo_system_messages
        && let Some(instructions) = resolved
            .initial_system_message()
            .map(system_message_text)
            .filter(|text| !text.is_empty())
    {
        body["instructions"] = json!(instructions);
    }
    if let Some(max_tokens) = opts.simple.max_tokens {
        body["max_output_tokens"] = json!(max_tokens);
    }
    if let Some(key) = prompt_cache_key {
        body["prompt_cache_key"] = json!(key);
    }
    body["tool_choice"] = json!(
        opts.simple
            .tool_choice
            .map_or("auto", crate::ToolChoice::as_str)
    );
    body["parallel_tool_calls"] = json!(true);
    if let Some(temperature) = opts.simple.temperature {
        body["temperature"] = json!(temperature);
    }
    if let Some(name) = tier_wire(ApiKind::OpenAiResponses, tier) {
        body["service_tier"] = json!(name);
    }
    if !request_tools.is_empty() {
        body["tools"] = json!(convert_tools(
            &request_tools,
            options.supports_strict_mode,
            options.supports_custom_tools,
            false
        ));
    }

    let map = model.thinking_level_map.as_ref();
    match clamp_level(model, opts.simple.thinking) {
        ThinkingLevel::Off => {
            if model.reasoning
                && let Some(effort) = match map.and_then(|map| map.get(&ThinkingLevel::Off)) {
                    Some(mapped) => mapped.as_deref(),
                    None => Some("none"),
                }
            {
                body["reasoning"] = json!({ "effort": effort });
            }
        }
        level => {
            if let Some(effort) = match map.and_then(|map| map.get(&level)) {
                Some(mapped) => mapped.as_deref(),
                None => Some(level.as_str()),
            } {
                let effort = if configuration_update_effort.is_some() {
                    CONFIGURATION_UPDATE_REQUEST_EFFORT
                } else {
                    effort
                };
                body["reasoning"] = json!({ "effort": effort, "summary": "auto" });
            }
        }
    }
    let raw_inputs = raw_inputs
        .into_iter()
        .map(|(name, property)| (name.to_owned(), property.to_owned()))
        .collect();
    (body, raw_inputs)
}

async fn drive(
    model: &Model,
    response: ProviderResponse,
    raw_inputs: HashMap<String, String>,
    cancel: &CancellationToken,
    reply: &mut Reply,
) -> Result<StopReason, String> {
    reply.start();
    let mut stream = ResponsesStream::new(model, raw_inputs);
    read_sse(response, cancel, |sse| {
        map_event(&mut stream, &sse.data, reply)
    })
    .await?;
    stream.finish(reply)?;
    Ok(reply.message.stop_reason)
}

/// pi `mapCodexEvents`: errors fail the response, and the terminal events
/// (`response.done`, `response.completed`, `response.incomplete`) become a
/// `response.completed` with a normalized status. Returns whether the event was terminal.
fn map_event(
    stream: &mut ResponsesStream<'_>,
    data: &str,
    reply: &mut Reply,
) -> Result<ControlFlow<()>, String> {
    let data = data.trim();
    if data.is_empty() || data == "[DONE]" {
        return Ok(ControlFlow::Continue(()));
    }
    let mut event: Value = serde_json::from_str(data)
        .map_err(|error| format!("Invalid Responses SSE JSON: {error}"))?;
    let Some(kind) = event.get("type").and_then(Value::as_str) else {
        return Ok(ControlFlow::Continue(()));
    };
    match kind {
        "error" => {
            super::http::record_failure(&mut reply.message, &event);
            let field = |key: &str| {
                event
                    .get(key)
                    .or_else(|| event.get("error").and_then(|error| error.get(key)))
                    .and_then(Value::as_str)
                    .filter(|text| !text.is_empty())
            };
            let detail = field("message")
                .or_else(|| field("code"))
                .map_or_else(|| event.to_string(), str::to_owned);
            Err(format!("Responses error: {detail}"))
        }
        "response.failed" => {
            super::http::record_failure(&mut reply.message, &event);
            Err(event
                .pointer("/response/error/message")
                .and_then(Value::as_str)
                .filter(|message| !message.is_empty())
                .unwrap_or("Responses request failed")
                .to_owned())
        }
        "response.done" | "response.completed" | "response.incomplete" => {
            if let Some(response) = event.get_mut("response").and_then(Value::as_object_mut)
                && !response
                    .get("status")
                    .and_then(Value::as_str)
                    .is_some_and(|status| RESPONSE_STATUSES.contains(&status))
            {
                response.remove("status");
            }
            event["type"] = json!("response.completed");
            stream.handle(&event, reply)?;
            Ok(ControlFlow::Break(()))
        }
        _ => stream
            .handle(&event, reply)
            .map(|()| ControlFlow::Continue(())),
    }
}

/// The HTTP failure message: the body's `error.message`, else the raw body, else the
/// status's reason.
fn describe(status: u16, raw: &str, body: Option<&Value>) -> String {
    if let Some(message) = body
        .and_then(|body| body.pointer("/error/message"))
        .and_then(Value::as_str)
        .filter(|message| !message.is_empty())
    {
        return message.to_owned();
    }
    if !raw.is_empty() {
        return raw.to_owned();
    }
    reqwest::StatusCode::from_u16(status)
        .ok()
        .and_then(|status| status.canonical_reason())
        .unwrap_or("Request failed")
        .to_owned()
}
