//! Google Gemini `generateContent` over SSE (`POST {base}/models/{id}:streamGenerateContent`).
//! Port of pi `api/google-shared.ts` and `google-generative-ai.ts`, with oh-my-pi's
//! `google-shared.ts` schema and signature handling. Thought signatures ride on the parts
//! that carry them and are replayed to the same model.

use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;

use futures::stream::BoxStream;
use serde_json::{Map, Value, json};
use tokio_util::sync::CancellationToken;

use crate::api::http::{dispatch, read_sse};
use crate::api::{Api, ProviderRequest, Reply, StreamOptions, ToolChoice, respond};
use crate::cost::calculate_cost;
use crate::event::AssistantEvent;
use crate::json::parse_tool_arguments;
use crate::model::Model;
use crate::retry::is_excluded;
use crate::thinking::{clamp_level, default_thinking_budget, provider_value};
use crate::transcript::{Transcript, current_tools, system_message_text};
use crate::types::{
    AssistantBlock, Message, ProviderFailure, ReasoningReplay, StopReason, ThinkingLevel, ToolCall,
    ToolResultMessage, UserBlock,
};

/// Sent on a function call without a signature of its own (another model's, or a replay
/// that lost it); Gemini accepts it in place of a real one.
const SKIP_SIGNATURE: &str = "skip_thought_signature_validator";

/// Streams Gemini replies.
pub struct GoogleApi {
    http: reqwest::Client,
}

impl GoogleApi {
    pub fn new(http: reqwest::Client) -> Self {
        Self { http }
    }
}

impl Api for GoogleApi {
    fn stream(
        &self,
        model: &Model,
        transcript: Transcript,
        opts: StreamOptions,
        cancel: CancellationToken,
    ) -> BoxStream<'static, AssistantEvent> {
        let tier = model.effective_tier(opts.simple.service_tier);
        let http = self.http.clone();
        let owned_model = model.clone();
        respond(model, tier, cancel, move |mut reply, cancel| async move {
            let result = async {
                let (request, level) = build_request(&owned_model, &transcript, &opts)?;
                // A rewrite or transport may change the setting; only axo's own send attests it.
                if opts.rewrite.is_none() && opts.transport.is_none() {
                    reply.message.provider_thinking_level = level;
                }
                let response = dispatch(
                    &http,
                    &opts,
                    &owned_model,
                    request,
                    &cancel,
                    &mut reply,
                    describe,
                )
                .await?;
                let mut state = Decoder::new(&owned_model, &mut reply);
                read_sse(response, &cancel, |event| state.handle(&event.data)).await?;
                state.finish()
            }
            .await;
            (reply, result)
        })
    }
}

/// The request, and the named `thinkingLevel` sent, if any (for `provider_thinking_level`).
fn build_request(
    model: &Model,
    transcript: &Transcript,
    opts: &StreamOptions,
) -> Result<(ProviderRequest, Option<String>), String> {
    let transcript = transcript.collapse_system_messages();
    let mut body = json!({ "contents": contents(&transcript)? });
    if let Some(text) = transcript
        .initial_system_message()
        .map(system_message_text)
        .filter(|text| !text.is_empty())
    {
        body["systemInstruction"] = json!({ "parts": [{ "text": text }] });
    }
    let tools = current_tools(&transcript);
    if !tools.is_empty() {
        let mut declarations = Vec::with_capacity(tools.len());
        for tool in tools {
            let mut schema = tool.parameters.clone();
            const_to_enum(&mut schema)
                .map_err(|reason| format!("Google cannot encode tool {}: {reason}", tool.name))?;
            declarations.push(json!({
                "name": tool.name,
                "description": tool.description,
                "parametersJsonSchema": schema,
            }));
        }
        body["tools"] = json!([{ "functionDeclarations": declarations }]);
    }
    if opts.simple.tool_choice == Some(ToolChoice::None) {
        body["toolConfig"] = json!({ "functionCallingConfig": { "mode": "NONE" } });
    }
    let mut generation = Map::new();
    if let Some(temperature) = opts.simple.temperature {
        generation.insert("temperature".into(), json!(temperature));
    }
    if let Some(max_tokens) = opts.simple.max_tokens {
        generation.insert("maxOutputTokens".into(), json!(max_tokens));
    }
    let mut sent_level = None;
    if model.reasoning {
        let level = clamp_level(model, opts.simple.thinking);
        let value = provider_value(model, level);
        let config = match (level, value) {
            (ThinkingLevel::Off, Some(value)) => {
                let value = sent_level.insert(value.to_ascii_uppercase());
                json!({ "thinkingLevel": value })
            }
            (ThinkingLevel::Off, None) => json!({ "thinkingBudget": 0 }),
            // An effort the catalog lists is a level; a budget model maps no level.
            (_, Some(value))
                if model
                    .thinking_level_map
                    .as_ref()
                    .is_some_and(|map| map.get(&level).is_some_and(Option::is_some)) =>
            {
                let value = sent_level.insert(value.to_ascii_uppercase());
                json!({ "includeThoughts": true, "thinkingLevel": value })
            }
            _ => json!({
                "includeThoughts": true,
                "thinkingBudget": default_thinking_budget(level),
            }),
        };
        generation.insert("thinkingConfig".into(), config);
    }
    if !generation.is_empty() {
        body["generationConfig"] = Value::Object(generation);
    }

    let headers = opts.request_headers(
        [
            ("accept".to_owned(), Some("text/event-stream".to_owned())),
            (
                "content-type".to_owned(),
                Some("application/json".to_owned()),
            ),
        ],
        [],
        "x-goog-api-key",
        str::to_owned,
    )?;
    let url = format!(
        "{}/models/{}:streamGenerateContent?alt=sse",
        opts.base_url(model),
        model.id
    );
    Ok((ProviderRequest { url, headers, body }, sent_level))
}

/// A replayable signature: Gemini rejects anything that is not base64. Both the standard
/// and the URL-safe alphabet are accepted; some Gemini-compatible hosts return the latter.
fn valid_signature(signature: Option<&str>) -> Option<&str> {
    signature.filter(|signature| {
        !signature.is_empty()
            && signature.len() % 4 == 0
            && signature.trim_end_matches('=').bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'/' | b'-' | b'_')
            })
            && signature.len() - signature.trim_end_matches('=').len() <= 2
    })
}

fn user_parts(content: &[UserBlock]) -> Vec<Value> {
    content
        .iter()
        .filter_map(|block| match block {
            UserBlock::Text { text } if text.is_empty() => None,
            UserBlock::Text { text } => Some(json!({ "text": text })),
            UserBlock::Image { data, mime_type } => {
                Some(json!({ "inlineData": { "mimeType": mime_type, "data": &**data } }))
            }
        })
        .collect()
}

/// `contents`: user and model turns, then one user turn with all parallel tool responses.
fn contents(transcript: &Transcript) -> Result<Vec<Value>, String> {
    let mut contents = Vec::new();
    let mut messages = transcript.iter().peekable();
    while let Some(message) = messages.next() {
        match message {
            Message::User(user) => {
                let parts = user_parts(&user.content);
                if !parts.is_empty() {
                    contents.push(json!({ "role": "user", "parts": parts }));
                }
            }
            Message::Assistant(assistant) => {
                let parts: Vec<Value> = assistant.content.iter().filter_map(model_part).collect();
                if !parts.is_empty() {
                    contents.push(json!({ "role": "model", "parts": parts }));
                }
                let mut results = HashMap::new();
                while let Some(Message::ToolResult(result)) = messages.peek() {
                    if results
                        .insert(result.tool_call_id.as_str(), result)
                        .is_some()
                    {
                        return Err("Cannot replay duplicate Google tool results".into());
                    }
                    messages.next();
                }
                append_responses(&mut contents, assistant.tool_calls(), results)?;
            }
            Message::ToolResult(_) => {
                return Err("Cannot replay unmatched Google tool result".into());
            }
            Message::System(_) => {}
        }
    }
    Ok(contents)
}

/// Pair by local ID (not by name) and send responses in call order. Transports whose
/// wire does not carry IDs can strip them without losing positional correspondence.
fn append_responses<'a>(
    contents: &mut Vec<Value>,
    calls: impl Iterator<Item = &'a ToolCall>,
    mut results: HashMap<&str, &ToolResultMessage>,
) -> Result<(), String> {
    let mut responses = Vec::new();
    let mut images = Vec::new();
    for call in calls {
        let result = results
            .remove(call.id.as_str())
            // A routed result names the inner tool; the wire names the model's call.
            .filter(|_| !call.id.is_empty())
            .ok_or("Cannot replay missing or mismatched Google tool result")?;
        let text: Vec<&str> = result
            .content
            .iter()
            .filter_map(UserBlock::as_text)
            .collect();
        let image_parts: Vec<Value> = user_parts(&result.content)
            .into_iter()
            .filter(|part| part.get("inlineData").is_some())
            .collect();
        let text = if text.is_empty() && !image_parts.is_empty() {
            "(see attached image)".to_owned()
        } else {
            text.join("\n")
        };
        let key = if result.is_error { "error" } else { "output" };
        responses.push(json!({ "functionResponse": {
            "name": call.name,
            "id": call.id,
            "response": { key: text },
        }}));
        if !image_parts.is_empty() {
            images.push(json!({ "text": "Tool result image:" }));
            images.extend(image_parts);
        }
    }
    if !results.is_empty() {
        return Err("Cannot replay unmatched Google tool result".into());
    }
    if !responses.is_empty() {
        contents.push(json!({ "role": "user", "parts": responses }));
    }
    // ponytail: tool-result images always go in a separate user turn; nest them in functionResponse.parts behind a compat flag if it matters
    if !images.is_empty() {
        contents.push(json!({ "role": "user", "parts": images }));
    }
    Ok(())
}

fn model_part(block: &AssistantBlock) -> Option<Value> {
    let signed = |mut part: Value, signature: Option<&str>| {
        if let Some(signature) = valid_signature(signature) {
            part["thoughtSignature"] = json!(signature);
        }
        part
    };
    match block {
        AssistantBlock::Text {
            text,
            text_signature,
        } => {
            let signature = valid_signature(text_signature.as_deref());
            (!text.trim().is_empty() || signature.is_some())
                .then(|| signed(json!({ "text": text }), signature))
        }
        AssistantBlock::Thinking {
            thinking, replay, ..
        } => {
            let signature = match replay {
                Some(ReasoningReplay::GoogleThoughtSignature(signature)) => {
                    valid_signature(Some(signature))
                }
                _ => None,
            };
            (!thinking.trim().is_empty() || signature.is_some())
                .then(|| signed(json!({ "thought": true, "text": thinking }), signature))
        }
        AssistantBlock::ToolCall(call) => {
            let signature =
                valid_signature(call.thought_signature.as_deref()).unwrap_or(SKIP_SIGNATURE);
            Some(json!({
                "functionCall": { "name": call.name, "args": call.arguments, "id": call.id },
                "thoughtSignature": signature,
            }))
        }
    }
}

/// Encode a string or number `const` as a one-value `enum` without widening any
/// existing `enum` constraint. The wire cannot express an empty intersection.
fn const_to_enum(schema: &mut Value) -> Result<(), &'static str> {
    const MAPS: [&str; 6] = [
        "properties",
        "patternProperties",
        "$defs",
        "definitions",
        "dependentSchemas",
        "dependencies",
    ];
    const SCHEMAS: [&str; 16] = [
        "additionalProperties",
        "unevaluatedProperties",
        "propertyNames",
        "items",
        "prefixItems",
        "additionalItems",
        "unevaluatedItems",
        "contains",
        "allOf",
        "anyOf",
        "oneOf",
        "not",
        "if",
        "then",
        "else",
        "contentSchema",
    ];
    let Some(object) = schema.as_object_mut() else {
        return Ok(());
    };
    if let Some(value) = object.get("const")
        && (value.is_string() || value.is_number())
    {
        // serde_json holds `1` and `1.0` unequal; JSON Schema does not.
        let same = |other: &Value| {
            other == value
                || matches!((other.as_f64(), value.as_f64()), (Some(a), Some(b)) if a == b)
        };
        if object.get("enum").is_some_and(|values| {
            !values
                .as_array()
                .is_some_and(|values| values.iter().any(same))
        }) {
            return Err("const is excluded by enum");
        }
        let value = object.remove("const").expect("present");
        object.insert("enum".into(), json!([value]));
    }
    for key in MAPS {
        if let Some(Value::Object(map)) = object.get_mut(key) {
            map.values_mut().try_for_each(const_to_enum)?;
        }
    }
    for key in SCHEMAS {
        match object.get_mut(key) {
            Some(Value::Array(items)) => items.iter_mut().try_for_each(const_to_enum)?,
            Some(value) => const_to_enum(value)?,
            None => {}
        }
    }
    Ok(())
}

/// Decodes the SSE frames into the reply.
struct Decoder<'a> {
    model: &'a Model,
    reply: &'a mut Reply,
    /// The open text or thinking block.
    open: Option<usize>,
    ids: HashSet<String>,
    finished: Option<StopReason>,
    /// Frames decoded so far, reported when the stream ends early.
    frames: usize,
    /// The first prompt block, reported only when the stream ends without a finish reason.
    prompt_block: Option<String>,
}

impl<'a> Decoder<'a> {
    fn new(model: &'a Model, reply: &'a mut Reply) -> Self {
        reply.start();
        Self {
            model,
            reply,
            open: None,
            ids: HashSet::new(),
            finished: None,
            frames: 0,
            prompt_block: None,
        }
    }

    fn close(&mut self) {
        if let Some(index) = self.open.take() {
            self.reply.end_block(index);
        }
    }

    fn handle(&mut self, data: &str) -> Result<ControlFlow<()>, String> {
        if data.trim().is_empty() {
            return Ok(ControlFlow::Continue(()));
        }
        let mut frame: Value = serde_json::from_str(data)
            .map_err(|error| format!("Invalid Google SSE JSON: {error}"))?;
        // The Cloud Code envelope wraps each frame in `response`.
        if frame.get("candidates").is_none()
            && let Some(inner) = frame.get_mut("response").filter(|inner| inner.is_object())
        {
            frame = inner.take();
        }
        if let Some(error) = frame.get("error") {
            let (failure, diagnostic) = stream_failure(error);
            self.reply.message.failure = failure;
            return Err(diagnostic);
        }
        self.frames += 1;
        let candidate = frame.pointer("/candidates/0");
        if self.prompt_block.is_none()
            && let Some(feedback) = frame.get("promptFeedback")
            && feedback["blockReason"]
                .as_str()
                .is_some_and(|r| !r.is_empty())
        {
            self.prompt_block = Some(prompt_block_error(feedback));
        }
        let message = &mut self.reply.message;
        if message.response_id.is_none()
            && let Some(id) = frame["responseId"].as_str().filter(|id| !id.is_empty())
        {
            message.response_id = Some(id.to_owned());
        }
        if let Some(version) = frame["modelVersion"]
            .as_str()
            .filter(|v| *v != self.model.id)
        {
            message.response_model = Some(version.to_owned());
        }
        if let Some(parts) = candidate
            .and_then(|candidate| candidate.pointer("/content/parts"))
            .and_then(Value::as_array)
        {
            for part in parts {
                self.part(part);
            }
        }
        if let Some(reason) = candidate.and_then(|candidate| candidate["finishReason"].as_str()) {
            self.reply.message.raw_stop_reason = Some(reason.to_owned());
            // ponytail: CONTINUATION ends the turn as Length; resume with the continuation token when a provider needs it
            // Any other reason fails the turn in `finish`, after this frame's usage is read.
            self.finished = Some(match reason {
                "STOP" => StopReason::Stop,
                "MAX_TOKENS" | "CONTINUATION" => StopReason::Length,
                _ => StopReason::Error,
            });
        }
        if let Some(usage) = frame.get("usageMetadata") {
            self.usage(usage);
        }
        Ok(ControlFlow::Continue(()))
    }

    fn part(&mut self, part: &Value) {
        let signature = part["thoughtSignature"]
            .as_str()
            .filter(|signature| !signature.is_empty());
        if let Some(call) = part.get("functionCall") {
            self.close();
            let index = self.reply.message.content.len();
            let id = call["id"]
                .as_str()
                .filter(|id| !id.is_empty() && self.ids.insert((*id).to_owned()))
                .map_or_else(
                    || loop {
                        let id = format!("call_{:016x}", rand::random::<u64>());
                        if self.ids.insert(id.clone()) {
                            break id;
                        }
                    },
                    str::to_owned,
                );
            let (arguments, arguments_error) = match &call["args"] {
                Value::Null => Default::default(),
                Value::Object(arguments) => (arguments.clone(), None),
                other => parse_tool_arguments(&other.to_string()),
            };
            let name = call["name"].as_str().unwrap_or_default().to_owned();
            let delta = Value::Object(arguments.clone()).to_string();
            self.reply
                .message
                .content
                .push(AssistantBlock::ToolCall(ToolCall {
                    id: id.clone(),
                    name: name.clone(),
                    arguments,
                    arguments_error,
                    thought_signature: signature.map(str::to_owned),
                }));
            self.reply.emit(AssistantEvent::ToolCallStart {
                content_index: index,
                id,
                name,
            });
            self.reply.emit(AssistantEvent::ToolCallDelta {
                content_index: index,
                delta,
            });
            self.reply.end_block(index);
            return;
        }
        let Some(text) = part["text"].as_str().or_else(|| {
            // A signature-only part may omit its empty text, but signatures on other
            // payloads must not be replayed as text.
            (signature.is_some()
                && part.as_object().is_some_and(|part| {
                    part.keys()
                        .all(|key| matches!(key.as_str(), "thought" | "thoughtSignature"))
                }))
            .then_some("")
        }) else {
            return;
        };
        // An empty unsigned part carries nothing; opening a block for it would leave an empty message.
        if text.is_empty() && signature.is_none() {
            return;
        }
        let thought = part["thought"].as_bool() == Some(true);
        let same_kind = self.open.is_some_and(|index| {
            matches!(
                (&self.reply.message.content[index], thought),
                (AssistantBlock::Thinking { .. }, true) | (AssistantBlock::Text { .. }, false)
            )
        });
        if !same_kind || signature.is_some() {
            self.close();
            let index = self.reply.message.content.len();
            let (block, start) = if thought {
                (
                    AssistantBlock::Thinking {
                        thinking: String::new(),
                        replay: None,
                        redacted: false,
                    },
                    AssistantEvent::ThinkingStart {
                        content_index: index,
                    },
                )
            } else {
                (
                    AssistantBlock::Text {
                        text: String::new(),
                        text_signature: None,
                    },
                    AssistantEvent::TextStart {
                        content_index: index,
                    },
                )
            };
            self.reply.message.content.push(block);
            self.reply.emit(start);
            self.open = Some(index);
        }
        let index = self.open.expect("opened above");
        let delta = text.to_owned();
        let event = match &mut self.reply.message.content[index] {
            AssistantBlock::Thinking {
                thinking, replay, ..
            } => {
                thinking.push_str(text);
                if let Some(signature) = signature {
                    *replay = Some(ReasoningReplay::GoogleThoughtSignature(
                        signature.to_owned(),
                    ));
                }
                AssistantEvent::ThinkingDelta {
                    content_index: index,
                    delta,
                }
            }
            AssistantBlock::Text {
                text: body,
                text_signature,
            } => {
                body.push_str(text);
                if let Some(signature) = signature {
                    *text_signature = Some(signature.to_owned());
                }
                AssistantEvent::TextDelta {
                    content_index: index,
                    delta,
                }
            }
            AssistantBlock::ToolCall(_) => unreachable!("only text blocks stay open"),
        };
        if !text.is_empty() {
            self.reply.emit(event);
        }
        // Coalesce only unsigned fragments; a signed part owns its exact payload.
        if signature.is_some() {
            self.close();
        }
    }

    fn usage(&mut self, metadata: &Value) {
        let count = |key: &str| metadata[key].as_u64();
        let candidates = count("candidatesTokenCount").unwrap_or(0);
        let thinking = count("thoughtsTokenCount").unwrap_or(0);
        let total = count("totalTokenCount").unwrap_or(0);
        let prompt = count("promptTokenCount")
            .unwrap_or_else(|| total.saturating_sub(candidates + thinking));
        let cache_read = count("cachedContentTokenCount").unwrap_or(0).min(prompt);
        let usage = &mut self.reply.message.usage;
        usage.input = prompt - cache_read;
        usage.output = candidates + thinking;
        usage.cache_read = cache_read;
        usage.reasoning = (thinking > 0).then_some(thinking);
        usage.total_tokens = total;
        calculate_cost(self.model, &mut self.reply.message);
    }

    fn finish(mut self) -> Result<StopReason, String> {
        self.close();
        let Some(reason) = self.finished else {
            return Err(self.prompt_block.take().unwrap_or_else(|| {
                format!(
                    "Google stream ended without a finish reason after receiving {} {}",
                    self.frames,
                    if self.frames == 1 { "chunk" } else { "chunks" }
                )
            }));
        };
        match reason {
            StopReason::Error => Err(format!(
                "Provider stopped with: {}",
                self.reply
                    .message
                    .raw_stop_reason
                    .as_deref()
                    .unwrap_or_default()
            )),
            // A truncated reply stays `Length` even when it holds a complete tool call.
            StopReason::Stop if self.reply.message.tool_calls().next().is_some() => {
                Ok(StopReason::ToolUse)
            }
            reason => Ok(reason),
        }
    }
}

/// Prompt-block metadata Google returns instead of candidates (pi
/// `formatGooglePromptBlockError`).
fn prompt_block_error(feedback: &Value) -> String {
    let mut details = vec![format!(
        "Google prompt blocked: {}",
        feedback["blockReason"].as_str().unwrap_or("unknown reason")
    )];
    if let Some(message) = feedback["blockReasonMessage"]
        .as_str()
        .filter(|m| !m.is_empty())
    {
        details.push(message.to_owned());
    }
    let ratings: Vec<String> = feedback["safetyRatings"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|rating| {
            let category = rating["category"].as_str().filter(|c| !c.is_empty())?;
            Some(
                match rating["probability"].as_str().filter(|p| !p.is_empty()) {
                    Some(probability) => format!("{category} ({probability})"),
                    None => category.to_owned(),
                },
            )
        })
        .collect();
    if !ratings.is_empty() {
        details.push(format!(
            "Safety rating{}: {}",
            if ratings.len() == 1 { "" } else { "s" },
            ratings.join(", ")
        ));
    }
    details.join(". ")
}

/// In-band errors may echo request data. Keep only numeric error codes, canonical RPC
/// statuses and the retry classification read from the message before discarding it.
fn stream_failure(error: &Value) -> (Option<ProviderFailure>, String) {
    let code = error["code"]
        .as_u64()
        .filter(|code| (1..=16).contains(code) || (400..600).contains(code));
    let rpc_status = error["status"].as_str().filter(|status| {
        matches!(
            *status,
            "CANCELLED"
                | "UNKNOWN"
                | "INVALID_ARGUMENT"
                | "DEADLINE_EXCEEDED"
                | "NOT_FOUND"
                | "ALREADY_EXISTS"
                | "PERMISSION_DENIED"
                | "RESOURCE_EXHAUSTED"
                | "FAILED_PRECONDITION"
                | "ABORTED"
                | "OUT_OF_RANGE"
                | "UNIMPLEMENTED"
                | "INTERNAL"
                | "UNAVAILABLE"
                | "DATA_LOSS"
                | "UNAUTHENTICATED"
        )
    });
    // The HTTP equivalent of the canonical RPC identity, for status-based retry.
    let rpc_http = match rpc_status.or(match code {
        Some(14) => Some("UNAVAILABLE"),
        Some(8) => Some("RESOURCE_EXHAUSTED"),
        Some(13) => Some("INTERNAL"),
        Some(4) => Some("DEADLINE_EXCEEDED"),
        Some(16) => Some("UNAUTHENTICATED"),
        Some(7) => Some("PERMISSION_DENIED"),
        _ => None,
    }) {
        Some("UNAVAILABLE") => Some(503),
        Some("RESOURCE_EXHAUSTED") => Some(429),
        Some("INTERNAL") => Some(500),
        Some("DEADLINE_EXCEEDED") => Some(504),
        Some("UNAUTHENTICATED") => Some(401),
        Some("PERMISSION_DENIED") => Some(403),
        _ => None,
    };
    // Read only to classify; never stored.
    let excluded = error["message"].as_str().is_some_and(is_excluded);
    let failure = (code.is_some() || rpc_status.is_some() || excluded).then(|| ProviderFailure {
        status: code
            .filter(|code| *code >= 400)
            .map(|code| code as u16)
            .or(rpc_http),
        code: if excluded {
            Some("insufficient_quota".to_owned())
        } else {
            code.map(|code| code.to_string())
                .or_else(|| rpc_status.map(str::to_owned))
        },
        should_retry: excluded.then_some(false),
        ..Default::default()
    });
    let diagnostic = match rpc_status {
        Some(status) => format!("Google API stream error ({status})"),
        None => "Google API stream error".to_owned(),
    };
    (failure, diagnostic)
}

/// The HTTP failure message: `error.message`, else the raw body, after the status.
fn describe(status: u16, raw: &str, body: Option<&Value>) -> String {
    let message = body
        .and_then(|body| body.pointer("/error/message"))
        .and_then(Value::as_str)
        .filter(|message| !message.is_empty())
        .unwrap_or(raw);
    format!("Google API error ({status}): {message}")
}
