//! OpenAI Chat Completions adapter (`openai-completions`). Port of pi
//! `api/openai-completions.ts` for OpenAI-compatible servers (llama.cpp, vLLM,
//! OpenRouter, DeepSeek, …).
//!
//! Differences from pi:
//! - with no API key, the adapter does not require authentication (pi throws), so
//!   keyless local servers work;
//! - not ported: the GitHub Copilot and opencode-go branches, grammar (custom) tools,
//!   per-tool strict JSON-schema sampling (axo tools never request it), sampling
//!   presets, the `PI_CACHE_RETENTION` switch, and the `onPayload`/`onResponse` hooks.

use std::collections::HashMap;
use std::ops::ControlFlow;

use futures::stream::BoxStream;
use indexmap::IndexMap;
use reqwest::header::{HeaderMap, HeaderValue};
use serde_json::{Map, Value, json};
use tokio_util::sync::CancellationToken;

use crate::api::http::{dispatch, read_sse};
use crate::api::sse::SseEvent;
use crate::api::{
    ABORTED, Api, CacheRetention, ProviderRequest, Reply, SimpleStreamOptions, StreamOptions,
    respond, served_tier,
};
use crate::cost::{apply_billed_total, calculate_cost, is_open_router};
use crate::estimate::clamp_max_tokens_to_context;
use crate::event::AssistantEvent;
use crate::json::parse_tool_arguments;
use crate::model::{
    ApiKind, CacheControlFormat, ChatTemplateValue, InputKind, MaxTokensField, Model,
    PromptCacheKeyMode, SessionAffinityFormat, ThinkingFormat, ThinkingTokenBudgetField,
    ThinkingVar, tier_wire,
};
use crate::thinking::{MIN_ANSWER_TOKENS, clamp_level, default_thinking_budget, provider_value};
use crate::transcript::{
    Transcript, render_system_message_update, resolve_transcript_tools, system_message_text,
};
use crate::types::{
    AssistantBlock, AssistantMessage, JsonMap, Message, ReasoningReplay, ServiceTier, StopReason,
    ThinkingLevel, ToolCall, ToolSpec, Usage, UserBlock,
};

/// Delta fields that carry reasoning text, in the order they are read: llama.cpp uses
/// `reasoning_content`, other servers `reasoning`; some send both with the same text, so
/// the first non-empty one wins.
const REASONING_FIELDS: [&str; 3] = ["reasoning_content", "reasoning", "reasoning_text"];

/// Provider error bodies longer than this are truncated in error messages.
const MAX_PROVIDER_ERROR_BODY_CHARS: usize = 4000;

/// The OpenAI Chat Completions API.
#[derive(Debug, Clone)]
pub struct CompletionsApi {
    http: reqwest::Client,
}

impl CompletionsApi {
    pub fn new(http: reqwest::Client) -> Self {
        Self { http }
    }
}

impl Api for CompletionsApi {
    fn stream(
        &self,
        model: &Model,
        transcript: Transcript,
        opts: StreamOptions,
        cancel: CancellationToken,
    ) -> BoxStream<'static, AssistantEvent> {
        let response_model = model.clone();
        let http = self.http.clone();
        let tier = model.effective_tier(opts.simple.service_tier);
        respond(model, tier, cancel, move |reply, cancel| async move {
            let mut response = Response::new(response_model, reply);
            let result = response.request(&http, &transcript, &opts, &cancel).await;
            (response.reply, result)
        })
    }
}

/// Compat flags after auto-detection from provider id and base URL, overridden field by
/// field by the explicit `model.compat` (pi `detectCompat` + `getCompat`).
struct ResolvedCompat {
    supports_store: bool,
    supports_developer_role: bool,
    supports_reasoning_effort: bool,
    supports_usage_in_streaming: bool,
    supports_finish_reason: bool,
    max_tokens_field: MaxTokensField,
    requires_tool_result_name: bool,
    requires_assistant_after_tool_result: bool,
    requires_non_null_assistant_content: bool,
    requires_tools_with_tool_history: bool,
    prompt_cache_key_mode: PromptCacheKeyMode,
    /// OpenRouter reports the upstream finish reason next to its own.
    is_open_router: bool,
    requires_thinking_as_text: bool,
    requires_reasoning_content_on_assistant_messages: bool,
    thinking_format: ThinkingFormat,
    zai_tool_stream: bool,
    supports_thinking_token_budget: bool,
    thinking_token_budget_field: Option<ThinkingTokenBudgetField>,
    supports_strict_mode: bool,
    supports_mid_convo_system_messages: bool,
    cache_control_format: Option<CacheControlFormat>,
    send_session_affinity_headers: bool,
    session_affinity_format: SessionAffinityFormat,
}

fn resolve_compat(model: &Model, base_url: &str) -> ResolvedCompat {
    let provider = model.provider.as_str();
    let is_zai = provider == "zai"
        || provider == "zai-coding-cn"
        || base_url.contains("api.z.ai")
        || base_url.contains("open.bigmodel.cn");
    let is_together = provider == "together"
        || base_url.contains("api.together.ai")
        || base_url.contains("api.together.xyz");
    let is_moonshot = provider == "moonshotai"
        || provider == "moonshotai-cn"
        || base_url.contains("api.moonshot.");
    let is_open_router = is_open_router(provider, base_url);
    let is_cloudflare_workers_ai =
        provider == "cloudflare-workers-ai" || base_url.contains("api.cloudflare.com");
    let is_cloudflare_ai_gateway =
        provider == "cloudflare-ai-gateway" || base_url.contains("gateway.ai.cloudflare.com");
    let is_nvidia = provider == "nvidia" || base_url.contains("integrate.api.nvidia.com");
    let is_ant_ling = provider == "ant-ling" || base_url.contains("api.ant-ling.com");
    let is_cerebras = provider == "cerebras" || base_url.contains("cerebras.ai");
    let is_deepseek = provider == "deepseek" || base_url.to_lowercase().contains("deepseek.com");
    let is_grok = provider == "xai" || base_url.contains("api.x.ai");
    let is_chutes = base_url.contains("chutes.ai");

    let non_standard = is_nvidia
        || is_cerebras
        || is_grok
        || is_together
        || is_chutes
        || is_deepseek
        || is_zai
        || is_moonshot
        || provider == "opencode"
        || base_url.contains("opencode.ai")
        || is_cloudflare_workers_ai
        || is_cloudflare_ai_gateway
        || is_ant_ling;
    let use_max_tokens = is_chutes
        || is_deepseek
        || is_moonshot
        || is_cloudflare_ai_gateway
        || is_together
        || is_nvidia
        || is_ant_ling
        || is_zai;
    // The developer role is OpenAI's own; every host accepts `system`.
    let is_open_ai = provider == "openai" || base_url.contains("api.openai.com");
    let detected_thinking_format = if is_deepseek {
        ThinkingFormat::Deepseek
    } else if is_zai {
        ThinkingFormat::Zai
    } else if is_together {
        ThinkingFormat::Together
    } else if is_ant_ling {
        ThinkingFormat::AntLing
    } else if is_open_router {
        ThinkingFormat::Openrouter
    } else {
        ThinkingFormat::Openai
    };

    let compat = &model.compat;
    ResolvedCompat {
        supports_store: compat.supports_store.unwrap_or(!non_standard),
        supports_developer_role: compat.supports_developer_role.unwrap_or(is_open_ai),
        supports_reasoning_effort: compat.supports_reasoning_effort.unwrap_or(
            !is_grok
                && !is_zai
                && !is_moonshot
                && !is_together
                && !is_cloudflare_ai_gateway
                && !is_nvidia
                && !is_ant_ling,
        ),
        supports_usage_in_streaming: compat.supports_usage_in_streaming.unwrap_or(true),
        supports_finish_reason: compat.supports_finish_reason.unwrap_or(true),
        max_tokens_field: compat.max_tokens_field.unwrap_or(if use_max_tokens {
            MaxTokensField::MaxTokens
        } else {
            MaxTokensField::MaxCompletionTokens
        }),
        requires_tool_result_name: compat.requires_tool_result_name.unwrap_or(false),
        requires_assistant_after_tool_result: compat
            .requires_assistant_after_tool_result
            .unwrap_or(false),
        requires_non_null_assistant_content: compat
            .requires_non_null_assistant_content
            .unwrap_or(false),
        requires_tools_with_tool_history: compat.requires_tools_with_tool_history.unwrap_or(false),
        prompt_cache_key_mode: compat
            .prompt_cache_key_mode
            .unwrap_or(PromptCacheKeyMode::Auto),
        is_open_router,
        requires_thinking_as_text: compat.requires_thinking_as_text.unwrap_or(false),
        requires_reasoning_content_on_assistant_messages: compat
            .requires_reasoning_content_on_assistant_messages
            .unwrap_or(is_deepseek),
        thinking_format: compat.thinking_format.unwrap_or(detected_thinking_format),
        zai_tool_stream: compat.zai_tool_stream.unwrap_or(false),
        supports_thinking_token_budget: compat.supports_thinking_token_budget.unwrap_or(false),
        thinking_token_budget_field: compat.thinking_token_budget_field,
        // OpenAI compatibility alone does not imply strict JSON-schema tool support.
        supports_strict_mode: compat.supports_strict_mode.unwrap_or(false),
        supports_mid_convo_system_messages: compat
            .supports_mid_convo_system_messages
            .unwrap_or(false),
        cache_control_format: compat.cache_control_format.or((provider == "openrouter"
            && model.id.starts_with("anthropic/"))
        .then_some(CacheControlFormat::Anthropic)),
        send_session_affinity_headers: compat
            .send_session_affinity_headers
            .unwrap_or(is_open_router),
        session_affinity_format: compat.session_affinity_format.unwrap_or(if is_open_router {
            SessionAffinityFormat::Openrouter
        } else {
            SessionAffinityFormat::Openai
        }),
    }
}

fn build_headers(compat: &ResolvedCompat, opts: &StreamOptions) -> Result<HeaderMap, String> {
    let mut headers = Vec::new();
    if let Some(session_id) = &opts.simple.session_id
        && compat.send_session_affinity_headers
    {
        let names: &[&str] = match compat.session_affinity_format {
            SessionAffinityFormat::Openrouter => &["x-session-id"],
            SessionAffinityFormat::Openai => {
                &["session_id", "x-client-request-id", "x-session-affinity"]
            }
            _ => &["x-client-request-id", "x-session-affinity"],
        };
        headers.extend(
            names
                .iter()
                .map(|name| ((*name).to_owned(), Some(session_id.clone()))),
        );
    }
    opts.request_headers(headers, [], "authorization", |key| format!("Bearer {key}"))
}

/// The request body (pi `streamSimple` + `buildParams`).
fn build_params(
    model: &Model,
    transcript: &Transcript,
    simple: &SimpleStreamOptions,
    compat: &ResolvedCompat,
    base_url: &str,
    tier: ServiceTier,
) -> Value {
    let effort = Some(clamp_level(model, simple.thinking)).filter(|l| *l != ThinkingLevel::Off);
    let resolved = transcript.resolve(compat.supports_mid_convo_system_messages);
    let messages = resolved.messages();
    let support = model.tool_support();
    let transcript_tools = resolve_transcript_tools(messages, support);
    let mut converted = convert_messages(
        model,
        messages,
        compat,
        transcript_tools.folded_system_messages,
    );
    let has_tool_history = messages.iter().any(|message| match message {
        Message::ToolResult(_) => true,
        Message::Assistant(assistant) => assistant.tool_calls().next().is_some(),
        _ => false,
    });
    let mut tools = if !transcript_tools.request_tools.is_empty() {
        Some(convert_tools(&transcript_tools.request_tools, compat))
    } else if compat.requires_tools_with_tool_history && has_tool_history {
        // Anthropic behind LiteLLM-style proxies requires `tools` when the history has
        // tool calls or results; other servers reject an empty list.
        Some(Vec::new())
    } else {
        None
    };
    if compat.cache_control_format == Some(CacheControlFormat::Anthropic)
        && let Some(marker) = simple.cache_retention.cache_control()
    {
        apply_cache_control(&mut converted, tools.as_mut(), &marker);
    }

    let max_tokens = clamp_max_tokens_to_context(
        model,
        transcript.messages(),
        simple.max_tokens.unwrap_or(model.max_tokens),
    );

    let mut params = Map::new();
    params.insert("model".into(), model.id.clone().into());
    params.insert("messages".into(), Value::Array(converted));
    params.insert("stream".into(), true.into());
    if let Some(choice) = simple.tool_choice {
        params.insert("tool_choice".into(), choice.as_str().into());
    }
    let cache_key = match compat.prompt_cache_key_mode {
        PromptCacheKeyMode::Enabled => true,
        PromptCacheKeyMode::Disabled => false,
        PromptCacheKeyMode::Auto => base_url.contains("api.openai.com"),
    };
    if cache_key
        && simple.cache_retention != CacheRetention::None
        && let Some(session_id) = &simple.session_id
    {
        params.insert(
            "prompt_cache_key".into(),
            session_id.chars().take(64).collect::<String>().into(),
        );
    }
    if compat.supports_usage_in_streaming {
        params.insert("stream_options".into(), json!({ "include_usage": true }));
    }
    if compat.supports_store {
        params.insert("store".into(), false.into());
    }
    let max_tokens_field = match compat.max_tokens_field {
        MaxTokensField::MaxTokens => "max_tokens",
        MaxTokensField::MaxCompletionTokens => "max_completion_tokens",
    };
    params.insert(max_tokens_field.into(), max_tokens.into());
    if let Some(temperature) = simple.temperature {
        params.insert("temperature".into(), temperature.into());
    }
    if let Some(tools) = tools {
        let has_tools = !tools.is_empty();
        params.insert("tools".into(), Value::Array(tools));
        if has_tools && compat.zai_tool_stream {
            params.insert("tool_stream".into(), true.into());
        }
    }
    if let Some(priority) = model.compat.vllm_priority {
        params.insert("priority".into(), priority.into());
    }
    if let Some(name) = tier_wire(ApiKind::OpenAiCompletions, tier) {
        params.insert("service_tier".into(), name.into());
    }

    let budget_field = compat.thinking_token_budget_field.or(compat
        .supports_thinking_token_budget
        .then_some(ThinkingTokenBudgetField::ThinkingTokenBudget));
    let thinking_budget = effort
        .filter(|_| model.reasoning)
        .map(|level| {
            default_thinking_budget(level).min(max_tokens.saturating_sub(MIN_ANSWER_TOKENS))
        })
        .filter(|budget| *budget > 0);

    // `None`: no map entry (provider default); `Some(None)`: unsupported (`null`).
    let off = model
        .thinking_level_map
        .as_ref()
        .and_then(|map| map.get(&ThinkingLevel::Off))
        .cloned();
    let off_supported = !matches!(off, Some(None));
    // pi `thinkingLevelMap[level] ?? level`.
    let effort_value = |level: ThinkingLevel| {
        provider_value(model, level).unwrap_or_else(|| level.as_str().to_owned())
    };
    // The mapped value of the requested level, or of `off` when thinking is off.
    let requested_value = match effort {
        Some(level) => provider_value(model, level),
        None => off.clone().flatten(),
    };
    let reasoning = model.reasoning;
    match compat.thinking_format {
        ThinkingFormat::Zai if reasoning => {
            params.insert(
                "thinking".into(),
                match effort {
                    Some(_) => json!({ "type": "enabled", "clear_thinking": false }),
                    None => json!({ "type": "disabled" }),
                },
            );
            if let Some(level) = effort
                && compat.supports_reasoning_effort
                && let Some(value) = provider_value(model, level)
            {
                params.insert("reasoning_effort".into(), value.into());
            }
        }
        ThinkingFormat::Qwen if reasoning => {
            params.insert("enable_thinking".into(), effort.is_some().into());
            if let Some(level) = effort
                && compat.supports_reasoning_effort
            {
                params.insert("reasoning_effort".into(), effort_value(level).into());
            }
        }
        ThinkingFormat::QwenChatTemplate if reasoning => {
            params.insert(
                "chat_template_kwargs".into(),
                json!({ "enable_thinking": effort.is_some(), "preserve_thinking": true }),
            );
        }
        ThinkingFormat::ChatTemplate if reasoning => {
            if let Some(values) = chat_template_values(
                model.compat.chat_template_kwargs.as_ref(),
                effort,
                requested_value.as_deref(),
                thinking_budget,
            ) {
                params.insert("chat_template_kwargs".into(), values.into());
            }
        }
        ThinkingFormat::Baseten if reasoning => {
            if let Some(values) = chat_template_values(
                model.compat.chat_template_args.as_ref(),
                effort,
                requested_value.as_deref(),
                thinking_budget,
            ) {
                params.insert("chat_template_args".into(), values.into());
            }
            if compat.supports_reasoning_effort
                && let Some(value) = requested_value
            {
                params.insert("reasoning_effort".into(), value.into());
            }
        }
        ThinkingFormat::Deepseek if reasoning => {
            if effort.is_some() {
                params.insert("thinking".into(), json!({ "type": "enabled" }));
            } else if off_supported {
                params.insert("thinking".into(), json!({ "type": "disabled" }));
            }
            if let Some(level) = effort
                && compat.supports_reasoning_effort
            {
                params.insert("reasoning_effort".into(), effort_value(level).into());
            }
        }
        ThinkingFormat::Openrouter if reasoning => match effort {
            Some(level) => {
                params.insert("reasoning".into(), json!({ "effort": effort_value(level) }));
            }
            None if off_supported => {
                let value = off.flatten().unwrap_or_else(|| "none".to_owned());
                params.insert("reasoning".into(), json!({ "effort": value }));
            }
            None => {}
        },
        ThinkingFormat::AntLing if reasoning && effort.is_some() => {
            let mapped = effort.and_then(|level| {
                model
                    .thinking_level_map
                    .as_ref()
                    .and_then(|map| map.get(&level))
                    .cloned()
                    .flatten()
            });
            if let Some(value) = mapped {
                params.insert("reasoning".into(), json!({ "effort": value }));
            }
        }
        ThinkingFormat::Together if reasoning => {
            params.insert("reasoning".into(), json!({ "enabled": effort.is_some() }));
            if let Some(level) = effort
                && compat.supports_reasoning_effort
            {
                params.insert("reasoning_effort".into(), effort_value(level).into());
            }
        }
        ThinkingFormat::StringThinking if reasoning => match effort {
            Some(level) => {
                params.insert("thinking".into(), effort_value(level).into());
            }
            None if off_supported => {
                let value = off.flatten().unwrap_or_else(|| "none".to_owned());
                params.insert("thinking".into(), value.into());
            }
            None => {}
        },
        // OpenAI-style `reasoning_effort`, also the fallback of every other format.
        _ if reasoning && compat.supports_reasoning_effort => match effort {
            Some(level) => {
                params.insert("reasoning_effort".into(), effort_value(level).into());
            }
            None => {
                if let Some(Some(value)) = off {
                    params.insert("reasoning_effort".into(), value.into());
                }
            }
        },
        _ => {}
    }

    // Reasoning and answer share max_tokens, so an uncapped reasoning phase could
    // consume the whole response; the budget field caps it whatever the format.
    if let Some(field) = budget_field
        && let Some(budget) = thinking_budget
    {
        let field = match field {
            ThinkingTokenBudgetField::ThinkingTokenBudget => "thinking_token_budget",
            ThinkingTokenBudgetField::ThinkingBudget => "thinking_budget",
            ThinkingTokenBudgetField::ThinkingBudgetTokens => "thinking_budget_tokens",
        };
        params.insert(field.into(), budget.into());
    }
    if let Some(routing) = &model.compat.open_router_routing
        && truthy(Some(routing))
    {
        params.insert("provider".into(), routing.clone());
    }
    if let Some(routing) = &model.compat.vercel_gateway_routing {
        let mut gateway = Map::new();
        for key in ["only", "order"] {
            if let Some(value) = routing.get(key).filter(|value| truthy(Some(value))) {
                gateway.insert(key.into(), value.clone());
            }
        }
        if !gateway.is_empty() {
            params.insert("providerOptions".into(), json!({ "gateway": gateway }));
        }
    }
    Value::Object(params)
}

/// Resolve `chat_template_kwargs`/`chat_template_args` values; `None` when nothing is
/// left. `requested_value` is the mapped value of the requested level (or of `off`).
fn chat_template_values(
    values: Option<&IndexMap<String, ChatTemplateValue>>,
    effort: Option<ThinkingLevel>,
    requested_value: Option<&str>,
    thinking_budget: Option<u64>,
) -> Option<Map<String, Value>> {
    let mut resolved = Map::new();
    for (key, value) in values.into_iter().flatten() {
        let value = match value {
            ChatTemplateValue::Literal(value) => Some(value.clone()),
            ChatTemplateValue::Var { omit_when_off, .. }
                if effort.is_none() && *omit_when_off == Some(true) =>
            {
                None
            }
            ChatTemplateValue::Var { var, .. } => match var {
                ThinkingVar::Enabled => Some(effort.is_some().into()),
                ThinkingVar::Budget => thinking_budget.map(Value::from),
                ThinkingVar::Effort => requested_value.map(Value::from),
            },
        };
        if let Some(value) = value {
            resolved.insert(key.clone(), value);
        }
    }
    (!resolved.is_empty()).then_some(resolved)
}

/// Function tools; `strict: false` is sent only when the server accepts the field.
fn convert_tools(tools: &[ToolSpec], compat: &ResolvedCompat) -> Vec<Value> {
    tools
        .iter()
        .map(|tool| {
            let mut function = Map::new();
            function.insert("name".into(), tool.name.clone().into());
            function.insert("description".into(), tool.description.clone().into());
            function.insert("parameters".into(), tool.parameters.clone());
            if compat.supports_strict_mode {
                function.insert("strict".into(), false.into());
            }
            json!({ "type": "function", "function": function })
        })
        .collect()
}

/// Convert the resolved transcript to Chat Completions messages (pi `convertMessages`).
/// `folded_system_messages` leading system messages already have their tools in the
/// request's `tools`; later ones declare added tools in place.
fn convert_messages(
    model: &Model,
    messages: &[Message],
    compat: &ResolvedCompat,
    folded_system_messages: usize,
) -> Vec<Value> {
    // The calls of the latest assistant message; its results follow it directly.
    let mut call_names: Vec<(&str, &str)> = Vec::new();
    let instruction_role = if model.reasoning && compat.supports_developer_role {
        "developer"
    } else {
        "system"
    };
    let bridge = json!({ "role": "assistant", "content": "I have processed the tool results." });
    let mut params = Vec::new();
    let mut last_was_tool_result = false;
    let mut system_index = 0;
    let mut i = 0;
    while i < messages.len() {
        let message = &messages[i];
        // Some providers reject a user message right after tool results.
        if compat.requires_assistant_after_tool_result
            && last_was_tool_result
            && matches!(message, Message::User(_))
        {
            params.push(bridge.clone());
        }
        match message {
            Message::System(system) => {
                if system_index >= folded_system_messages && !system.tools_added.is_empty() {
                    params.push(json!({
                        "role": "system",
                        "tools": convert_tools(&system.tools_added, compat),
                    }));
                }
                system_index += 1;
                let text = if i == 0 {
                    system_message_text(system)
                } else {
                    render_system_message_update(system)
                };
                if !text.is_empty() {
                    params.push(json!({ "role": instruction_role, "content": text }));
                }
            }
            Message::User(user) => {
                let content: Vec<Value> = user
                    .content
                    .iter()
                    .filter_map(|block| match block {
                        UserBlock::Text { text } if text.is_empty() => None,
                        UserBlock::Text { text } => Some(json!({ "type": "text", "text": text })),
                        UserBlock::Image { data, mime_type } => Some(json!({
                            "type": "image_url",
                            "image_url": { "url": format!("data:{mime_type};base64,{data}") },
                        })),
                    })
                    .collect();
                if content.is_empty() {
                    i += 1;
                    continue;
                }
                params.push(json!({ "role": "user", "content": content }));
            }
            Message::Assistant(assistant) => {
                if compat.requires_tool_result_name {
                    call_names.clear();
                    call_names.extend(
                        assistant
                            .tool_calls()
                            .map(|call| (call.id.as_str(), call.name.as_str())),
                    );
                }
                let Some(converted) = convert_assistant(model, assistant, compat) else {
                    i += 1;
                    continue;
                };
                params.push(converted);
            }
            Message::ToolResult(_) => {
                let mut images = Vec::new();
                while let Some(Message::ToolResult(result)) = messages.get(i) {
                    let text = result
                        .content
                        .iter()
                        .filter_map(UserBlock::as_text)
                        .collect::<Vec<_>>()
                        .join("\n");
                    let has_images = result
                        .content
                        .iter()
                        .any(|block| matches!(block, UserBlock::Image { .. }));
                    let text = if !text.trim().is_empty() {
                        text
                    } else if has_images {
                        "(see attached image)".to_owned()
                    } else {
                        "(no tool output)".to_owned()
                    };
                    let mut tool_message = json!({
                        "role": "tool",
                        "content": text,
                        "tool_call_id": result.tool_call_id,
                    });
                    if compat.requires_tool_result_name {
                        // Routed results name the inner tool; the wire must name the model's call.
                        let name = call_names
                            .iter()
                            .find(|(id, _)| *id == result.tool_call_id)
                            .map_or(result.tool_name.as_str(), |(_, name)| name);
                        if !name.is_empty() {
                            tool_message["name"] = name.into();
                        }
                    }
                    params.push(tool_message);
                    if has_images && model.input.contains(&InputKind::Image) {
                        images.extend(result.content.iter().filter_map(|block| match block {
                            UserBlock::Image { data, mime_type } => Some(json!({
                                "type": "image_url",
                                "image_url": { "url": format!("data:{mime_type};base64,{data}") },
                            })),
                            UserBlock::Text { .. } => None,
                        }));
                    }
                    i += 1;
                }
                // Tool messages cannot hold images: they follow in a user message.
                if images.is_empty() {
                    last_was_tool_result = true;
                } else {
                    if compat.requires_assistant_after_tool_result {
                        params.push(bridge.clone());
                    }
                    let mut content = vec![json!({
                        "type": "text",
                        "text": "Attached image(s) from tool result:",
                    })];
                    content.extend(images);
                    params.push(json!({ "role": "user", "content": content }));
                    last_was_tool_result = false;
                }
                continue;
            }
        }
        last_was_tool_result = false;
        i += 1;
    }
    params
}

/// One assistant message, or `None` when it has neither content nor tool calls (some
/// providers reject empty assistant messages, e.g. from an aborted response).
fn convert_assistant(
    model: &Model,
    assistant: &AssistantMessage,
    compat: &ResolvedCompat,
) -> Option<Value> {
    let mut message = Map::new();
    message.insert("role".into(), "assistant".into());
    // Some providers reject null content.
    message.insert(
        "content".into(),
        if compat.requires_assistant_after_tool_result || compat.requires_non_null_assistant_content
        {
            "".into()
        } else {
            Value::Null
        },
    );
    let texts: Vec<&str> = assistant
        .content
        .iter()
        .filter_map(|block| match block {
            AssistantBlock::Text { text, .. } if !text.trim().is_empty() => Some(text.as_str()),
            _ => None,
        })
        .collect();
    let assistant_text = texts.concat();
    let thinking: Vec<(&str, Option<&ReasoningReplay>)> = assistant
        .content
        .iter()
        .filter_map(|block| match block {
            AssistantBlock::Thinking {
                thinking, replay, ..
            } => Some((thinking.as_str(), replay.as_ref())),
            _ => None,
        })
        .collect();
    let preserved_details = thinking.iter().find_map(|(_, replay)| match replay {
        Some(ReasoningReplay::ReasoningDetails(Value::Array(details)))
            if !details.is_empty() && details.iter().all(is_reasoning_detail) =>
        {
            Some(Value::Array(details.clone()))
        }
        _ => None,
    });
    // Copilot sends one opaque value per reasoning segment; the latest one is replayed.
    let opaque = match &preserved_details {
        Some(_) => None,
        None => thinking.iter().rev().find_map(|(_, replay)| match replay {
            Some(ReasoningReplay::ReasoningOpaque { opaque, field }) if !opaque.is_empty() => {
                Some((opaque.as_str(), field.as_deref()))
            }
            _ => None,
        }),
    };
    let non_empty_thinking: Vec<&(&str, Option<&ReasoningReplay>)> = thinking
        .iter()
        .filter(|(text, _)| !text.trim().is_empty())
        .collect();

    if let Some((_, first_replay)) = non_empty_thinking.first() {
        if compat.requires_thinking_as_text {
            // Plain text without tags, so the model does not learn to mimic them.
            let thinking_text = non_empty_thinking
                .iter()
                .map(|(text, _)| *text)
                .collect::<Vec<_>>()
                .join("\n\n");
            let mut parts = vec![json!({ "type": "text", "text": thinking_text })];
            parts.extend(
                texts
                    .iter()
                    .map(|text| json!({ "type": "text", "text": text })),
            );
            message.insert("content".into(), Value::Array(parts));
        } else {
            // Content is always a plain string: some models mirror content parts literally.
            if !assistant_text.is_empty() {
                message.insert("content".into(), assistant_text.into());
            }
            // Replay reasoning under the field the server streamed it in, unless the
            // structured `reasoning_details` carry it.
            let field = match (opaque, first_replay) {
                (Some((_, field)), _) => field,
                (None, Some(ReasoningReplay::ReasoningField(field))) => Some(field.as_str()),
                _ => None,
            };
            if preserved_details.is_none()
                && let Some(field) = field
                && REASONING_FIELDS.contains(&field)
            {
                let reasoning = non_empty_thinking
                    .iter()
                    .map(|(text, _)| *text)
                    .collect::<Vec<_>>()
                    .join("\n");
                message.insert(field.to_owned(), reasoning.into());
            }
        }
    } else if !assistant_text.is_empty() {
        message.insert("content".into(), assistant_text.into());
    }

    let tool_calls: Vec<Value> = assistant
        .tool_calls()
        .map(|call| {
            json!({
                "id": call.id,
                "type": "function",
                "function": {
                    "name": call.name,
                    "arguments": Value::Object(call.arguments.clone()).to_string(),
                },
            })
        })
        .collect();
    let has_tool_calls = !tool_calls.is_empty();
    if has_tool_calls {
        message.insert("tool_calls".into(), Value::Array(tool_calls));
    }
    if let Some(details) = preserved_details {
        message.insert("reasoning_details".into(), details);
    } else if let Some((opaque, _)) = opaque {
        message.insert("reasoning_opaque".into(), opaque.into());
    }
    if compat.requires_reasoning_content_on_assistant_messages
        && model.reasoning
        && !message.contains_key("reasoning_content")
    {
        message.insert("reasoning_content".into(), "".into());
    }
    let has_content = match message.get("content") {
        Some(Value::String(text)) => !text.is_empty(),
        Some(Value::Array(parts)) => !parts.is_empty(),
        _ => false,
    };
    (has_content || has_tool_calls).then_some(Value::Object(message))
}

/// Anthropic-style cache markers for OpenAI-compatible proxies: on the first
/// system/developer message, the last tool, and the last text part of the last
/// user/assistant/tool message.
fn apply_cache_control(messages: &mut [Value], tools: Option<&mut Vec<Value>>, marker: &Value) {
    let add = |message: &mut Value| -> bool {
        match message.get_mut("content") {
            Some(Value::String(text)) if !text.is_empty() => {
                let text = std::mem::take(text);
                message["content"] =
                    json!([{ "type": "text", "text": text, "cache_control": marker }]);
                true
            }
            Some(Value::Array(parts)) => match parts
                .iter_mut()
                .rev()
                .find(|part| part.get("type").and_then(Value::as_str) == Some("text"))
            {
                Some(part) => {
                    part["cache_control"] = marker.clone();
                    true
                }
                None => false,
            },
            _ => false,
        }
    };
    let role = |message: &Value| {
        message
            .get("role")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned()
    };
    if let Some(system) = messages
        .iter_mut()
        .find(|message| matches!(role(message).as_str(), "system" | "developer"))
    {
        add(system);
    }
    if let Some(last) = tools.and_then(|tools| tools.last_mut()) {
        last["cache_control"] = marker.clone();
    }
    for message in messages.iter_mut().rev() {
        if matches!(role(message).as_str(), "user" | "assistant" | "tool") && add(message) {
            return;
        }
    }
}

/// JavaScript truthiness of an optional JSON value.
fn truthy(value: Option<&Value>) -> bool {
    match value {
        None | Some(Value::Null) | Some(Value::Bool(false)) => false,
        Some(Value::String(text)) => !text.is_empty(),
        Some(Value::Number(number)) => number.as_f64().is_some_and(|n| n != 0.0),
        Some(_) => true,
    }
}

/// An OpenRouter `reasoning_details` entry pi knows how to replay.
fn is_reasoning_detail(detail: &Value) -> bool {
    let Some(fields) = detail.as_object() else {
        return false;
    };
    let common = fields
        .get("id")
        .is_none_or(|id| id.is_null() || id.is_string())
        && fields.get("format").is_none_or(Value::is_string)
        && fields.get("index").is_none_or(Value::is_number);
    common
        && match fields.get("type").and_then(Value::as_str) {
            Some("reasoning.summary") => fields.get("summary").is_some_and(Value::is_string),
            Some("reasoning.encrypted") => fields.get("data").is_some_and(Value::is_string),
            Some("reasoning.text") => {
                fields.get("text").is_some_and(Value::is_string)
                    && fields
                        .get("signature")
                        .is_none_or(|signature| signature.is_null() || signature.is_string())
            }
            _ => false,
        }
}

/// A streamed `reasoning_details` delta pi knows how to replay; a signature-only
/// `reasoning.text` delta is kept with empty text.
fn parse_reasoning_detail(detail: &Value) -> Option<Value> {
    if is_reasoning_detail(detail) {
        return Some(detail.clone());
    }
    let fields = detail.as_object()?;
    let signature_only = fields.get("type").and_then(Value::as_str) == Some("reasoning.text")
        && fields.get("text").is_none_or(Value::is_null)
        && fields
            .get("signature")
            .and_then(Value::as_str)
            .is_some_and(|signature| !signature.is_empty());
    let mut detail = fields.clone();
    detail.insert("text".into(), "".into());
    let detail = Value::Object(detail);
    (signature_only && is_reasoning_detail(&detail)).then_some(detail)
}

/// Append a streamed `reasoning_details` delta: consecutive text or summary deltas of the
/// same entry merge into one logical entry; entries with another `index` and encrypted
/// entries stay discrete.
fn append_reasoning_detail(details: &mut Vec<Value>, detail: &Value) {
    let kind = detail.get("type").and_then(Value::as_str);
    let index = |detail: &Value| {
        detail
            .get("index")
            .filter(|index| !index.is_null())
            .cloned()
    };
    let same_index = details
        .last()
        .is_some_and(|last| match (index(last), index(detail)) {
            (Some(last), Some(new)) => last.as_f64() == new.as_f64(),
            _ => true,
        });
    let merged_field = match kind {
        Some("reasoning.text") => Some("text"),
        Some("reasoning.summary") => Some("summary"),
        _ => None,
    };
    if same_index
        && let Some(field) = merged_field
        && let Some(source) = detail.as_object()
        && let Some(Value::Object(last)) = details.last_mut()
        && last.get("type").and_then(Value::as_str) == kind
    {
        let merged = format!(
            "{}{}",
            last.get(field).and_then(Value::as_str).unwrap_or_default(),
            source
                .get(field)
                .and_then(Value::as_str)
                .unwrap_or_default(),
        );
        last.insert(field.into(), merged.into());
        if field == "text"
            && !truthy(last.get("signature"))
            && let Some(signature) = source.get("signature")
        {
            last.insert("signature".into(), signature.clone());
        }
        for key in ["id", "index"] {
            if last.get(key).is_none_or(Value::is_null)
                && let Some(value) = source.get(key)
            {
                last.insert(key.into(), value.clone());
            }
        }
        if !truthy(last.get("format"))
            && let Some(format) = source.get("format")
        {
            last.insert("format".into(), format.clone());
        }
        return;
    }
    details.push(detail.clone());
}

/// The OpenAI SDK's `APIError` message: the error's `message`, else the error as JSON,
/// else the raw body text, prefixed by the status.
fn api_error_message(status: Option<u16>, error: Option<&Value>, body: Option<&str>) -> String {
    let message = match error.filter(|error| truthy(Some(error))) {
        Some(error) => Some(match error.get("message") {
            Some(Value::String(text)) if !text.is_empty() => text.clone(),
            Some(message) if truthy(Some(message)) => message.to_string(),
            _ => error.to_string(),
        }),
        None => body.filter(|body| !body.is_empty()).map(str::to_owned),
    };
    match (status, message) {
        (Some(status), Some(message)) => format!("{status} {message}"),
        (Some(status), None) => format!("{status} status code (no body)"),
        (None, Some(message)) => message,
        (None, None) => "(no status code or body)".to_owned(),
    }
}

/// Append OpenRouter's `error.metadata.raw` detail unless the message already has it.
fn with_raw_metadata(mut message: String, error: Option<&Value>) -> String {
    if let Some(raw) = error
        .and_then(|error| error.pointer("/metadata/raw"))
        .filter(|raw| truthy(Some(raw)))
    {
        let raw = raw.as_str().map_or_else(|| raw.to_string(), str::to_owned);
        if !message.contains(&raw) {
            message.push('\n');
            message.push_str(&raw);
        }
    }
    message
}

/// Error message for a non-success HTTP response (pi `normalizeProviderError` +
/// `formatProviderError` over the SDK's status error): `"<status>: <error JSON>"` when
/// the body has an `error` object, else the SDK message.
fn http_error_message(status: u16, text: &str, body: Option<&Value>) -> String {
    let parsed = body.filter(|value| truthy(Some(value)));
    let error = parsed.and_then(|body| body.get("error"));
    let message = api_error_message(
        Some(status),
        error,
        if parsed.is_some() { None } else { Some(text) },
    );
    let message = match error {
        Some(Value::Object(fields)) if !fields.is_empty() => {
            let body = Value::Object(fields.clone()).to_string();
            let length = body.chars().count();
            let body = if length > MAX_PROVIDER_ERROR_BODY_CHARS {
                format!(
                    "{}... [truncated {} chars]",
                    body.chars()
                        .take(MAX_PROVIDER_ERROR_BODY_CHARS)
                        .collect::<String>(),
                    length - MAX_PROVIDER_ERROR_BODY_CHARS
                )
            } else {
                body
            };
            if message.contains(&body) {
                message
            } else {
                format!("{status}: {body}")
            }
        }
        _ => message,
    };
    with_raw_metadata(message, error)
}

/// Usage from a chunk's `usage` (pi `parseChunkUsage`). `cached_tokens` are cache reads;
/// `completion_tokens` already include reasoning tokens.
fn parse_usage(raw: &Value) -> Usage {
    let count = |value: Option<&Value>| {
        value
            .and_then(Value::as_f64)
            .map(|count| count.max(0.0) as u64)
    };
    let details = raw.get("prompt_tokens_details");
    let prompt = count(raw.get("prompt_tokens")).unwrap_or(0);
    let cache_read = count(details.and_then(|details| details.get("cached_tokens")))
        .or_else(|| count(raw.get("prompt_cache_hit_tokens")))
        .or_else(|| count(raw.get("cached_tokens")))
        .unwrap_or(0);
    let cache_write =
        count(details.and_then(|details| details.get("cache_write_tokens"))).unwrap_or(0);
    let input = prompt
        .saturating_sub(cache_read)
        .saturating_sub(cache_write);
    let output = count(raw.get("completion_tokens")).unwrap_or(0);
    let reasoning = count(
        raw.get("completion_tokens_details")
            .and_then(|details| details.get("reasoning_tokens")),
    )
    .unwrap_or(0);
    Usage {
        input,
        output,
        cache_read,
        cache_write,
        cache_write_1h: None,
        reasoning: Some(reasoning),
        total_tokens: input + output + cache_read + cache_write,
        cost: Default::default(),
    }
}

/// Map a `finish_reason` to a stop reason and, for failures, an error message.
fn map_stop_reason(reason: &str) -> (StopReason, Option<String>) {
    match reason {
        "stop" | "end" => (StopReason::Stop, None),
        "length" => (StopReason::Length, None),
        "function_call" | "tool_calls" => (StopReason::ToolUse, None),
        other => (
            StopReason::Error,
            Some(format!("Provider finish_reason: {other}")),
        ),
    }
}

/// A tool call still streaming.
struct ToolState {
    /// Position in `reply.message.content`.
    index: usize,
    /// `delta.tool_calls[].index`, once known.
    stream_index: Option<u64>,
}

/// One streamed response: the message being built and the block bookkeeping.
struct Response {
    model: Model,
    reply: Reply,
    /// The single text block of the response.
    text: Option<usize>,
    /// The single thinking block of the response.
    thinking: Option<usize>,
    /// Merged `reasoning_details`, written to the thinking block when it finishes.
    reasoning_details: Option<Vec<Value>>,
    /// The latest Copilot `reasoning_opaque`, written to the thinking block when it
    /// finishes unless `reasoning_details` were streamed.
    reasoning_opaque: Option<String>,
    /// The latest OpenRouter `native_finish_reason`.
    native_finish_reason: Option<String>,
    is_open_router: bool,
    tools: Vec<ToolState>,
    tools_by_id: HashMap<String, usize>,
    stop_reason: Option<StopReason>,
    has_finish_reason: bool,
}

impl Response {
    fn new(model: Model, reply: Reply) -> Self {
        Self {
            model,
            reply,
            text: None,
            thinking: None,
            reasoning_details: None,
            reasoning_opaque: None,
            native_finish_reason: None,
            is_open_router: false,
            tools: Vec::new(),
            tools_by_id: HashMap::new(),
            stop_reason: None,
            has_finish_reason: false,
        }
    }

    /// Send the request and stream the reply; the error is the message's `error_message`.
    async fn request(
        &mut self,
        http: &reqwest::Client,
        transcript: &Transcript,
        opts: &StreamOptions,
        cancel: &CancellationToken,
    ) -> Result<StopReason, String> {
        let base_url = opts.base_url(&self.model);
        let compat = resolve_compat(&self.model, base_url);
        self.is_open_router = compat.is_open_router;
        let mut headers = build_headers(&compat, opts)?;
        // `RequestBuilder::json` set this only when absent; the rewrite sees the final headers.
        headers
            .entry(reqwest::header::CONTENT_TYPE)
            .or_insert(HeaderValue::from_static("application/json"));
        let params = build_params(
            &self.model,
            transcript,
            &opts.simple,
            &compat,
            base_url,
            self.reply.message.service_tier,
        );
        let request = ProviderRequest {
            url: format!("{base_url}/chat/completions"),
            headers,
            body: params,
        };
        let response = dispatch(
            http,
            opts,
            &self.model,
            request,
            cancel,
            &mut self.reply,
            http_error_message,
        )
        .await?;
        self.reply.start();
        if let Err(error) = read_sse(response, cancel, |event| self.handle_event(event)).await {
            self.apply_reasoning_details();
            return Err(error);
        }

        self.finish_blocks();
        if cancel.is_cancelled() {
            return Err(ABORTED.to_owned());
        }
        if !self.has_finish_reason && !compat.supports_finish_reason {
            self.stop_reason = Some(if self.reply.message.tool_calls().next().is_some() {
                StopReason::ToolUse
            } else {
                StopReason::Stop
            });
        }
        self.flag_empty_open_router_stop();
        if self.stop_reason == Some(StopReason::Error) {
            return Err(self
                .reply
                .message
                .error_message
                .clone()
                .unwrap_or_else(|| "Provider returned an error stop reason".to_owned()));
        }
        match self.stop_reason {
            Some(reason) if self.has_finish_reason || !compat.supports_finish_reason => Ok(reason),
            _ => Err("Stream ended without finish_reason".to_owned()),
        }
    }

    /// Handle one SSE event; break at the `[DONE]` sentinel.
    fn handle_event(&mut self, event: &SseEvent) -> Result<ControlFlow<()>, String> {
        let data = event.data.as_str();
        if data.starts_with("[DONE]") {
            return Ok(ControlFlow::Break(()));
        }
        if data.is_empty()
            || event
                .event
                .as_deref()
                .is_some_and(|name| name.starts_with("thread."))
        {
            return Ok(ControlFlow::Continue(()));
        }
        let chunk: Value = serde_json::from_str(data).map_err(|error| error.to_string())?;
        if let Some(error) = chunk.get("error").filter(|error| truthy(Some(error))) {
            super::http::record_failure(&mut self.reply.message, &chunk);
            return Err(with_raw_metadata(
                api_error_message(None, Some(error), None),
                Some(error),
            ));
        }
        self.apply_chunk(&chunk);
        Ok(ControlFlow::Continue(()))
    }

    fn apply_chunk(&mut self, chunk: &Value) {
        if !chunk.is_object() {
            return;
        }
        if self.reply.message.response_id.is_none()
            && let Some(id) = chunk
                .get("id")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty())
        {
            self.reply.message.response_id = Some(id.to_owned());
        }
        if self.reply.message.response_model.is_none()
            && let Some(name) = chunk.get("model").and_then(Value::as_str)
            && !name.is_empty()
            && name != self.model.id
        {
            self.reply.message.response_model = Some(name.to_owned());
        }
        let choice = chunk
            .get("choices")
            .and_then(Value::as_array)
            .and_then(|choices| choices.first())
            .filter(|choice| truthy(Some(choice)));
        // Some providers (Moonshot) report usage on the choice instead.
        let usage = chunk
            .get("usage")
            .filter(|u| truthy(Some(u)))
            .or_else(|| choice?.get("usage").filter(|u| truthy(Some(u))));
        let message = &mut self.reply.message;
        if let Some(raw) = usage {
            message.usage = parse_usage(raw);
        }
        let tier = chunk
            .get("service_tier")
            .and_then(Value::as_str)
            .map(served_tier)
            .unwrap_or(message.service_tier);
        let tier_changed = tier != message.service_tier;
        message.service_tier = tier;
        if usage.is_some() || tier_changed {
            calculate_cost(&self.model, message);
        }
        if let Some(raw) = usage {
            apply_billed_total(self.is_open_router, message, raw);
        }
        let Some(choice) = choice else { return };
        if self.is_open_router
            && let Some(native) = choice
                .get("native_finish_reason")
                .and_then(Value::as_str)
                .filter(|native| !native.is_empty())
        {
            self.native_finish_reason = Some(native.to_owned());
        }
        if let Some(reason) = choice
            .get("finish_reason")
            .and_then(Value::as_str)
            .filter(|reason| !reason.is_empty())
        {
            self.reply.message.raw_stop_reason = Some(reason.to_owned());
            let (stop_reason, error_message) = map_stop_reason(reason);
            self.stop_reason = Some(stop_reason);
            if error_message.is_some() {
                self.reply.message.error_message = error_message;
            }
            // The upstream reason is appended, not substituted: retry matching relies on
            // the `finish_reason` message prefix.
            if let Some(native) = self
                .native_finish_reason
                .as_deref()
                .filter(|n| *n != reason)
            {
                let message = &mut self.reply.message;
                message.raw_stop_reason = Some(format!("{reason}.{native}"));
                if stop_reason == StopReason::Error
                    && let Some(error) = &mut message.error_message
                {
                    error.push_str(&format!(" (native_finish_reason: {native})"));
                }
            }
            self.has_finish_reason = true;
        }

        let Some(delta) = choice.get("delta").filter(|delta| delta.is_object()) else {
            return;
        };
        // Reasoning before content: proxies may put both in one delta, and the thinking
        // block must come first.
        if let Some((field, text)) = REASONING_FIELDS.iter().find_map(|field| {
            delta
                .get(*field)
                .and_then(Value::as_str)
                .filter(|text| !text.is_empty())
                .map(|text| (*field, text))
        }) {
            let index = self.thinking_block(Some(field));
            if let Some(AssistantBlock::Thinking { thinking, .. }) =
                self.reply.message.content.get_mut(index)
            {
                thinking.push_str(text);
            }
            self.reply.emit(AssistantEvent::ThinkingDelta {
                content_index: index,
                delta: text.to_owned(),
            });
        }
        if let Some(opaque) = delta
            .get("reasoning_opaque")
            .and_then(Value::as_str)
            .filter(|opaque| !opaque.is_empty())
        {
            self.thinking_block(None);
            self.reasoning_opaque = Some(opaque.to_owned());
        }
        if let Some(details) = delta.get("reasoning_details").and_then(Value::as_array) {
            for detail in details.iter().filter_map(parse_reasoning_detail) {
                self.thinking_block(None);
                append_reasoning_detail(self.reasoning_details.get_or_insert_default(), &detail);
            }
        }
        if let Some(text) = delta
            .get("content")
            .and_then(Value::as_str)
            .filter(|text| !text.is_empty())
        {
            let index = match self.text {
                Some(index) => index,
                None => {
                    let index = self.reply.message.content.len();
                    self.reply.message.content.push(AssistantBlock::Text {
                        text: String::new(),
                        text_signature: None,
                    });
                    self.text = Some(index);
                    self.reply.emit(AssistantEvent::TextStart {
                        content_index: index,
                    });
                    index
                }
            };
            if let Some(AssistantBlock::Text { text: block, .. }) =
                self.reply.message.content.get_mut(index)
            {
                block.push_str(text);
            }
            self.reply.emit(AssistantEvent::TextDelta {
                content_index: index,
                delta: text.to_owned(),
            });
        }
        if let Some(calls) = delta.get("tool_calls").and_then(Value::as_array) {
            for call in calls {
                self.tool_call_delta(call);
            }
        }
    }

    /// The response's thinking block, created on first use. `field` is the delta field
    /// the reasoning text arrived in, kept for replay.
    fn thinking_block(&mut self, field: Option<&str>) -> usize {
        if let Some(index) = self.thinking {
            // A block opened by replay data alone learns its field from the first text.
            if let Some(field) = field
                && let Some(AssistantBlock::Thinking { replay, .. }) =
                    self.reply.message.content.get_mut(index)
                && replay.is_none()
            {
                *replay = Some(ReasoningReplay::ReasoningField(field.to_owned()));
            }
            return index;
        }
        let index = self.reply.message.content.len();
        self.reply.message.content.push(AssistantBlock::Thinking {
            thinking: String::new(),
            replay: field.map(|field| ReasoningReplay::ReasoningField(field.to_owned())),
            redacted: false,
        });
        self.thinking = Some(index);
        self.reply.emit(AssistantEvent::ThinkingStart {
            content_index: index,
        });
        index
    }

    /// Apply one `delta.tool_calls[]` entry. Calls are keyed by their stream `index`,
    /// falling back to `id`; parallel calls stream interleaved.
    fn tool_call_delta(&mut self, call: &Value) {
        let stream_index = call.get("index").and_then(Value::as_u64);
        let id = call
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty());
        let function = call.get("function");
        let name = function
            .and_then(|function| function.get("name"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        let arguments_delta = function
            .and_then(|function| function.get("arguments"))
            .and_then(Value::as_str)
            .unwrap_or_default();

        let found = stream_index
            .and_then(|stream_index| {
                self.tools
                    .iter()
                    .position(|tool| tool.stream_index == Some(stream_index))
            })
            .or_else(|| id.and_then(|id| self.tools_by_id.get(id).copied()));
        let position = match found {
            Some(position) => position,
            None => {
                let index = self.reply.message.content.len();
                self.reply
                    .message
                    .content
                    .push(AssistantBlock::ToolCall(ToolCall {
                        id: id.unwrap_or_default().to_owned(),
                        name: name.to_owned(),
                        arguments: JsonMap::new(),
                        arguments_error: None,
                        thought_signature: None,
                    }));
                self.tools.push(ToolState {
                    index,
                    stream_index,
                });
                self.reply.emit(AssistantEvent::ToolCallStart {
                    content_index: index,
                    id: id.unwrap_or_default().to_owned(),
                    name: name.to_owned(),
                });
                self.tools.len() - 1
            }
        };
        if let Some(id) = id {
            self.tools_by_id.insert(id.to_owned(), position);
        }
        let tool = &mut self.tools[position];
        if tool.stream_index.is_none() {
            tool.stream_index = stream_index;
        }
        let index = tool.index;
        if let Some(AssistantBlock::ToolCall(block)) = self.reply.message.content.get_mut(index) {
            if block.id.is_empty()
                && let Some(id) = id
            {
                block.id = id.to_owned();
            }
            if block.name.is_empty() && !name.is_empty() {
                block.name = name.to_owned();
            }
        }
        self.reply.push_tool_args(index, arguments_delta);
    }

    /// Store merged `reasoning_details` as the thinking block's replay data.
    fn apply_reasoning_details(&mut self) {
        for block in &mut self.reply.message.content {
            let AssistantBlock::Thinking { replay, .. } = block else {
                continue;
            };
            if let Some(details) = &self.reasoning_details {
                *replay = Some(ReasoningReplay::ReasoningDetails(Value::Array(
                    details.clone(),
                )));
            } else if let Some(opaque) = &self.reasoning_opaque {
                let field = match replay.take() {
                    Some(ReasoningReplay::ReasoningField(field)) => Some(field),
                    Some(ReasoningReplay::ReasoningOpaque { field, .. }) => field,
                    _ => None,
                };
                *replay = Some(ReasoningReplay::ReasoningOpaque {
                    opaque: opaque.clone(),
                    field,
                });
            }
        }
    }

    /// OpenRouter reports Gemini's transient `MALFORMED_RESPONSE` as a `stop` once
    /// reasoning has streamed; with no visible output that is a retryable failure.
    fn flag_empty_open_router_stop(&mut self) {
        let Some(native) = &self.native_finish_reason else {
            return;
        };
        if self.stop_reason != Some(StopReason::Stop)
            || !native.eq_ignore_ascii_case("malformed_response")
        {
            return;
        }
        let visible = self.reply.message.content.iter().any(|block| match block {
            AssistantBlock::ToolCall(_) => true,
            AssistantBlock::Text { text, .. } => !text.trim().is_empty(),
            _ => false,
        });
        if !visible {
            self.stop_reason = Some(StopReason::Error);
            self.reply.message.error_message = Some(format!(
                "OpenRouter returned an empty response (native_finish_reason: {native})"
            ));
        }
    }

    /// Finish every block in content order once the stream has ended: tool-call
    /// arguments get their final parse, and each `*End` carries the final block.
    fn finish_blocks(&mut self) {
        self.apply_reasoning_details();
        for index in 0..self.reply.message.content.len() {
            let arguments = self.reply.take_tool_args(index);
            if let AssistantBlock::ToolCall(call) = &mut self.reply.message.content[index] {
                (call.arguments, call.arguments_error) = parse_tool_arguments(&arguments);
            }
            self.reply.end_block(index);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{ApiKind, Compat};
    use crate::types::ToolResultMessage;

    #[test]
    fn routed_result_uses_the_assistant_call_name() {
        let model = Model {
            prompt_cache: None,
            tool_changes: None,
            rank: None,
            label: None,
            id: "test".into(),
            name: "Test".into(),
            api: ApiKind::OpenAiCompletions,
            provider: "test".into(),
            base_url: "http://localhost".into(),
            reasoning: false,
            provider_options: None,
            thinking_level_map: None,
            input: vec![InputKind::Text],
            cost: None,
            service_tiers: Default::default(),
            context_window: 200_000,
            max_tokens: 4096,
            compat: Compat {
                requires_tool_result_name: Some(true),
                ..Default::default()
            },
        };
        let compat = resolve_compat(&model, &model.base_url);
        let mut assistant = AssistantMessage::empty(&model);
        assistant.content.push(AssistantBlock::ToolCall(ToolCall {
            id: "c1".into(),
            name: "call".into(),
            arguments: json!({"tool": "probe", "args": {}})
                .as_object()
                .unwrap()
                .clone(),
            arguments_error: None,
            thought_signature: None,
        }));
        let result = Message::ToolResult(ToolResultMessage {
            tool_call_id: "c1".into(),
            tool_name: "probe".into(),
            content: vec![UserBlock::Text { text: "ok".into() }],
            details: None,
            is_error: false,
            timestamp: 0,
            duration_ms: None,
        });
        let messages = [Message::Assistant(assistant), result];
        let converted = convert_messages(&model, &messages, &compat, 0);
        assert_eq!(converted[0]["tool_calls"][0]["function"]["name"], "call");
        assert_eq!(converted[1]["tool_call_id"], "c1");
        assert_eq!(converted[1]["name"], "call");

        let orphaned = convert_messages(&model, &messages[1..], &compat, 0);
        assert_eq!(orphaned[0]["name"], "probe");
    }
}
