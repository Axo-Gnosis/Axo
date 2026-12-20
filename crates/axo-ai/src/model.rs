//! Model metadata: wire API, limits, prices and compatibility quirks.

use std::collections::BTreeMap;

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::Error;
use crate::transcript::TranscriptToolSupport;
use crate::types::{ServiceTier, ThinkingLevel};

/// The wire API a model is served through.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, specta::Type)]
pub enum ApiKind {
    #[serde(rename = "anthropic-messages")]
    AnthropicMessages,
    #[serde(rename = "openai-completions")]
    OpenAiCompletions,
    #[serde(rename = "openai-responses")]
    OpenAiResponses,
    #[serde(rename = "google-generative-ai")]
    GoogleGenerativeAi,
    /// Encoded and decoded by the provider's own `ProviderStream`; axo has no wire for it.
    #[serde(rename = "provider-encoded")]
    ProviderEncoded,
}

pub(crate) fn tier_wire(api: ApiKind, tier: ServiceTier) -> Option<&'static str> {
    use ApiKind::{
        AnthropicMessages, GoogleGenerativeAi, OpenAiCompletions, OpenAiResponses, ProviderEncoded,
    };
    use ServiceTier::{Fast, Flex, Standard, Ultrafast};

    match (api, tier) {
        (_, Standard)
        | (AnthropicMessages, Flex | Ultrafast)
        | (GoogleGenerativeAi | ProviderEncoded, _) => None,
        (AnthropicMessages, Fast) => Some("fast"),
        (OpenAiCompletions | OpenAiResponses, Flex) => Some("flex"),
        (OpenAiCompletions | OpenAiResponses, Fast) => Some("priority"),
        (OpenAiCompletions | OpenAiResponses, Ultrafast) => Some("ultrafast"),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "lowercase")]
pub enum InputKind {
    Text,
    Image,
}

/// Provider value sent for each thinking level. A missing key uses the provider's
/// default; `None` (JSON `null`) marks the level unsupported.
pub type ThinkingLevelMap = BTreeMap<ThinkingLevel, Option<String>>;

/// Prices in USD per million tokens.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct Cost {
    pub input: f64,
    pub output: f64,
    pub cache_read: f64,
    pub cache_write: f64,
    /// Request-wide pricing tiers. The highest matching input threshold applies to the
    /// whole request.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tiers: Vec<CostTier>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct CostTier {
    /// Use this tier when total request input exceeds this token count.
    pub input_tokens_above: u64,
    pub input: f64,
    pub output: f64,
    pub cache_read: f64,
    pub cache_write: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct Model {
    pub id: String,
    pub name: String,
    pub api: ApiKind,
    pub provider: String,
    /// Provider-owned wire options for this model descriptor. Providers must not store
    /// credentials or account metadata here: axo persists and serializes it as given and does
    /// not inspect it. Not sent with requests automatically.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_options: Option<Value>,
    pub base_url: String,
    pub reasoning: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_level_map: Option<ThinkingLevelMap>,
    pub input: Vec<InputKind>,
    /// Prices in USD per million tokens; `None` when unknown (distinct from `Some` with `$0`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost: Option<Cost>,
    /// Service tiers this model can be requested with → price multiplier over `cost`.
    /// Never contains `Standard`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub service_tiers: BTreeMap<ServiceTier, f64>,
    pub context_window: u64,
    pub max_tokens: u64,
    #[serde(default)]
    pub compat: Compat,
    /// Prompt-cache lifetimes; unset derives them from `api` (see `Model::cache_lifetimes`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_cache: Option<ModelPromptCache>,
    /// How a provider-encoded model takes tool-list changes. Rejected on every other
    /// `api`, whose support follows from `compat`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_changes: Option<TranscriptToolSupport>,
    /// Place among similar matches in model lists: lower sorts first, unset is 0. One scale
    /// across all providers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rank: Option<i32>,
    /// Short note model lists show next to the model, such as "preset".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

/// Prompt-cache lifetimes in seconds per retention tier; an unset tier is unknown.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct ModelPromptCache {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub short: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub long: Option<u64>,
    /// The route honours `SimpleStreamOptions::warm` by refreshing the cached prefix.
    /// Request zero output tokens where possible, otherwise cap output at the minimum
    /// needed for a refresh (e.g. one token). The session discards output and records usage.
    /// Only `anthropic-messages` and `provider-encoded` models support this flag.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub warm: bool,
}

impl Model {
    /// The model's prompt-cache lifetimes: `prompt_cache` when set, else Anthropic's (5
    /// minutes, 1 hour, warmable) for Anthropic Messages rows and unknown for the rest.
    pub fn cache_lifetimes(&self) -> ModelPromptCache {
        match (self.prompt_cache, self.api) {
            (Some(cache), _) => cache,
            (None, ApiKind::AnthropicMessages) => ModelPromptCache {
                short: Some(300),
                long: Some(3600),
                warm: true,
            },
            (None, _) => ModelPromptCache::default(),
        }
    }

    /// What is wrong with `prompt_cache`: a zero lifetime, or `warm` on a wire format
    /// with no warm request, where each warm would be a full generation.
    pub(crate) fn check_prompt_cache(&self) -> Result<(), &'static str> {
        let Some(cache) = self.prompt_cache else {
            return Ok(());
        };
        if cache.short == Some(0) || cache.long == Some(0) {
            return Err("promptCache lifetimes must be positive");
        }
        if cache.warm
            && !matches!(
                self.api,
                ApiKind::AnthropicMessages | ApiKind::ProviderEncoded
            )
        {
            return Err("promptCache.warm needs an anthropic-messages or provider-encoded model");
        }
        Ok(())
    }

    /// How this model takes tool-list changes after the first request without losing its cached prefix.
    pub fn tool_support(&self) -> TranscriptToolSupport {
        let on = |flag: Option<bool>| flag.unwrap_or(false);
        let compat = &self.compat;
        match self.api {
            ApiKind::ProviderEncoded => self.tool_changes.unwrap_or(TranscriptToolSupport::None),
            ApiKind::AnthropicMessages
                if on(compat.supports_mid_convo_system_messages)
                    && on(compat.supports_mid_convo_tool_changes) =>
            {
                TranscriptToolSupport::Changes
            }
            ApiKind::OpenAiResponses
                if on(compat.supports_mid_convo_system_messages)
                    && on(compat.supports_additional_tools) =>
            {
                TranscriptToolSupport::Changes
            }
            ApiKind::OpenAiResponses if on(compat.supports_tool_search) => {
                TranscriptToolSupport::Additions
            }
            ApiKind::OpenAiCompletions
                if on(compat.supports_mid_convo_system_messages)
                    && on(compat.supports_mid_convo_tool_additions) =>
            {
                TranscriptToolSupport::Additions
            }
            _ => TranscriptToolSupport::None,
        }
    }

    /// `tier` when this model can be sent it, else `Standard`. Anthropic Messages has one
    /// speed switch, so only `Fast` is sendable there; a provider-encoded model takes
    /// every tier it lists.
    pub fn effective_tier(&self, tier: ServiceTier) -> ServiceTier {
        let sendable = self.api == ApiKind::ProviderEncoded || tier_wire(self.api, tier).is_some();
        if sendable && self.service_tiers.contains_key(&tier) {
            tier
        } else {
            ServiceTier::Standard
        }
    }

    pub(crate) fn validate_service_tiers(&self) -> Result<(), Error> {
        if self.service_tiers.contains_key(&ServiceTier::Standard) {
            return Err(Error::Config(STANDARD_TIER_MULTIPLIER_ERROR.into()));
        }
        if self
            .service_tiers
            .values()
            .any(|&factor| !valid_tier_multiplier(factor))
        {
            return Err(Error::Config(
                "serviceTiers: multipliers must be positive numbers".into(),
            ));
        }
        Ok(())
    }
}

pub(crate) const STANDARD_TIER_MULTIPLIER_ERROR: &str =
    "serviceTiers: \"standard\" has no multiplier";

pub(crate) fn valid_tier_multiplier(factor: f64) -> bool {
    factor.is_finite() && factor > 0.0
}

/// Compatibility quirks: the union of the compat fields pi's Anthropic Messages, OpenAI
/// Completions and OpenAI (Codex) Responses adapters read (`providers/compat-schema.ts`).
/// `None` means "auto-detect / API default".
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct Compat {
    // Shared.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_developer_role: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_mid_convo_system_messages: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_mid_convo_effort: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_affinity_format: Option<SessionAffinityFormat>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub send_session_affinity_headers: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_strict_mode: Option<bool>,

    // OpenAI Completions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_store: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_reasoning_effort: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_usage_in_streaming: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_finish_reason: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens_field: Option<MaxTokensField>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requires_tool_result_name: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requires_assistant_after_tool_result: Option<bool>,
    /// Send `""` instead of `null` as the content of an assistant message without text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requires_non_null_assistant_content: Option<bool>,
    /// Send `tools: []` when the history has tool calls or results but no tool is offered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requires_tools_with_tool_history: Option<bool>,
    /// Whether to send `prompt_cache_key`; unset sends it to OpenAI's own API only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_cache_key_mode: Option<PromptCacheKeyMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requires_thinking_as_text: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requires_reasoning_content_on_assistant_messages: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_format: Option<ThinkingFormat>,
    /// Sent as `chat_template_kwargs` when `thinking_format` is `chat-template`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chat_template_kwargs: Option<IndexMap<String, ChatTemplateValue>>,
    /// Sent as `chat_template_args` when `thinking_format` is `baseten`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chat_template_args: Option<IndexMap<String, ChatTemplateValue>>,
    /// OpenRouter provider routing preferences, sent as-is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_router_routing: Option<Value>,
    /// Vercel AI Gateway routing preferences, sent as-is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vercel_gateway_routing: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zai_tool_stream: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_token_budget_field: Option<ThinkingTokenBudgetField>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_thinking_token_budget: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_mid_convo_tool_additions: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_control_format: Option<CacheControlFormat>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vllm_priority: Option<f64>,

    // OpenAI Responses.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_additional_tools: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_tool_search: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_custom_tools: Option<bool>,
    /// OpenAI Responses: send a session's requests over one WebSocket, with only the new
    /// input after a response the server still holds; plain HTTP when the socket cannot be
    /// used. Needs `SimpleStreamOptions::session_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub websocket: Option<bool>,

    // Anthropic Messages.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_eager_tool_input_streaming: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_cache_control_on_tools: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_temperature: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub force_adaptive_thinking: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_empty_signature: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_mid_convo_tool_changes: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "kebab-case")]
pub enum SessionAffinityFormat {
    Openai,
    OpenaiNosession,
    Openrouter,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "snake_case")]
pub enum MaxTokensField {
    MaxCompletionTokens,
    MaxTokens,
}

/// Format of reasoning/thinking request parameters on OpenAI-compatible servers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "kebab-case")]
pub enum ThinkingFormat {
    Openai,
    Openrouter,
    Deepseek,
    Together,
    Baseten,
    Zai,
    Qwen,
    ChatTemplate,
    QwenChatTemplate,
    StringThinking,
    AntLing,
}

/// Top-level request field used to cap reasoning tokens on OpenAI-compatible servers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "snake_case")]
pub enum ThinkingTokenBudgetField {
    ThinkingTokenBudget,
    ThinkingBudget,
    ThinkingBudgetTokens,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "lowercase")]
pub enum CacheControlFormat {
    Anthropic,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "lowercase")]
pub enum PromptCacheKeyMode {
    Auto,
    Enabled,
    Disabled,
}

/// A `chat_template_kwargs`/`chat_template_args` value: a literal, or a variable the
/// adapter fills from the requested thinking level.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, specta::Type)]
#[serde(untagged)]
pub enum ChatTemplateValue {
    Var {
        #[serde(rename = "$var")]
        var: ThinkingVar,
        #[serde(
            default,
            rename = "omitWhenOff",
            skip_serializing_if = "Option::is_none"
        )]
        omit_when_off: Option<bool>,
    },
    Literal(Value),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, specta::Type)]
pub enum ThinkingVar {
    #[serde(rename = "thinking.enabled")]
    Enabled,
    #[serde(rename = "thinking.effort")]
    Effort,
    #[serde(rename = "thinking.budget")]
    Budget,
}
