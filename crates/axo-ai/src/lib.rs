//! axo's LLM layer: the message model, streaming provider adapters, the model catalog
//! and auth. A port of pi's `@earendil-works/pi-ai` that loosely tracks it; `plan/pi/sync.md`
//! records the pi commit each area was last reconciled with and where axo differs on purpose.

pub mod api;
pub mod auth;
mod cost;
mod error;
pub mod estimate;
mod event;
pub(crate) mod json;
pub mod model;
pub mod models;
mod overflow;
mod retry;
pub mod thinking;
pub mod transcript;
mod transform;
mod types;

#[cfg(feature = "testing")]
pub mod testing;

pub use api::anthropic::AnthropicApi;
pub use api::completions::CompletionsApi;
pub use api::google::GoogleApi;
pub use api::http::DEFAULT_IDLE_TIMEOUT;
pub use api::openai_responses::ResponsesApi;
pub use api::{
    Api, CacheRetention, ProviderRequest, ProviderResponse, ProviderStream, ProviderStreamRequest,
    ProviderTransport, RequestContext, RequestRewrite, ResponseObserver, SimpleStreamOptions,
    StreamOptions, Streamer, ToolChoice, error_event, idle_events,
};
pub use auth::provider::{
    AccountUsage, AuthMethod, DeviceCode, ExternalAuth, ExternalStatus, KeyAuth, LoginInteraction,
    LoginOption, LoginPrompt, LoginSelect, ModelsRequest, Provider, ProviderLogin, ProviderModels,
    ProviderUsage, UsageLimit, UsageSpend, login_auth,
};
pub use auth::resolve::resolve_config_value;
pub use auth::store::FileCredentialStore;
pub use auth::{
    AuthActions, AuthState, Credential, CredentialSource, CredentialStore, ModelAuth,
    ProviderStatus,
};
pub use error::Error;
pub use event::{Accumulator, AssistantEvent};
pub use json::parse_streaming;
pub use model::{
    ApiKind, Compat, Cost, CostTier, InputKind, Model, ModelPromptCache, PromptCacheKeyMode,
    ThinkingLevelMap,
};
pub use models::config::ModelsConfig;
pub use models::{
    AuthMethodInfo, BlockedModel, ModelFilter, ModelPattern, ModelPolicyLayer, ModelRules, Models,
    ModelsOptions, ModelsSnapshot, ProviderInfo, ProviderLayer, ProviderOrigin, ProviderRules,
};
pub use overflow::{is_context_overflow, is_overflow_diagnostic, is_recoverable_length};
pub use retry::{is_fatal_error, is_retryable_error};
#[cfg(feature = "testing")]
pub use testing::{RecordedRequest, ScriptedApi, ScriptedTurn};
pub use transcript::{Transcript, TranscriptToolSupport};
pub use transform::transform_messages;
pub use types::{
    AssistantBlock, AssistantMessage, JsonMap, Message, ProviderFailure, ReasoningReplay,
    ServiceTier, StopReason, SystemMessage, TextBlock, ThinkingLevel, ToolCall, ToolResultMessage,
    ToolSpec, Usage, UsageCost, UserBlock, UserMessage, now_ms,
};
