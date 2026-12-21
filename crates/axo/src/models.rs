use std::path::Path;
use std::sync::Arc;

use axo_ai::estimate::{estimate_blocks_tokens, estimate_message_tokens, estimate_text_tokens};
use axo_ai::{
    AssistantEvent, AssistantMessage, Message, Model, Models, ProviderInfo, ProviderStatus,
    ServiceTier, SimpleStreamOptions, Streamer, ThinkingLevel, ToolChoice, Transcript, UserBlock,
};
use axo_macros::expose;
use futures::StreamExt;
use futures::stream::BoxStream;
use serde::Deserialize;
use tokio_util::sync::CancellationToken;

use crate::config::ConfigSource;
use crate::ext::Caller;
use crate::session::{ActiveModel, DriverRegistry};
use crate::{Axo, EffectiveConfig, Error, ProjectAccess};

/// A single model request, independent of any session.
#[derive(Debug, Clone, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompletionRequest {
    /// A model selector as `/model` takes it: `provider/id` or `@role`, optionally with
    /// `:thinking` and `:tier` suffixes in either order.
    pub model: String,
    pub messages: Vec<Message>,
    /// Overrides the selector's thinking suffix; `off` when neither names a level.
    #[serde(default)]
    pub thinking: Option<ThinkingLevel>,
    /// Overrides the selector's tier suffix; standard when neither names one.
    #[serde(default)]
    pub service_tier: Option<ServiceTier>,
    #[serde(default)]
    pub max_tokens: Option<u64>,
    #[serde(default)]
    pub temperature: Option<f64>,
    #[serde(default)]
    pub tool_choice: Option<ToolChoice>,
}

#[expose(block = AXO_MODELS, object = "host")]
impl Axo {
    /// Streams one request through the host's models. Cancel the token to stop it.
    #[ext(skip = "live stream; served as models.stream")]
    pub fn stream(
        &self,
        request: CompletionRequest,
        cancel: CancellationToken,
    ) -> Result<BoxStream<'static, AssistantEvent>, Error> {
        self.stream_with(self.models(), request, cancel)
    }

    /// Streams one request resolved against `models` (for example a scoped `Models` view).
    #[ext(skip = "live stream; served as models.stream")]
    pub fn stream_with(
        &self,
        models: &Arc<Models>,
        request: CompletionRequest,
        cancel: CancellationToken,
    ) -> Result<BoxStream<'static, AssistantEvent>, Error> {
        stream_request(&*self.config, models, &self.drivers, request, cancel)
    }

    /// Collects one request's events into the final assistant message.
    #[ext(skip = "served as models.complete")]
    pub async fn complete(&self, request: CompletionRequest) -> Result<AssistantMessage, Error> {
        self.complete_with(self.models(), request).await
    }

    /// Collects one request's events resolved against `models` into the final assistant message.
    #[ext(skip = "served as models.complete")]
    pub async fn complete_with(
        &self,
        models: &Arc<Models>,
        request: CompletionRequest,
    ) -> Result<AssistantMessage, Error> {
        complete(&*self.config, models, &self.drivers, request).await
    }
}

fn stream_request(
    config: &dyn ConfigSource,
    models: &Arc<Models>,
    drivers: &DriverRegistry,
    request: CompletionRequest,
    cancel: CancellationToken,
) -> Result<BoxStream<'static, AssistantEvent>, Error> {
    // `modelRoles` is user-only, so the project layer (and with it the cwd) never matters.
    let settings =
        EffectiveConfig::resolve(config, Path::new(""), Some(ProjectAccess::Ignore))?.settings;
    let choice = settings.resolve_target(models, drivers, &request.model)?;
    let model = match choice.target {
        Some(ActiveModel::Registry(model)) => model,
        Some(ActiveModel::Driver(driver)) => {
            return Err(Error::UnsupportedByBackend {
                capability: "stream".into(),
                backend: driver.driver,
            });
        }
        None => {
            return Err(Error::InvalidModelSelector {
                selector: request.model.clone(),
                message: "a completion needs a model, not only a thinking level".into(),
            });
        }
    };
    Ok(models.stream(
        &model,
        Transcript::new(request.messages),
        SimpleStreamOptions {
            thinking: request.thinking.or(choice.thinking).unwrap_or_default(),
            service_tier: request.service_tier.or(choice.tier).unwrap_or_default(),
            max_tokens: request.max_tokens,
            temperature: request.temperature,
            tool_choice: request.tool_choice,
            ..Default::default()
        },
        cancel,
    ))
}

async fn complete(
    config: &dyn ConfigSource,
    models: &Arc<Models>,
    drivers: &DriverRegistry,
    request: CompletionRequest,
) -> Result<AssistantMessage, Error> {
    let cancel = CancellationToken::new();
    let stream = stream_request(config, models, drivers, request, cancel.clone())?;
    collect_completion(stream, cancel).await
}

async fn collect_completion(
    mut stream: BoxStream<'static, AssistantEvent>,
    cancel: CancellationToken,
) -> Result<AssistantMessage, Error> {
    let _guard = cancel.drop_guard();
    while let Some(event) = stream.next().await {
        match event {
            AssistantEvent::Done { message, .. } => return Ok(message),
            AssistantEvent::Error { message, .. } => {
                return Err(Error::completion(message, "completion failed"));
            }
            _ => {}
        }
    }
    Err(Error::Completion {
        message: "the stream ended without a final message".into(),
        details: None,
    })
}

pub(crate) struct ModelsTarget {
    pub(crate) models: Arc<Models>,
    pub(crate) drivers: Arc<DriverRegistry>,
    pub(crate) config: Arc<dyn ConfigSource>,
}

struct ModelsWire<'a> {
    target: &'a ModelsTarget,
}

impl<'a> ModelsWire<'a> {
    fn wire(target: &'a ModelsTarget, _: &'a Caller) -> Self {
        Self { target }
    }
}

#[expose(block = MODELS_WIRE, object = "models", target = ModelsTarget)]
impl ModelsWire<'_> {
    /// Looks up one model by a `provider/model-id` selector.
    #[ext]
    pub fn find(&self, selector: String) -> Option<Model> {
        self.target.models.find(&selector)
    }

    /// Lists every model in the host registry.
    #[ext]
    pub fn all(&self) -> Vec<Arc<Model>> {
        // Handle clones only; the dispatch macro types `Arc<T>` as `T`, which rejects `Arc<[_]>`.
        self.target.models.all().to_vec()
    }

    /// Lists provider metadata without credential values.
    #[ext]
    pub fn providers(&self) -> Vec<ProviderInfo> {
        self.target.models.providers()
    }

    /// Reports what is configured for a provider's sign-in and what the host may offer.
    #[ext]
    pub async fn status(&self, provider: String) -> Result<ProviderStatus, Error> {
        Ok(self.target.models.status(&provider).await?)
    }

    /// Lists a provider's models again in the background; a failed listing keeps its
    /// previous list.
    #[ext]
    pub fn relist(&self, provider: String) -> Result<(), Error> {
        Ok(self.target.models.relist(&provider)?)
    }

    /// Estimates the token count of plain text.
    #[ext]
    pub fn estimate_text(&self, text: String) -> u64 {
        estimate_text_tokens(&text)
    }

    /// Estimates the token count of user content blocks.
    #[ext]
    pub fn estimate_blocks(&self, content: Vec<UserBlock>) -> u64 {
        estimate_blocks_tokens(&content)
    }

    /// Estimates the token count of a message.
    #[ext]
    pub fn estimate_message(&self, message: Message) -> u64 {
        estimate_message_tokens(&message)
    }

    /// Sends a one-off request and returns the final assistant message.
    #[ext]
    pub async fn complete(&self, request: CompletionRequest) -> Result<AssistantMessage, Error> {
        complete(
            &*self.target.config,
            &self.target.models,
            &self.target.drivers,
            request,
        )
        .await
    }
}
