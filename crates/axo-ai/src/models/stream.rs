use std::sync::Arc;

use futures::StreamExt;
use futures::stream::{self, BoxStream};
use tokio_util::sync::CancellationToken;

use crate::api::{
    ABORTED, Api, ProviderStream, ProviderStreamRequest, SimpleStreamOptions, StreamOptions,
    Streamer, error_event,
};
use crate::auth::resolve::resolve_auth;
use crate::error::Error;
use crate::event::{AssistantEvent, timed};
use crate::model::{ApiKind, Model};
use crate::transcript::Transcript;
use crate::transform::transform_messages;
use crate::types::{AssistantMessage, StopReason};

use super::Models;
use super::guard::guarded;

/// Who performs a request: the provider's own stream, or axo's adapter for the wire.
enum Route {
    Provider(Arc<dyn ProviderStream>),
    Api(Arc<dyn Api>),
}

impl Streamer for Models {
    fn stream(
        &self,
        model: &Model,
        transcript: Transcript,
        opts: SimpleStreamOptions,
        cancel: CancellationToken,
    ) -> BoxStream<'static, AssistantEvent> {
        let request = match self.request(model) {
            Ok(request) => request,
            Err(error) => return setup_failed(model, &error),
        };
        let transcript = transform_messages(transcript, &request.model);
        // A provider's own stream always wins, then an installed test script, which skips
        // auth but keeps the event check a provider stream gets.
        #[cfg(feature = "testing")]
        if request.stream.is_none()
            && let Some(script) = self.script_for(&request.model.provider)
        {
            let events = script.stream(&request.model, transcript, opts, cancel.clone());
            return timed(guarded(request.model, events, cancel));
        }
        // A provider stream serves every model of its provider, whatever wire the row names.
        let route = match (&request.stream, request.model.api) {
            (Some(stream), _) => Route::Provider(stream.clone()),
            (None, ApiKind::AnthropicMessages) => Route::Api(self.anthropic.clone()),
            (None, ApiKind::OpenAiCompletions) => Route::Api(self.completions.clone()),
            (None, ApiKind::OpenAiResponses) => Route::Api(self.responses.clone()),
            (None, ApiKind::GoogleGenerativeAi) => Route::Api(self.google.clone()),
            (None, ApiKind::ProviderEncoded) => {
                return setup_failed(
                    &request.model,
                    &Error::Config(format!(
                        "provider {}: no stream for provider-encoded model {}",
                        request.model.provider, request.model.id
                    )),
                );
            }
        };
        // No response headers reach axo on a provider stream, so there is nothing to observe.
        let observe = match route {
            Route::Api(_) => self.view.shared.observer(&request),
            Route::Provider(_) => None,
        };
        let auth = resolve_auth(
            request.auth,
            self.view.shared.credentials.clone(),
            request.headers,
            request.config_base_url,
        );
        stream::once(async move {
            // A refresh in progress keeps running in its own spawned task.
            let auth = tokio::select! {
                biased;
                () = cancel.cancelled() => None,
                auth = auth => Some(auth),
            };
            match (auth, route) {
                (Some(Ok(auth)), Route::Api(api)) => timed(api.stream(
                    &request.model,
                    transcript,
                    StreamOptions {
                        simple: opts,
                        auth,
                        rewrite: request.rewrite,
                        transport: request.transport,
                        observe,
                    },
                    cancel,
                )),
                (Some(Ok(auth)), Route::Provider(stream)) => timed(guarded(
                    request.model.clone(),
                    stream.stream(
                        &request.model,
                        transcript,
                        ProviderStreamRequest {
                            options: opts,
                            auth,
                        },
                        cancel.clone(),
                    ),
                    cancel,
                )),
                (Some(Err(error)), _) => setup_failed(&request.model, &error),
                (None, _) => aborted(&request.model),
            }
        })
        .flatten()
        .boxed()
    }
}

/// A setup error as the terminal event, with `Error::provider_failure` so an unavailable
/// provider is never retried.
fn setup_failed(model: &Model, error: &Error) -> BoxStream<'static, AssistantEvent> {
    stream::iter([error_event(model, error)]).boxed()
}

fn aborted(model: &Model) -> BoxStream<'static, AssistantEvent> {
    let mut message = AssistantMessage::empty(model);
    message.stop_reason = StopReason::Aborted;
    message.error_message = Some(ABORTED.to_owned());
    stream::iter([AssistantEvent::Error {
        reason: StopReason::Aborted,
        message,
    }])
    .boxed()
}
