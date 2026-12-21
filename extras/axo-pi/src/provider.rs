//! One `pi-<name>` provider: its sign-in (`ExternalAuth`) and its requests (`ProviderStream`).

use std::sync::{Arc, Weak};

use async_trait::async_trait;
use axo_ai::{
    AssistantEvent, AuthMethod, Error, ExternalAuth, ExternalStatus, LoginInteraction, Model,
    ModelAuth, Provider, ProviderFailure, ProviderStream, ProviderStreamRequest, Transcript,
    error_event,
};
use futures::StreamExt;
use futures::stream::{self, BoxStream};
use tokio_util::sync::CancellationToken;

use crate::helper::{Call, Routed, exited, shut_down};
use crate::wire::{Account, StreamArgs, is_terminal};
use crate::{Inner, Method, PREFIX, Pi};

/// The axo provider for `account`. Its callbacks hold `pi` weakly: the provider lives in
/// `Models`, which `pi` itself holds through its layer.
pub fn provider_for(account: &Account, pi: &Weak<Inner>, http: &reqwest::Client) -> Provider {
    Provider {
        id: format!("{PREFIX}{}", account.provider),
        name: Some(account.name.clone()),
        models: account.models.clone(),
        auth: vec![AuthMethod::External(Arc::new(PiAuth {
            pi: pi.clone(),
            provider: account.provider.clone(),
            method: account.method,
            can_sign_out: account.can_sign_out,
        }))],
        rewrite: None,
        transport: None,
        stream: Some(Arc::new(PiStream {
            pi: pi.clone(),
            provider: account.provider.clone(),
        })),
        list_models: None,
        usage: crate::usage::for_account(account, pi, http),
    }
}

struct PiAuth {
    pi: Weak<Inner>,
    provider: String,
    method: Method,
    can_sign_out: bool,
}

impl PiAuth {
    fn pi(&self) -> Result<Pi, Error> {
        self.pi
            .upgrade()
            .map(|inner| Pi { inner })
            .ok_or_else(shut_down)
    }
}

#[async_trait]
impl ExternalAuth for PiAuth {
    async fn status(&self) -> ExternalStatus {
        ExternalStatus {
            signed_in: true,
            label: "pi".into(),
            can_login: matches!(self.method, Method::Oauth | Method::ApiKey),
            can_logout: self.can_sign_out,
        }
    }

    async fn resolve(&self) -> Result<Option<ModelAuth>, Error> {
        Ok(Some(ModelAuth::default()))
    }

    async fn login(&self, interaction: &dyn LoginInteraction) -> Result<(), Error> {
        self.pi()?
            .sign_in(&self.provider, self.method, interaction)
            .await
    }

    async fn logout(&self) -> Result<(), Error> {
        self.pi()?.sign_out(&self.provider).await
    }
}

struct PiStream {
    pi: Weak<Inner>,
    provider: String,
}

impl ProviderStream for PiStream {
    fn stream(
        &self,
        model: &Model,
        transcript: Transcript,
        request: ProviderStreamRequest,
        cancel: CancellationToken,
    ) -> BoxStream<'static, AssistantEvent> {
        let fail = |model: &Model, error: Error| stream::iter([error_event(model, &error)]).boxed();
        let Some(inner) = self.pi.upgrade() else {
            return fail(model, shut_down());
        };
        let args = serde_json::to_value(StreamArgs {
            provider: &self.provider,
            model,
            messages: transcript.messages(),
            options: &request.options,
        });
        let args = match args {
            Ok(args) => args,
            Err(error) => return fail(model, error.into()),
        };
        let identity = model.clone();
        let stream = stream::once(async move { inner.helper.start_call("stream", args).await })
            .flat_map(move |started| match started {
                Ok(call) => events(call, identity.clone(), cancel.clone()),
                Err(error) => fail(&identity, error),
            })
            .boxed();
        axo_ai::idle_events(model, stream, request.options.idle_timeout)
    }
}

/// The events of stream call `call`, ending at its terminal event, on `cancel` (which
/// cancels it in the helper), or with an error when the call fails or the helper is lost.
fn events(
    call: Call,
    model: Model,
    cancel: CancellationToken,
) -> BoxStream<'static, AssistantEvent> {
    stream::unfold(Some(call), move |call| {
        let model = model.clone();
        let cancel = cancel.clone();
        async move {
            let mut call = call?;
            loop {
                let routed = tokio::select! {
                    biased;
                    () = cancel.cancelled() => return None,
                    routed = call.next() => routed,
                };
                let event = match routed {
                    Some(Routed::Event(event)) => {
                        let terminal = is_terminal(&event);
                        return Some(match serde_json::from_value(event) {
                            Ok(event) => (event, (!terminal).then_some(call)),
                            Err(error) => (error_event(&model, &error.into()), None),
                        });
                    }
                    Some(Routed::Done(Err(message))) => error_event(&model, &Error::Auth(message)),
                    Some(Routed::Done(Ok(_))) => error_event(
                        &model,
                        &Error::Auth("pi helper ended the stream without a terminal event".into()),
                    ),
                    Some(Routed::Ask { ask, .. }) => {
                        call.answer(
                            ask,
                            Err(Error::Auth("a request takes no sign-in input".into())),
                        );
                        continue;
                    }
                    Some(Routed::Withdraw(_)) => continue,
                    None => lost(&model),
                };
                return Some((event, None));
            }
        }
    })
    .boxed()
}

/// The terminal event of a stream whose helper went away: retryable, since the next request
/// starts a new helper.
fn lost(model: &Model) -> AssistantEvent {
    let mut event = error_event(model, &exited());
    if let AssistantEvent::Error { message, .. } = &mut event {
        message.failure = Some(ProviderFailure {
            should_retry: Some(true),
            ..ProviderFailure::default()
        });
    }
    event
}
