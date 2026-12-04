//! One model request outside the agent loop: streamed, cancellable, and retried on
//! transient provider errors. Summaries and side requests both send through it.
use std::time::Duration;

use axo_ai::{
    Accumulator, AssistantEvent, AssistantMessage, Model, SimpleStreamOptions, StopReason,
    Streamer, Transcript, Usage, is_context_overflow,
};
use futures::StreamExt;
use tokio_util::sync::CancellationToken;

use crate::config::RetrySettings;
use crate::recovery::retry_delay;

pub(crate) struct OneShot<'a> {
    pub streamer: &'a dyn Streamer,
    pub model: &'a Model,
    pub retry: &'a RetrySettings,
}

#[derive(Debug)]
pub(crate) enum Failure {
    Aborted,
    /// The stream ended without a terminal event.
    Unfinished,
    /// The request overflowed the model's context window.
    Overflow,
    /// A provider error that retries did not clear.
    Provider(Box<AssistantMessage>),
}

/// One transient failure about to be retried.
pub(crate) struct Retrying<'a> {
    /// 1-based.
    pub attempt: u32,
    pub delay: Duration,
    pub message: &'a AssistantMessage,
}

impl OneShot<'_> {
    /// Sends `transcript` until it gets a response that is neither an error nor aborted.
    /// Adds every attempt's usage to `usage`, cancelled ones included.
    pub(crate) async fn send(
        &self,
        transcript: &Transcript,
        options: &SimpleStreamOptions,
        cancel: &CancellationToken,
        usage: &mut Usage,
        on_event: &mut (dyn FnMut(&AssistantEvent) + Send),
        on_retry: &mut (dyn FnMut(Retrying<'_>) + Send),
    ) -> Result<AssistantMessage, Failure> {
        let mut retry = 0;
        loop {
            if cancel.is_cancelled() {
                return Err(Failure::Aborted);
            }
            let mut stream = self.streamer.stream(
                self.model,
                transcript.clone(),
                options.clone(),
                cancel.clone(),
            );
            let mut accumulator = Accumulator::new();
            let mut terminal = None;
            let mut cancelled = false;
            loop {
                tokio::select! {
                    biased;
                    event = stream.next() => {
                        let Some(event) = event else { break; };
                        terminal = match &event {
                            AssistantEvent::Done { reason, .. }
                            | AssistantEvent::Error { reason, .. } => Some(*reason),
                            _ => None,
                        };
                        on_event(&event);
                        accumulator.apply(&event);
                        if terminal.is_some() { break; }
                    }
                    _ = cancel.cancelled() => { cancelled = true; break; }
                }
            }
            let message = accumulator.into_message();
            if let Some(message) = &message {
                *usage += &message.usage;
            }
            if cancelled || cancel.is_cancelled() {
                return Err(Failure::Aborted);
            }
            let Some(terminal) = terminal else {
                return Err(Failure::Unfinished);
            };
            let mut message = message.ok_or(Failure::Unfinished)?;
            message.stop_reason = terminal;
            if message.stop_reason == StopReason::Aborted {
                return Err(Failure::Aborted);
            }
            if is_context_overflow(&message, self.model.context_window) {
                return Err(Failure::Overflow);
            }
            if message.stop_reason == StopReason::Error {
                if let Some(delay) = retry_delay(self.retry, &message, retry) {
                    on_retry(Retrying {
                        attempt: retry + 1,
                        delay,
                        message: &message,
                    });
                    tokio::select! {
                        _ = cancel.cancelled() => return Err(Failure::Aborted),
                        _ = tokio::time::sleep(delay) => {}
                    }
                    retry += 1;
                    continue;
                }
                return Err(Failure::Provider(Box::new(message)));
            }
            return Ok(message);
        }
    }
}
