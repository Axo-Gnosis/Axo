//! The event contract of a provider-supplied stream, enforced where `Models` hands it to
//! the agent loop: a `ProviderStream` is host or extension code, so its events are
//! checked instead of trusted.

use std::sync::Arc;

use futures::StreamExt;
use futures::stream::{self, BoxStream};
use tokio_util::sync::CancellationToken;

use crate::api::ABORTED;
use crate::event::{Accumulator, AssistantEvent};
use crate::model::Model;
use crate::types::{AssistantBlock, AssistantMessage, ProviderFailure, StopReason, Usage};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Text,
    Thinking,
    ToolCall,
}

fn kind_of(block: &AssistantBlock) -> Kind {
    match block {
        AssistantBlock::Text { .. } => Kind::Text,
        AssistantBlock::Thinking { .. } => Kind::Thinking,
        AssistantBlock::ToolCall(_) => Kind::ToolCall,
    }
}

struct Guard {
    model: Arc<Model>,
    cancel: CancellationToken,
    /// `None` once the terminal event went out.
    source: Option<BoxStream<'static, AssistantEvent>>,
    partial: Accumulator,
    started: bool,
    /// The kind of every block opened so far and whether it is still open, by content
    /// index.
    blocks: Vec<(Kind, bool)>,
}

/// `source` held to the order `event` documents: `Start` first (or a lone terminal
/// `Error`), block events that name an open block of their kind at a contiguous index,
/// and exactly one terminal event whose reason matches its message. `Start` and the
/// terminal message are stamped with `model`'s identity. Cancelling `cancel`, a source
/// that ends early and a contract violation each end the stream with one `Error` that
/// keeps the partial message; the source is dropped at that point. A source `Error`
/// without content is given the content streamed so far.
pub(super) fn guarded(
    model: Arc<Model>,
    source: BoxStream<'static, AssistantEvent>,
    cancel: CancellationToken,
) -> BoxStream<'static, AssistantEvent> {
    let guard = Guard {
        model,
        cancel,
        source: Some(source),
        partial: Accumulator::new(),
        started: false,
        blocks: Vec::new(),
    };
    stream::unfold(guard, |mut guard| async move {
        let event = guard.next().await?;
        Some((event, guard))
    })
    .boxed()
}

impl Guard {
    async fn next(&mut self) -> Option<AssistantEvent> {
        let source = self.source.as_mut()?;
        let event = tokio::select! {
            biased;
            () = self.cancel.cancelled() => {
                return Some(self.end(StopReason::Aborted, ABORTED.to_owned(), None));
            }
            event = source.next() => event,
        };
        let Some(mut event) = event else {
            return Some(self.end(
                StopReason::Error,
                "Provider stream ended without a terminal event".to_owned(),
                None,
            ));
        };
        if let Err(what) = self.check(&mut event) {
            return Some(self.end(
                StopReason::Error,
                format!("Provider stream protocol error: {what}"),
                Some(ProviderFailure {
                    should_retry: Some(false),
                    ..Default::default()
                }),
            ));
        }
        if event.is_terminal() {
            self.source = None;
            if let AssistantEvent::Error { message, .. } = &mut event {
                self.keep_partial(message);
            }
        } else {
            self.partial.apply(&event);
        }
        Some(event)
    }

    /// The single terminal event of a stream axo ends itself.
    fn end(
        &mut self,
        reason: StopReason,
        error: String,
        failure: Option<ProviderFailure>,
    ) -> AssistantEvent {
        self.source = None;
        let mut message = std::mem::take(&mut self.partial)
            .into_message()
            .unwrap_or_else(|| AssistantMessage::empty(&self.model));
        self.stamp(&mut message);
        message.stop_reason = reason;
        message.error_message = Some(error);
        message.failure = failure;
        AssistantEvent::Error { reason, message }
    }

    /// Give a source error that carries no content what streamed before it, so a failure
    /// reported below this check (a timeout, a lost runner) does not discard it.
    fn keep_partial(&mut self, message: &mut AssistantMessage) {
        if !message.content.is_empty() {
            return;
        }
        let Some(partial) = std::mem::take(&mut self.partial).into_message() else {
            return;
        };
        if partial.content.is_empty() {
            return;
        }
        message.content = partial.content;
        if message.usage == Usage::default() {
            message.usage = partial.usage;
        }
    }

    fn stamp(&self, message: &mut AssistantMessage) {
        message.api = self.model.api;
        message.provider.clone_from(&self.model.provider);
        message.model.clone_from(&self.model.id);
    }

    fn check(&mut self, event: &mut AssistantEvent) -> Result<(), String> {
        use AssistantEvent as E;
        match event {
            E::Start { partial } => {
                if self.started {
                    return Err("a second start event".into());
                }
                self.started = true;
                self.blocks = partial
                    .content
                    .iter()
                    .map(|block| (kind_of(block), false))
                    .collect();
                self.stamp(partial);
                return Ok(());
            }
            // A setup failure may be the only event.
            E::Error { .. } => {}
            _ if !self.started => return Err("an event before start".into()),
            _ => {}
        }
        match event {
            E::Start { .. } => unreachable!("handled above"),
            E::TextStart { content_index } => self.open(*content_index, Kind::Text),
            E::ThinkingStart { content_index } => self.open(*content_index, Kind::Thinking),
            E::ToolCallStart { content_index, .. } => self.open(*content_index, Kind::ToolCall),
            E::TextDelta { content_index, .. } => self.named(*content_index, Kind::Text),
            E::ThinkingDelta { content_index, .. } => self.named(*content_index, Kind::Thinking),
            E::ToolCallDelta { content_index, .. } => self.named(*content_index, Kind::ToolCall),
            E::TextEnd {
                content_index,
                block,
            } => self.closed(*content_index, Kind::Text, block),
            E::ThinkingEnd {
                content_index,
                block,
            } => self.closed(*content_index, Kind::Thinking, block),
            E::ToolCallEnd {
                content_index,
                block,
            } => self.closed(*content_index, Kind::ToolCall, block),
            E::Done { reason, message } => {
                if !matches!(
                    reason,
                    StopReason::Stop | StopReason::Length | StopReason::ToolUse
                ) {
                    return Err(format!("done with reason {reason:?}"));
                }
                self.terminal(*reason, message)
            }
            E::Error { reason, message } => {
                if !matches!(reason, StopReason::Error | StopReason::Aborted) {
                    return Err(format!("error with reason {reason:?}"));
                }
                self.terminal(*reason, message)
            }
        }
    }

    fn open(&mut self, index: usize, kind: Kind) -> Result<(), String> {
        if index != self.blocks.len() {
            return Err(format!(
                "block {index} opened where block {} was expected",
                self.blocks.len()
            ));
        }
        self.blocks.push((kind, true));
        Ok(())
    }

    fn named(&self, index: usize, kind: Kind) -> Result<(), String> {
        match self.blocks.get(index) {
            Some((opened, _)) if *opened != kind => {
                Err(format!("an event of another kind for block {index}"))
            }
            Some((_, true)) => Ok(()),
            Some((_, false)) => Err(format!("an event for block {index}, which already ended")),
            None => Err(format!(
                "an event for block {index}, which was never opened"
            )),
        }
    }

    fn closed(&mut self, index: usize, kind: Kind, block: &AssistantBlock) -> Result<(), String> {
        self.named(index, kind)?;
        if kind_of(block) != kind {
            return Err(format!("block {index} ended as another kind"));
        }
        self.blocks[index].1 = false;
        Ok(())
    }

    fn terminal(&self, reason: StopReason, message: &mut AssistantMessage) -> Result<(), String> {
        if message.stop_reason != reason {
            return Err(format!(
                "terminal reason {reason:?} does not match its message's {:?}",
                message.stop_reason
            ));
        }
        self.stamp(message);
        Ok(())
    }
}
