//! Side requests: one model request about a session, answered from its context and kept
//! out of it. Saved as `side` entries that later requests can reply to.
use std::sync::Arc;
use std::sync::atomic::Ordering;

use axo_agent::AgentMessage;
use axo_ai::{
    ApiKind, AssistantBlock, AssistantEvent, AssistantMessage, CacheRetention, Message, Model,
    ServiceTier, SimpleStreamOptions, StopReason, SystemMessage, TextBlock, ThinkingLevel,
    ToolCall, ToolResultMessage, Transcript, Usage,
};
use axo_macros::expose;
use futures::FutureExt;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use super::driver::{
    ActiveModel, DriverAnswer, DriverCompleteRequest, DriverSideRequest, SessionBackend,
    SessionDriver, SessionDriverFactory,
};
use super::{Session, SessionEvent, SessionHooks, detached, journal, normalize_focus};
use crate::compaction::message_tokens;
use crate::context::conversation::{lowered, serialize, user};
use crate::error::Error;
use crate::oneshot::{Failure, OneShot};
use crate::store::{Entry, EntryId, SeqEntry};

/// Default token budget of the excerpt another model sees.
const SEPARATE_CONTEXT_TOKENS: u64 = 8_000;
// ponytail: fixed cap; summarize older turns if long side threads become common
const SIDE_THREAD_TURNS: usize = 20;

/// One model request about a session, answered from its context and kept out of it.
#[derive(Debug, Clone, serde::Deserialize, specta::Type)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SideRequest {
    /// Names the request in events and `Session::cancel_side`; a UUIDv7 when absent.
    #[serde(default)]
    pub id: Option<String>,
    /// The instruction or question.
    // ponytail: text-only side prompts; accept UserBlocks if a host needs images
    pub prompt: String,
    /// A model selector as `/model` takes it. Absent, or naming the session's live model,
    /// sends the session's own request plus the prompt, which reuses its prompt cache.
    /// Another model gets the conversation serialized as text.
    #[serde(default)]
    pub model: Option<String>,
    /// A JSON Schema the answer must match; the checked value is `SideResult::value`.
    // ponytail: prompt+validate; native structured outputs per adapter if reliability needs it
    #[serde(default)]
    pub output: Option<Value>,
    /// The `side` entry this request continues.
    #[serde(default)]
    pub reply_to: Option<EntryId>,
    /// A purpose label (`title`, `btw`, ...) saved on the entry, the events and the usage
    /// kind; trimmed, blank counts as none.
    #[serde(default)]
    pub label: Option<String>,
    /// Output cap when another model answers. Ignored on the session's own model, where
    /// it would change the thinking budget and miss the prompt cache.
    #[serde(default)]
    pub max_tokens: Option<u64>,
    /// Token budget for the conversation excerpt another model sees: the first user
    /// message plus the most recent messages. 8000 when absent; ignored on the session's
    /// own model, which always gets the whole context.
    #[serde(default)]
    pub context_tokens: Option<u64>,
    /// Save the exchange as a `side` entry. `false` records only its usage.
    #[serde(default = "enabled")]
    pub record: bool,
}

fn enabled() -> bool {
    true
}

impl Default for SideRequest {
    fn default() -> Self {
        Self {
            id: None,
            prompt: String::new(),
            model: None,
            output: None,
            reply_to: None,
            label: None,
            max_tokens: None,
            context_tokens: None,
            record: true,
        }
    }
}

/// A side request's answer.
#[derive(Debug, Clone, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct SideResult {
    pub id: String,
    pub text: String,
    /// The schema-checked answer of a request with an output schema.
    pub value: Option<Value>,
    /// Every attempt's usage.
    pub usage: Usage,
    /// The saved `side` entry; `None` with `record: false`.
    pub entry: Option<SeqEntry>,
}

/// A side request that is being answered now.
#[derive(Debug, Clone, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct LiveSide {
    pub id: String,
    pub prompt: String,
    pub reply_to: Option<EntryId>,
    pub label: Option<String>,
    /// `provider/id` of the answering model.
    pub model: String,
    /// Answer text streamed so far; empty for requests with an output schema.
    pub text: String,
}

/// One step of a side request, carried by `SessionEvent::Side`.
#[derive(Debug, Clone, serde::Serialize, specta::Type)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum SideUpdate {
    Start {
        prompt: String,
        reply_to: Option<EntryId>,
        label: Option<String>,
        model: String,
    },
    /// More answer text. Not sent for requests with an output schema.
    Delta { text: String },
    /// The request is being sent again; discard the text received so far.
    Restart,
    /// `entry_id` names the saved `side` entry of a recorded success.
    End {
        entry_id: Option<EntryId>,
        error: Option<String>,
        aborted: bool,
    },
}

/// A running side request: what attach reports, and how to stop it.
pub(super) struct SideSlot {
    pub(super) live: LiveSide,
    cancel: CancellationToken,
}

enum SideTarget {
    Native {
        model: Box<Model>,
        thinking: ThinkingLevel,
        tier: ServiceTier,
        /// The answering model is the session's live native model: replay its own request.
        live: bool,
    },
    External {
        driver: Arc<dyn SessionDriver>,
        provider: String,
        model_id: String,
        /// Optional model override to pass to `SessionDriver::side`.
        request_model_id: Option<String>,
        /// Optional thinking override to pass to `SessionDriver::side`.
        thinking: Option<ThinkingLevel>,
    },
    StandaloneDriver {
        factory: Arc<dyn SessionDriverFactory>,
        provider: String,
        model_id: String,
        thinking: Option<ThinkingLevel>,
    },
}

enum SchemaDecision {
    Done(String, Option<Value>),
    Repair(String),
}

fn check_side_output(
    text: String,
    validator: Option<&jsonschema::Validator>,
    repaired: bool,
) -> Result<SchemaDecision, Error> {
    let Some(validator) = validator else {
        return Ok(SchemaDecision::Done(text, None));
    };
    match checked(&text, validator) {
        Ok(value) => Ok(SchemaDecision::Done(text, Some(value))),
        Err(problem) if !repaired => Ok(SchemaDecision::Repair(format!(
            "That reply does not match the schema: {problem}\nReply with only the corrected JSON value."
        ))),
        Err(problem) => Err(Error::Side(format!(
            "Side response does not match the output schema: {problem}"
        ))),
    }
}

/// A side request checked, registered and holding the context it was asked from.
pub(super) struct PreparedSide {
    id: String,
    request: SideRequest,
    label: Option<String>,
    validator: Option<jsonschema::Validator>,
    target: SideTarget,
    /// The journal as it was when the request was asked; its messages are the context.
    view: Arc<journal::View>,
    /// Earlier `(prompt, text)` exchanges of the thread, oldest first.
    thread: Vec<(String, String)>,
    asked_at: Option<EntryId>,
    cancel: CancellationToken,
}

impl PreparedSide {
    /// The kind of the request's `usage` entries: `side`, or `side:<label>`.
    fn kind(&self) -> String {
        match &self.label {
            Some(label) => format!("side:{label}"),
            None => "side".to_owned(),
        }
    }

    fn provider(&self) -> &str {
        match &self.target {
            SideTarget::Native { model, .. } => &model.provider,
            SideTarget::External { provider, .. }
            | SideTarget::StandaloneDriver { provider, .. } => provider,
        }
    }

    fn model_id(&self) -> &str {
        match &self.target {
            SideTarget::Native { model, .. } => &model.id,
            SideTarget::External { model_id, .. }
            | SideTarget::StandaloneDriver { model_id, .. } => model_id,
        }
    }
}

#[expose(block = SESSION_SIDE, object = "session")]
impl Session {
    /// Asks the model one thing about this session without adding to its conversation.
    /// Works while a run is active and never interrupts it. Dropping the future, `shutdown`
    /// or dropping the session cancels the request; its usage is still recorded.
    #[ext]
    pub async fn side(&self, request: SideRequest) -> Result<SideResult, Error> {
        let prepared = self.hooks.prepare_side(request)?;
        let _stop = prepared.cancel.clone().drop_guard();
        detached(self.hooks.clone().run_side(prepared)).await
    }

    /// Cancels a running side request, reporting whether one had this id.
    #[ext]
    pub fn cancel_side(&self, id: &str) -> bool {
        self.hooks
            .sides
            .borrow()
            .iter()
            .find(|slot| slot.live.id == id)
            .map(|slot| slot.cancel.cancel())
            .is_some()
    }
}

/// The excerpt of the conversation another model or driver gets ahead of the prompt.
fn conversation_preface(side: &PreparedSide) -> String {
    let budget = side
        .request
        .context_tokens
        .unwrap_or(SEPARATE_CONTEXT_TOKENS);
    format!(
        "<conversation>\n{}\n</conversation>\n\n",
        excerpt_view(&side.view, budget)
    )
}

/// One text prompt for a driver that holds no conversation: the excerpt, the thread and
/// `prompt`, which follows the rejected exchange when it is a `repair`.
fn standalone_prompt(
    side: &PreparedSide,
    repair: Option<&(String, String)>,
    prompt: &str,
) -> String {
    let mut out = conversation_preface(side);
    for (ask, answer) in &side.thread {
        out.push_str(&format!(
            "<previous-turn>\n[User]: {ask}\n[Assistant]: {answer}\n</previous-turn>\n\n"
        ));
    }
    match repair {
        Some((ask, answer)) => out.push_str(&format!(
            "{ask}\n\n[Assistant]: {answer}\n\n[User]: {prompt}"
        )),
        None => out.push_str(prompt),
    }
    out
}

fn assistant(model: &Model, text: String) -> Message {
    Message::Assistant(AssistantMessage {
        content: vec![AssistantBlock::Text {
            text,
            text_signature: None,
        }],
        ..AssistantMessage::empty(model)
    })
}

/// Builds the conversation excerpt for another model, including projected `HostToolCall`
/// entries from `Driven` sessions so side questions see standalone tool invocations.
fn excerpt_view(view: &journal::View, budget: u64) -> String {
    let mut messages = Vec::with_capacity(view.projection.messages.len());
    for source in &view.projection.sources {
        if !source.messages.is_empty() {
            messages.extend(
                view.projection.messages[source.messages.clone()]
                    .iter()
                    .cloned(),
            );
        } else if let Entry::HostToolCall {
            call_id,
            name,
            arguments,
            content,
            details,
            is_error,
            ..
        } = &*view.entries[source.entry_index].entry
        {
            messages.push(AgentMessage::Llm(Message::Assistant(AssistantMessage {
                content: vec![AssistantBlock::ToolCall(ToolCall {
                    id: call_id.clone(),
                    name: name.clone(),
                    arguments: arguments.clone(),
                    arguments_error: None,
                    thought_signature: None,
                })],
                api: ApiKind::ProviderEncoded,
                provider: "driven".into(),
                model: "host".into(),
                response_model: None,
                response_id: None,
                provider_thinking_level: None,
                thinking_level: None,
                service_tier: ServiceTier::Standard,
                usage: Usage::default(),
                stop_reason: StopReason::ToolUse,
                error_message: None,
                failure: None,
                raw_stop_reason: None,
                timestamp: 0,
                duration_ms: None,
            })));
            messages.push(AgentMessage::Llm(Message::ToolResult(ToolResultMessage {
                tool_call_id: call_id.clone(),
                tool_name: name.clone(),
                content: content.clone(),
                details: details.clone(),
                is_error: *is_error,
                timestamp: 0,
                duration_ms: None,
            })));
        }
    }
    excerpt(&messages, budget)
}

/// The first user message plus the most recent messages that fit `budget` tokens,
/// serialized as text; system messages are dropped.
// ponytail: an oversized first message is kept whole; cap it if titles on pasted logs get expensive
pub(super) fn excerpt(messages: &[AgentMessage], budget: u64) -> String {
    let messages: Vec<&AgentMessage> = messages
        .iter()
        .filter(|message| !matches!(message, AgentMessage::Llm(Message::System(_))))
        .collect();
    let lower = |messages: &[&AgentMessage]| {
        lowered(
            &messages
                .iter()
                .map(|&message| message.clone())
                .collect::<Vec<_>>(),
        )
    };
    let Some(head) = messages
        .iter()
        .position(|&message| matches!(lower(&[message]).as_slice(), [Message::User(_)]))
    else {
        return serialize(&lower(&messages));
    };
    let mut used = message_tokens(messages[head]);
    let mut start = messages.len();
    while start > head + 1 {
        let tokens = message_tokens(messages[start - 1]);
        if used.saturating_add(tokens) > budget {
            break;
        }
        used += tokens;
        start -= 1;
    }
    let omitted = start - head - 1;
    if omitted == 0 {
        return serialize(&lower(&messages));
    }
    let mut text = serialize(&lower(&messages[..=head]));
    text.push_str(&format!(
        "\n\n[... {omitted} earlier messages omitted ...]\n\n"
    ));
    text.push_str(&serialize(&lower(&messages[start..])));
    text
}

/// The JSON value in `text` that matches `validator`, or what is wrong with it.
fn checked(text: &str, validator: &jsonschema::Validator) -> Result<Value, String> {
    let mut text = text.trim();
    if let Some(inner) = text
        .strip_prefix("```json")
        .or_else(|| text.strip_prefix("```"))
        .and_then(|inner| inner.strip_suffix("```"))
    {
        text = inner.trim();
    }
    let value: Value =
        serde_json::from_str(text).map_err(|error| format!("not valid JSON: {error}"))?;
    let problems: Vec<String> = validator
        .iter_errors(&value)
        .map(|error| format!("{}: {error}", error.instance_path()))
        .collect();
    if problems.is_empty() {
        Ok(value)
    } else {
        Err(problems.join("; "))
    }
}

impl SessionHooks {
    fn external_side_target(
        &self,
        driver_id: &str,
        model_id: String,
        request_model_id: Option<String>,
        thinking: Option<ThinkingLevel>,
    ) -> Result<SideTarget, Error> {
        if !self.capabilities().can_side {
            return Err(Error::UnsupportedByBackend {
                capability: "side".into(),
                backend: driver_id.to_owned(),
            });
        }
        let driver = self
            .external_driver()
            .ok_or_else(|| Error::DriverNotFound(driver_id.to_owned()))?;
        Ok(SideTarget::External {
            driver,
            provider: driver_id.to_owned(),
            model_id,
            request_model_id,
            thinking,
        })
    }

    fn native_side_target(
        &self,
        live: &super::Selection,
        model: Model,
        thinking: Option<ThinkingLevel>,
        tier: Option<ServiceTier>,
        same: bool,
    ) -> SideTarget {
        let thinking = thinking.unwrap_or(if same {
            live.thinking.unwrap_or_default()
        } else {
            ThinkingLevel::default()
        });
        let tier = tier.unwrap_or(if same {
            live.tier.unwrap_or_default()
        } else {
            ServiceTier::default()
        });
        SideTarget::Native {
            model: Box::new(model),
            thinking,
            tier,
            live: same,
        }
    }

    fn resolve_side_target(&self, selector: Option<&str>) -> Result<SideTarget, Error> {
        // Gate external side requests against the applied selection (avoiding mid-run
        // effective_selection() desync with the driver).
        let live = self.selection();
        let caps = self.capabilities();
        let backend = self.backend();
        let Some(selector) = selector else {
            return match &backend {
                SessionBackend::Native => {
                    let model = live
                        .model
                        .clone()
                        .and_then(|m| match m {
                            ActiveModel::Registry(m) => Some(m),
                            ActiveModel::Driver(_) => None,
                        })
                        .ok_or(Error::NoModel)?;
                    Ok(self.native_side_target(&live, model, None, None, true))
                }
                SessionBackend::Driven => Err(Error::UnsupportedByBackend {
                    capability: "side".into(),
                    backend: "driven".into(),
                }),
                SessionBackend::Driver { driver: driver_id } => {
                    let model_id = live
                        .model
                        .as_ref()
                        .map_or_else(|| driver_id.clone(), |m| m.id().to_owned());
                    self.external_side_target(driver_id, model_id, None, None)
                }
            };
        };
        let choice = self.resolve_target(selector)?;
        match choice.target {
            Some(ActiveModel::Registry(model)) => {
                let same = backend.is_native()
                    && live.model.as_ref().is_some_and(|m| {
                        m.as_registry()
                            .is_some_and(|l| l.provider == model.provider && l.id == model.id)
                    });
                Ok(self.native_side_target(&live, model, choice.thinking, choice.tier, same))
            }
            Some(ActiveModel::Driver(dm)) => match &backend {
                SessionBackend::Driver { driver: driver_id } if *driver_id == dm.driver => {
                    if choice.tier.is_some() && !caps.can_switch_tier {
                        return Err(Error::UnsupportedByBackend {
                            capability: "set_service_tier".into(),
                            backend: driver_id.clone(),
                        });
                    }
                    if choice.thinking.is_some() && !caps.can_switch_thinking {
                        return Err(Error::UnsupportedByBackend {
                            capability: "set_thinking".into(),
                            backend: driver_id.clone(),
                        });
                    }
                    let same_model = live
                        .model
                        .as_ref()
                        .and_then(ActiveModel::as_driver)
                        .is_some_and(|current| current.driver == dm.driver && current.id == dm.id);
                    if !same_model && !caps.can_switch_model {
                        return Err(Error::UnsupportedByBackend {
                            capability: "set_model".into(),
                            backend: driver_id.clone(),
                        });
                    }
                    let request_model_id = caps.can_switch_model.then(|| dm.id.clone());
                    let thinking = choice.thinking.map(|level| dm.clamp_thinking(level));
                    self.external_side_target(driver_id, dm.id, request_model_id, thinking)
                }
                _ => {
                    let factory = self.inherited.drivers.require(&dm.driver)?;
                    let thinking = choice.thinking.map(|level| dm.clamp_thinking(level));
                    Ok(SideTarget::StandaloneDriver {
                        factory,
                        provider: dm.driver,
                        model_id: dm.id,
                        thinking,
                    })
                }
            },
            None => match &backend {
                SessionBackend::Native => {
                    let model = live
                        .model
                        .clone()
                        .and_then(|m| match m {
                            ActiveModel::Registry(m) => Some(m),
                            ActiveModel::Driver(_) => None,
                        })
                        .ok_or(Error::NoModel)?;
                    Ok(self.native_side_target(&live, model, choice.thinking, choice.tier, true))
                }
                SessionBackend::Driver { driver: driver_id } => {
                    if choice.tier.is_some() && !caps.can_switch_tier {
                        return Err(Error::UnsupportedByBackend {
                            capability: "set_service_tier".into(),
                            backend: driver_id.clone(),
                        });
                    }
                    if choice.thinking.is_some() && !caps.can_switch_thinking {
                        return Err(Error::UnsupportedByBackend {
                            capability: "set_thinking".into(),
                            backend: driver_id.clone(),
                        });
                    }
                    let model_id = live
                        .model
                        .as_ref()
                        .map_or_else(|| driver_id.clone(), |m| m.id().to_owned());
                    let thinking = choice.thinking.map(|level| {
                        live.model
                            .as_ref()
                            .map_or(level, |m| m.clamp_thinking(level))
                    });
                    self.external_side_target(driver_id, model_id, None, thinking)
                }
                SessionBackend::Driven => Err(Error::UnsupportedByBackend {
                    capability: "side".into(),
                    backend: backend.label(),
                }),
            },
        }
    }

    /// Validates `request`, resolves its model and context, and registers it as running.
    pub(super) fn prepare_side(&self, request: SideRequest) -> Result<PreparedSide, Error> {
        if request.prompt.trim().is_empty() {
            return Err(Error::InvalidInput("Side prompt must not be empty".into()));
        }
        let validator = request
            .output
            .as_ref()
            .map(jsonschema::validator_for)
            .transpose()
            .map_err(|error| Error::InvalidInput(format!("Invalid output schema: {error}")))?;
        let target = self.resolve_side_target(request.model.as_deref())?;
        let view = self.journal.view();
        let mut thread = Vec::new();
        let mut next = request.reply_to.clone();
        while let Some(id) = next.take()
            && thread.len() < SIDE_THREAD_TURNS
        {
            let found = view
                .entries
                .iter()
                .rev()
                .find(|seq| seq.entry.id() == Some(id.as_str()));
            match found.map(|seq| &*seq.entry) {
                Some(Entry::Side {
                    prompt,
                    text,
                    reply_to,
                    ..
                }) => {
                    thread.push((prompt.clone(), text.clone()));
                    next = reply_to.clone();
                }
                // Only the named entry must exist; an older link that does not ends the thread.
                _ if thread.is_empty() => return Err(Error::EntryNotFound(id.to_string())),
                _ => {}
            }
        }
        thread.reverse();
        let asked_at = view
            .entries
            .last()
            .and_then(|seq| seq.entry.base())
            .map(|base| base.id.clone());
        let id = request
            .id
            .clone()
            .unwrap_or_else(|| uuid::Uuid::now_v7().to_string());
        let label = normalize_focus(request.label.clone());
        let cancel = CancellationToken::new();
        let model_label = match &target {
            SideTarget::Native { model, .. } => format!("{}/{}", model.provider, model.id),
            SideTarget::External {
                provider, model_id, ..
            }
            | SideTarget::StandaloneDriver {
                provider, model_id, ..
            } => format!("{provider}/{model_id}"),
        };
        let live_side = LiveSide {
            id: id.clone(),
            prompt: request.prompt.clone(),
            reply_to: request.reply_to.clone(),
            label: label.clone(),
            model: model_label,
            text: String::new(),
        };
        let mut duplicate = false;
        let mut stopped = false;
        self.sides.send_if_modified(|sides| {
            // Checked under the lock `cancel_sides` reads through: a request registered
            // after that read sees the flag shutdown stored before it.
            if self.shutdown.load(Ordering::Acquire) {
                stopped = true;
                return false;
            }
            if sides.iter().any(|slot| slot.live.id == id) {
                duplicate = true;
                return false;
            }
            self.announce_side(
                &id,
                SideUpdate::Start {
                    prompt: live_side.prompt.clone(),
                    reply_to: live_side.reply_to.clone(),
                    label: live_side.label.clone(),
                    model: live_side.model.clone(),
                },
            );
            sides.push(SideSlot {
                live: live_side,
                cancel: cancel.clone(),
            });
            true
        });
        if stopped {
            return Err(Error::SideAborted);
        }
        if duplicate {
            return Err(Error::InvalidInput(format!(
                "Side request already running: {id}"
            )));
        }
        Ok(PreparedSide {
            id,
            request,
            label,
            validator,
            target,
            view,
            thread,
            asked_at,
            cancel,
        })
    }

    /// Answers a registered side request, records it, and unregisters it.
    /// Always unregisters it and sends `End`, even when answering panics.
    pub(super) async fn run_side(self: Arc<Self>, side: PreparedSide) -> Result<SideResult, Error> {
        let mut usage = Usage::default();
        let mut actual_model_id: Option<String> = None;
        let settled =
            std::panic::AssertUnwindSafe(self.settle_side(&side, &mut usage, &mut actual_model_id))
                .catch_unwind()
                .await;
        let (result, panic) = match settled {
            Ok(result) => (result, None),
            Err(panic) => {
                let error = Error::Side("Side request panicked".into());
                self.record_side_failure(&side, actual_model_id.as_deref(), &usage, &error)
                    .await;
                (Err(error), Some(panic))
            }
        };
        let entry_id = match &result {
            Ok((_, _, Some(seq))) => seq.entry.base().map(|base| base.id.clone()),
            _ => None,
        };
        let error = result.as_ref().err();
        let end = SideUpdate::End {
            entry_id,
            error: error.map(ToString::to_string),
            aborted: matches!(error, Some(Error::SideAborted)),
        };
        self.sides.send_modify(|sides| {
            sides.retain(|slot| slot.live.id != side.id);
            self.announce_side(&side.id, end);
        });
        if let Some(panic) = panic {
            std::panic::resume_unwind(panic);
        }
        let (text, value, entry) = result?;
        Ok(SideResult {
            id: side.id,
            text,
            value,
            usage,
            entry,
        })
    }

    /// Answers the request and records it: a `side` entry, or only its usage with
    /// `record: false` or on failure. Adds every attempt's usage to `usage`.
    async fn settle_side(
        &self,
        side: &PreparedSide,
        usage: &mut Usage,
        actual_model_id: &mut Option<String>,
    ) -> Result<(String, Option<Value>, Option<SeqEntry>), Error> {
        let answer = match self.answer_side(side, usage, actual_model_id).await {
            // A cancel that arrived after the answer still wins until it is saved.
            Ok(_) if side.cancel.is_cancelled() => Err(Error::SideAborted),
            answer => answer,
        };
        let (text, value) = match answer {
            Ok(answer) => answer,
            Err(error) => {
                self.record_side_failure(side, actual_model_id.as_deref(), usage, &error)
                    .await;
                return Err(error);
            }
        };
        let model_id = actual_model_id
            .as_deref()
            .unwrap_or_else(|| side.model_id());
        if !side.request.record {
            self.record_usage_by(&side.kind(), side.provider(), model_id, usage.clone(), None)
                .await?;
            return Ok((text, value, None));
        }
        let saved = self
            .append(vec![Entry::Side {
                base: journal::base(),
                side_id: side.id.clone(),
                prompt: side.request.prompt.clone(),
                text: text.clone(),
                value: value.clone(),
                reply_to: side.request.reply_to.clone(),
                label: side.label.clone(),
                asked_at: side.asked_at.clone(),
                provider: side.provider().to_owned(),
                model: model_id.to_owned(),
                usage: usage.clone(),
            }])
            .await;
        match saved {
            Ok(mut appended) => Ok((text, value, Some(appended.remove(0)))),
            Err(error) => {
                self.record_side_failure(side, actual_model_id.as_deref(), usage, &error)
                    .await;
                Err(error)
            }
        }
    }

    /// Records the usage of a request that ended without a saved answer, noting why.
    async fn record_side_failure(
        &self,
        side: &PreparedSide,
        actual_model_id: Option<&str>,
        usage: &Usage,
        error: &Error,
    ) {
        let model_id = actual_model_id.unwrap_or_else(|| side.model_id());
        let note = Some(error.to_string());
        if let Err(saving) = self
            .record_usage_by(&side.kind(), side.provider(), model_id, usage.clone(), note)
            .await
        {
            tracing::warn!(%saving, "failed to record side request usage");
        }
    }

    /// Sends the request, repairing one schema mismatch, and returns the answer text and
    /// its checked value. Adds every attempt's usage to `usage`.
    async fn answer_side(
        &self,
        side: &PreparedSide,
        usage: &mut Usage,
        actual_model_id: &mut Option<String>,
    ) -> Result<(String, Option<Value>), Error> {
        let mut prompt = side.request.prompt.clone();
        if let Some(schema) = &side.request.output {
            prompt.push_str(&format!(
                "\n\nReply with only a JSON value that matches this JSON Schema. No other text and no code fence.\n{schema}"
            ));
        }
        let on_delta = self.side_deltas(side);
        // A separate native request keeps one provider session across its repair.
        let separate_session = uuid::Uuid::now_v7().to_string();
        // The rejected `(prompt, answer)` this prompt repairs.
        let mut rejected: Option<(String, String)> = None;
        loop {
            let repair = rejected.as_ref();
            let answer = match &side.target {
                SideTarget::Native {
                    model,
                    thinking,
                    tier,
                    live,
                } => {
                    let options = SimpleStreamOptions {
                        thinking: *thinking,
                        service_tier: *tier,
                        max_tokens: if *live { None } else { side.request.max_tokens },
                        session_id: Some(if *live {
                            self.session_id.clone()
                        } else {
                            separate_session.clone()
                        }),
                        cache_retention: if *live {
                            self.cache_policy(model).retention
                        } else {
                            CacheRetention::None
                        },
                        ..Default::default()
                    };
                    let transcript =
                        self.native_side_transcript(side, model, *live, repair, &prompt);
                    self.send_native_side(side, model, &transcript, &options, &on_delta, usage)
                        .await?
                }
                SideTarget::External {
                    driver,
                    request_model_id,
                    thinking,
                    ..
                } => {
                    let request = DriverSideRequest {
                        prompt: prompt.clone(),
                        system_rules: self.side_rules.clone(),
                        thread: side.thread.iter().chain(repair).cloned().collect(),
                        output_schema: side.request.output.clone(),
                        max_tokens: side.request.max_tokens,
                        model_id: request_model_id.clone(),
                        thinking: *thinking,
                    };
                    driver
                        .side(&request, on_delta.clone(), side.cancel.clone())
                        .await?
                }
                SideTarget::StandaloneDriver {
                    factory,
                    model_id,
                    thinking,
                    ..
                } => {
                    let request = DriverCompleteRequest {
                        system: Some(self.side_rules.clone()),
                        prompt: standalone_prompt(side, repair, &prompt),
                        model_id: Some(model_id.clone()),
                        thinking: *thinking,
                    };
                    factory
                        .complete(request, on_delta.clone(), side.cancel.clone())
                        .await?
                }
            };
            *usage += &answer.usage;
            if answer.model_id.is_some() {
                *actual_model_id = answer.model_id;
            }
            if side.cancel.is_cancelled() {
                return Err(Error::SideAborted);
            }
            if answer.text.trim().is_empty() {
                return Err(Error::Side("Side response is empty".into()));
            }
            match check_side_output(
                answer.text.clone(),
                side.validator.as_ref(),
                rejected.is_some(),
            )? {
                SchemaDecision::Done(text, value) => return Ok((text, value)),
                SchemaDecision::Repair(repair_prompt) => {
                    self.restart_side(&side.id);
                    rejected = Some((std::mem::replace(&mut prompt, repair_prompt), answer.text));
                }
            }
        }
    }

    /// Streams answer text into the running request; schema answers are not streamed.
    fn side_deltas(&self, side: &PreparedSide) -> Arc<dyn Fn(String) + Send + Sync> {
        if side.request.output.is_some() {
            return Arc::new(|_| {});
        }
        let (hooks, id) = (self.this.clone(), side.id.clone());
        Arc::new(move |delta| {
            if !delta.is_empty()
                && let Some(hooks) = hooks.upgrade()
            {
                hooks.update_side(&id, |live| {
                    live.text.push_str(&delta);
                    SideUpdate::Delta { text: delta }
                });
            }
        })
    }

    /// The live context plus the thread, or an excerpt of it for a separate request.
    fn native_side_transcript(
        &self,
        side: &PreparedSide,
        model: &Model,
        live: bool,
        repair: Option<&(String, String)>,
        prompt: &str,
    ) -> Transcript {
        let rules = &self.side_rules;
        let (mut messages, preface) = if live {
            (
                lowered(&side.view.projection.messages),
                format!("<side-request>\n{rules}\n</side-request>\n\n"),
            )
        } else {
            (
                vec![Message::System(SystemMessage {
                    content: vec![TextBlock {
                        text: rules.clone(),
                    }],
                    ..Default::default()
                })],
                conversation_preface(side),
            )
        };
        let mut preface = Some(preface);
        let mut turn = |messages: &mut Vec<Message>, prompt: &str| {
            messages.push(user(format!(
                "{}{prompt}",
                preface.take().unwrap_or_default()
            )));
        };
        for (prompt, text) in side.thread.iter().chain(repair) {
            turn(&mut messages, prompt);
            messages.push(assistant(model, text.clone()));
        }
        turn(&mut messages, prompt);
        Transcript::new(messages)
    }

    /// Adds every attempt's usage to `usage`; the returned answer carries none.
    async fn send_native_side(
        &self,
        side: &PreparedSide,
        model: &Model,
        transcript: &Transcript,
        options: &SimpleStreamOptions,
        on_delta: &Arc<dyn Fn(String) + Send + Sync>,
        usage: &mut Usage,
    ) -> Result<DriverAnswer, Error> {
        let oneshot = OneShot {
            streamer: self.inherited.streamer.as_ref(),
            model,
            retry: &self.inherited.config.settings.retry,
        };
        let message = oneshot
            .send(
                transcript,
                options,
                &side.cancel,
                usage,
                &mut |event| {
                    if let AssistantEvent::TextDelta { delta, .. } = event {
                        on_delta(delta.clone());
                    }
                },
                &mut |_| self.restart_side(&side.id),
            )
            .await
            .map_err(|failure| match failure {
                Failure::Aborted => Error::SideAborted,
                Failure::Unfinished => Error::Side("Side request ended without a response".into()),
                Failure::Overflow => Error::Side(format!(
                    "The session context does not fit {}/{}'s context window",
                    model.provider, model.id
                )),
                Failure::Provider(message) => Error::completion(*message, "side request failed"),
            })?;
        if message.stop_reason == StopReason::Length {
            return Err(Error::Side(
                "Side response was cut off at the output limit".into(),
            ));
        }
        let text = message.text();
        // Tool calls never run and are never retried: a re-send would miss the cache.
        if text.trim().is_empty() && message.tool_calls().next().is_some() {
            return Err(Error::Side(
                "The model tried to call a tool instead of answering; nothing ran".into(),
            ));
        }
        Ok(DriverAnswer {
            text,
            ..Default::default()
        })
    }

    /// Changes one running side request and announces the change under the watch lock.
    fn update_side(&self, id: &str, change: impl FnOnce(&mut LiveSide) -> SideUpdate) {
        self.sides.send_if_modified(|sides| {
            let Some(slot) = sides.iter_mut().find(|slot| slot.live.id == id) else {
                return false;
            };
            let update = change(&mut slot.live);
            self.announce_side(id, update);
            true
        });
    }

    /// Clears a side request's streamed text before it is sent again.
    fn restart_side(&self, id: &str) {
        self.update_side(id, |live| {
            live.text.clear();
            SideUpdate::Restart
        });
    }

    fn announce_side(&self, id: &str, update: SideUpdate) {
        let _ = self.events.send(Arc::new(SessionEvent::Side {
            id: id.to_owned(),
            update,
        }));
    }

    /// Cancels every running side request.
    pub(super) fn cancel_sides(&self) {
        for slot in self.sides.borrow().iter() {
            slot.cancel.cancel();
        }
    }
}

#[cfg(test)]
mod tests {
    use axo_ai::{UserBlock, UserMessage};

    use super::*;

    fn message(index: usize) -> AgentMessage {
        let model: Model = serde_json::from_value(serde_json::json!({
            "id": "m", "name": "m", "api": "anthropic-messages", "provider": "test",
            "baseUrl": "", "reasoning": false, "input": ["text"],
            "contextWindow": 100_000, "maxTokens": 1000,
        }))
        .unwrap();
        let text = format!("message {index} {}", "word ".repeat(40));
        AgentMessage::Llm(if index.is_multiple_of(2) {
            Message::User(UserMessage {
                content: vec![UserBlock::Text { text }],
                timestamp: 0,
            })
        } else {
            assistant(&model, text)
        })
    }

    #[test]
    fn excerpt_keeps_the_first_prompt_and_the_recent_tail() {
        let messages: Vec<_> = (0..10).map(message).collect();
        let each = message_tokens(&messages[0]);
        assert!(
            messages
                .iter()
                .all(|message| message_tokens(message) == each)
        );
        let text = excerpt(&messages, each * 3);
        assert!(text.starts_with("[User]: message 0 "), "{text}");
        assert!(
            text.contains("[... 7 earlier messages omitted ...]"),
            "{text}"
        );
        assert!(
            text.trim_end()
                .ends_with(format!("message 9 {}", "word ".repeat(40)).trim_end())
        );
        assert!(!text.contains("message 7 "));
        let whole = excerpt(&messages, u64::MAX);
        assert!(!whole.contains("omitted"));
        assert!(whole.contains("message 5 "));
    }
}
