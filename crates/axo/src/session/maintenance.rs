use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, PoisonError};

use axo_agent::{Agent, AgentMessage};
use axo_ai::{ApiKind, Message, Model, Usage, UserBlock};
use axo_macros::expose;
use futures::FutureExt;
use tokio_util::sync::CancellationToken;

use super::SessionEvent;
use super::delivery::IdleClaim;
use super::driver::{DriverNavigateMode, DriverNavigateRequest, SessionDriver};
use super::events::ContextUsage;
use super::journal::{self, View};
use super::{Session, SessionBackend, SessionHooks, detached, fork, seed};
use crate::compaction::elide::{ElisionMode, Output};
use crate::compaction::summary::Summarizer;
use crate::compaction::{self, ClearGoal, Limits, PreparedCompaction, TokenScale};
use crate::config::{CompactionSettings, SummaryRequest};
use crate::error::Error;
use crate::store::{self, CompactionReason, Entry, EntryId, SeqEntry, project};

#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
    schemars::JsonSchema,
    specta::Type,
)]
#[serde(rename_all = "lowercase")]
pub enum ShakeMode {
    #[default]
    Elide,
    Images,
    Thinking,
}

/// Trims a user's summary focus in place; blank counts as none.
pub(crate) fn normalize_focus(focus: Option<String>) -> Option<String> {
    let mut text = focus?;
    text.truncate(text.trim_end().len());
    let start = text.len() - text.trim_start().len();
    text.drain(..start);
    (!text.is_empty()).then_some(text)
}

/// Flattens CR/LF to spaces and trims; blank counts as none.
pub(crate) fn normalize_single_line(text: Option<String>) -> Option<String> {
    normalize_focus(text.map(|s| s.replace(['\r', '\n'], " ")))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub enum MaintenanceKind {
    Compact,
    Shake,
    BackendSwitch,
}

const SUMMARY_ATTEMPTS: u32 = 3;
/// Assumed when neither the driver nor its model reports a context window.
const DRIVER_WINDOW: u64 = 200_000;
/// Output allowance reserved for a driver's reply; drivers do not report one.
const DRIVER_REPLY: u64 = 16_384;

/// Whether axo started the compaction to make the next request fit.
fn is_automatic(reason: CompactionReason) -> bool {
    matches!(
        reason,
        CompactionReason::Threshold | CompactionReason::Overflow
    )
}

/// The provider and model id a `usage` entry names.
pub(super) struct ModelRef {
    provider: String,
    id: String,
}

impl From<&Model> for ModelRef {
    fn from(model: &Model) -> Self {
        Self {
            provider: model.provider.clone(),
            id: model.id.clone(),
        }
    }
}

/// A checkpoint waiting for its summary.
struct PreparedCheckpoint {
    id: EntryId,
    /// The journal revision it was prepared from.
    revision: u64,
    scale: TokenScale,
    compaction: PreparedCompaction,
}
/// Cold-cache clearing runs only on prompts at least this large, and only when it
/// removes at least `COLD_CLEAR_MIN_REMOVED` tokens.
const COLD_CLEAR_MIN_PROMPT: u64 = 150_000;
const COLD_CLEAR_MIN_REMOVED: u64 = 20_000;
enum MaintenanceOperation {
    Compact { focus: Option<String> },
    Shake(ShakeMode),
}

struct PreparedElision {
    outputs: Vec<Output>,
    pending: Vec<Entry>,
    revision: u64,
}

/// Immutable operation inputs plus synchronous cancellation for Drop and dismiss.
pub(super) struct Maintenance {
    pub(super) settings: CompactionSettings,
    pub(super) prompts: compaction::summary::SummaryPrompts,
    pub(super) cancel: Mutex<Option<CancellationToken>>,
}

impl SessionHooks {
    pub(super) fn cancel_maintenance(&self, shutdown: bool) {
        if shutdown {
            self.shutdown.store(true, Ordering::Release);
        }
        if let Some(cancel) = self
            .maintenance
            .cancel
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
        {
            cancel.cancel();
        }
    }

    pub(super) fn reserve(
        &self,
        kind: MaintenanceKind,
        standalone: bool,
        cancel: CancellationToken,
    ) -> Result<(), Error> {
        let mut reserved = Ok(());
        self.activity.send_if_modified(|activity| {
            if activity.maintenance.is_some() || (standalone && activity.running) {
                reserved = Err(Error::Busy);
                return false;
            }
            if self.shutdown.load(Ordering::Acquire) {
                reserved = Err(Error::MaintenanceAborted);
                return false;
            }
            activity.maintenance = Some(kind);
            activity.running |= standalone;
            *self
                .maintenance
                .cancel
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some(cancel);
            true
        });
        reserved?;
        let _ = self
            .events
            .send(Arc::new(SessionEvent::MaintenanceStart { kind }));
        Ok(())
    }

    pub(super) fn end_maintenance(&self, standalone: bool, error: Option<String>, aborted: bool) {
        *self
            .maintenance
            .cancel
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = None;
        let mut ended = None;
        self.activity.send_if_modified(|activity| {
            ended = activity.maintenance.take();
            ended.is_some()
        });
        if let Some(kind) = ended {
            let _ = self.events.send(Arc::new(SessionEvent::MaintenanceEnd {
                kind,
                error,
                aborted,
            }));
            if standalone {
                self.release_or_deliver();
            }
        }
    }

    /// Fails once maintenance was cancelled or the session shuts down.
    pub(super) fn check_live(&self, cancel: &CancellationToken) -> Result<(), Error> {
        if cancel.is_cancelled() || self.shutdown.load(Ordering::Acquire) {
            return Err(Error::MaintenanceAborted);
        }
        Ok(())
    }

    /// Refuses writes once a shutdown aborts the running maintenance.
    pub(super) fn check_writable(&self) -> Result<(), Error> {
        if self.activity.borrow().maintenance.is_some() && self.shutdown.load(Ordering::Acquire) {
            return Err(Error::MaintenanceAborted);
        }
        Ok(())
    }

    /// Validates `pending` as the next entries after `view` without writing them.
    fn candidate(
        view: &View,
        pending: &[Entry],
        before: u64,
        limits: &Limits,
        require_trigger: bool,
    ) -> Result<u64, Error> {
        // ponytail: clones the entry list on every candidate check (including declined
        // clearing passes in the clear_at..trigger band); projecting over a borrowed
        // prefix plus suffix would avoid it if profiles show it.
        let mut entries = view.entries.clone();
        let seq = entries.last().map_or(0, |entry| entry.seq);
        let mut parent = entries
            .last()
            .and_then(|last| last.entry.id())
            .map(|id| EntryId(id.to_owned()));
        for (at, entry) in pending.iter().enumerate() {
            let mut entry = entry.clone();
            // The journal assigns the real ids and parents; the projection needs a chain.
            if let Some(base) = entry.base_mut() {
                if base.id.0.is_empty() {
                    base.id = EntryId(format!("candidate-{at}"));
                }
                base.parent_id = parent.take();
                parent = Some(base.id.clone());
            }
            entries.push(SeqEntry {
                seq: seq + at as u64 + 1,
                entry: Arc::new(entry),
            });
        }
        let projected = project(&entries, None);
        compaction::validate_projection(&projected, before, limits, require_trigger)
    }

    pub(super) async fn save_usage(
        &self,
        kind: &str,
        model: &ModelRef,
        usage: Usage,
        note: Option<String>,
    ) -> Result<(), Error> {
        if self.shutdown.load(Ordering::Acquire) {
            return Ok(());
        }
        self.record_usage_by(kind, &model.provider, &model.id, usage, note)
            .await
    }

    /// Appends a `usage` entry for non-zero `usage`, even during shutdown.
    pub(super) async fn record_usage_by(
        &self,
        kind: &str,
        provider: &str,
        model_id: &str,
        usage: Usage,
        note: Option<String>,
    ) -> Result<(), Error> {
        if usage == Usage::default() {
            return Ok(());
        }
        self.append(vec![Entry::Usage {
            base: journal::base(),
            kind: kind.into(),
            provider: provider.to_owned(),
            model: model_id.to_owned(),
            usage,
            note,
        }])
        .await?;
        Ok(())
    }

    /// Runs summary requests on the session's own backend: its model, or its driver's
    /// one-shot completion. A failure's usage is recorded here and returned with whether
    /// retrying is pointless; a success returns the model to bill.
    pub(super) async fn summarize(
        &self,
        limits: Limits,
        scale: TokenScale,
        kind: &str,
        must_shrink: bool,
        generate: impl for<'a> AsyncFnOnce(
            compaction::summary::SummaryContext<'a>,
        ) -> Result<
            compaction::summary::GeneratedSummary,
            compaction::summary::SummaryFailure,
        >,
    ) -> Result<Result<(compaction::summary::GeneratedSummary, ModelRef), (Error, bool)>, Error>
    {
        let (factory, model);
        let (summarizer, thinking, reply, billed) = match self.backend() {
            SessionBackend::Driver { driver } => {
                let selection = self.selection();
                factory = self.inherited.drivers.require(&driver)?;
                let model_id = selection.model.as_ref().map(|model| model.id().to_owned());
                let billed = ModelRef {
                    provider: driver.clone(),
                    id: model_id.clone().unwrap_or_else(|| driver.clone()),
                };
                (
                    Summarizer::Driver {
                        factory: factory.as_ref(),
                        model_id,
                    },
                    selection.thinking,
                    limits.reply,
                    billed,
                )
            }
            SessionBackend::Native | SessionBackend::Driven => {
                model =
                    self.effective_registry_model()
                        .ok_or_else(|| Error::UnsupportedByBackend {
                            capability: kind.to_owned(),
                            backend: self.backend().label(),
                        })?;
                (
                    Summarizer::Native(self.inherited.streamer.as_ref(), &model),
                    self.effective_selection().thinking,
                    // The limits may be another model's, as in a backend switch.
                    limits.reply.min(model.max_tokens),
                    ModelRef::from(&model),
                )
            }
        };
        let context = compaction::summary::SummaryContext {
            summarizer,
            thinking,
            session_id: &self.session_id,
            must_shrink,
            reply,
            scale,
            prompts: &self.maintenance.prompts,
            retry: self.inherited.config.settings.retry.clone(),
            events: &self.events,
        };
        match generate(context).await {
            Ok(summary) => Ok(Ok((summary, billed))),
            Err(mut failure) => {
                self.save_usage(
                    kind,
                    &billed,
                    std::mem::take(&mut failure.usage),
                    Some(failure.message.clone()),
                )
                .await?;
                let terminal = failure.fatal || failure.aborted;
                Ok(Err((failure.into_error(), terminal)))
            }
        }
    }

    fn prepare_checkpoint(&self, limits: &Limits) -> Result<PreparedCheckpoint, Error> {
        let view = self.journal.view();
        // Named by the summary before it is written: the journal keeps this id.
        let id = EntryId::generate(|id| view.has(id));
        let compaction =
            compaction::prepare_compaction(&view.projection, &view.entries, limits, id.clone())?;
        Ok(PreparedCheckpoint {
            id,
            revision: view.revision,
            scale: TokenScale::of(&view.projection),
            compaction,
        })
    }

    /// Journals `checkpoint` unless the context moved or it does not shrink the context,
    /// recording the summary's usage on its own when the checkpoint is refused.
    #[allow(clippy::too_many_arguments)]
    async fn commit_checkpoint(
        &self,
        checkpoint: PreparedCheckpoint,
        generated: compaction::summary::GeneratedSummary,
        billed: &ModelRef,
        reason: CompactionReason,
        focus: Option<&str>,
        limits: &Limits,
        cancel: &CancellationToken,
    ) -> Result<(), Error> {
        let usage = generated.usage.clone();
        let committed: Result<(), Error> = async {
            self.check_live(cancel)?;
            let before = checkpoint.compaction.tokens_before;
            let entry = {
                let view = self.journal.view();
                if view.revision != checkpoint.revision {
                    return Err(Error::ContextChanged);
                }
                // A driver keeps its own system prompt.
                let system =
                    self.backend()
                        .is_native()
                        .then(|| {
                            axo_ai::transcript::replay_system_message(
                                view.projection.messages.iter().filter_map(
                                    |message| match message {
                                        AgentMessage::Llm(Message::System(system)) => Some(system),
                                        _ => None,
                                    },
                                ),
                            )
                        })
                        .flatten();
                let entry = checkpoint.compaction.into_entry(
                    &self.path,
                    compaction::Checkpoint {
                        base: journal::base_with_id(checkpoint.id),
                        text: generated.text,
                        usage: Some(generated.usage),
                        reason,
                        focus: focus.map(str::to_owned),
                        system,
                    },
                );
                Self::candidate(
                    &view,
                    std::slice::from_ref(&entry),
                    before,
                    limits,
                    is_automatic(reason),
                )?;
                entry
            };
            self.append_if(checkpoint.revision, vec![entry]).await?;
            Ok(())
        }
        .await;
        if let Err(error) = &committed {
            self.save_usage("compaction", billed, usage, Some(error.to_string()))
                .await?;
        }
        committed
    }

    fn prepare_elision(
        &self,
        mode: ElisionMode,
        cancel: &CancellationToken,
    ) -> Result<Option<PreparedElision>, Error> {
        let view = self.journal.view();
        let before = compaction::estimate(&view.projection);
        let elision = compaction::elide::prepare(
            &view.projection,
            &view.entries,
            self.tools.schemes.outputs(),
            &self.definitions.get().skills,
            mode,
        )?;
        let Some(elision) = elision.filter(|elision| !elision.edits.is_empty()) else {
            return Ok(None);
        };
        self.check_live(cancel)?;
        let pending: Vec<_> = elision
            .edits
            .into_iter()
            .map(|(target_id, replacement)| Entry::ContextEdit {
                base: journal::base(),
                target_id,
                replacement: Some(replacement),
            })
            .collect();
        if let ElisionMode::Clearing { limits, goal, .. } = mode {
            let Ok(after) = Self::candidate(&view, &pending, before, &limits, true) else {
                return Ok(None);
            };
            if !goal.met(before, after) {
                return Ok(None);
            }
        }
        Ok(Some(PreparedElision {
            outputs: elision.outputs,
            pending,
            revision: view.revision,
        }))
    }

    async fn commit_elision(
        &self,
        prepared: PreparedElision,
        cancel: &CancellationToken,
    ) -> Result<bool, Error> {
        let dir = self.tools.schemes.outputs().dir();
        if let Err(error) = compaction::elide::write_outputs(dir, &prepared.outputs).await {
            compaction::elide::remove_outputs(&prepared.outputs).await;
            return Err(error);
        }
        let committed = match self.check_live(cancel) {
            Ok(()) => self
                .append_if(prepared.revision, prepared.pending)
                .await
                .map(drop),
            Err(error) => Err(error),
        };
        match committed {
            Ok(()) => Ok(true),
            // Refused before anything was written: nothing names these outputs.
            Err(error @ (Error::ContextChanged | Error::MaintenanceAborted)) => {
                compaction::elide::remove_outputs(&prepared.outputs).await;
                Err(error)
            }
            // A failed write may have kept entries that name them.
            Err(error) => Err(error),
        }
    }

    async fn elide(&self, mode: ElisionMode, cancel: &CancellationToken) -> Result<bool, Error> {
        let Some(prepared) = self.prepare_elision(mode, cancel)? else {
            return Ok(false);
        };
        self.commit_elision(prepared, cancel).await
    }

    async fn compact_inner(
        &self,
        reason: CompactionReason,
        limits: Limits,
        focus: Option<&str>,
        cancel: &CancellationToken,
    ) -> Result<bool, Error> {
        if is_automatic(reason) {
            let mode = ElisionMode::Clearing {
                limits,
                goal: ClearGoal::Below(limits.clearing_target()),
                gemini: self
                    .effective_registry_model()
                    .is_some_and(|model| model.api == ApiKind::GoogleGenerativeAi),
            };
            if self.elide(mode, cancel).await? {
                return Ok(true);
            }
        }
        let mut method = if reason == CompactionReason::Overflow {
            SummaryRequest::Separate
        } else {
            self.maintenance.settings.summary_request
        };
        let mut last_error = String::new();
        for _ in 0..SUMMARY_ATTEMPTS {
            self.check_live(cancel)?;
            let checkpoint = self.prepare_checkpoint(&limits)?;
            let generated = self
                .summarize(
                    limits,
                    checkpoint.scale,
                    "compaction",
                    true,
                    async |context| {
                        compaction::summary::generate(
                            &context,
                            &checkpoint.compaction.summary,
                            method,
                            focus,
                            cancel,
                        )
                        .await
                    },
                )
                .await?;
            let error = match generated {
                Err((error, true)) => return Err(error),
                Err((error, false)) => error,
                Ok((generated, billed)) => {
                    match self
                        .commit_checkpoint(
                            checkpoint, generated, &billed, reason, focus, &limits, cancel,
                        )
                        .await
                    {
                        Ok(()) => return Ok(true),
                        Err(error @ (Error::Compaction(_) | Error::ContextChanged)) => error,
                        Err(error) => return Err(error),
                    }
                }
            };
            last_error = error.to_string();
            method = SummaryRequest::Separate;
        }
        Err(Error::Compaction(last_error))
    }

    pub(super) async fn automatic(
        &self,
        reason: CompactionReason,
        cancel: &CancellationToken,
    ) -> Result<bool, Error> {
        if !self.maintenance.settings.enabled {
            return Ok(false);
        }
        let Some(model) = self.effective_registry_model() else {
            return Ok(false);
        };
        let limits = Limits::resolve(&model, &self.maintenance.settings)?;
        if reason == CompactionReason::Threshold {
            let estimate = compaction::estimate(&self.journal.view().projection);
            if estimate <= limits.trigger {
                // Below the trigger clearing runs alone and never escalates to a summary.
                // ponytail: rescans each request in the clear_at..trigger band by design so
                // later tool results can qualify; cache the failed revision if profiles show it.
                let goal = if estimate >= COLD_CLEAR_MIN_PROMPT && self.cache_cold() {
                    ClearGoal::Remove(COLD_CLEAR_MIN_REMOVED)
                } else if estimate > limits.clear_at {
                    ClearGoal::Below(limits.early_clearing_target())
                } else {
                    return Ok(false);
                };
                let mode = ElisionMode::Clearing {
                    limits,
                    goal,
                    gemini: model.api == ApiKind::GoogleGenerativeAi,
                };
                // Prepare before reserving so a pass that will not commit emits no
                // MaintenanceStart/MaintenanceEnd; there is no await between the two.
                let Some(prepared) = self.prepare_elision(mode, cancel)? else {
                    return Ok(false);
                };
                self.reserve(MaintenanceKind::Compact, false, cancel.clone())?;
                return self
                    .maintained(false, self.commit_elision(prepared, cancel), || {})
                    .await;
            }
        }
        self.reserve(MaintenanceKind::Compact, false, cancel.clone())?;
        self.maintained(
            false,
            self.compact_inner(reason, limits, None, cancel),
            || {},
        )
        .await
    }

    async fn maintained<T>(
        &self,
        standalone: bool,
        work: impl Future<Output = Result<T, Error>>,
        on_success: impl FnOnce(),
    ) -> Result<T, Error> {
        let result = std::panic::AssertUnwindSafe(async {
            let value = work.await?;
            on_success();
            Ok::<T, Error>(value)
        })
        .catch_unwind()
        .await;
        let (error, aborted) = match &result {
            Ok(Ok(_)) => (None, false),
            Ok(Err(error)) => (
                Some(error.to_string()),
                matches!(error, Error::MaintenanceAborted),
            ),
            Err(_) => (Some("Maintenance task panicked".into()), false),
        };
        self.end_maintenance(standalone, error, aborted);
        match result {
            Ok(result) => result,
            Err(panic) => std::panic::resume_unwind(panic),
        }
    }

    /// The latest checkpoint on the active branch and every message the context keeps beside
    /// it, as text that seeds a fresh external driver session. `None` without a checkpoint.
    pub(super) fn compacted_context_for_driver(&self) -> Option<String> {
        let view = self.journal.view();
        super::seed::compacted_context(&view.projection, &view.entries)
    }

    /// Compaction limits for a driver whose model has this context window, when known.
    pub(super) fn driver_limits(&self, window: Option<u64>) -> Result<Limits, Error> {
        Limits::resolve_for_window(
            window.unwrap_or(DRIVER_WINDOW),
            DRIVER_REPLY,
            &self.maintenance.settings,
        )
    }

    async fn compact_driver(
        &self,
        focus: Option<&str>,
        cancel: &CancellationToken,
    ) -> Result<(), Error> {
        self.check_live(cancel)?;
        let driver = self
            .external_driver()
            .ok_or_else(|| Error::UnsupportedByBackend {
                capability: "compact".into(),
                backend: self.backend().label(),
            })?;
        let reported = self
            .driver_context
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .map(|context| context.window);
        let advertised = self
            .selection()
            .model
            .and_then(|model| model.context_window());
        let context_window = [reported, advertised]
            .into_iter()
            .flatten()
            .find(|&window| window > 0);
        let limits = self.driver_limits(context_window)?;
        let checkpoint = self.prepare_checkpoint(&limits)?;
        // The checkpoint itself is checked to shrink the context; its parts need not.
        let (generated, billed) = self
            .summarize(
                limits,
                checkpoint.scale,
                "compaction",
                false,
                async |context| {
                    compaction::summary::generate(
                        &context,
                        &checkpoint.compaction.summary,
                        SummaryRequest::Separate,
                        focus,
                        cancel,
                    )
                    .await
                },
            )
            .await?
            .map_err(|(error, _)| error)?;
        let reason = CompactionReason::Manual;
        self.commit_checkpoint(
            checkpoint, generated, &billed, reason, focus, &limits, cancel,
        )
        .await?;
        driver.reset_compacted().await?;
        let tokens = compaction::estimate(&self.journal.view().projection);
        let usage = super::events::ContextUsage {
            tokens,
            window: context_window.unwrap_or(DRIVER_WINDOW),
            trigger: None,
            reserve: None,
        };
        *self
            .driver_context
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(usage);
        let _ = self.events.send(Arc::new(SessionEvent::Context(usage)));
        Ok(())
    }

    async fn standalone(
        self: Arc<Self>,
        agent: Option<Arc<Agent>>,
        operation: MaintenanceOperation,
        cancel: CancellationToken,
    ) -> Result<(), Error> {
        self.maintained(
            true,
            async {
                match operation {
                    MaintenanceOperation::Compact { focus } => match self.backend() {
                        SessionBackend::Driver { .. } => {
                            self.compact_driver(focus.as_deref(), &cancel).await?;
                        }
                        _ => {
                            let model = self.effective_registry_model().ok_or_else(|| {
                                Error::UnsupportedByBackend {
                                    capability: "compact".into(),
                                    backend: self.backend().label(),
                                }
                            })?;
                            let limits = Limits::resolve(&model, &self.maintenance.settings)?;
                            self.compact_inner(
                                CompactionReason::Manual,
                                limits,
                                focus.as_deref(),
                                &cancel,
                            )
                            .await?;
                        }
                    },
                    MaintenanceOperation::Shake(mode) => {
                        let mode = match mode {
                            ShakeMode::Elide => compaction::elide::ElisionMode::Elide,
                            ShakeMode::Images => compaction::elide::ElisionMode::Images,
                            ShakeMode::Thinking => compaction::elide::ElisionMode::Thinking,
                        };
                        self.elide(mode, &cancel).await?;
                    }
                }
                Ok::<(), Error>(())
            },
            || {
                if let Some(agent) = agent {
                    agent.set_messages(self.journal.view().projection.messages.clone());
                }
            },
        )
        .await
    }
}

/// Resolves the active external conversation id for `entries[idx]` via its `parent_id` chain.
/// Uses memoization and cycle tracking so out-of-order entries never miscompute.
fn entry_active_conv_id<'a>(
    idx: usize,
    entries: &'a [SeqEntry],
    id_index: &HashMap<&'a str, usize>,
    driver_id: &str,
    driver: &dyn SessionDriver,
    memo: &mut [Option<Option<&'a str>>],
    visiting: &mut [bool],
) -> Option<&'a str> {
    if let Some(cached) = memo[idx] {
        return cached;
    }
    if visiting[idx] {
        return None;
    }
    visiting[idx] = true;
    let entry = &*entries[idx].entry;
    let active = match entry {
        Entry::DriverState {
            driver: d, state, ..
        } if d == driver_id => driver.state_conversation_id(state),
        Entry::DriverState { .. } | Entry::BackendChange { .. } => None,
        _ => entry
            .parent_id()
            .and_then(|parent| id_index.get(parent).copied())
            .and_then(|parent_idx| {
                entry_active_conv_id(
                    parent_idx, entries, id_index, driver_id, driver, memo, visiting,
                )
            }),
    };
    visiting[idx] = false;
    memo[idx] = Some(active);
    active
}

/// Returns true if any entry outside `target_path` belonging to `conv_id` either dispatched a
/// submission or advanced the conversation (excluding bare `Entry::Leaf` navigation markers).
fn conv_progressed_outside_target(
    entries: &[SeqEntry],
    target_indices: &[usize],
    target_path: &[SeqEntry],
    driver_id: &str,
    driver: &dyn SessionDriver,
    conv_id: &str,
) -> bool {
    let target_index_set: HashSet<usize> = target_indices.iter().copied().collect();
    let target_ids: HashSet<&str> = target_path
        .iter()
        .filter_map(|seq| seq.entry.id())
        .collect();
    let id_index: HashMap<&str, usize> = entries
        .iter()
        .enumerate()
        .filter_map(|(idx, seq)| seq.entry.id().map(|id| (id, idx)))
        .collect();
    let mut memo = vec![None; entries.len()];
    let mut visiting = vec![false; entries.len()];

    for (idx, seq) in entries.iter().enumerate() {
        if target_index_set.contains(&idx)
            || seq.entry.id().is_some_and(|id| target_ids.contains(id))
        {
            continue;
        }
        let active = entry_active_conv_id(
            idx,
            entries,
            &id_index,
            driver_id,
            driver,
            &mut memo,
            &mut visiting,
        );
        if active != Some(conv_id) {
            continue;
        }
        let advances = match &*seq.entry {
            Entry::DriverState {
                last_dispatched_submission_id: Some(_),
                ..
            } => true,
            Entry::Leaf { .. } => false,
            other => fork::advances_conversation(other),
        };
        if advances {
            return true;
        }
    }
    false
}

/// Returns the latest `Entry::DriverState.state` for `driver_id` on `target_path` after any
/// `Entry::BackendChange`.
fn latest_driver_state_for_path(
    target_path: &[SeqEntry],
    driver_id: &str,
) -> Option<serde_json::Value> {
    for seq in target_path.iter().rev() {
        match &*seq.entry {
            Entry::DriverState { driver, state, .. } if driver == driver_id => {
                return Some(state.clone());
            }
            Entry::BackendChange { .. } => return None,
            _ => {}
        }
    }
    None
}

#[expose(block = SESSION_MAINTENANCE, object = "session")]
impl Session {
    async fn start_maintenance(
        &self,
        kind: MaintenanceKind,
        operation: MaintenanceOperation,
    ) -> Result<(), Error> {
        let cancel = CancellationToken::new();
        self.hooks.reserve(kind, true, cancel.clone())?;
        detached(
            self.hooks
                .clone()
                .standalone(self.hooks.native_agent(), operation, cancel),
        )
        .await
    }

    /// Summarizes eligible history without submitting an ordinary user turn; `focus` tells
    /// the summary what to prioritize (blank focus counts as none).
    #[ext]
    pub async fn compact(&self, focus: Option<String>) -> Result<(), Error> {
        if !self.capabilities().can_compact {
            return Err(Error::UnsupportedByBackend {
                capability: "compact".into(),
                backend: self.hooks.backend().label(),
            });
        }
        self.start_maintenance(
            MaintenanceKind::Compact,
            MaintenanceOperation::Compact {
                focus: normalize_focus(focus),
            },
        )
        .await
    }

    /// Removes eligible blocks into recoverable session outputs, without model calls.
    #[ext]
    pub async fn shake(&self, mode: ShakeMode) -> Result<(), Error> {
        if !self.capabilities().can_shake {
            return Err(Error::UnsupportedByBackend {
                capability: "shake".into(),
                backend: self.hooks.backend().label(),
            });
        }
        self.start_maintenance(MaintenanceKind::Shake, MaintenanceOperation::Shake(mode))
            .await
    }

    /// Moves the session's position to `target` (`None` = before the first entry) by
    /// appending a `leaf` entry. The next prompt continues from there with the live model
    /// and thinking level, recorded on the branch when it implies others.
    #[ext]
    pub async fn navigate(&self, target: Option<EntryId>) -> Result<(), Error> {
        let hooks = self.hooks.clone();
        detached(async move {
            // Owns the session like a run, so no prompt starts from the old position.
            if !hooks.claim_idle() {
                return Err(Error::Busy);
            }
            let _claim = IdleClaim(&hooks);
            let (live_backend, capabilities) = hooks.backend_and_capabilities();
            if !capabilities.can_navigate {
                return Err(Error::UnsupportedByBackend {
                    capability: "navigate".into(),
                    backend: live_backend.label(),
                });
            }
            let (agent, external_driver) = (hooks.native_agent(), hooks.external_driver());
            let origin = hooks.mode_origin();
            let (
                target_indices,
                target_path,
                target_proj,
                target_backend,
                needs_backend_change,
                current_leaf,
            ) = {
                let view = hooks.journal.view();
                if let Some(target) = &target
                    && !view.has(target.as_str())
                {
                    return Err(Error::EntryNotFound(target.to_string()));
                }
                let target_indices = match &target {
                    Some(id) => store::path_to(&view.entries, id.as_str()),
                    None => Vec::new(),
                };
                let target_path: Vec<SeqEntry> = target_indices
                    .iter()
                    .map(|&idx| view.entries[idx].clone())
                    .collect();
                let target_proj = project(&target_path, None);
                let target_backend = target_proj
                    .backend
                    .clone()
                    .unwrap_or_else(|| hooks.initial_backend.clone());
                let needs_backend_change = target_backend != live_backend;
                let current_leaf = view
                    .entries
                    .last()
                    .and_then(|seq| seq.entry.id().map(str::to_owned));
                (
                    target_indices,
                    target_path,
                    target_proj,
                    target_backend,
                    needs_backend_change,
                    current_leaf,
                )
            };
            if let Some(driver) = external_driver {
                let Some(driver_id) = live_backend.driver_id() else {
                    return Err(Error::UnsupportedByBackend {
                        capability: "navigate".into(),
                        backend: live_backend.label(),
                    });
                };
                let resumable = if needs_backend_change {
                    None
                } else {
                    target_proj.resumable_driver_state(driver_id)
                };
                let is_noop = !needs_backend_change
                    && target.as_ref().map(EntryId::as_str) == current_leaf.as_deref()
                    && resumable.is_some();
                if is_noop {
                    return Ok(());
                }
                let progressed = resumable
                    .and_then(|ds| driver.state_conversation_id(&ds.state))
                    .is_some_and(|conv_id| {
                        let view = hooks.journal.view();
                        conv_progressed_outside_target(
                            &view.entries,
                            &target_indices,
                            &target_path,
                            driver_id,
                            driver.as_ref(),
                            conv_id,
                        )
                    });
                let mode = if let Some(ds) = resumable
                    && !progressed
                {
                    DriverNavigateMode::Resume {
                        state: ds.state.clone(),
                    }
                } else if !needs_backend_change
                    && let Some(cp) = fork::native_checkpoint_for_path(&target_path)
                {
                    let target_driver_state = latest_driver_state_for_path(&target_path, driver_id);
                    DriverNavigateMode::ForkAt {
                        checkpoint: cp.clone(),
                        state: target_driver_state,
                    }
                } else {
                    DriverNavigateMode::Fresh
                };
                let has_history = seed::has_conversation_messages(&target_path);
                let target_cwd = hooks.inherited.cwd.clone();
                let req = if has_history {
                    let seed_hooks = Arc::clone(&hooks);
                    let seed_target = target.clone();
                    DriverNavigateRequest::with_lazy_seed(mode, target_cwd, true, move || {
                        let view = seed_hooks.journal.view();
                        let path: Vec<SeqEntry> = match &seed_target {
                            Some(id) => store::path_to(&view.entries, id.as_str())
                                .into_iter()
                                .map(|idx| view.entries[idx].clone())
                                .collect(),
                            None => Vec::new(),
                        };
                        let proj = project(&path, None);
                        seed::history_seed(&proj, &path)
                    })
                } else {
                    DriverNavigateRequest::new(mode, target_cwd, false, None)
                };
                let outcome = driver.navigate(req).await?;
                let mut batch = vec![Entry::Leaf {
                    base: journal::base_at(target),
                }];
                if needs_backend_change {
                    batch.push(Entry::BackendChange {
                        base: journal::base(),
                        from: target_backend,
                        to: live_backend.clone(),
                        seeded: has_history,
                    });
                }
                if let Some(state) = outcome.state {
                    batch.push(Entry::DriverState {
                        base: journal::base(),
                        driver: driver_id.to_owned(),
                        state,
                        last_dispatched_submission_id: None,
                    });
                }
                // Sync before append so `after_append` emits the target branch's context usage.
                *hooks
                    .driver_context
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) = target_proj
                    .driver_context_used
                    .zip(target_proj.context_window)
                    .map(|(tokens, window)| ContextUsage {
                        tokens,
                        window,
                        trigger: None,
                        reserve: None,
                    });
                hooks.append(batch).await?;
                if let Some(notice) = outcome.fallback_notice
                    && let Err(err) = hooks
                        .append(vec![Entry::CustomMessage {
                            base: journal::base(),
                            custom_type: "driver_resume_fallback".to_owned(),
                            content: vec![UserBlock::Text { text: notice }],
                            display: true,
                            details: None,
                        }])
                        .await
                {
                    tracing::warn!(%err, "failed to append driver resume fallback notice");
                }
            } else {
                let mut batch = vec![Entry::Leaf {
                    base: journal::base_at(target),
                }];
                if needs_backend_change {
                    batch.push(Entry::BackendChange {
                        base: journal::base(),
                        from: target_backend,
                        to: SessionBackend::Native,
                        seeded: false,
                    });
                }
                hooks.append(batch).await?;
            }
            hooks.rebase_mode(origin).await?;
            hooks.latch().await?;
            // Pending diffs were relative to the old position; they are recomputed below.
            hooks.take_system();
            hooks.rebase_promoted();
            hooks.install_tools();
            hooks.sync_sections().await?;
            if let Some(agent) = agent {
                agent.set_messages(hooks.journal.view().projection.messages.clone());
            }
            Ok(())
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::EntryBase;
    use axo_ai::{UserMessage, now_ms};
    use serde_json::{Value, json};

    struct TestConvDriver;

    #[async_trait::async_trait]
    impl SessionDriver for TestConvDriver {
        fn capabilities(&self) -> super::super::SessionCapabilities {
            super::super::SessionCapabilities::default()
        }

        fn state_conversation_id<'a>(&self, state: &'a Value) -> Option<&'a str> {
            state.get("acpSessionId").and_then(Value::as_str)
        }

        async fn run(
            &self,
            _run: Arc<super::super::DriverRun>,
            _input: Vec<axo_agent::QueuedMessage>,
            _cancel: super::super::RunCancel,
        ) -> Result<axo_agent::RunOutcome, Error> {
            unreachable!()
        }
    }

    fn seq(n: u64, entry: Entry) -> SeqEntry {
        SeqEntry {
            seq: n,
            entry: Arc::new(entry),
        }
    }

    fn user_entry(id: &str, parent: Option<&str>, text: &str) -> Entry {
        Entry::Message {
            base: EntryBase::new(EntryId(id.into()), parent.map(|p| EntryId(p.into()))),
            message: AgentMessage::Llm(Message::User(UserMessage {
                content: vec![UserBlock::Text { text: text.into() }],
                timestamp: now_ms(),
            })),
            prompt_estimate: None,
            driver_checkpoint: None,
            submission_id: None,
            admitted_jobs: Vec::new(),
            delivered_jobs: Vec::new(),
            setup: None,
        }
    }

    fn ds_entry(
        id: &str,
        parent: Option<&str>,
        conv: &str,
        lineage: &str,
        sub: Option<&str>,
    ) -> Entry {
        Entry::DriverState {
            base: EntryBase::new(EntryId(id.into()), parent.map(|p| EntryId(p.into()))),
            driver: "acp".into(),
            state: json!({ "acpSessionId": conv, "lineageId": lineage }),
            last_dispatched_submission_id: sub.map(str::to_owned),
        }
    }

    #[test]
    fn conv_progressed_handles_out_of_order_entries_and_shared_lineage() {
        let driver = TestConvDriver;
        let target_ds = seq(0, ds_entry("ds1", None, "S1", "S1", None));
        let target_u1 = seq(1, user_entry("u1", Some("ds1"), "hi"));
        let target_path = vec![target_ds.clone(), target_u1.clone()];

        // Branch 2 shares lineageId="S1" with a new acpSessionId="S2", and its child appears
        // before its parent in `entries`. Bare Entry::Leaf pointing at u1 does not progress S1.
        let out_of_order = vec![
            seq(4, user_entry("u2_b2", Some("ds2"), "branch 2")),
            seq(3, ds_entry("ds2", Some("leaf1"), "S2", "S1", None)),
            seq(
                2,
                Entry::Leaf {
                    base: EntryBase::new(EntryId("leaf1".into()), Some(EntryId("u1".into()))),
                },
            ),
            target_u1.clone(),
            target_ds.clone(),
        ];
        assert!(!conv_progressed_outside_target(
            &out_of_order,
            &[4, 3],
            &target_path,
            "acp",
            &driver,
            "S1",
        ));

        // Now place a progression entry for S1 BEFORE its parent `u1` in `entries`.
        let progressed = vec![
            seq(2, user_entry("u2_s1", Some("u1"), "continued on S1")),
            target_u1.clone(),
            target_ds.clone(),
        ];
        assert!(conv_progressed_outside_target(
            &progressed,
            &[2, 1],
            &target_path,
            "acp",
            &driver,
            "S1",
        ));

        // A bare DriverState with dispatched submission id marks S1 progressed even without a message.
        let dispatched = vec![
            seq(2, ds_entry("ds_sub", Some("u1"), "S1", "S1", Some("sub-2"))),
            target_u1,
            target_ds,
        ];
        assert!(conv_progressed_outside_target(
            &dispatched,
            &[2, 1],
            &target_path,
            "acp",
            &driver,
            "S1",
        ));
    }
}
