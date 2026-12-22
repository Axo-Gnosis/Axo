use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, PoisonError};

use axo_agent::{Agent, AgentMessage};
use axo_ai::{ApiKind, Message, Model, Usage};
use axo_macros::expose;
use futures::FutureExt;
use tokio_util::sync::CancellationToken;

use super::SessionEvent;
use super::delivery::Claim;
use super::journal::{self, View};
use super::{Session, SessionBackend, SessionHooks, detached};
use crate::compaction::elide::{Artifact, ElisionMode};
use crate::compaction::summary::Summarizer;
use crate::compaction::{self, ClearGoal, Limits, PreparedCompaction, TokenScale};
use crate::config::{CompactionSettings, SummaryRequest};
use crate::context::conversation::{lowered, serialize};
use crate::error::Error;
use crate::store::{CompactionReason, Entry, EntryId, SeqEntry, project};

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

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Deserialize, specta::Type)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct NavigateOptions {
    pub summarize: bool,
    /// What the branch summary should prioritize (trimmed; blank counts as none); requires `summarize`.
    pub focus: Option<String>,
}

/// Trims a user's summary focus in place; blank counts as none.
pub(crate) fn normalize_focus(focus: Option<String>) -> Option<String> {
    let mut text = focus?;
    text.truncate(text.trim_end().len());
    let start = text.len() - text.trim_start().len();
    text.drain(..start);
    (!text.is_empty()).then_some(text)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub enum MaintenanceKind {
    Compact,
    Shake,
    BranchSummary,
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
    Compact {
        focus: Option<String>,
    },
    Shake(ShakeMode),
    Navigate {
        target: Option<EntryId>,
        focus: Option<String>,
    },
}

struct PreparedElision {
    artifacts: Vec<Artifact>,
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

    fn reserve(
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

    fn end_maintenance(&self, standalone: bool, error: Option<String>, aborted: bool) {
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
        let (summarizer, thinking, reply, billed) = match &self.backend {
            SessionBackend::Driver { driver } => {
                let selection = self.selection();
                factory = self.inherited.drivers.require(driver)?;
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
                            backend: self.backend.label(),
                        })?;
                (
                    Summarizer::Native(self.inherited.streamer.as_ref(), &model),
                    self.effective_selection().thinking,
                    // The limits may be another model's, as in a handoff.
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
                    self.backend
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
            self.tools.schemes.artifacts(),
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
            artifacts: elision.artifacts,
            pending,
            revision: view.revision,
        }))
    }

    async fn commit_elision(
        &self,
        prepared: PreparedElision,
        cancel: &CancellationToken,
    ) -> Result<bool, Error> {
        let dir = self.tools.schemes.artifacts().dir();
        if let Err(error) = compaction::elide::write_artifacts(dir, &prepared.artifacts).await {
            compaction::elide::remove_artifacts(&prepared.artifacts).await;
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
            // Refused before anything was written: nothing names these artifacts.
            Err(error @ (Error::ContextChanged | Error::MaintenanceAborted)) => {
                compaction::elide::remove_artifacts(&prepared.artifacts).await;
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

    async fn navigate_inner(
        &self,
        target: Option<EntryId>,
        focus: Option<String>,
        cancel: &CancellationToken,
    ) -> Result<(), Error> {
        let model = self
            .effective_registry_model()
            .ok_or_else(|| Error::UnsupportedByBackend {
                capability: "navigate".into(),
                backend: self.backend.label(),
            })?;
        let limits = Limits::resolve(&model, &self.maintenance.settings)?;
        let (prepared, revision, scale, from_id) = {
            let view = self.journal.view();
            if let Some(target) = &target
                && !view.has(target.as_str())
            {
                return Err(Error::EntryNotFound(target.to_string()));
            }
            (
                compaction::prepare_branch(&view.projection, &view.entries, target.as_ref()),
                view.revision,
                TokenScale::of(&view.projection),
                view.entries
                    .last()
                    .and_then(|seq| seq.entry.id())
                    .unwrap_or("root")
                    .to_owned(),
            )
        };
        let generated = if let Some((messages, replaced_tokens, files)) = prepared {
            let mut candidate = None;
            for action in 0..SUMMARY_ATTEMPTS {
                match self
                    .summarize(limits, scale, "branch_summary", true, async |context| {
                        compaction::summary::branch(
                            &context,
                            &messages,
                            replaced_tokens,
                            focus.as_deref(),
                            cancel,
                        )
                        .await
                    })
                    .await?
                {
                    Ok((summary, model)) => {
                        candidate = Some((summary, model, files));
                        break;
                    }
                    Err((error, terminal)) => {
                        if terminal || action + 1 == SUMMARY_ATTEMPTS {
                            return Err(error);
                        }
                    }
                }
            }
            candidate
        } else {
            None
        };
        let base = journal::base_at(target);
        let (entry, usage) = match generated {
            Some((summary, model, files)) => (
                Entry::BranchSummary {
                    base,
                    from_id,
                    summary: compaction::history_summary(&summary.text, &self.path, &files),
                    details: Some(files.details()),
                    usage: Some(summary.usage.clone()),
                    from_hook: None,
                    focus,
                },
                Some((summary.usage, model)),
            ),
            None => (Entry::Leaf { base }, None),
        };
        let origin = self.mode_origin();
        let committed = match self.check_live(cancel) {
            Ok(()) => self.append_if(revision, vec![entry]).await.map(drop),
            Err(error) => Err(error),
        };
        if let Err(error) = committed {
            if let Some((usage, model)) = usage {
                self.save_usage("branch_summary", &model, usage, Some(error.to_string()))
                    .await?;
            }
            return Err(error);
        }
        self.rebase_mode(origin).await?;
        self.latch().await?;
        self.take_system();
        self.rebase_promoted();
        self.install_tools();
        self.sync_sections().await?;
        Ok(())
    }

    /// The latest checkpoint on the active branch and every message the context keeps beside
    /// it, as text that seeds a fresh external driver session. `None` without a checkpoint.
    pub(super) fn compacted_context_for_driver(&self) -> Option<String> {
        let view = self.journal.view();
        let projection = &view.projection;
        // The projection starts with the checkpoint's own messages.
        let checkpoint = projection.sources.first()?;
        let Entry::Compaction { summary, .. } = &*view.entries[checkpoint.entry_index].entry else {
            return None;
        };
        let mut out = format!("<compaction-summary>\n{summary}\n</compaction-summary>");
        let kept = serialize(&lowered(&projection.messages[checkpoint.messages.end..]));
        if !kept.trim().is_empty() {
            out.push_str(&format!("\n\n<recent-history-before-compaction>\n{kept}\n</recent-history-before-compaction>"));
        }
        Some(out)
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
                backend: self.backend.label(),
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
                    MaintenanceOperation::Compact { focus } => match &self.backend {
                        SessionBackend::Driver { .. } => {
                            self.compact_driver(focus.as_deref(), &cancel).await?;
                        }
                        _ => {
                            let model = self.effective_registry_model().ok_or_else(|| {
                                Error::UnsupportedByBackend {
                                    capability: "compact".into(),
                                    backend: self.backend.label(),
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
                    MaintenanceOperation::Navigate { target, focus } => {
                        self.navigate_inner(target, focus, &cancel).await?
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
                backend: self.hooks.backend.label(),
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

    /// Removes eligible blocks into recoverable session artifacts, without model calls.
    #[ext]
    pub async fn shake(&self, mode: ShakeMode) -> Result<(), Error> {
        if !self.capabilities().can_shake {
            return Err(Error::UnsupportedByBackend {
                capability: "shake".into(),
                backend: self.hooks.backend.label(),
            });
        }
        self.start_maintenance(MaintenanceKind::Shake, MaintenanceOperation::Shake(mode))
            .await
    }

    /// Moves the session's position to `target` (`None` = before the first entry). Without
    /// `options.summarize` this appends a `leaf` entry; with it, the abandoned branch is
    /// summarized first (steered by `options.focus`) and a `branch_summary` entry at `target`
    /// replaces the leaf. The next prompt continues from there with the live model and
    /// thinking level, recorded on the branch when it implies others.
    #[ext]
    pub async fn navigate(
        &self,
        target: Option<EntryId>,
        options: NavigateOptions,
    ) -> Result<(), Error> {
        if !self.capabilities().can_navigate {
            return Err(Error::UnsupportedByBackend {
                capability: "navigate".into(),
                backend: self.hooks.backend.label(),
            });
        }
        let focus = normalize_focus(options.focus);
        if options.summarize {
            return self
                .start_maintenance(
                    MaintenanceKind::BranchSummary,
                    MaintenanceOperation::Navigate { target, focus },
                )
                .await;
        }
        if focus.is_some() {
            return Err(Error::InvalidInput(
                "navigate focus requires summarize".into(),
            ));
        }
        let (hooks, agent) = (self.hooks.clone(), self.hooks.native_agent());
        detached(async move {
            // Owns the session like a run, so no prompt starts from the old position.
            if !hooks.claim_idle() {
                return Err(Error::Busy);
            }
            let _claim = Claim(&hooks);
            if let Some(target) = &target
                && !hooks.journal.view().has(target.as_str())
            {
                return Err(Error::EntryNotFound(target.to_string()));
            }
            let origin = hooks.mode_origin();
            hooks
                .append(vec![Entry::Leaf {
                    base: journal::base_at(target),
                }])
                .await?;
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
