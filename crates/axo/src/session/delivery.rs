use std::collections::HashMap;
use std::ops::Range;
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};

use async_trait::async_trait;
use axo_agent::{
    AgentEvent, AgentMessage, CustomMessage, MessageOrigin, QueuedMessage, RunOutcome,
};
use axo_ai::{Message, UserBlock, UserMessage, now_ms};
use axo_macros::expose;
use tracing::warn;
use uuid::Uuid;

use super::journal::{self, View};
use super::run::run_external_to_settle;
use super::{
    Engine, MaintenanceKind, RunRequest, Session, SessionEvent, SessionHooks, detached,
    run_to_settle,
};
use crate::config::TargetChoice;
use crate::context::keywords::{self, KeywordSpec};
use crate::coordination::SubmissionProvenance;
use crate::error::Error;
use crate::input::{Prepared, PromptInput, PromptPart, SavedFiles, prepare, render};
use crate::jobs::child::TURN_BUDGET;
use crate::jobs::{JOB_RESULT, JobHost};
use crate::store::{
    self, BRANCH_SUMMARY_TYPE, COMPACTION_SUMMARY_TYPE, ChangeCause, Entry, SeqEntry,
    SubmissionKind, SubmittedCustom,
};
use crate::tools::output::YIELD_NUDGE;

/// A prompt with an optional client id that makes resubmission idempotent.
#[derive(Debug, Clone, serde::Deserialize, specta::Type)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PromptRequest {
    pub input: PromptInput,
    pub request_id: Option<String>,
}

/// What `Session::prompt_with` did.
#[derive(Debug, Clone, serde::Serialize, specta::Type)]
#[serde(
    tag = "type",
    content = "value",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum PromptResult {
    /// The prompt was submitted and its run has settled.
    Settled {
        submission: SeqEntry,
        outcome: RunOutcome,
    },
    /// The `request_id` was already submitted: the earlier `submission` entry. No run
    /// was started.
    Duplicate(SeqEntry),
}
/// A durable host instruction, delivered without changing the prompt's system sections.
#[derive(Debug, Clone, serde::Deserialize, specta::Type)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HostMessage {
    pub custom_type: String,
    pub text: String,
    pub display: bool,
    pub delivery: HostDelivery,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub enum HostDelivery {
    /// The next turn boundary; starts a run when idle.
    Steer,
    /// When the active run would end; starts a run when idle.
    FollowUp,
    /// The next turn boundary or run start; never starts a run.
    Quiet,
}

/// One steer or follow-up waiting in the agent's queues.
#[derive(Debug, Clone, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct QueuedInput {
    pub submission_id: String,
    /// `Prompt` (input requeued when the session reopened) is delivered like `Steer`.
    pub kind: SubmissionKind,
    pub parts: Vec<PromptPart>,
    /// Who sent the input when it did not come from the user.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provenance: Option<crate::coordination::SubmissionProvenance>,
    /// `Some` for a host `post` message; resubmit it with `Session::post`, not `steer`.
    pub custom: Option<store::SubmittedCustom>,
}

impl QueuedInput {
    fn from_submission(entry: &Entry) -> Option<Self> {
        let Entry::Submission {
            submission_id,
            kind,
            parts,
            provenance,
            custom,
            ..
        } = entry
        else {
            return None;
        };
        Some(Self {
            submission_id: submission_id.clone(),
            kind: *kind,
            parts: parts.clone(),
            provenance: provenance.clone(),
            custom: custom.clone(),
        })
    }
}

pub(super) fn queued_inputs(entries: &[SeqEntry], ids: Vec<String>) -> Vec<QueuedInput> {
    let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
    submissions(entries, &ids)
        .into_iter()
        .flatten()
        .filter_map(|(_, entry)| QueuedInput::from_submission(entry))
        .collect()
}

/// The entry index and submission entry of each of `ids`, in `ids` order, found in one reverse pass.
fn submissions<'a>(entries: &'a [SeqEntry], ids: &[&str]) -> Vec<Option<(usize, &'a Entry)>> {
    let mut slots = vec![None; ids.len()];
    let mut positions: HashMap<&str, usize> = ids
        .iter()
        .enumerate()
        .map(|(index, id)| (*id, index))
        .collect();
    if positions.is_empty() {
        return slots;
    }
    for (idx, seq) in entries.iter().enumerate().rev() {
        if let Entry::Submission { submission_id, .. } = &*seq.entry
            && let Some(index) = positions.remove(submission_id.as_str())
        {
            slots[index] = Some((idx, &*seq.entry));
            if positions.is_empty() {
                break;
            }
        }
    }
    slots
}

/// True when `entries` already records a keyword-caused model/thinking/tier change for `id`
/// (e.g. from a pre-run cross-backend switch), so running `apply_keywords` inside the run
/// does not duplicate the change.
fn keyword_already_applied(entries: &[SeqEntry], id: &str) -> bool {
    entries.iter().rev().any(|seq| match &*seq.entry {
        Entry::ModelChange {
            cause: Some(ChangeCause::Keyword { submission_id, .. }),
            ..
        }
        | Entry::ThinkingLevelChange {
            cause: Some(ChangeCause::Keyword { submission_id, .. }),
            ..
        }
        | Entry::ServiceTierChange {
            cause: Some(ChangeCause::Keyword { submission_id, .. }),
            ..
        } => submission_id == id,
        _ => false,
    })
}

/// The name and model selector of the first keyword that names a model.
fn keyword_model<'a>(
    keywords: impl IntoIterator<Item = &'a KeywordSpec>,
) -> Option<(&'a str, &'a str)> {
    keywords
        .into_iter()
        .find_map(|keyword| Some((keyword.name.as_str(), keyword.model.as_deref()?)))
}

pub(crate) const COORDINATION_FYI: &str = "axo_coordination_fyi";

/// Custom types the engine writes or reads with special meaning; a host message
/// using one would be mistaken for the engine's own.
const RESERVED_CUSTOM_TYPES: [&str; 8] = [
    super::surface::TOOL_CATALOG,
    super::modes::MODE_NOTICE,
    JOB_RESULT,
    TURN_BUDGET,
    YIELD_NUDGE,
    COMPACTION_SUMMARY_TYPE,
    BRANCH_SUMMARY_TYPE,
    COORDINATION_FYI,
];

pub(super) fn plain_text(parts: &[PromptPart]) -> String {
    parts
        .iter()
        .filter_map(|part| match part {
            PromptPart::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// A new child's task, prepared but not saved.
pub(super) struct FirstPrompt {
    entry: Entry,
    message: QueuedMessage,
    saved: SavedFiles,
}

impl FirstPrompt {
    pub(super) fn submission_id(&self) -> Option<&str> {
        self.message.id.as_deref()
    }
}

/// Who owns the session. A run, standalone maintenance or a navigation sets `running`;
/// maintenance also names itself. Only compare-and-set transitions claim it, so two
/// owners never both win.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct Activity {
    pub running: bool,
    pub maintenance: Option<MaintenanceKind>,
}

/// Publishes under the watch write lock, so attach cannot miss a transition.
pub(super) struct ActivityState {
    state: tokio::sync::watch::Sender<Activity>,
    events: tokio::sync::broadcast::Sender<Arc<SessionEvent>>,
}

impl ActivityState {
    pub(super) fn new(events: tokio::sync::broadcast::Sender<Arc<SessionEvent>>) -> Self {
        Self {
            state: tokio::sync::watch::Sender::new(Activity::default()),
            events,
        }
    }

    pub(super) fn borrow(&self) -> tokio::sync::watch::Ref<'_, Activity> {
        self.state.borrow()
    }

    pub(super) fn subscribe(&self) -> tokio::sync::watch::Receiver<Activity> {
        self.state.subscribe()
    }

    pub(super) fn send_if_modified(&self, update: impl FnOnce(&mut Activity) -> bool) -> bool {
        self.state.send_if_modified(|state| {
            let before = *state;
            let changed = update(state);
            if *state != before {
                let _ = self.events.send(Arc::new(SessionEvent::Activity(*state)));
            }
            changed
        })
    }

    pub(super) fn send_modify(&self, update: impl FnOnce(&mut Activity)) {
        self.send_if_modified(|state| {
            update(state);
            true
        });
    }
}

/// A `running` claim outside a run; dropping it releases the session (or starts pending
/// delivery).
pub(super) struct IdleClaim<'a>(pub(super) &'a SessionHooks);

impl Drop for IdleClaim<'_> {
    fn drop(&mut self) {
        self.0.release_or_deliver();
    }
}

/// Counts one prompt in [`SessionHooks::preparing`]; the last to drop re-triggers
/// delivery that was held off meanwhile.
struct Preparing(Arc<SessionHooks>);

impl Drop for Preparing {
    fn drop(&mut self) {
        if self.0.preparing.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.drive_delivery(false);
        }
    }
}

impl Engine {
    /// Runs one prompt/delivery batch to settlement on this engine.
    /// On `Engine::Driven`, releases ownership and returns `UnsupportedByBackend`.
    pub(super) async fn run_prompt(
        self,
        hooks: Arc<SessionHooks>,
        messages: Vec<QueuedMessage>,
    ) -> Result<RunOutcome, Error> {
        match self {
            Engine::Native(agent) => {
                run_to_settle(agent, hooks, RunRequest::Prompt(messages)).await
            }
            Engine::External(driver) => run_external_to_settle(driver, hooks, messages).await,
            Engine::Driven => {
                hooks.release_or_deliver();
                Err(Error::UnsupportedByBackend {
                    capability: "prompt".into(),
                    backend: "driven".into(),
                })
            }
        }
    }
}

fn spawn_run(hooks: Arc<SessionHooks>, messages: Vec<QueuedMessage>, failed: &'static str) {
    tokio::spawn(async move {
        if let Err(err) = hooks.run_claimed(messages).await
            && !matches!(err, Error::SessionClosed)
            && !matches!(
                err,
                Error::UnsupportedByBackend { ref backend, .. } if backend == "driven"
            )
        {
            warn!(%err, "{failed}");
        }
    });
}

impl SessionHooks {
    /// Checks backend capability caps for a submission of `kind`.
    fn check_submission_caps(&self, kind: SubmissionKind, is_post: bool) -> Result<(), Error> {
        let caps = self.capabilities();
        if !caps.can_prompt && kind != SubmissionKind::Mail {
            let capability = if is_post {
                "post"
            } else {
                match kind {
                    SubmissionKind::Steer => "steer",
                    SubmissionKind::FollowUp => "follow_up",
                    SubmissionKind::Quiet => "post",
                    _ => "prompt",
                }
            };
            return Err(Error::UnsupportedByBackend {
                capability: capability.into(),
                backend: self.backend().label(),
            });
        }
        if kind == SubmissionKind::Steer
            && !caps.can_steer_mid_turn
            && self.activity.borrow().running
        {
            return Err(Error::UnsupportedByBackend {
                capability: "steer_mid_turn".into(),
                backend: self.backend().label(),
            });
        }
        Ok(())
    }

    /// The live engine and these hooks, while the session lives (None for `Driven`).
    fn runnable_owners(&self) -> Option<Arc<SessionHooks>> {
        let engine = self.current_engine()?;
        if matches!(engine, Engine::Driven) {
            return None;
        }
        self.this.upgrade()
    }

    /// Submission ids waiting in the input queue, the mail queue and the quiet queue.
    pub(super) fn queued_submissions(&self) -> Vec<String> {
        let mut ids = self.queue.queued_ids();
        ids.extend(self.tools.runner.jobs.mail_ids());
        ids.extend(
            self.quiet
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .iter()
                .filter_map(|m| m.id.clone()),
        );
        ids
    }

    /// Checks backend capability caps for a submission of `kind`, optionally degrading `Steer`
    /// to `FollowUp` on running backends without mid-turn steering.
    fn resolve_submission_kind(
        &self,
        kind: SubmissionKind,
        is_post: bool,
        degrade_steer: bool,
    ) -> Result<(SubmissionKind, bool), Error> {
        let caps = self.capabilities();
        if degrade_steer
            && kind == SubmissionKind::Steer
            && caps.can_prompt
            && !caps.can_steer_mid_turn
            && (self.is_run_active() || self.activity.borrow().running)
        {
            self.check_submission_caps(SubmissionKind::FollowUp, is_post)?;
            Ok((SubmissionKind::FollowUp, true))
        } else {
            self.check_submission_caps(kind, is_post)?;
            Ok((kind, false))
        }
    }

    /// Writes `entry`, then queues `message` under `queue_order` in a cancel-safe detached task.
    pub(super) async fn enqueue_submission(
        self: Arc<Self>,
        kind: SubmissionKind,
        mut entry: Entry,
        message: QueuedMessage,
        saved: Option<SavedFiles>,
        degrade_steer: bool,
    ) -> Result<bool, Error> {
        detached(async move {
            // Awaits only the journal, which never waits on the session.
            let order = self.queue_order.lock().await;
            let is_post = matches!(
                &entry,
                Entry::Submission {
                    custom: Some(_),
                    ..
                }
            );
            let (effective_kind, degraded) =
                self.resolve_submission_kind(kind, is_post, degrade_steer)?;
            if degraded
                && let Entry::Submission {
                    kind: entry_kind, ..
                } = &mut entry
            {
                *entry_kind = SubmissionKind::FollowUp;
            }
            let is_user = matches!(
                &entry,
                Entry::Submission {
                    provenance: None | Some(SubmissionProvenance::User { .. }),
                    ..
                }
            );
            self.append(vec![entry]).await?;
            if let Some(saved) = saved {
                saved.keep();
            }
            self.maybe_reset_wave(effective_kind, is_user);
            // Only the user's (or host's) own input lifts an auto-pause; teammate mail
            // waits unread on a paused member until `resume_wakes` or user input.
            if !matches!(effective_kind, SubmissionKind::Quiet | SubmissionKind::Mail) {
                self.set_auto_paused(false);
            }
            if matches!(
                effective_kind,
                SubmissionKind::Steer | SubmissionKind::FollowUp
            ) {
                let _live = self.live();
                enqueue(&self, effective_kind, message);
                let _ = self.events.send(Arc::new(SessionEvent::QueueChanged));
            } else {
                enqueue(&self, effective_kind, message);
            }
            if effective_kind == SubmissionKind::Steer && self.is_run_active() {
                self.notify_driver_steer();
            }
            drop(order);
            if effective_kind != SubmissionKind::Quiet {
                self.drive_delivery(false);
            }
            Ok(degraded)
        })
        .await
    }

    /// Appends `messages` to the journal as `Entry::Message` and broadcasts `MessageStart`/`MessageEnd`.
    /// Calls `on_error` with the messages if the journal append fails.
    pub(super) async fn commit_queued_messages(
        &self,
        messages: Vec<QueuedMessage>,
        on_error: impl FnOnce(Vec<QueuedMessage>),
    ) -> Result<(), Error> {
        if messages.is_empty() {
            return Ok(());
        }
        let batch: Vec<Entry> = messages
            .iter()
            .map(|queued| Entry::Message {
                base: journal::base(),
                message: queued.message.clone(),
                submission_id: queued.id.clone(),
                admitted_jobs: Vec::new(),
                delivered_jobs: Vec::new(),
                setup: None,
                prompt_estimate: None,
                driver_checkpoint: None,
            })
            .collect();
        if let Err(error) = self.append(batch).await {
            on_error(messages);
            return Err(error);
        }
        for queued in messages {
            let origin = MessageOrigin::Input(queued.id);
            let _ = self
                .events
                .send(Arc::new(SessionEvent::Agent(AgentEvent::MessageStart {
                    message: queued.message.clone(),
                })));
            let _ = self
                .events
                .send(Arc::new(SessionEvent::Agent(AgentEvent::MessageEnd {
                    message: queued.message,
                    origin,
                })));
        }
        Ok(())
    }

    /// Advances the internal Board wave cutoff when a top-level user prompt or follow-up lands
    /// while root `main` is idle and no descendant sessions are active.
    fn maybe_reset_wave(&self, kind: SubmissionKind, is_user: bool) {
        if !is_user
            || self.child.is_some()
            || !matches!(kind, SubmissionKind::Prompt | SubmissionKind::FollowUp)
            || self.is_run_active()
        {
            return;
        }
        let has_active_descendant =
            self.inherited
                .sessions
                .descendants(&self.root_session_id)
                .into_iter()
                .any(|id| {
                    self.inherited.sessions.live(&id).is_some_and(|s| {
                        s.hooks.activity.borrow().running || s.hooks.is_run_active()
                    })
                });
        if !has_active_descendant && let Some(log) = self.coordination_log() {
            log.advance_board_cutoff();
        }
    }

    /// Passive quiet coordination note (never starts a run, hidden from chat UI).
    pub(crate) async fn enqueue_quiet_note(
        self: &Arc<Self>,
        text: String,
        provenance: Option<SubmissionProvenance>,
    ) -> Result<(), Error> {
        if !self.capabilities().can_prompt || text.trim().is_empty() {
            return Ok(());
        }
        let submission_id = Uuid::now_v7().to_string();
        let entry = Entry::Submission {
            base: journal::base(),
            submission_id: submission_id.clone(),
            kind: SubmissionKind::Quiet,
            parts: vec![PromptPart::Text { text: text.clone() }],
            keywords: Vec::new(),
            request_id: None,
            provenance,
            custom: Some(SubmittedCustom {
                custom_type: COORDINATION_FYI.into(),
                display: false,
            }),
        };
        let queued = QueuedMessage {
            id: Some(submission_id),
            message: AgentMessage::Custom(CustomMessage {
                custom_type: COORDINATION_FYI.into(),
                content: vec![UserBlock::Text { text }],
                display: false,
                details: None,
                timestamp: now_ms(),
            }),
        };
        self.clone()
            .enqueue_submission(SubmissionKind::Quiet, entry, queued, None, false)
            .await
            .map(drop)
    }

    /// Leaves a 1-line hidden passive topic breadcrumb on root `main` when the user
    /// chats directly with a child session in its side-chat tab.
    pub(super) async fn notify_root_side_chat(&self, parts: &[PromptPart]) {
        if self.child.is_none() {
            return;
        }
        let Some(root_hooks) = self.inherited.sessions.open_hooks(&self.root_session_id) else {
            return;
        };
        let topic = super::coordination::topic_preview(&plain_text(parts));
        if topic.is_empty() {
            return;
        }
        let log = self.coordination_log();
        let job_id = log
            .as_deref()
            .and_then(|log| log.participant(&self.session_id))
            .and_then(|p| p.job_id);
        let label = self.child_label(log.as_deref(), &self.session_id);
        let proc_hint = match job_id {
            Some(job) => format!("{label} ({job}) — read proc://{job}/transcript if relevant"),
            None => format!("{label} — read its transcript if relevant"),
        };
        let note = format!("[Side activity] User chatted with {proc_hint}: \"{topic}\"");
        let _ = root_hooks.enqueue_quiet_note(note, None).await;
    }

    /// Whether finished job results may start a run of their own.
    pub(super) fn may_deliver(&self) -> bool {
        self.deliverable(&self.activity.borrow())
    }

    fn deliverable(&self, activity: &Activity) -> bool {
        self.capabilities().can_prompt
            && !self.auto_paused.load(Ordering::Acquire)
            && !self.shutdown.load(Ordering::Acquire)
            && self.preparing.load(Ordering::Acquire) == 0
            && activity.maintenance.is_none()
    }

    /// Claims the idle session; false while a run, maintenance or navigation owns it.
    pub(super) fn claim_idle(&self) -> bool {
        self.activity.send_if_modified(|activity| {
            let idle = !activity.running && activity.maintenance.is_none();
            activity.running |= idle;
            idle
        })
    }

    /// Claims the idle session for a host operation, rejecting shutdown sessions (`MaintenanceAborted`)
    /// and active runs/maintenance (`Busy`) atomically under the activity lock.
    pub(super) fn claim_idle_live(&self) -> Result<(), Error> {
        let mut outcome = Ok(());
        self.activity.send_if_modified(|activity| {
            if self.shutdown.load(Ordering::Acquire) {
                outcome = Err(Error::MaintenanceAborted);
                return false;
            }
            if activity.running || activity.maintenance.is_some() {
                outcome = Err(Error::Busy);
                return false;
            }
            activity.running = true;
            true
        });
        outcome
    }

    /// Claims the idle session and returns a guard that releases it on drop.
    pub(super) fn claim_idle_guard(&self) -> Result<IdleClaim<'_>, Error> {
        self.claim_idle_live()?;
        Ok(IdleClaim(self))
    }

    /// Runs `messages` under an already-held run claim, applying cross-backend keywords first
    /// and releasing the claim if the session has closed.
    async fn run_claimed(
        self: Arc<Self>,
        messages: Vec<QueuedMessage>,
    ) -> Result<RunOutcome, Error> {
        self.apply_keywords_before_run(&messages).await;
        let Some(engine) = self.current_engine() else {
            self.release_or_deliver();
            return Err(Error::SessionClosed);
        };
        engine.run_prompt(self, messages).await
    }

    /// Ends the current ownership claim, chaining any ready delivery without going idle.
    pub(super) fn release_or_deliver(&self) {
        self.drive_delivery(true);
    }

    /// An idle wake and an owner releasing the session choose their next input under
    /// the same lock, so a sender cannot strand work between the drain and release.
    fn drive_delivery(&self, releasing: bool) {
        let mut next = None;
        self.activity.send_if_modified(|activity| {
            if releasing {
                self.stop_requested.store(false, Ordering::Release);
            } else if activity.running {
                return false;
            }
            if self.deliverable(activity)
                && let Some(hooks) = self.runnable_owners()
            {
                let queued = self.queue.take_next_input();
                let delivery = if !queued.is_empty() || self.tools.runner.jobs.has_pending() {
                    self.reserve_delivery()
                } else {
                    Vec::new()
                };
                if !queued.is_empty() || !delivery.is_empty() {
                    next = Some((hooks, delivery, queued));
                }
            }
            let was_running = activity.running;
            activity.running = next.is_some();
            was_running != activity.running
        });
        if let Some((hooks, delivery, queued)) = next {
            let failed = if queued.is_empty() {
                "job result delivery run failed"
            } else {
                "follow-up run failed"
            };
            let mut messages = delivery;
            messages.extend(queued);
            spawn_run(hooks, messages, failed);
        }
    }

    /// Reserves pending job results and teammate mail (excludes passive quiet notes).
    pub(super) fn reserve_active_delivery(&self) -> Vec<QueuedMessage> {
        let jobs = &self.tools.runner.jobs;
        let mut delivery = Vec::new();
        if let Some(message) = jobs.delivery_message() {
            delivery.push(message);
        }
        delivery.extend(jobs.take_mail());
        delivery
    }

    /// Drains passive quiet host messages without touching job results or mail.
    pub(super) fn reserve_quiet(&self) -> Vec<QueuedMessage> {
        self.quiet
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .drain(..)
            .collect()
    }

    /// Reserves pending job results, then mail, then quiet host messages.
    pub(super) fn reserve_delivery(&self) -> Vec<QueuedMessage> {
        let mut delivery = self.reserve_active_delivery();
        delivery.extend(self.reserve_quiet());
        delivery
    }

    /// The keywords that fire in this session now: none for children or with keywords
    /// off; otherwise every loaded one not disabled whose required tools are all listed
    /// and allowed in the current mode.
    pub(super) fn active_keywords(&self) -> Vec<Arc<KeywordSpec>> {
        let settings = &self.inherited.config.settings.keywords;
        let defs = self.definitions.get();
        if self.child.is_some() || !settings.enabled || defs.keywords.is_empty() {
            return Vec::new();
        }
        defs.keywords
            .iter()
            .filter(|keyword| {
                !settings.disabled.contains(&keyword.name)
                    && keyword
                        .requires_tools
                        .iter()
                        .all(|name| self.tool_allowed_in_mode(name))
            })
            .cloned()
            .collect()
    }

    /// The active keywords typed in `parts`, deduplicated in text order. Only `Text`
    /// parts count, never a skill's expansion: a message's leading `/command` token is
    /// skipped.
    pub(super) fn matched_keywords(&self, parts: &[PromptPart]) -> Vec<Arc<KeywordSpec>> {
        if !parts
            .iter()
            .any(|part| matches!(part, PromptPart::Text { .. }))
        {
            return Vec::new();
        }
        let active = self.active_keywords();
        let mut matched: Vec<Arc<KeywordSpec>> = Vec::new();
        for (index, part) in parts.iter().enumerate() {
            let PromptPart::Text { text } = part else {
                continue;
            };
            for (name, _) in keyword_spans(text, index == 0, &active) {
                if !matched.iter().any(|keyword| keyword.name == name)
                    && let Some(keyword) = active.iter().find(|keyword| keyword.name == name)
                {
                    matched.push(keyword.clone());
                }
            }
        }
        matched
    }

    /// Applies cross-backend model-naming keywords before a run starts (`activity.running == true`,
    /// `run_active == false`) so the newly active engine runs the batch. Same-backend keywords
    /// wait for `apply_keywords` inside the run.
    pub(super) async fn apply_keywords_before_run(&self, input: &[QueuedMessage]) {
        self.apply_keywords_inner(input, true).await;
    }

    /// Applies the model of each delivered submission's first model-naming keyword. A
    /// selector that no longer resolves is logged and skipped.
    pub(super) async fn apply_keywords(&self, input: &[QueuedMessage]) {
        self.apply_keywords_inner(input, false).await;
    }

    async fn apply_keywords_inner(&self, input: &[QueuedMessage], cross_backend_only: bool) {
        // Only typed input carries keywords; job results and other custom messages never do.
        let ids: Vec<&str> = input
            .iter()
            .filter(|queued| matches!(queued.message, AgentMessage::Llm(Message::User(_))))
            .filter_map(|queued| queued.id.as_deref())
            .collect();
        if ids.is_empty() {
            return;
        }
        let names: Vec<(&str, Vec<String>)> = self.journal.read(|view| {
            ids.iter()
                .zip(submissions(&view.entries, &ids))
                .filter_map(|(id, found)| match found? {
                    (idx, Entry::Submission { keywords, .. })
                        if !keywords.is_empty()
                            && !keyword_already_applied(&view.entries[idx + 1..], id) =>
                    {
                        Some((*id, keywords.clone()))
                    }
                    _ => None,
                })
                .collect()
        });
        for (id, names) in names {
            let found = {
                let definitions = self.definitions.get();
                let current = names.iter().filter_map(|name| {
                    definitions
                        .keywords
                        .iter()
                        .find(|keyword| &keyword.name == name)
                        .map(|keyword| keyword.as_ref())
                });
                keyword_model(current)
                    .map(|(name, selector)| (name.to_owned(), selector.to_owned()))
            };
            let Some((name, selector)) = found else {
                continue;
            };
            let choice = match self.resolve_target(&selector) {
                Ok(choice) => choice,
                Err(error) => {
                    warn!(%error, keyword = %name, "keyword model unavailable at delivery");
                    continue;
                }
            };
            let cause = ChangeCause::Keyword {
                name,
                submission_id: id.to_owned(),
            };
            if cross_backend_only {
                if !self.is_run_active()
                    && choice
                        .target
                        .as_ref()
                        .is_some_and(|target| self.is_cross_backend(target))
                {
                    let _order = self.selection_order.lock().await;
                    if let Some(target) = choice.target
                        && !self.is_run_active()
                        && self.is_cross_backend(&target)
                        && let Err(error) = self
                            .switch_backend_locked(
                                target,
                                choice.thinking,
                                choice.tier,
                                Vec::new(),
                                |_| {},
                                Some(cause),
                            )
                            .await
                    {
                        warn!(%error, "keyword backend switch could not be applied before run");
                    }
                }
                continue;
            }
            let (choice, skipped) = self.mid_turn_fallback_choice(choice);
            if (choice.target.is_some() || choice.thinking.is_some() || choice.tier.is_some())
                && let Err(error) = self.select_choice(choice, Some(cause.clone())).await
            {
                warn!(%error, "keyword model could not be applied at delivery");
            }
            self.announce_kept(cause, skipped);
        }
    }

    /// The model selector of the first matched keyword that names one, resolved like
    /// `/model`'s; resolution errors return before anything is written.
    fn keyword_choice(
        &self,
        matched: &[Arc<KeywordSpec>],
        allow_fallback: bool,
    ) -> Result<Option<TargetChoice>, Error> {
        let Some((_, selector)) = keyword_model(matched.iter().map(AsRef::as_ref)) else {
            return Ok(None);
        };
        let choice = self.resolve_target(selector)?;
        if !allow_fallback
            && let Some(target) = &choice.target
            && !self.is_cross_backend(target)
        {
            self.check_same_backend_model(target)?;
        }
        Ok(Some(choice))
    }
}

#[expose(block = SESSION_DELIVERY, object = "session")]
impl Session {
    /// Expands a `/skill args` invocation, saves the submission and runs the prompt;
    /// returns when the run settles. `Error::Busy` while a run is active (use
    /// `steer`/`follow_up`). Prompt text never runs a built-in command: hosts that offer
    /// typed commands parse them with `Command::parse` and call `run_command`.
    #[ext(skip = "records caller provenance; see the wire method")]
    pub async fn prompt(&self, input: impl Into<PromptInput>) -> Result<RunOutcome, Error> {
        self.prompt_new(input.into(), None).await
    }

    /// `prompt`, deduplicated by `request_id`: a request id that was already submitted
    /// returns its earlier submission and starts nothing, even while that run is active.
    #[ext(skip = "records caller provenance; see the wire method")]
    pub async fn prompt_with(&self, request: PromptRequest) -> Result<PromptResult, Error> {
        self.prompt_with_provenance(request, None).await
    }

    /// A prompt without request id: always new, so it settles with an outcome.
    pub(super) async fn prompt_new(
        &self,
        input: PromptInput,
        provenance: Option<crate::coordination::SubmissionProvenance>,
    ) -> Result<RunOutcome, Error> {
        let request = PromptRequest {
            input,
            request_id: None,
        };
        match self.prompt_with_provenance(request, provenance).await? {
            PromptResult::Settled { outcome, .. } => Ok(outcome),
            PromptResult::Duplicate(_) => unreachable!("a prompt without request id is new"),
        }
    }

    pub(super) async fn prompt_with_provenance(
        &self,
        request: PromptRequest,
        provenance: Option<crate::coordination::SubmissionProvenance>,
    ) -> Result<PromptResult, Error> {
        if !self.capabilities().can_prompt {
            return Err(Error::UnsupportedByBackend {
                capability: "prompt".into(),
                backend: self.hooks.backend().label(),
            });
        }
        let request_id = request.request_id.as_deref();
        // Fast path: a duplicate or busy prompt does no file or image work.
        if let Some(existing) = self.admit(request_id).await? {
            return Ok(PromptResult::Duplicate(existing));
        }
        // Keywords match and their model resolves before any file work or write.
        let keywords = self.hooks.matched_keywords(&request.input.parts);
        self.hooks.keyword_choice(&keywords, false)?;
        self.hooks.preparing.fetch_add(1, Ordering::AcqRel);
        let preparing = Preparing(self.hooks.clone());
        let (Prepared { parts, saved }, content) =
            self.prepare(request.input.parts, &keywords).await?;
        let is_user_prompt =
            provenance.is_none() || matches!(provenance, Some(SubmissionProvenance::User { .. }));
        let is_direct_child_chat = self.hooks.child.is_some() && provenance.is_none();
        let side_chat_parts = is_direct_child_chat.then(|| parts.clone());
        let (entry, message) = submission(
            None,
            SubmissionKind::Prompt,
            parts,
            content,
            request.request_id.clone(),
            provenance,
            &keywords,
        );
        let mut entry = Some(entry);
        let mut duplicate = None;
        let mut queued = None;
        self.hooks.activity.send_if_modified(|activity| {
            // Checked again: another prompt may have been submitted while this one prepared.
            duplicate = submitted(&self.hooks.journal.view(), request_id);
            if duplicate.is_some() || activity.running {
                return false;
            }
            activity.running = true;
            // Queued while claiming, so a racing prompt's barrier (`busy_or_duplicate`)
            // lands after it. No maintenance runs here: the session was idle.
            queued = entry
                .take()
                .map(|entry| self.hooks.journal.append(vec![entry]));
            true
        });
        let Some(queued) = queued else {
            return match duplicate {
                Some(existing) => Ok(PromptResult::Duplicate(existing)),
                None => self
                    .busy_or_duplicate(request_id)
                    .await
                    .map(PromptResult::Duplicate),
            };
        };
        // From the claim on, the submission, its run and the release belong to one task:
        // a dropped caller cannot strand the session busy.
        let hooks = self.hooks.clone();
        detached(async move {
            let submission = match queued.await {
                Ok(mut appended) => appended.remove(0),
                Err(error) => {
                    hooks.release_or_deliver();
                    return Err(error);
                }
            };
            saved.keep();
            drop(preparing);
            if let Some(parts) = side_chat_parts {
                hooks.notify_root_side_chat(&parts).await;
            }
            hooks.maybe_reset_wave(SubmissionKind::Prompt, is_user_prompt);
            hooks.activity.send_if_modified(|_| {
                if !hooks.stop_requested.load(Ordering::Acquire) {
                    hooks.set_auto_paused(false);
                }
                false
            });
            // Pending job results precede the user's message.
            let mut messages = hooks.reserve_delivery();
            messages.push(message);
            let outcome = hooks.run_claimed(messages).await?;
            Ok(PromptResult::Settled {
                submission,
                outcome,
            })
        })
        .await
    }

    /// `Some(existing)` when `request_id` was already submitted; `Error::Busy` while a run is active.
    async fn admit(&self, request_id: Option<&str>) -> Result<Option<SeqEntry>, Error> {
        if let Some(existing) = submitted(&self.hooks.journal.view(), request_id) {
            return Ok(Some(existing));
        }
        if !self.hooks.activity.borrow().running {
            return Ok(None);
        }
        self.busy_or_duplicate(request_id).await.map(Some)
    }

    /// While something else owns the session: the submission of `request_id` if the
    /// owner is a prompt that carries it, else `Error::Busy`.
    async fn busy_or_duplicate(&self, request_id: Option<&str>) -> Result<SeqEntry, Error> {
        let Some(request_id) = request_id else {
            return Err(Error::Busy);
        };
        // An empty batch: once it returns, every submission queued before it is written
        // (or failed).
        let _ = self.hooks.journal.append(Vec::new()).await;
        submitted(&self.hooks.journal.view(), Some(request_id)).ok_or(Error::Busy)
    }

    /// Validates `parts`, saves handed-over content, and renders the model blocks with
    /// the `keywords` matched in them; runs before anything is written so file and image
    /// work never stalls a running turn.
    async fn prepare(
        &self,
        parts: Vec<PromptPart>,
        keywords: &[Arc<KeywordSpec>],
    ) -> Result<(Prepared, Vec<UserBlock>), Error> {
        let prepared = prepare(parts, &self.hooks.tools).await?;
        let content = render(
            &prepared.parts,
            &self.hooks.definitions.get().skills,
            keywords,
            &self.hooks.tools,
        )
        .await;
        Ok((prepared, content))
    }

    /// Saves and queues a user message delivered after the current tool calls finish; on an idle session it starts a run.
    #[ext(skip = "records caller provenance; see the wire method")]
    pub async fn steer(&self, input: impl Into<PromptInput>) -> Result<(), Error> {
        self.queue(SubmissionKind::Steer, input.into(), None)
            .await
            .map(drop)
    }

    /// Saves and queues a user message delivered when the active run would otherwise end;
    /// on an idle session it starts a run.
    #[ext(skip = "records caller provenance; see the wire method")]
    pub async fn follow_up(&self, input: impl Into<PromptInput>) -> Result<(), Error> {
        self.queue(SubmissionKind::FollowUp, input.into(), None)
            .await
            .map(drop)
    }

    pub(crate) fn queued_counts(&self) -> (usize, usize) {
        let (steers, follow_ups) = self.hooks.queue.queued();
        (steers.len(), follow_ups.len())
    }

    /// Takes a queued steer or follow-up back before it is delivered and returns it for
    /// the host to edit and resubmit. `Error::NotQueued` once it was delivered or withdrawn.
    #[ext]
    pub async fn withdraw(&self, submission_id: &str) -> Result<QueuedInput, Error> {
        let (hooks, id) = (self.hooks.clone(), submission_id.to_owned());
        // Detached, so a dropped caller cannot leave the message removed but not recorded.
        detached(async move {
            // Wait for a submission being appended to reach the queue.
            let order = hooks.queue_order.lock().await;
            let Some(input) = hooks.journal.view().entries.iter().rev()
                .find(|seq| matches!(&*seq.entry, Entry::Submission { submission_id, .. } if submission_id == &id))
                .and_then(|seq| QueuedInput::from_submission(&seq.entry)) else {
                return Err(Error::NotQueued(id));
            };
            let Some(removed) = hooks.queue.remove_queued(&id) else {
                return Err(Error::NotQueued(id));
            };
            let tombstone = Entry::SubmissionWithdrawn {
                base: journal::base(),
                submission_id: id,
            };
            if let Err(error) = hooks.append(vec![tombstone]).await {
                {
                    let _live = hooks.live();
                    hooks.queue.restore_queued(removed);
                    let _ = hooks.events.send(Arc::new(SessionEvent::QueueChanged));
                }
                drop(order);
                hooks.drive_delivery(false);
                return Err(error);
            }
            Ok(input)
        })
        .await
    }

    /// Promotes a queued follow-up to a steer in place, preserving its original parts,
    /// keywords, host metadata, and provenance (so promoting an agent or Board message does not
    /// turn it into a new user side-chat). Returns `Error::NotQueued` if already delivered or
    /// withdrawn; no-ops if the submission is already queued as a steer.
    #[ext]
    pub async fn promote(&self, submission_id: &str) -> Result<(), Error> {
        let (hooks, id) = (self.hooks.clone(), submission_id.to_owned());
        // Detached, so a dropped caller cannot leave the message removed without re-queuing it.
        detached(async move {
            let order = hooks.queue_order.lock().await;
            let found =
                hooks
                    .journal
                    .view()
                    .entries
                    .iter()
                    .rev()
                    .find_map(|seq| match &*seq.entry {
                        Entry::Submission {
                            submission_id,
                            kind,
                            parts,
                            keywords,
                            provenance,
                            custom,
                            ..
                        } if submission_id == &id => Some((
                            *kind,
                            parts.clone(),
                            keywords.clone(),
                            provenance.clone(),
                            custom.clone(),
                        )),
                        _ => None,
                    });
            let Some((kind, parts, keywords, provenance, custom)) = found else {
                return Err(Error::NotQueued(id));
            };
            if !matches!(kind, SubmissionKind::Steer | SubmissionKind::FollowUp) {
                return Err(Error::NotQueued(id));
            }
            if kind == SubmissionKind::Steer {
                // Already a steer if still in the queue; otherwise already delivered.
                return if hooks.queue.queued_ids().iter().any(|queued| queued == &id) {
                    Ok(())
                } else {
                    Err(Error::NotQueued(id))
                };
            }
            hooks.check_submission_caps(SubmissionKind::Steer, custom.is_some())?;
            let Some(removed) = hooks.queue.remove_queued(&id) else {
                return Err(Error::NotQueued(id));
            };
            let new_id = Uuid::now_v7().to_string();
            let tombstone = Entry::SubmissionWithdrawn {
                base: journal::base(),
                submission_id: id.clone(),
            };
            let promoted = Entry::Submission {
                base: journal::base(),
                submission_id: new_id.clone(),
                kind: SubmissionKind::Steer,
                parts,
                keywords,
                request_id: None,
                provenance,
                custom,
            };
            let queued = QueuedMessage {
                id: Some(new_id.clone()),
                message: removed.message().message.clone(),
            };
            if let Err(error) = hooks.append(vec![tombstone, promoted]).await {
                {
                    let _live = hooks.live();
                    hooks.queue.restore_queued(removed);
                    let _ = hooks.events.send(Arc::new(SessionEvent::QueueChanged));
                }
                drop(order);
                hooks.drive_delivery(false);
                return Err(error);
            }
            if let Some(log) = hooks.coordination_log() {
                log.rekey_submission(&id, &new_id);
            }
            hooks.set_auto_paused(false);
            {
                let _live = hooks.live();
                enqueue(&hooks, SubmissionKind::Steer, queued);
                let _ = hooks.events.send(Arc::new(SessionEvent::QueueChanged));
            }
            if hooks.is_run_active() {
                hooks.notify_driver_steer();
            }
            drop(order);
            hooks.drive_delivery(false);
            Ok(())
        })
        .await
    }

    /// Posts a durable custom message without expanding skills. This is the cache-safe
    /// channel for host instructions: it changes neither the system prompt nor tools.
    /// Quiet messages wait for a turn boundary or the next run and never start a run.
    #[ext(skip = "namespaced per caller; see the wire method")]
    pub async fn post(&self, message: HostMessage) -> Result<(), Error> {
        self.post_with_provenance(message, None).await
    }

    pub(super) async fn post_with_provenance(
        &self,
        message: HostMessage,
        provenance: Option<crate::coordination::SubmissionProvenance>,
    ) -> Result<(), Error> {
        let kind = match message.delivery {
            HostDelivery::Steer => SubmissionKind::Steer,
            HostDelivery::FollowUp => SubmissionKind::FollowUp,
            HostDelivery::Quiet => SubmissionKind::Quiet,
        };
        self.hooks.check_submission_caps(kind, true)?;
        if message.custom_type.is_empty() || message.text.trim().is_empty() {
            return Err(Error::InvalidInput(
                "Host messages need a custom type and text".into(),
            ));
        }
        if RESERVED_CUSTOM_TYPES.contains(&message.custom_type.as_str()) {
            return Err(Error::InvalidInput(format!(
                "{} is reserved",
                message.custom_type
            )));
        }
        let submission_id = Uuid::now_v7().to_string();
        let entry = Entry::Submission {
            base: journal::base(),
            submission_id: submission_id.clone(),
            kind,
            parts: vec![PromptPart::Text {
                text: message.text.clone(),
            }],
            keywords: Vec::new(),
            request_id: None,
            provenance,
            custom: Some(SubmittedCustom {
                custom_type: message.custom_type.clone(),
                display: message.display,
            }),
        };
        let queued = QueuedMessage {
            id: Some(submission_id),
            message: AgentMessage::Custom(CustomMessage {
                custom_type: message.custom_type,
                content: vec![UserBlock::Text { text: message.text }],
                display: message.display,
                details: None,
                timestamp: now_ms(),
            }),
        };
        self.hooks
            .clone()
            .enqueue_submission(kind, entry, queued, None, false)
            .await
            .map(drop)
    }

    /// Lifts the pause a Stop or a failed run left and, on an idle session, starts a run
    /// with the held steers or follow-ups, else with pending job results and mail.
    #[ext]
    pub fn resume_wakes(&self) {
        self.hooks.set_auto_paused(false);
        self.hooks.drive_delivery(false);
    }

    /// Saves the submission and hands its message to the queue for `kind`.
    /// `saved` files stay only once the entry is written. Keywords match in steers and
    /// follow-ups, never in mail.
    pub(super) async fn queue(
        &self,
        kind: SubmissionKind,
        input: PromptInput,
        provenance: Option<SubmissionProvenance>,
    ) -> Result<String, Error> {
        self.queue_inner(None, kind, input, provenance, false)
            .await
            .map(|(id, _)| id)
    }

    /// Like [`Self::queue`], using a caller-supplied `submission_id` and optionally
    /// degrading `Steer` to `FollowUp` on running backends without mid-turn steering.
    /// Returns `true` when degraded.
    pub(crate) async fn queue_with_id(
        &self,
        submission_id: String,
        kind: SubmissionKind,
        input: PromptInput,
        provenance: Option<SubmissionProvenance>,
        degrade_steer: bool,
    ) -> Result<bool, Error> {
        self.queue_inner(Some(submission_id), kind, input, provenance, degrade_steer)
            .await
            .map(|(_, degraded)| degraded)
    }

    async fn queue_inner(
        &self,
        submission_id: Option<String>,
        kind: SubmissionKind,
        input: PromptInput,
        provenance: Option<SubmissionProvenance>,
        degrade_steer: bool,
    ) -> Result<(String, bool), Error> {
        let (pre_kind, _) = self
            .hooks
            .resolve_submission_kind(kind, false, degrade_steer)?;
        let keywords = if matches!(kind, SubmissionKind::Steer | SubmissionKind::FollowUp) {
            self.hooks.matched_keywords(&input.parts)
        } else {
            Vec::new()
        };
        // A keyword's model is applied when its message is delivered; resolve it now so a bad
        // selector fails before anything is written. Mid-turn steers keep the current model and
        // emit `SelectionKept` at delivery instead of rejecting cross-backend selectors.
        let mid_turn_steer =
            matches!(pre_kind, SubmissionKind::Steer) && self.hooks.activity.borrow().running;
        self.hooks.keyword_choice(&keywords, mid_turn_steer)?;
        let (Prepared { parts, saved }, content) = self.prepare(input.parts, &keywords).await?;
        let is_direct_child_chat = self.hooks.child.is_some()
            && provenance.is_none()
            && matches!(kind, SubmissionKind::Steer | SubmissionKind::FollowUp);
        let side_chat_parts = is_direct_child_chat.then(|| parts.clone());
        let (entry, message) = submission(
            submission_id,
            kind,
            parts,
            content,
            None,
            provenance,
            &keywords,
        );
        let id = message.id.clone().expect("submission id");
        let degraded = self
            .hooks
            .clone()
            .enqueue_submission(kind, entry, message, Some(saved), degrade_steer)
            .await?;
        if let Some(parts) = side_chat_parts {
            self.hooks.notify_root_side_chat(&parts).await;
        }
        Ok((id, degraded))
    }

    /// Validates and renders a new child's task; writes nothing.
    pub(super) async fn prepare_first(
        &self,
        input: PromptInput,
        provenance: Option<SubmissionProvenance>,
    ) -> Result<FirstPrompt, Error> {
        let (Prepared { parts, saved }, content) = self.prepare(input.parts, &[]).await?;
        let (entry, message) = submission(
            None,
            SubmissionKind::Prompt,
            parts,
            content,
            None,
            provenance,
            &[],
        );
        Ok(FirstPrompt {
            entry,
            message,
            saved,
        })
    }

    /// Claims the new child and saves its task, so no steer, follow-up or mail runs first
    /// and reopening finds the task (an unconsumed submission) after a crash.
    pub(super) async fn claim_first(&self, first: FirstPrompt) -> Result<QueuedMessage, Error> {
        if !self.hooks.claim_idle() {
            return Err(Error::Busy);
        }
        if let Err(error) = self.hooks.append(vec![first.entry]).await {
            self.hooks.release_or_deliver();
            return Err(error);
        }
        first.saved.keep();
        Ok(first.message)
    }
}
#[async_trait]
impl JobHost for SessionHooks {
    fn results_ready(&self) {
        self.drive_delivery(false);
    }

    fn mail_changed(&self, unread: u32) {
        if let Some(parent) = self.parent_registry() {
            parent.child_mail(&self.session_id, unread);
        }
    }

    /// Emits and pushes the tree total when it changed. Held under `last_tree` throughout,
    /// so concurrent changes emit and push in order; locks are only ever taken upward
    /// (child, then parent), so the tree cannot deadlock.
    fn tree_changed(&self) {
        let mut last = self
            .last_tree
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let usage = self.tree_usage();
        if *last == usage {
            return;
        }
        *last = usage.clone();
        let _ = self.events.send(Arc::new(SessionEvent::TreeUsage {
            usage: usage.clone(),
        }));
        if let Some(parent) = self.parent_registry() {
            parent.child_tree_usage(&self.session_id, usage);
        }
    }

    fn tree_files_changed(&self, session_id: &str) {
        let _ = self.events.send(Arc::new(SessionEvent::TreeFilesChanged {
            session_id: session_id.to_owned(),
        }));
        if let Some(parent) = self.parent_registry() {
            parent.child_files_changed(session_id);
        }
    }

    async fn journal(&self, entry: Entry) -> Result<(), Error> {
        self.append(vec![entry]).await.map(drop)
    }

    fn can_steer_mid_turn(&self) -> bool {
        self.capabilities().can_steer_mid_turn
    }

    fn take_run_slot(&self) -> Option<tokio::sync::OwnedSemaphorePermit> {
        self.child.as_ref()?.take_active_slot()
    }

    fn run_slots(&self) -> Option<Arc<tokio::sync::Semaphore>> {
        self.child.as_ref()?;
        Some(self.inherited.run_slots.clone())
    }

    fn restore_run_slot(&self, permit: tokio::sync::OwnedSemaphorePermit) {
        if let Some(child) = &self.child {
            child.set_active_slot(Some(permit));
        }
    }

    async fn commit_mail(&self, messages: Vec<QueuedMessage>) -> Result<(), Error> {
        self.commit_queued_messages(messages, |restored| {
            self.tools.runner.jobs.restore_mail(restored);
        })
        .await
    }
}

/// The `active` keywords in one typed text, as names and byte ranges into `text` in text
/// order. `first` marks a message's first part, whose leading `/command` token names a
/// skill or mode rather than prose.
pub(super) fn keyword_spans(
    text: &str,
    first: bool,
    active: &[Arc<KeywordSpec>],
) -> Vec<(String, Range<usize>)> {
    if active.is_empty() {
        return Vec::new();
    }
    let start = if first && text.starts_with('/') {
        text.find(char::is_whitespace).unwrap_or(text.len())
    } else {
        0
    };
    keywords::find(&text[start..], |name| {
        active.iter().any(|keyword| keyword.name == name)
    })
    .into_iter()
    .map(|(name, range)| (name, range.start + start..range.end + start))
    .collect()
}

pub(super) fn enqueue(hooks: &SessionHooks, kind: SubmissionKind, message: QueuedMessage) {
    match kind {
        SubmissionKind::FollowUp => hooks.queue.follow_up(message),
        SubmissionKind::Prompt | SubmissionKind::Steer => hooks.queue.steer(message),
        SubmissionKind::Mail => hooks.tools.runner.jobs.post_mail(message),
        SubmissionKind::Quiet => hooks
            .quiet
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(message),
    }
}

/// The `submission` entry for `parts` and the user message of `content`, queued under the
/// submission id so its `message` entry carries it.
fn submission(
    submission_id: Option<String>,
    kind: SubmissionKind,
    parts: Vec<PromptPart>,
    content: Vec<UserBlock>,
    request_id: Option<String>,
    provenance: Option<crate::coordination::SubmissionProvenance>,
    keywords: &[Arc<KeywordSpec>],
) -> (Entry, QueuedMessage) {
    let submission_id = submission_id.unwrap_or_else(|| Uuid::now_v7().to_string());
    let entry = Entry::Submission {
        base: journal::base(),
        submission_id: submission_id.clone(),
        kind,
        parts,
        keywords: keywords
            .iter()
            .map(|keyword| keyword.name.clone())
            .collect(),
        request_id,
        provenance,
        custom: None,
    };
    let message = AgentMessage::Llm(Message::User(UserMessage {
        content,
        timestamp: now_ms(),
    }));
    (
        entry,
        QueuedMessage {
            message,
            id: Some(submission_id),
        },
    )
}

/// The submission of `request_id` in `view`, if any.
fn submitted(view: &View, request_id: Option<&str>) -> Option<SeqEntry> {
    let request_id = request_id?;
    view.entries
        .iter()
        .find(|seq| {
            matches!(&*seq.entry, Entry::Submission { request_id: Some(id), .. } if id == request_id)
        })
        .cloned()
}
