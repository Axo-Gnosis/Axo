use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};

use axo_agent::{AgentEvent, AgentMessage};
use axo_ai::{Accumulator, AssistantMessage, ToolCall, Usage};
use axo_macros::expose;
use serde_json::Value;
use tokio::sync::broadcast;

use super::delivery::queued_inputs;
use super::driver::{SessionBackend, SessionCapabilities};
use super::selection::SelectionSkip;
use super::side::{LiveSide, SideUpdate};
use super::{
    Activity, MaintenanceKind, PendingResult, QueuedInput, Session, SetupSnapshot, entries_usage,
};
use crate::coordination::{CoordinationEvent, CoordinationPage, CoordinationSnapshot};
use crate::jobs::JobInfo;
use crate::store::{ChangeCause, SeqEntry};
use crate::tools::AskBlock;

// Boxing `Agent` would not save anything: the broadcast clones the value per receiver.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, serde::Serialize, specta::Type)]
#[serde(
    tag = "type",
    content = "value",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum SessionEvent {
    Agent(AgentEvent),
    /// Authoritative ownership state, including maintenance and navigation.
    Activity(Activity),
    /// An entry was appended to the session.
    Entry(SeqEntry),
    /// The pending input queue changed; refresh the live queued snapshot.
    QueueChanged,
    /// An `ask` call is waiting for `Session::answer` or `Session::dismiss`.
    QuestionPending {
        call_id: String,
        blocks: Vec<AskBlock>,
    },
    QuestionResolved {
        call_id: String,
    },
    MaintenanceStart {
        kind: MaintenanceKind,
    },
    MaintenanceEnd {
        kind: MaintenanceKind,
        error: Option<String>,
        aborted: bool,
    },
    Retry {
        attempt: u32,
        delay_ms: u64,
        max_retries: u32,
        error: Option<String>,
        failure: Option<axo_ai::ProviderFailure>,
    },
    /// A listed job appeared or changed.
    Job(JobInfo),
    /// A job left the list.
    JobGone {
        id: String,
    },
    /// The estimated context and the current model's compaction limits.
    Context(ContextUsage),
    /// Automatic result delivery was paused or resumed.
    AutoPaused {
        paused: bool,
    },
    /// The selected or effective setup changed.
    Setup(SetupSnapshot),
    /// The session's tool catalog or promoted tools changed.
    ToolsChanged,
    /// A mode result. With `awaiting_review` it stays pending until `ModeResultResolved`.
    ModeResult {
        call_id: String,
        mode: String,
        result: Value,
        awaiting_review: bool,
    },
    /// A pending review left the pending list, with how it ended.
    ModeResultResolved {
        call_id: String,
        outcome: ResultResolution,
    },
    /// The session's whole-tree spend changed: its own entries plus every descendant's.
    TreeUsage {
        usage: Usage,
    },
    /// A persisted file change was appended in this session or a descendant. A re-query hint:
    /// not fired on navigation or when work settles, and may over-report.
    TreeFilesChanged {
        session_id: String,
    },
    /// A side request started, streamed, restarted or ended.
    Side {
        id: String,
        update: SideUpdate,
    },
    /// A mode or keyword change kept the current model, or part of its setup, instead of
    /// applying what `skipped` lists.
    SelectionKept {
        cause: ChangeCause,
        skipped: Vec<SelectionSkip>,
    },
    /// The session switched execution backends in place.
    BackendChanged {
        backend: SessionBackend,
        capabilities: SessionCapabilities,
    },
    /// The session finished shutting down (`Session::shutdown`).
    Closed,
}

/// The `type` tag of a [`SessionEvent`], used to select which events to receive.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize, specta::Type,
)]
#[serde(rename_all = "camelCase")]
pub enum SessionEventKind {
    Agent,
    Activity,
    Entry,
    QueueChanged,
    QuestionPending,
    QuestionResolved,
    MaintenanceStart,
    MaintenanceEnd,
    Retry,
    Job,
    JobGone,
    Context,
    AutoPaused,
    Setup,
    ToolsChanged,
    ModeResult,
    ModeResultResolved,
    TreeUsage,
    TreeFilesChanged,
    Side,
    SelectionKept,
    BackendChanged,
    Closed,
}

#[expose]
impl SessionEvent {
    /// Returns this event's tag without serializing its payload.
    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn kind(&self) -> SessionEventKind {
        match self {
            Self::Agent(_) => SessionEventKind::Agent,
            Self::Activity(_) => SessionEventKind::Activity,
            Self::Entry(_) => SessionEventKind::Entry,
            Self::QueueChanged => SessionEventKind::QueueChanged,
            Self::QuestionPending { .. } => SessionEventKind::QuestionPending,
            Self::QuestionResolved { .. } => SessionEventKind::QuestionResolved,
            Self::MaintenanceStart { .. } => SessionEventKind::MaintenanceStart,
            Self::MaintenanceEnd { .. } => SessionEventKind::MaintenanceEnd,
            Self::Retry { .. } => SessionEventKind::Retry,
            Self::Job(_) => SessionEventKind::Job,
            Self::JobGone { .. } => SessionEventKind::JobGone,
            Self::Context(_) => SessionEventKind::Context,
            Self::AutoPaused { .. } => SessionEventKind::AutoPaused,
            Self::Setup(_) => SessionEventKind::Setup,
            Self::ToolsChanged => SessionEventKind::ToolsChanged,
            Self::ModeResult { .. } => SessionEventKind::ModeResult,
            Self::ModeResultResolved { .. } => SessionEventKind::ModeResultResolved,
            Self::TreeUsage { .. } => SessionEventKind::TreeUsage,
            Self::TreeFilesChanged { .. } => SessionEventKind::TreeFilesChanged,
            Self::Side { .. } => SessionEventKind::Side,
            Self::SelectionKept { .. } => SessionEventKind::SelectionKept,
            Self::BackendChanged { .. } => SessionEventKind::BackendChanged,
            Self::Closed => SessionEventKind::Closed,
        }
    }
}

/// How a pending mode result review ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub enum ResultResolution {
    /// `Session::accept_result`.
    Accepted,
    /// A newer result, a mode change or navigation replaced it.
    Superseded,
}

/// Estimated context size and optional effective compaction limits, in tokens.
/// `trigger` and `reserve` are `None` for external drivers that manage their own context.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct ContextUsage {
    pub tokens: u64,
    pub window: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reserve: Option<u64>,
}

/// A client's view when attaching: what it missed, the live state, and the events from
/// there on. All three come from one point in the append order.
#[derive(Debug)]
pub struct Attach {
    /// Entries with a `seq` after the one the client already has (all with `None`).
    pub missed: Vec<SeqEntry>,
    pub live: LiveSnapshot,
    pub events: broadcast::Receiver<Arc<SessionEvent>>,
}

/// A tool call made by another tool, still executing in this session.
#[derive(Debug, Clone, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct PendingNestedCall {
    pub parent_call_id: String,
    pub call: ToolCall,
}

#[derive(Debug, Clone, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct LiveSnapshot {
    /// The open run, if any.
    pub run_id: Option<String>,
    pub maintenance: Option<MaintenanceKind>,
    pub running: bool,
    pub streaming: Option<AssistantMessage>,
    /// Raw argument text of the tool calls in `streaming` the model is still writing, by content index.
    pub streaming_tool_args: BTreeMap<usize, String>,
    pub pending_tool_calls: Vec<ToolCall>,
    /// Executing nested calls, which may outlive the open run.
    pub pending_nested_calls: Vec<PendingNestedCall>,
    /// Steers, then follow-ups, each in delivery order.
    pub queued: Vec<QueuedInput>,
    /// The projected conversation at this point in the append order, from the journal's view.
    pub messages: Vec<AgentMessage>,
    /// Unanswered `ask` calls by tool-call id. A question raised while attaching can
    /// also arrive as a `QuestionPending` event (duplicated, never missed).
    pub pending_questions: Vec<(String, Vec<AskBlock>)>,
    /// The mode result waiting for host review, if any.
    pub pending_result: Option<PendingResult>,
    /// The background jobs, as [`Session::jobs`] returns them.
    pub jobs: Vec<JobInfo>,
    /// Recorded spend, including maintenance and failed assistant requests, without run/job rollups.
    pub usage: Usage,
    /// `usage` plus every descendant session's own recorded spend, maintenance included.
    pub tree_usage: Usage,
    /// The selected setup and the one requests run with.
    pub setup: SetupSnapshot,
    pub backend: SessionBackend,
    pub capabilities: SessionCapabilities,
    pub context: Option<ContextUsage>,
    pub auto_paused: bool,
    /// Side requests being answered now.
    pub sides: Vec<LiveSide>,
}

#[expose(block = SESSION_EVENTS, object = "session")]
impl Session {
    /// The current estimated context size and effective compaction limits.
    #[ext]
    pub fn context_usage(&self) -> Option<ContextUsage> {
        self.hooks.context_usage()
    }

    /// Whether a run, maintenance or navigation currently owns the session.
    /// Observing idle does not reserve it against future submissions or background wakes.
    #[ext]
    pub fn is_running(&self) -> bool {
        self.hooks.activity.borrow().running
    }

    /// This session's own recorded spend plus every descendant's, maintenance included;
    /// `SessionEvent::TreeUsage` reports changes.
    #[ext]
    pub fn tree_usage(&self) -> Usage {
        self.hooks.tree_usage()
    }

    /// Events from now on, without the snapshot `attach` takes.
    #[ext(skip = "live receiver; the bridge serves session.subscribe")]
    pub fn subscribe(&self) -> broadcast::Receiver<Arc<SessionEvent>> {
        self.hooks.events.subscribe()
    }

    /// Snapshot of the session tree's coordination board and participants (resolved through root).
    #[ext]
    pub fn coordination_snapshot(&self, limit: Option<usize>) -> Option<CoordinationSnapshot> {
        self.hooks.coordination_log().map(|log| log.snapshot(limit))
    }

    /// Paginated history of the unified coordination feed (resolved through root).
    #[ext]
    pub fn coordination_history(
        &self,
        before_seq: Option<u64>,
        limit: usize,
    ) -> Option<CoordinationPage> {
        self.hooks
            .coordination_log()
            .map(|log| log.history(before_seq, limit))
    }

    /// Live coordination events for this session tree (resolved through root).
    #[ext(skip = "live receiver; bridge serves coordination events")]
    pub fn subscribe_coordination(&self) -> Option<broadcast::Receiver<Arc<CoordinationEvent>>> {
        self.hooks.coordination_log().map(|log| log.subscribe())
    }

    /// The entries after `from` (all with `None`), the live state and an event receiver,
    /// all taken at one point of the append order: no entry is missed or duplicated.
    /// Never waits on a write in flight.
    #[ext(skip = "returns a live receiver; use entries, live and subscribe")]
    pub async fn attach(&self, from: Option<u64>) -> Attach {
        // Entries publish under the journal lock, live updates relay under the live lock,
        // setup and tool changes publish after installing tools, job rows announce under
        // the registry lock, tree totals emit under `last_tree` and side requests announce
        // under their watch lock: subscribing inside all six splits every event into before
        // (in the snapshot) or after (received).
        let activity = self.hooks.activity.borrow();
        let sides = self.hooks.sides.borrow();
        self.hooks.journal.read(|view| {
            // Before the setup lock below, which deriving the review also takes.
            let pending_result = self.hooks.pending_result_in(view);
            let live = self.hooks.live();
            let setup = self.hooks.setup();
            let queued = queued_inputs(&view.entries, self.hooks.queue.queued_ids());
            let _tree = self
                .hooks
                .last_tree
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let tree_usage = self.hooks.tree_usage();
            let (jobs, events) = self
                .hooks
                .tools
                .runner
                .jobs
                .announced_with(|| self.hooks.events.subscribe());
            let start = from.map_or(0, |seq| {
                view.entries.partition_point(|entry| entry.seq <= seq)
            });
            let (backend, capabilities) = self.hooks.backend_and_capabilities();
            Attach {
                missed: view.entries[start..].to_vec(),
                live: LiveSnapshot {
                    run_id: live.run_id.clone(),
                    maintenance: activity.maintenance,
                    running: activity.running,
                    setup: setup.snapshot(),
                    backend,
                    capabilities,
                    context: self.hooks.context_usage_for(
                        setup.effective.selection.model.as_ref(),
                        &view.projection,
                    ),
                    auto_paused: self.hooks.auto_paused.load(Ordering::Acquire),
                    streaming: live.streaming.as_ref().and_then(Accumulator::snapshot),
                    streaming_tool_args: live
                        .streaming
                        .as_ref()
                        .map(|acc| {
                            acc.streaming_tool_args()
                                .iter()
                                .map(|(&index, raw)| (index, raw.clone()))
                                .collect()
                        })
                        .unwrap_or_default(),
                    pending_tool_calls: live.tool_calls.clone(),
                    pending_nested_calls: live.nested.clone(),
                    queued,
                    messages: view.projection.messages.clone(),
                    pending_questions: self.hooks.questions.pending(),
                    pending_result,
                    jobs,
                    usage: entries_usage(&view.entries),
                    tree_usage,
                    sides: sides.iter().map(|slot| slot.live.clone()).collect(),
                },
                events,
            }
        })
    }
}
