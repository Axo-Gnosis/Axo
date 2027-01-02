//! A conversation with one agent in one working directory, saved as it happens.

pub(crate) mod changes;
pub(crate) mod children;
mod codemode;
pub(crate) mod coordination;
pub(crate) mod coordination_log;
pub(crate) mod delivery;
pub(crate) mod driver;
pub(crate) mod events;
pub(crate) mod fork;
pub(crate) mod journal;
pub(crate) mod maintenance;
pub(crate) mod modes;
mod policy;
#[cfg(test)]
mod program_results;
pub(crate) mod prompt;
mod prompt_cache;
pub(crate) mod registrations;
pub(crate) mod restore;
mod resume;
mod run;
mod seed;
pub(crate) mod selection;
mod setup;
pub(crate) mod side;
pub(crate) mod spawn;
mod start;
mod surface;
pub(crate) mod team;
pub(crate) mod transfer;
pub(crate) mod wire;

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};

use axo_agent::{
    Agent, AgentMessage, CancelReason, ExecutionMode, InputQueue, QueuedMessage, ToolHooks,
    ToolRuntime,
};
use axo_ai::{JsonMap, Message, Model, Models, ThinkingLevel, Usage};
use axo_macros::expose;
use indexmap::IndexMap;
use serde_json::Value;
use tokio::sync::{broadcast, watch};
use tokio_util::sync::CancellationToken;

pub use self::changes::{
    AttributedChange, ChangeAnchor, ChangeOutcome, ChangeScope, CollectedChanges,
    SquashedTreeChange, StoredBlob,
};
use self::children::{ChildState, SessionTable};
pub use self::coordination_log::{load_coordination, load_coordination_history};
use self::delivery::ActivityState;
pub use self::delivery::{
    Activity, HostDelivery, HostMessage, PromptRequest, PromptResult, QueuedInput,
};
pub use self::driver::{
    AckedMidTurn, ActiveModel, DriverAnswer, DriverCompleteRequest, DriverInfo, DriverInitContext,
    DriverModel, DriverNavigateMode, DriverNavigateOutcome, DriverNavigateRequest, DriverRegistry,
    DriverRun, DriverSideRequest, DriverToolOutcome, MidTurnAck, PendingMidTurn, RunCancel,
    SessionBackend, SessionCapabilities, SessionDriver, SessionDriverFactory,
};
pub use self::events::{
    Attach, ContextUsage, LiveSnapshot, PendingNestedCall, ResultResolution, SessionEvent,
    SessionEventKind,
};
use self::journal::Journal;
use self::maintenance::Maintenance;
pub use self::maintenance::{MaintenanceKind, ShakeMode};
pub(crate) use self::maintenance::{normalize_focus, normalize_single_line};
pub(crate) use self::modes::MODE_NOTICE;
pub use self::modes::{AcceptResultOptions, PendingResult, ResultAccepted};
use self::policy::ScopeCell;
pub use self::policy::{ToolPolicy, ToolScope};
pub use self::prompt::{
    ContextFilesInspection, DeliveryMode, GuidanceOptions, ModeGuidance, PromptInspection,
    SessionGuidance, ToolInvocationStyle,
};
use self::prompt::{SessionPrompt, ShapeBase};
pub(crate) use self::registrations::Layers;
pub use self::restore::{
    ExpectedDisk, RestoreConflict, RestoreError, RestoreFile, RestoreRequest, RestoreResult,
    RestoreTarget,
};
pub use self::run::ToolCallOutcome;
use self::run::{LiveRun, RunRequest, run_to_settle};
use self::selection::Selection;
pub use self::selection::{RequestedTarget, SelectionSkip, SkipReason};
use self::setup::SetupState;
pub use self::setup::{RequestSetup, SetupSnapshot};
pub use self::side::{LiveSide, SideRequest, SideResult, SideUpdate};
pub use self::spawn::{
    ChildHandle, SpawnContext, SpawnDecision, SpawnHook, SpawnOrigin, SpawnRequest, SpawnTeam,
    TeamHandle, TeamMemberRequest, TeamRequest,
};
pub(crate) use self::start::{DriverLaunch, Inherited, SessionSetup};
pub(crate) use self::surface::TOOL_CATALOG;
pub use self::{
    fork::{Fork, ForkOutcome},
    registrations::Registrations,
};
use crate::commands::{self, Command, CommandInfo, RegisteredCommand};
use crate::compaction::{self, Limits};
use crate::config::{EffectiveConfig, ProjectAccess};
use crate::context::agents::{AgentDef, AgentSpec, RunAs};
use crate::context::definitions::LiveDefinitions;
use crate::context::keywords::{KeywordMatch, KeywordSpec};
use crate::context::modes::ModeSpec;
use crate::context::skills::Skill;
use crate::context::{Diagnostic, DiagnosticOrigin};
use crate::error::Error;
use crate::exec::ExecEnv;
use crate::jobs::{JobHost, JobId, JobInfo, JobRegistry};
use crate::schemes::agent::AgentScheme;
use crate::schemes::dir::{DirScheme, ensure_bundled_docs};
use crate::schemes::out::Outputs;
use crate::schemes::proc::ProcScheme;
use crate::schemes::skill::SkillScheme;
use crate::schemes::{Scheme, SchemeContext, Schemes};
use crate::store::{self, Entry, NameSource, Projection, SeqEntry, SessionStore};
use crate::tools::{Answer, Exposure, PendingQuestions, SessionTools};

pub struct SessionOptions {
    /// Ignored by `Axo::open_session`, which uses the cwd in the session header.
    pub cwd: PathBuf,
    /// Execution backend for a new session, or explicit `Native` takeover on `open_session`.
    /// When `None` on `create_session`, inferred from the resolved target model (`Registry`
    /// => `Native`, `Driver` => `Driver { driver }`).
    pub backend: Option<SessionBackend>,
    /// A model selector (`provider/model`, `driver/model`, `@role`, or thinking and tier suffixes alone);
    /// falls back to the session's last model, then the root agent's `model`, then `defaultModel`.
    pub model: Option<String>,
    /// Overrides the host's model registry for this session, its forks,
    /// and its spawned children. `None` uses `Axo::models()`.
    pub models: Option<Arc<Models>>,
    /// The root agent by name. `None` keeps the session's recorded agent (none for a new
    /// session); `Some` selects it, recording a change on reopen.
    pub agent: Option<String>,
    /// `false` loads no keywords, so nothing in a prompt fires one. For host-driven sessions
    /// whose prompts are not typed by the user. Forks inherit it.
    pub keywords_enabled: bool,
    /// Falls back to the session's last level, then `defaultThinkingLevel`; clamped to
    /// the model's supported levels.
    pub thinking: Option<ThinkingLevel>,
    /// Register the `ask` tool.
    pub ask_enabled: bool,
    /// Forces the project's access level; `None` takes it from `project.paths`/`project.access`
    /// in user settings.
    pub project_access: Option<ProjectAccess>,
    /// Overrides the environment provider built from settings.
    pub exec_env: Option<Arc<dyn ExecEnv>>,
    /// Host registrations. Definitions rank files → layers (in insertion order) → host;
    /// other lists apply host → layers.
    pub host: Registrations,
    /// Keyed registration layers, each updated independently via `Session::set_layer(key, ...)`
    /// and `Session::remove_layer(key)` (e.g. `"extensions"`, `"mcp"`).
    pub layers: IndexMap<String, Registrations>,
    /// What `Axo::open_session` does with a run left unfinished.
    pub recovery: RecoveryPolicy,
}

impl Default for SessionOptions {
    /// `cwd` is the process's current directory (empty if it cannot be read).
    fn default() -> Self {
        Self {
            cwd: std::env::current_dir().unwrap_or_default(),
            backend: None,
            model: None,
            models: None,
            agent: None,
            keywords_enabled: true,
            thinking: None,
            ask_enabled: false,
            project_access: None,
            exec_env: None,
            host: Registrations::default(),
            layers: IndexMap::new(),
            recovery: RecoveryPolicy::default(),
        }
    }
}

/// What opening a session does with a run a crash left unfinished.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RecoveryPolicy {
    /// Record interrupted tool results, then continue the run in the background.
    #[default]
    Resume,
    /// Record interrupted tool results and close the run as `interrupted`.
    MarkInterrupted,
}

/// One tool as [`Session::tools`] lists it.
#[derive(Debug, Clone, PartialEq, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct SessionToolInfo {
    pub name: String,
    /// The description's first non-blank line, as the deferred catalog shows it.
    pub summary: String,
    pub description: String,
    pub parameters: Value,
    pub exposure: Exposure,
    /// A deferred tool the model has loaded into its tool list.
    pub promoted: bool,
    /// Whether the effective mode's tool limits permit calling it.
    pub allowed_in_mode: bool,
    /// Who registered it (`HostTool::origin`); `None` for built-ins and unlabeled host tools.
    pub origin: Option<String>,
    /// Optional catalog group (`HostTool::group`), e.g. an MCP server name for `tool://<group>/`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    /// Guidance lines contributed by this tool.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub prompt_guidelines: Vec<String>,
    /// JSON Schema for top-level `structured_content`; `None` when the tool only emits
    /// structured output on nested calls.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<Value>,
    /// JSON Schema for nested (script) `structured_content` return values.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nested_output_schema: Option<Value>,
    /// Concurrency constraint (`Parallel` vs `Sequential`).
    pub execution_mode: ExecutionMode,
}

/// Active execution backend owned by [`Session`].
#[derive(Clone)]
pub(crate) enum Engine {
    Native(Arc<Agent>),
    Driven,
    External(Arc<dyn SessionDriver>),
}

/// Mutable backend + capabilities pair guarded by `SessionHooks::backend_state`.
pub(super) struct BackendState {
    pub(super) backend: SessionBackend,
    pub(super) capabilities: SessionCapabilities,
}

pub struct Session {
    engine: Arc<Mutex<Engine>>,
    hooks: Arc<SessionHooks>,
    inherited: Arc<Inherited>,
    diagnostics: Vec<Diagnostic>,
}

/// The session's loop hooks, journal and event relay.
pub(crate) struct SessionHooks {
    events: broadcast::Sender<Arc<SessionEvent>>,
    inherited: Arc<Inherited>,
    /// Original `Header.backend` from line 1, used as fallback when projecting pre-switch paths.
    pub(super) initial_backend: SessionBackend,
    pub(super) backend_state: Mutex<BackendState>,
    pub(super) engine_slot: Weak<Mutex<Engine>>,
    pub(super) queue: Arc<InputQueue>,
    pub(super) runtime: Arc<ToolRuntime>,
    /// True only while an actual turn run (Native or External) is executing, NOT during
    /// host maintenance claims (`accept_result`, `restore_files`, standalone compaction).
    pub(super) run_active: AtomicBool,
    /// Currently executing external driver run handle + cancellation handle, if any.
    pub(super) active_driver_run: Mutex<Option<(Arc<DriverRun>, RunCancel)>>,
    /// Detached external driver shutdowns and stale-state retirements, tagged with every
    /// driver id they touch. Awaited before starting any tagged driver again (rapid
    /// `Driver -> Native -> Driver` or cross-driver switch) and drained in full during
    /// `Session::shutdown`.
    detached_teardowns: tokio::sync::Mutex<Vec<(HashSet<String>, tokio::task::JoinHandle<()>)>>,
    /// Latest context usage reported by an external driver (or seeded from journal).
    pub(super) driver_context: Mutex<Option<ContextUsage>>,
    child: Option<ChildState>,
    pub(super) root_session_id: String,
    pub(super) coordination: Option<Arc<coordination_log::CoordinationLog>>,
    /// The header id and lazily created session file.
    session_id: String,
    path: PathBuf,
    /// Shared `local://` directory (anchored at the root session's sidecar dir).
    pub(super) local_dir: PathBuf,
    /// Pre-canonicalized session file key used by `SessionTable` so `Drop` performs no I/O.
    canonical_path: PathBuf,
    /// Shared tool state, restored as the selected branch changes.
    tools: Arc<SessionTools>,
    questions: Arc<PendingQuestions>,
    /// The pending review last announced by `ModeResult`.
    announced_result: Mutex<Option<PendingResult>>,
    shutdown: AtomicBool,
    /// Owns the session file: every entry is appended through it, and every reader takes
    /// its snapshots.
    journal: Journal,
    /// The open run's live state; `persist` updates it without awaiting.
    live: Mutex<LiveRun>,
    /// Who owns the session; `shutdown` waits on it going idle.
    activity: ActivityState,
    /// Side requests being answered; changed and announced under the watch write lock, so
    /// attach cannot miss a transition.
    sides: watch::Sender<Vec<side::SideSlot>>,
    /// The `SIDE` prompt: the rules every side request carries.
    side_rules: String,
    /// Held across a steer or follow-up's write, so the agent queues them in journal order.
    queue_order: tokio::sync::Mutex<()>,
    /// Durable host messages held until a run's next delivery boundary.
    quiet: Mutex<Vec<QueuedMessage>>,
    /// Held across a selection change's write and its apply, so changes take effect in
    /// journal order and only once durable.
    selection_order: tokio::sync::Mutex<()>,
    /// The registry's definition of the selected model when it was last applied; a different
    /// one now means the registry changed. `None` when the registry does not have the model.
    registry_model: Mutex<Option<Arc<Model>>>,
    maintenance: Maintenance,
    /// Prompt-cache clock and warm refusal.
    cache: prompt_cache::PromptCache,
    /// Prompts between their fast-path admission and their run start; idle-wake delivery
    /// holds off meanwhile, so pending results ride the prompt instead of making it busy.
    preparing: AtomicUsize,
    prompt: SessionPrompt,
    definitions: Arc<LiveDefinitions>,
    shape_base: Mutex<ShapeBase>,
    promoted: Mutex<Vec<String>>,
    /// The selected and effective request setup.
    setup: Mutex<SetupState>,
    scope: Arc<ScopeCell>,
    /// Holds queued input and finished job results until the user's next input or
    /// `resume_wakes`. A Stop latches when pressed; a run that fails latches when it settles.
    auto_paused: AtomicBool,
    /// Set by a Stop while the session is claimed; the next run start honors it, so a Stop
    /// before the run begins is not lost.
    stop_requested: AtomicBool,
    /// These hooks, for tasks that deliver job results.
    this: Weak<SessionHooks>,
    /// Σ `Entry::usage` over this session's journal; seeded at start, grown by `after_append`.
    own_usage: Mutex<Usage>,
    /// The tree total last emitted as `TreeUsage` (and pushed to the parent's row); held
    /// while computing and pushing, so an older total never lands after a newer one.
    last_tree: Mutex<Usage>,
    /// The live host and layer tool policies, installed on the agent after `fixed_hooks`.
    policies: Mutex<Vec<Arc<dyn ToolPolicy>>>,
    /// The agent hooks ahead of the policies: the child budget (children only), then `ModeGate`.
    fixed_hooks: Vec<Arc<dyn ToolHooks>>,
    /// The live host and layer spawn hooks.
    spawn_hooks: Mutex<Vec<Arc<dyn SpawnHook>>>,
    /// The live host and layer schemes, layered over the built-ins in `tools.schemes`.
    host_schemes: Mutex<Vec<Arc<dyn Scheme>>>,
    /// The live host and layer registered commands; always empty for children.
    commands: Mutex<Vec<RegisteredCommand>>,
    /// The host's registrations and the layer, kept apart so either can be replaced; the
    /// cells above hold their joined lists.
    registrations: Mutex<Layers>,
    /// Lazy tool groups already evaluated on a child session whose tools were all filtered out by
    /// the child's allowlist/`ToolLimits`, keyed by group -> root tool names snapshot.
    rejected_lazy_groups: Mutex<std::collections::HashMap<String, Vec<String>>>,
}

/// Starts `work` on its own task now and returns its result, so dropping the caller's
/// future never cuts a state change off between its journal write and what follows.
fn detached<T: Send + 'static>(
    work: impl Future<Output = T> + Send + 'static,
) -> impl Future<Output = T> {
    let task = tokio::spawn(work);
    async move {
        match task.await {
            Ok(value) => value,
            Err(join) => std::panic::resume_unwind(join.into_panic()),
        }
    }
}

/// Σ `Entry::usage` over `entries`: maintenance and failed requests included, run and job
/// rollups not.
fn entries_usage<'a>(entries: impl IntoIterator<Item = &'a SeqEntry>) -> Usage {
    let mut total = Usage::default();
    for usage in entries.into_iter().filter_map(|seq| seq.entry.usage()) {
        total += usage;
    }
    total
}

fn details_has_file_change(details: Option<&serde_json::Value>) -> bool {
    details
        .and_then(|value| value.get("files"))
        .and_then(serde_json::Value::as_array)
        .is_some_and(|files| {
            files
                .iter()
                .any(|record| record.get("change").is_some_and(|change| !change.is_null()))
        })
}

fn entry_has_file_change(entry: &Entry) -> bool {
    match entry {
        Entry::Message {
            message: AgentMessage::Llm(Message::ToolResult(result)),
            ..
        } => result.tool_name != "wait" && details_has_file_change(result.details.as_ref()),
        Entry::Message {
            message: AgentMessage::Custom(custom),
            ..
        } => {
            custom.custom_type != crate::jobs::JOB_RESULT
                && details_has_file_change(custom.details.as_ref())
        }
        Entry::CustomMessage {
            custom_type,
            details,
            ..
        } => custom_type != crate::jobs::JOB_RESULT && details_has_file_change(details.as_ref()),
        Entry::NestedToolCall { name, details, .. } | Entry::HostToolCall { name, details, .. } => {
            name != "wait" && details_has_file_change(details.as_ref())
        }
        Entry::JobEnd { files, .. } => files.iter().any(|record| record.change.is_some()),
        Entry::FileRestore { changes, .. } => !changes.is_empty(),
        _ => false,
    }
}

impl SessionHooks {
    pub(super) fn backend(&self) -> SessionBackend {
        self.backend_state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .backend
            .clone()
    }

    pub(super) fn capabilities(&self) -> SessionCapabilities {
        self.backend_state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .capabilities
    }

    pub(super) fn backend_and_capabilities(&self) -> (SessionBackend, SessionCapabilities) {
        let state = self
            .backend_state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        (state.backend.clone(), state.capabilities)
    }

    pub(super) fn engine_backend_and_capabilities(
        &self,
    ) -> Option<(Engine, SessionBackend, SessionCapabilities)> {
        let slot = self.engine_slot.upgrade()?;
        let guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
        let engine = guard.clone();
        let state = self
            .backend_state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        Some((engine, state.backend.clone(), state.capabilities))
    }

    pub(super) fn current_engine(&self) -> Option<Engine> {
        let slot = self.engine_slot.upgrade()?;
        let engine = slot.lock().unwrap_or_else(PoisonError::into_inner).clone();
        Some(engine)
    }

    pub(super) fn native_agent(&self) -> Option<Arc<Agent>> {
        match self.current_engine()? {
            Engine::Native(agent) => Some(agent),
            _ => None,
        }
    }

    pub(super) fn external_driver(&self) -> Option<Arc<dyn SessionDriver>> {
        match self.current_engine()? {
            Engine::External(driver) => Some(driver),
            _ => None,
        }
    }

    /// Atomically swaps the active engine, backend, and capabilities, returning the previous
    /// [`Engine`] so the caller drops or shuts it down outside any lock.
    pub(super) fn swap_engine(
        &self,
        next_backend: SessionBackend,
        next_engine: Engine,
        next_caps: SessionCapabilities,
    ) -> Result<Engine, Error> {
        let slot = self.engine_slot.upgrade().ok_or(Error::SessionClosed)?;
        let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
        let prev = std::mem::replace(&mut *guard, next_engine);
        let mut state = self
            .backend_state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        state.backend = next_backend;
        state.capabilities = next_caps;
        Ok(prev)
    }

    async fn await_handles(handles: Vec<tokio::task::JoinHandle<()>>) {
        for handle in handles {
            if let Err(err) = handle.await {
                tracing::warn!(%err, "detached driver teardown task failed");
            }
        }
    }

    pub(super) async fn await_teardowns_for(&self, driver_id: &str) {
        let handles = {
            let mut list = self.detached_teardowns.lock().await;
            let mut matched = Vec::new();
            let mut i = 0;
            while i < list.len() {
                if list[i].0.contains(driver_id) {
                    matched.push(list.swap_remove(i).1);
                } else if list[i].1.is_finished() {
                    list.swap_remove(i);
                } else {
                    i += 1;
                }
            }
            matched
        };
        Self::await_handles(handles).await;
    }

    pub(super) async fn await_all_teardowns(&self) {
        let handles: Vec<tokio::task::JoinHandle<()>> = self
            .detached_teardowns
            .lock()
            .await
            .drain(..)
            .map(|(_, handle)| handle)
            .collect();
        Self::await_handles(handles).await;
    }

    pub(super) fn is_run_active(&self) -> bool {
        self.run_active.load(Ordering::Acquire)
    }

    pub(super) fn active_driver_run(&self) -> Option<Arc<DriverRun>> {
        self.active_driver_run
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(|(run, _)| run.clone())
    }

    pub(super) fn cancel_driver_run(&self, reason: CancelReason) {
        if let Some((_, cancel)) = self
            .active_driver_run
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
        {
            cancel.cancel(reason);
        }
    }

    pub(super) fn notify_driver_steer(&self) {
        if let Some(driver) = self.external_driver() {
            driver.notify_steer();
        }
    }

    pub(super) fn notify_driver_setup_changed(&self) {
        if let Some(driver) = self.external_driver() {
            driver.notify_setup_changed();
        }
    }

    /// The parent's registry when this session is a child whose parent is live.
    fn parent_registry(&self) -> Option<Arc<JobRegistry>> {
        let child = self.child.as_ref()?;
        self.inherited
            .sessions
            .registry(&child.link.parent_session_id)
    }

    pub(super) fn coordination_log(&self) -> Option<Arc<coordination_log::CoordinationLog>> {
        self.coordination
            .clone()
            .or_else(|| self.inherited.sessions.coordination(&self.root_session_id))
    }

    /// Own usage plus every child row's tree total.
    fn tree_usage(&self) -> Usage {
        let mut usage = self
            .own_usage
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        usage += &self.tools.runner.jobs.children_tree_usage();
        usage
    }

    /// Appends `entries` as one journal batch (see [`Journal::append`]), queued before
    /// this returns.
    fn append(
        &self,
        entries: Vec<Entry>,
    ) -> impl Future<Output = Result<Vec<SeqEntry>, Error>> + Send + '_ {
        let queued = self.check_writable().map(|()| self.journal.append(entries));
        async move {
            let appended = queued?.await?;
            self.after_append(&appended);
            Ok(appended)
        }
    }

    /// [`SessionHooks::append`], only if the journal is still at `revision`.
    fn append_if(
        &self,
        revision: u64,
        entries: Vec<Entry>,
    ) -> impl Future<Output = Result<Vec<SeqEntry>, Error>> + Send + '_ {
        let queued = self
            .check_writable()
            .map(|()| self.journal.append_if(revision, entries));
        async move {
            let appended = queued?.await?;
            self.after_append(&appended);
            Ok(appended)
        }
    }

    /// Re-derives the file ledger and context tracker once a batch moved or rewrote the
    /// transcript, and adds the batch's recorded usage to the session's own.
    fn after_append(&self, appended: &[SeqEntry]) {
        if appended.iter().any(|seq| seq.entry.rewrites_context()) {
            let view = self.journal.view();
            self.tools
                .ledger
                .restore_from_projection(&view.entries, &view.projection);
            self.tools
                .context
                .restore_from_projection(&view.entries, &view.projection);
        }
        if appended.iter().any(|seq| {
            seq.entry.rewrites_context()
                || matches!(
                    &*seq.entry,
                    Entry::Message {
                        message: AgentMessage::Llm(Message::Assistant(_)),
                        ..
                    }
                )
        }) {
            self.emit_context();
        }
        let mut changed = false;
        {
            let mut own = self
                .own_usage
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            for usage in appended.iter().filter_map(|seq| seq.entry.usage()) {
                *own += usage;
                changed = true;
            }
        }
        if changed {
            JobHost::tree_changed(self);
        }
        if appended.iter().any(|seq| entry_has_file_change(&seq.entry)) {
            JobHost::tree_files_changed(self, &self.session_id);
        }
        if appended.iter().any(|seq| {
            matches!(&*seq.entry, Entry::ModeChange { .. } | Entry::Leaf { .. })
                || seq.entry.yield_result().is_some()
        }) {
            self.sync_pending_result();
        }
        if let Some(log) = self.coordination_log() {
            let mut at_ms = None;
            for seq in appended {
                if let Entry::Message {
                    submission_id: Some(id),
                    ..
                } = &*seq.entry
                {
                    let ts = *at_ms.get_or_insert_with(axo_ai::now_ms);
                    log.update_receipt_by_submission(
                        id,
                        crate::coordination::RecipientStatus::Delivered { at_ms: ts },
                    );
                }
                if let Some((_, delivered_jobs)) = seq.entry.job_receipts() {
                    for job_ref in delivered_jobs {
                        let ts = *at_ms.get_or_insert_with(axo_ai::now_ms);
                        log.update_receipt_by_job_ref(
                            job_ref,
                            crate::coordination::RecipientStatus::Delivered { at_ms: ts },
                        );
                    }
                }
            }
        }
    }

    fn context_usage(&self) -> Option<ContextUsage> {
        let model = self.effective_model();
        self.context_usage_for(model.as_ref(), &self.journal.view().projection)
    }

    fn context_usage_for(
        &self,
        model: Option<&ActiveModel>,
        projection: &Projection,
    ) -> Option<ContextUsage> {
        match self.backend() {
            SessionBackend::Native => {
                let model = model?.as_registry()?;
                let limits = Limits::resolve(model, &self.maintenance.settings).ok()?;
                Some(ContextUsage {
                    tokens: compaction::estimate(projection),
                    window: limits.window,
                    trigger: Some(limits.trigger),
                    reserve: Some(limits.reserve),
                })
            }
            SessionBackend::Driver { .. } => *self
                .driver_context
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
            SessionBackend::Driven => None,
        }
    }

    fn emit_context(&self) {
        let model = self.effective_model();
        self.journal.read(|view| {
            if let Some(usage) = self.context_usage_for(model.as_ref(), &view.projection) {
                let _ = self.events.send(Arc::new(SessionEvent::Context(usage)));
            }
        });
    }

    pub(super) fn latest_info<T>(
        &self,
        field: impl Fn(&Option<String>, &Option<String>, &Option<NameSource>) -> Option<T>,
    ) -> Option<T> {
        self.journal.read(|view| {
            view.entries.iter().rev().find_map(|seq| match &*seq.entry {
                Entry::SessionInfo {
                    name, icon, source, ..
                } => Some(field(name, icon, source)),
                _ => None,
            })
        })?
    }

    pub(super) async fn append_session_info(
        &self,
        name: Option<String>,
        icon: Option<String>,
        source: NameSource,
    ) -> Result<SeqEntry, Error> {
        let mut appended = self
            .append(vec![Entry::SessionInfo {
                base: journal::base(),
                name,
                icon,
                source: Some(source),
            }])
            .await?;
        Ok(appended.remove(0))
    }

    pub(crate) async fn append_steps(
        &self,
        call_id: Option<String>,
        steps: Vec<crate::store::StepItem>,
    ) -> Result<SeqEntry, Error> {
        let steps: Vec<_> = steps
            .into_iter()
            .filter_map(|item| {
                let title = normalize_single_line(Some(item.title))?;
                Some(crate::store::StepItem {
                    title,
                    status: item.status,
                })
            })
            .collect();
        let mut appended = self
            .append(vec![Entry::Steps {
                base: journal::base(),
                call_id,
                steps,
            }])
            .await?;
        Ok(appended.remove(0))
    }

    fn set_auto_paused(&self, paused: bool) {
        let _live = self.live();
        if self.auto_paused.swap(paused, Ordering::AcqRel) != paused {
            let _ = self
                .events
                .send(Arc::new(SessionEvent::AutoPaused { paused }));
            if let Some(team) = self.child.as_ref().and_then(|child| child.team.as_ref()) {
                team.bump();
            }
        }
    }
}

/// Session side folders, relative to `<session_dir>` (the session file path without `.jsonl`).
const OUT_DIR: &str = "out";
const LOCAL_DIR: &str = "local";

/// Where `send` routes parent and teammate messages from a session.
#[derive(Clone)]
pub(crate) struct AgentRoutes {
    pub(crate) root_session_id: String,
    pub(crate) session_id: String,
    /// `None` for root sessions and forks.
    pub(crate) parent: Option<String>,
    pub(crate) team: Option<crate::store::TeamLink>,
}

pub(crate) struct LiveSchemes {
    pub(crate) jobs: Arc<JobRegistry>,
    pub(crate) sessions: Arc<SessionTable>,
    pub(crate) store: Arc<dyn SessionStore>,
    pub(crate) tool_scheme: Arc<crate::schemes::tool::ToolScheme>,
    pub(crate) root_session_id: String,
    /// `Some((owner_session_id, team_id))` for team members; `None` for spawners/root.
    pub(crate) board_team: Option<(String, String)>,
}

/// Builds the session's file-backed schemes, plus the process, agent and tool schemes
/// when live state is supplied. Children reuse their parent's docs flag.
#[allow(clippy::too_many_arguments)]
pub(crate) fn session_schemes(
    docs_dir: Option<&Path>,
    name: &str,
    cx: SchemeContext,
    local_dir: PathBuf,
    host: &[Arc<dyn Scheme>],
    live: Option<LiveSchemes>,
    definitions: Arc<LiveDefinitions>,
    docs: Option<bool>,
) -> Result<(Schemes, Vec<Diagnostic>, bool), Error> {
    let mut diagnostics = Vec::new();
    let mut builtins: Vec<Arc<dyn Scheme>> = vec![
        Arc::new(SkillScheme::new(definitions.clone())),
        Arc::new(DirScheme::local(local_dir)),
    ];
    let docs = docs_dir.is_some_and(|docs_dir| {
        let ready = match docs {
            Some(ready) => ready,
            None => match ensure_bundled_docs(docs_dir, name) {
                Ok(()) => true,
                Err(error) => {
                    diagnostics.push(Diagnostic {
                        origin: Some(DiagnosticOrigin::Path(docs_dir.to_path_buf())),
                        message: error.to_string(),
                    });
                    false
                }
            },
        };
        if ready {
            builtins.push(Arc::new(DirScheme::docs(name, docs_dir.to_path_buf())));
        }
        ready
    });
    if let Some(live) = live {
        builtins.push(Arc::new(ProcScheme::new(
            live.jobs,
            live.sessions.clone(),
            live.store,
        )));
        builtins.push(Arc::new(AgentScheme::new(definitions)));
        builtins.push(live.tool_scheme);
        builtins.push(Arc::new(crate::schemes::board::BoardScheme::new(
            live.root_session_id,
            live.board_team,
            live.sessions,
        )));
    }
    let outputs = Arc::new(Outputs::new(cx.session_dir.join(OUT_DIR)));
    let schemes = Schemes::new(cx, outputs, builtins, host)?;
    Ok((schemes, diagnostics, docs))
}

#[expose(block = SESSION_CORE, object = "session")]
impl Session {
    /// The session file path, known even before a lazily created file exists.
    #[ext]
    pub fn path(&self) -> &Path {
        &self.hooks.path
    }

    /// The session's working directory (for opened sessions, the header's `cwd`).
    #[ext]
    pub fn cwd(&self) -> &Path {
        &self.hooks.tools.cwd
    }

    /// The session's execution environment.
    #[ext(skip = "runtime execution environment handle")]
    pub fn exec(&self) -> &Arc<dyn crate::exec::ExecEnv> {
        &self.hooks.tools.exec
    }

    /// The session's process supervisor.
    #[ext(skip = "process supervisor handle")]
    pub fn supervisor(&self) -> &Arc<crate::exec::host::ProcessSupervisor> {
        &self.hooks.tools.supervisor
    }

    /// The header id (UUIDv7), known before the session file exists.
    #[ext(skip = "the handle carries it as the `id` property")]
    pub fn id(&self) -> &str {
        &self.hooks.session_id
    }

    /// Which execution backend owns this session (`Native`, `Driven`, or `Driver`).
    #[ext]
    pub fn backend(&self) -> SessionBackend {
        self.hooks.backend()
    }

    /// Operations supported by this session's backend.
    #[ext]
    pub fn capabilities(&self) -> SessionCapabilities {
        self.hooks.capabilities()
    }

    /// The currently active external [`DriverRun`], if an external driver turn is in progress.
    #[ext(skip = "driver runtime handle")]
    pub fn active_driver_run(&self) -> Option<Arc<DriverRun>> {
        self.hooks.active_driver_run()
    }

    /// The spawn link of a child session; `None` for root sessions and forks.
    #[ext]
    pub fn spawn_link(&self) -> Option<&store::SpawnLink> {
        self.hooks.child.as_ref().map(|child| &child.link)
    }

    /// The selected root persona, or the definition this child was spawned with.
    #[ext]
    pub fn agent(&self) -> Option<AgentSpec> {
        self.hooks.selected_agent()
    }

    /// The effective configuration for this session.
    #[ext]
    pub fn config(&self) -> &EffectiveConfig {
        &self.inherited.config
    }

    /// Sets the file-wide session name and icon together. Newlines in the name become
    /// spaces; a blank name or icon clears it. The icon is a host-defined name axo stores
    /// unread. `source` records who chose them; axo stores it and enforces nothing, so a
    /// host that generates titles checks `name_source` first. May be called while a run is
    /// active; this entry contributes no context message.
    #[ext]
    pub async fn set_info(
        &self,
        name: Option<String>,
        icon: Option<String>,
        source: NameSource,
    ) -> Result<SeqEntry, Error> {
        let name = normalize_single_line(name);
        self.hooks
            .append_session_info(name, normalize_focus(icon), source)
            .await
    }

    /// The latest session name in file order, independent of the selected branch.
    #[ext]
    pub fn name(&self) -> Option<String> {
        self.hooks.latest_info(|name, _, _| name.clone())
    }

    /// The latest session icon in file order, independent of the selected branch.
    #[ext]
    pub fn icon(&self) -> Option<String> {
        self.hooks.latest_info(|_, icon, _| icon.clone())
    }

    /// Who set the latest name and icon; `None` when unset or unrecorded.
    #[ext]
    pub fn name_source(&self) -> Option<NameSource> {
        self.hooks.latest_info(|_, _, source| *source)
    }

    /// Appends branch-scoped host state without adding a context message.
    /// May be called while a run is active; an empty type is rejected.
    #[ext(skip = "namespaced per caller; see the wire method")]
    pub async fn append_custom(
        &self,
        custom_type: &str,
        data: Option<Value>,
    ) -> Result<SeqEntry, Error> {
        if custom_type.is_empty() {
            return Err(Error::InvalidInput("Custom type must not be empty".into()));
        }
        let mut appended = self
            .hooks
            .append(vec![Entry::Custom {
                base: journal::base(),
                custom_type: custom_type.to_owned(),
                data,
            }])
            .await?;
        Ok(appended.remove(0))
    }

    /// The latest host state of this type on the current root-to-leaf path.
    #[ext(skip = "namespaced per caller; see the wire method")]
    pub fn custom(&self, custom_type: &str) -> Option<Value> {
        self.hooks.journal.read(|view| {
            let leaf = view.entries.last()?.entry.id()?;
            store::path_to(&view.entries, leaf)
                .into_iter()
                .rev()
                .find_map(|at| match &*view.entries[at].entry {
                    Entry::Custom {
                        custom_type: kind,
                        data,
                        ..
                    } if kind == custom_type => Some(data.clone()),
                    _ => None,
                })
                .flatten()
        })
    }

    /// The values `codemode` scripts stored on the current branch, as the next script
    /// would `load` them.
    #[ext]
    pub fn script_store(&self) -> BTreeMap<String, Value> {
        self.hooks.journal.read(journal::View::script_store)
    }

    /// The skills in force now; the prompt's catalog and `/name` commands use these.
    #[ext]
    pub fn skills(&self) -> Vec<Skill> {
        self.hooks.definitions.get().skills.clone()
    }

    /// Agent and team definitions in force now.
    #[ext]
    pub fn agents(&self) -> Vec<AgentDef> {
        self.hooks.definitions.get().agents.clone()
    }

    /// Start-time context, skill, prompt, and scheme diagnostics, also logged as warnings.
    #[ext]
    pub fn diagnostics(&self) -> &[Diagnostic] {
        &self.diagnostics
    }

    /// The background jobs `read proc://` lists (promoted, retained and rebuilt,
    /// finished ones included), ascending.
    #[ext]
    pub fn jobs(&self) -> Vec<JobInfo> {
        self.hooks.tools.runner.jobs.list()
    }

    /// Stops job `id` (`bg_N` or `agent_N`) or every running member of `team_N`,
    /// reporting whether anything was running.
    #[ext]
    pub fn kill_job(&self, id: &str) -> crate::coordination::KillReceipt {
        let jobs = &self.hooks.tools.runner.jobs;
        let stopping = if let Some(job_id) = JobId::parse(id) {
            jobs.kill(job_id, crate::jobs::Killer::Host)
        } else {
            jobs.kill_team(id).is_some_and(|stopped| stopped > 0)
        };
        crate::coordination::KillReceipt {
            id: id.to_owned(),
            stopping,
        }
    }

    /// Opens the call's newest command's flushed raw output, foreground commands included.
    /// A handle remains readable after the command's spool is unlinked.
    #[ext(skip = "live reader; the wire method reads one page")]
    pub fn command_output(&self, call_id: &str) -> Option<crate::jobs::CommandOutput> {
        self.hooks
            .tools
            .runner
            .jobs
            .command_output(call_id, self.hooks.tools.schemes.outputs().dir())
    }

    /// Opens flushed command output or a finished script's log by job id (`bg_N`).
    /// Foreground commands are included; use the output file for a running script.
    #[ext(skip = "live reader; the wire method reads one page")]
    pub fn job_output(&self, job_id: &str) -> Option<crate::jobs::CommandOutput> {
        self.hooks
            .tools
            .runner
            .jobs
            .job_output(job_id, self.hooks.tools.schemes.outputs().dir())
    }

    /// The job ids of the commands a tool call started, oldest first, foreground commands included.
    #[ext]
    pub fn command_jobs(&self, call_id: &str) -> Vec<String> {
        self.hooks.tools.runner.jobs.command_jobs(call_id)
    }

    /// Requests promotion of each foreground command or script the call started. Work that finishes first stays foreground.
    #[ext]
    pub fn background(&self, call_id: &str) -> bool {
        self.hooks.tools.runner.jobs.background(call_id)
    }

    /// The tools this session exposes: direct ones in prompt order, then deferred catalog
    /// entries. Reading it promotes nothing.
    #[ext]
    pub fn tools(&self) -> Vec<SessionToolInfo> {
        self.hooks.tool_infos()
    }

    /// Tools this session exposes with descriptions/guidelines tailored to `delivery`.
    #[ext]
    pub fn tools_for(&self, delivery: DeliveryMode) -> Vec<SessionToolInfo> {
        self.hooks.tool_infos_for(delivery)
    }

    /// Executes one top-level tool call directly through this session's tool policy,
    /// file ledger, job registry, and journal (`Entry::HostToolCall`).
    #[ext(skip = "takes CancellationToken; see the wire method")]
    pub async fn call_tool(
        &self,
        name: &str,
        arguments: JsonMap,
        cancel: CancellationToken,
    ) -> Result<ToolCallOutcome, Error> {
        self.hooks
            .call_tool_with_id(None, name, arguments, cancel)
            .await
    }

    /// Routes a tool call through the active [`DriverRun`] when an external driver turn is
    /// running, otherwise executes it as a standalone `HostToolCall`.
    #[ext(skip = "host tool execution with explicit call id")]
    pub async fn execute_tool(
        &self,
        call_id: Option<String>,
        name: String,
        arguments: JsonMap,
        cancel: CancellationToken,
    ) -> Result<DriverToolOutcome, Error> {
        self.hooks
            .execute_tool(call_id, name, arguments, cancel)
            .await
    }

    /// This session's URL schemes: recognize with `exact`, resolve files with `resolve`,
    /// or read UTF-8 text from either file or virtual targets with `read`.
    #[ext(
        skip = "live registry; scheme operations are on tools (e.g. parseUrl, exactUrl, locate, readFile)"
    )]
    pub fn schemes(&self) -> &Schemes {
        &self.hooks.tools.schemes
    }

    /// The commands a host may offer: built-ins, modes, registered commands, then skills whose
    /// names none of those take, filtered by this session's capabilities.
    #[ext]
    pub fn commands(&self) -> Vec<CommandInfo> {
        let defs = self.hooks.definitions.get();
        commands::catalog_for(
            &defs.skills,
            &defs.modes,
            &self.hooks.commands(),
            self.capabilities(),
        )
    }

    /// The mode definitions in force now; empty for children.
    #[ext]
    pub fn modes(&self) -> Vec<Arc<ModeSpec>> {
        self.hooks.definitions.get().modes.clone()
    }

    /// Every keyword definition in force now, disabled ones included; empty for children.
    #[ext]
    pub fn keywords(&self) -> Vec<Arc<KeywordSpec>> {
        self.hooks.definitions.get().keywords.clone()
    }

    /// The keywords that would fire in `text` typed as a message right now, as byte ranges
    /// into `text`. A leading `/command` token is skipped, as on submission.
    #[ext]
    pub fn keyword_matches(&self, text: &str) -> Vec<KeywordMatch> {
        let active = self.hooks.active_keywords();
        delivery::keyword_spans(text, true, &active)
            .into_iter()
            .map(|(name, range)| KeywordMatch { name, range })
            .collect()
    }

    /// Parses built-in commands first, then commands naming this session's modes, then
    /// registered commands.
    #[ext(skip = "nested result; the wire method flattens it")]
    pub fn parse_command(&self, text: &str) -> Option<Result<Command, Error>> {
        if let Some(command) = Command::parse(text) {
            return Some(command);
        }
        let rest = text.strip_prefix('/')?;
        let (name, prompt) = match rest.find(char::is_whitespace) {
            Some(index) => (&rest[..index], rest[index..].trim()),
            None => (rest, ""),
        };
        let defs = self.hooks.definitions.get();
        if defs.modes.iter().any(|mode| mode.name == name) {
            return Some(Ok(Command::Mode {
                name: name.to_owned(),
                prompt: (!prompt.is_empty()).then(|| prompt.to_owned()),
            }));
        }
        if !commands::valid_command_name(name) {
            return None;
        }
        let registered = self
            .hooks
            .commands
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let winner = commands::registered_winner(name, &registered, &defs.modes)?;
        if winner.policy == commands::CommandPolicy::Queued && !self.capabilities().can_prompt {
            return None;
        }
        Some(Ok(Command::Registered {
            name: name.to_owned(),
            args: prompt.to_owned(),
        }))
    }

    /// Runs a command under its policy: `model`/`thinking`/`tier`, modes and `Alongside`
    /// registered commands alongside a turn, `compact`/`shake`/`navigate` and `WhenIdle`
    /// registered commands only when idle (`Error::Busy` otherwise), and `Queued` registered
    /// commands only on prompting backends (`Error::UnsupportedByBackend` otherwise).
    #[ext]
    pub async fn run_command(&self, command: Command) -> Result<(), Error> {
        match command {
            Command::Registered { name, args } => {
                let found = {
                    let defs = self.hooks.definitions.get();
                    let registered = self
                        .hooks
                        .commands
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    commands::registered_winner(&name, &registered, &defs.modes)
                        .map(|command| (command.handler.clone(), command.policy))
                };
                let (handler, policy) = found.ok_or_else(|| Error::InvalidCommand {
                    command: name,
                    message: "unknown command".into(),
                })?;
                if policy == commands::CommandPolicy::Queued && !self.capabilities().can_prompt {
                    return Err(Error::UnsupportedByBackend {
                        backend: self.backend().label(),
                        capability: "queued command".into(),
                    });
                }
                if policy == commands::CommandPolicy::WhenIdle {
                    let activity = *self.hooks.activity.borrow();
                    if activity.running || activity.maintenance.is_some() {
                        return Err(Error::Busy);
                    }
                }
                handler.run(self, &args).await
            }
            Command::Mode { name, prompt } => {
                self.set_mode(Some(&name)).await?;
                if let Some(prompt) = prompt {
                    self.steer(prompt).await?;
                }
                Ok(())
            }
            Command::Compact { focus } => self.compact(focus).await,
            Command::Shake { mode } => self.shake(mode).await,
            Command::Model { model } => self.select_model(&model).await,
            Command::Thinking { level } => self.set_thinking(level).await.map(drop),
            Command::Tier { tier } => self.set_service_tier(tier).await.map(drop),
            Command::Navigate { entry } => self.navigate(Some(entry)).await,
        }
    }

    /// Stops the active run (`CancelReason::User`). Stopping an active run holds queued
    /// input and job results until the user's next input or `resume_wakes`; input sent
    /// after the Stop starts the next run once this one settles. An idle Stop changes nothing.
    #[ext]
    pub fn abort(&self) {
        self.hooks.activity.send_if_modified(|activity| {
            if activity.running {
                self.hooks.stop_requested.store(true, Ordering::Release);
                self.hooks.set_auto_paused(true);
            }
            false
        });
        self.hooks.cancel_maintenance(false);
        match self.engine() {
            Engine::Native(agent) => agent.cancel(CancelReason::User),
            Engine::External(_) => self.hooks.cancel_driver_run(CancelReason::User),
            Engine::Driven => {}
        }
    }

    /// Stops the session as a host does before exiting: the active run, and any run started
    /// later, is cancelled with `CancelReason::Shutdown`, so nothing is recorded as aborted
    /// and the run resumes when the session is next opened. Then every command job is
    /// killed and any external driver is shut down. Returns once the run settled and every
    /// job task finished.
    #[ext(skip = "lifecycle belongs to the host")]
    pub async fn shutdown(&self) {
        self.hooks.shutdown.store(true, Ordering::Release);
        self.hooks.runtime.stop();
        // Record CancelReason::Shutdown before cancelling the shared maintenance token.
        match self.engine() {
            Engine::Native(agent) => agent.shutdown(),
            Engine::External(_) => self.hooks.cancel_driver_run(CancelReason::Shutdown),
            Engine::Driven => {}
        }
        self.hooks.cancel_maintenance(true);
        self.hooks.cancel_sides();
        let _ = self
            .hooks
            .activity
            .subscribe()
            .wait_for(|activity| !activity.running)
            .await;
        let _ = self
            .hooks
            .sides
            .subscribe()
            .wait_for(|sides| sides.is_empty())
            .await;
        let ids: Vec<_> = self
            .hooks
            .tools
            .runner
            .jobs
            .children()
            .into_iter()
            .map(|child| child.session_id)
            .collect();
        let children: Vec<_> = ids
            .iter()
            .filter_map(|id| self.inherited.sessions.live(id))
            .collect();
        futures::future::join_all(children.iter().map(|child| Box::pin(child.shutdown()))).await;
        self.inherited.sessions.remove(&ids);
        self.hooks.tools.runner.jobs.shutdown().await;
        // Re-read after `activity.running` settles so a driver swapped in during shutdown is stopped.
        if let Engine::External(driver) = self.engine() {
            driver.shutdown().await;
        }
        self.hooks.await_all_teardowns().await;
        let _ = self.hooks.events.send(Arc::new(SessionEvent::Closed));
    }

    /// Switches the root persona, applying its model selector when present: from the next
    /// request, immediately when no run is active. Changing the system prompt and tools is
    /// cache-heavy on models without mid-conversation system-message and tool changes.
    #[ext]
    pub async fn set_agent(&self, name: Option<&str>) -> Result<(), Error> {
        self.reject_child()?;
        let spec = name
            .map(|name| {
                let spec = self
                    .hooks
                    .definitions
                    .get()
                    .agents
                    .iter()
                    .find_map(|definition| match definition {
                        AgentDef::Agent(spec) if spec.name == name => Some(spec.clone()),
                        _ => None,
                    })
                    .ok_or_else(|| Error::AgentNotFound(name.to_owned()))?;
                if spec.run_as == RunAs::Subagent {
                    return Err(Error::AgentNotRoot(name.to_owned()));
                }
                Ok(spec)
            })
            .transpose()?;
        let hooks = self.hooks.clone();
        detached(async move {
            let _order = hooks.selection_order.lock().await;
            let choice = if hooks.backend().is_driven() {
                None
            } else {
                spec.as_ref()
                    .and_then(|spec| spec.model.as_deref())
                    .map(|selector| hooks.resolve_target(selector))
                    .transpose()?
            };
            let name = spec.as_ref().map(|spec| spec.name.clone());
            let cause = store::ChangeCause::Agent {
                name: name.clone().unwrap_or_default(),
            };
            if let Some(choice) = &choice
                && let Some(target) = &choice.target
                && hooks.is_cross_backend(target)
            {
                let _claim = hooks.claim_idle_guard()?;
                let thinking = choice.thinking;
                let tier = choice.tier;
                hooks
                    .switch_backend_locked(
                        target.clone(),
                        thinking,
                        tier,
                        vec![Entry::AgentChange {
                            base: journal::base(),
                            agent: name,
                            cause: None,
                        }],
                        |setup| {
                            setup.agent = spec;
                        },
                        Some(cause),
                    )
                    .await?;
                return Ok(());
            }
            if let Some(choice) = &choice {
                if let Some(target) = &choice.target {
                    hooks.check_same_backend_model(target)?;
                }
                hooks.check_tier_for_target(choice.target.as_ref(), choice.tier)?;
            }
            let mut entries = vec![Entry::AgentChange {
                base: journal::base(),
                agent: name.clone(),
                cause: None,
            }];
            let target = match choice {
                Some(choice) => {
                    let current = hooks.selection();
                    let explicit_model = choice.target.is_some();
                    let model = choice.target.or_else(|| current.model.clone());
                    let asked = (choice.thinking.is_some(), choice.tier.is_some());
                    match model {
                        Some(model) => {
                            let desired = hooks.target_selection(
                                &current,
                                model,
                                choice.thinking,
                                choice.tier,
                            );
                            let applied = hooks
                                .apply_driver_selection(&current, desired, explicit_model, asked.0)
                                .await?;
                            entries.extend(applied.entries_from(
                                &current,
                                explicit_model,
                                Some(&cause),
                                asked,
                            ));
                            Some(applied)
                        }
                        None => None,
                    }
                }
                None => None,
            };
            hooks.append(entries).await?;
            let changed = hooks.select(|setup| {
                setup.agent = spec;
                if let Some(target) = target {
                    setup.selection = target;
                }
            });
            hooks.latch_or_publish(changed).await
        })
        .await
    }

    /// Settles the pending question of tool call `call_id`. A submission that does not fit
    /// the document returns `Error::InvalidInput` and leaves the question pending.
    #[ext]
    pub fn answer(&self, call_id: &str, answers: Vec<Answer>) -> Result<(), Error> {
        self.hooks.questions.answer(call_id, answers)
    }

    /// Dismisses a pending question; its call returns a result telling the model to continue
    /// without answers.
    #[ext]
    pub fn dismiss(&self, call_id: &str) -> Result<(), Error> {
        self.hooks.questions.dismiss(call_id)
    }
}

impl Session {
    fn engine(&self) -> Engine {
        self.engine
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// Dropping a session shuts it down: its run task then settles and releases the writer
/// lock, and every command job's container is killed.
impl Drop for Session {
    fn drop(&mut self) {
        self.hooks.shutdown.store(true, Ordering::Release);
        self.hooks.runtime.stop();
        match self.engine() {
            Engine::Native(agent) => agent.shutdown(),
            Engine::External(_) => self.hooks.cancel_driver_run(CancelReason::Shutdown),
            Engine::Driven => {}
        }
        self.hooks.cancel_maintenance(true);
        self.hooks.cancel_sides();
        self.hooks.tools.runner.jobs.kill_all();
        let ids: Vec<_> = self
            .hooks
            .tools
            .runner
            .jobs
            .children()
            .into_iter()
            .map(|child| child.session_id)
            .collect();
        self.inherited.sessions.remove(&ids);
        self.inherited
            .sessions
            .unregister_open(&self.hooks.canonical_path, &self.hooks);
    }
}
