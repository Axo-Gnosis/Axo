//! Protocol-agnostic external session driver contracts (`SessionDriver`,
//! `SessionDriverFactory`, `DriverRegistry`, `DriverInitContext`, `DriverRun`) and
//! backend/model/capability types shared across `Native`, `Driven`, and `External` sessions.

mod registry;
mod runtime;

pub use registry::{DriverRegistry, SessionDriverFactory};
pub use runtime::{DriverInitContext, DriverRun};

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use axo_agent::{CancelReason, QueuedMessage, RunOutcome, ToolOutput};
use axo_ai::{JsonMap, Model, ThinkingLevel, Usage};
use axo_macros::expose;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::error::Error;

/// Which execution backend owns a session; persisted on line 1 (`Header.backend`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize, specta::Type)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum SessionBackend {
    /// Built-in `axo-agent` turn loop backed by `axo-ai` `Models`.
    #[default]
    Native,
    /// Passive tool host (e.g. standalone MCP server); no model loop or auto-wakes.
    Driven,
    /// External harness managed through a registered [`SessionDriverFactory`].
    Driver {
        /// Colon-free, slash-free registered driver id (e.g. `"agy"`, `"claude-code"`).
        driver: String,
    },
}

#[expose]
impl SessionBackend {
    /// Short human/wire label for errors and diagnostics (`"native"`, `"driven"`, or the driver id).
    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn label(&self) -> String {
        match self {
            Self::Native => "native".into(),
            Self::Driven => "driven".into(),
            Self::Driver { driver } => driver.clone(),
        }
    }

    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn is_native(&self) -> bool {
        matches!(self, Self::Native)
    }

    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn is_driven(&self) -> bool {
        matches!(self, Self::Driven)
    }

    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn driver_id(&self) -> Option<&str> {
        match self {
            Self::Driver { driver } => Some(driver.as_str()),
            Self::Native | Self::Driven => None,
        }
    }
}

/// An opaque model advertised or selected by an external [`SessionDriver`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct DriverModel {
    /// Registered driver id (colon-free, slash-free).
    pub driver: String,
    pub id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u64>,
    #[serde(default)]
    pub thinking_levels: Vec<ThinkingLevel>,
}

#[expose]
impl DriverModel {
    /// `<driver>/<id>` selector for config, commands, and journals.
    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn selector(&self) -> String {
        format!("{}/{}", self.driver, self.id)
    }

    /// Nearest supported thinking level, mirroring `axo_ai::thinking::clamp_level`.
    /// When the driver advertises no explicit level list, returns `level` unchanged.
    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn clamp_thinking(&self, level: ThinkingLevel) -> ThinkingLevel {
        if self.thinking_levels.is_empty() || self.thinking_levels.contains(&level) {
            return level;
        }
        let index = ThinkingLevel::ALL
            .iter()
            .position(|candidate| *candidate == level)
            .unwrap_or(0);
        ThinkingLevel::ALL[index..]
            .iter()
            .chain(ThinkingLevel::ALL[..index].iter().rev())
            .find(|candidate| self.thinking_levels.contains(*candidate))
            .or(self.thinking_levels.first())
            .copied()
            .unwrap_or(ThinkingLevel::Off)
    }
}

/// The active model of a session: either an `axo-ai` registry model or a driver-managed model.
#[allow(clippy::large_enum_variant)] // Stored once per session setup; boxing `Model` hurts pattern-matching ergonomics.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, specta::Type)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum ActiveModel {
    /// From `axo-ai`'s `Models` registry (`SessionBackend::Native`).
    Registry(Model),
    /// Managed by an external [`SessionDriver`] (`SessionBackend::Driver`).
    Driver(DriverModel),
}

impl From<Model> for ActiveModel {
    fn from(model: Model) -> Self {
        Self::Registry(model)
    }
}

impl From<DriverModel> for ActiveModel {
    fn from(model: DriverModel) -> Self {
        Self::Driver(model)
    }
}

#[expose]
impl ActiveModel {
    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn provider(&self) -> &str {
        match self {
            Self::Registry(model) => &model.provider,
            Self::Driver(model) => &model.driver,
        }
    }

    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn id(&self) -> &str {
        match self {
            Self::Registry(model) => &model.id,
            Self::Driver(model) => &model.id,
        }
    }

    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn name(&self) -> &str {
        match self {
            Self::Registry(model) => &model.name,
            Self::Driver(model) => &model.name,
        }
    }

    /// `<provider>/<id>` selector.
    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn selector(&self) -> String {
        format!("{}/{}", self.provider(), self.id())
    }

    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn context_window(&self) -> Option<u64> {
        match self {
            Self::Registry(model) => Some(model.context_window),
            Self::Driver(model) => model.context_window,
        }
    }

    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn as_registry(&self) -> Option<&Model> {
        match self {
            Self::Registry(model) => Some(model),
            Self::Driver(_) => None,
        }
    }

    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn as_driver(&self) -> Option<&DriverModel> {
        match self {
            Self::Registry(_) => None,
            Self::Driver(model) => Some(model),
        }
    }

    /// Whether two active models refer to the same backend, provider, and model id.
    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn same_id(&self, other: &Self) -> bool {
        matches!(
            (self, other),
            (Self::Registry(_), Self::Registry(_)) | (Self::Driver(_), Self::Driver(_))
        ) && self.provider() == other.provider()
            && self.id() == other.id()
    }

    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn backend(&self) -> SessionBackend {
        match self {
            Self::Registry(_) => SessionBackend::Native,
            Self::Driver(model) => SessionBackend::Driver {
                driver: model.driver.clone(),
            },
        }
    }

    pub(crate) fn clamp_thinking(&self, level: ThinkingLevel) -> ThinkingLevel {
        match self {
            Self::Registry(model) => axo_ai::thinking::clamp_level(model, level),
            Self::Driver(model) => model.clamp_thinking(level),
        }
    }
}

/// Operations a session backend supports. Hosts and extensions inspect this instead of
/// branching on driver names.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct SessionCapabilities {
    pub can_prompt: bool,
    pub can_steer_mid_turn: bool,
    pub can_compact: bool,
    pub can_shake: bool,
    pub can_navigate: bool,
    pub can_fork_leaf: bool,
    pub can_fork_at_entry: bool,
    pub can_fork_while_running: bool,
    pub can_side: bool,
    pub can_resume: bool,
    pub can_switch_model: bool,
    pub can_switch_thinking: bool,
    pub can_switch_tier: bool,
}

#[expose]
impl SessionCapabilities {
    /// Full native `axo-agent` capabilities.
    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn native() -> Self {
        Self {
            can_prompt: true,
            can_steer_mid_turn: true,
            can_compact: true,
            can_shake: true,
            can_navigate: true,
            can_fork_leaf: true,
            can_fork_at_entry: true,
            can_fork_while_running: true,
            can_side: true,
            can_resume: true,
            can_switch_model: true,
            can_switch_thinking: true,
            can_switch_tier: true,
        }
    }

    /// Passive tool-host (`SessionBackend::Driven`) capabilities.
    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn driven() -> Self {
        Self {
            can_prompt: false,
            can_steer_mid_turn: false,
            can_compact: false,
            can_shake: false,
            can_navigate: false,
            can_fork_leaf: true,
            can_fork_at_entry: true,
            can_fork_while_running: true,
            can_side: false,
            can_resume: true,
            can_switch_model: false,
            can_switch_thinking: false,
            can_switch_tier: false,
        }
    }
}

/// Cancellation handle passed to [`SessionDriver::run`] distinguishing user aborts from
/// host shutdowns.
#[derive(Clone, Default)]
pub struct RunCancel {
    token: CancellationToken,
    reason: Arc<Mutex<Option<CancelReason>>>,
}

#[expose]
impl RunCancel {
    #[ext(skip = "live cancellation handle")]
    pub fn new() -> Self {
        Self::default()
    }

    #[ext(skip = "live cancellation handle")]
    pub fn token(&self) -> &CancellationToken {
        &self.token
    }

    #[ext(skip = "live cancellation handle")]
    pub fn is_cancelled(&self) -> bool {
        self.token.is_cancelled()
    }

    #[ext(skip = "live cancellation handle")]
    pub async fn cancelled(&self) {
        self.token.cancelled().await;
    }

    /// The first cancellation reason recorded for this run, if cancelled.
    #[ext(skip = "live cancellation handle")]
    pub fn reason(&self) -> Option<CancelReason> {
        *self.reason.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Cancels the run with `reason`; the first reason recorded wins.
    #[ext(skip = "live cancellation handle")]
    pub fn cancel(&self, reason: CancelReason) {
        {
            let mut slot = self.reason.lock().unwrap_or_else(PoisonError::into_inner);
            slot.get_or_insert(reason);
        }
        self.token.cancel();
    }
}

/// Request handed to [`SessionDriverFactory::complete`] for standalone one-shot driver turns
/// (cross-backend side requests, summaries, backend-switch and fork seeding). It carries no output cap: a side
/// request's `max_tokens` does not apply here.
#[derive(Debug, Clone)]
pub struct DriverCompleteRequest {
    pub system: Option<String>,
    pub prompt: String,
    pub model_id: Option<String>,
    pub thinking: Option<ThinkingLevel>,
}

/// Request handed to [`SessionDriver::side`].
#[derive(Debug, Clone)]
pub struct DriverSideRequest {
    pub prompt: String,
    pub system_rules: String,
    /// Earlier `(prompt, answer)` pairs in the `reply_to` thread, oldest first.
    pub thread: Vec<(String, String)>,
    pub output_schema: Option<Value>,
    pub max_tokens: Option<u64>,
    /// Optional driver model id override to apply on the forked side session.
    pub model_id: Option<String>,
    /// Optional thinking level override to apply on the forked side session.
    pub thinking: Option<ThinkingLevel>,
}

/// Answer returned by [`SessionDriver::side`] and [`SessionDriverFactory::complete`].
#[derive(Debug, Clone, Default)]
pub struct DriverAnswer {
    pub text: String,
    pub usage: Usage,
    /// Model id that answered, when reported or different from the session's active driver model.
    pub model_id: Option<String>,
}

/// Outcome of executing one axo-managed tool during a driver run.
#[derive(Debug, Clone)]
pub struct DriverToolOutcome {
    pub call_id: String,
    pub name: String,
    pub arguments: JsonMap,
    pub output: ToolOutput,
    pub duration_ms: u64,
}

/// Pending mid-turn inputs/state visible to a driver before acknowledgment.
#[derive(Debug, Clone, Default)]
pub struct PendingMidTurn {
    /// Queued user/host steering messages (cloned without removing from `InputQueue`).
    pub steers: Vec<QueuedMessage>,
    /// Whether `setup.selected` differs from `setup.effective`.
    pub has_setup_change: bool,
    /// Whether pending background job results or teammate mail are waiting (excludes quiet notes).
    pub has_deliveries: bool,
    /// Mode change notice text that would be emitted if setup latches now.
    pub mode_notice: Option<String>,
}

#[expose]
impl PendingMidTurn {
    #[ext(skip = "driver runtime state")]
    pub fn is_empty(&self) -> bool {
        self.steers.is_empty()
            && !self.has_setup_change
            && !self.has_deliveries
            && self.mode_notice.is_none()
    }

    #[ext(skip = "driver runtime state")]
    pub fn steer_ids(&self) -> Vec<String> {
        self.steers.iter().filter_map(|m| m.id.clone()).collect()
    }
}

/// Two-phase mid-turn acknowledgment passed to [`DriverRun::ack_mid_turn`].
#[derive(Debug, Clone, Default)]
pub struct MidTurnAck {
    /// Steering submission ids to dequeue and commit.
    pub steer_ids: Vec<String>,
    /// Latch pending setup changes and emit any mode/catalog notices.
    pub latch_setup: bool,
    /// Drain pending background job results, teammate mail, and quiet messages.
    pub take_deliveries: bool,
}

/// Messages acknowledged and committed by [`DriverRun::ack_mid_turn`], grouped by stage.
#[derive(Debug, Clone, Default)]
pub struct AckedMidTurn {
    pub deliveries: Vec<QueuedMessage>,
    pub steers: Vec<QueuedMessage>,
    pub notices: Vec<QueuedMessage>,
}

/// How an external [`SessionDriver`] should move its live conversation during
/// `Session::navigate`.
#[derive(Debug, Clone)]
pub enum DriverNavigateMode {
    Resume {
        state: Value,
    },
    ForkAt {
        checkpoint: Value,
        state: Option<Value>,
    },
    Fresh,
}

enum DriverNavigateSeed {
    Ready(Option<String>),
    Lazy(Box<dyn FnOnce() -> Option<String> + Send>),
}

/// Request handed to [`SessionDriver::navigate`].
pub struct DriverNavigateRequest {
    pub mode: DriverNavigateMode,
    pub target_cwd: PathBuf,
    pub has_history: bool,
    seed: DriverNavigateSeed,
}

impl std::fmt::Debug for DriverNavigateRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let seed = match &self.seed {
            DriverNavigateSeed::Ready(Some(_)) => "Ready(Some(..))",
            DriverNavigateSeed::Ready(None) => "Ready(None)",
            DriverNavigateSeed::Lazy(_) => "Lazy(..)",
        };
        f.debug_struct("DriverNavigateRequest")
            .field("mode", &self.mode)
            .field("target_cwd", &self.target_cwd)
            .field("has_history", &self.has_history)
            .field("seed", &seed)
            .finish()
    }
}

#[expose]
impl DriverNavigateRequest {
    /// Creates a request with an already-computed history seed.
    #[ext(skip = "driver navigation request")]
    pub fn new(
        mode: DriverNavigateMode,
        target_cwd: PathBuf,
        has_history: bool,
        history_seed: Option<String>,
    ) -> Self {
        Self {
            mode,
            target_cwd,
            has_history,
            seed: DriverNavigateSeed::Ready(history_seed),
        }
    }

    /// Creates a request whose history seed is materialized only if [`Self::take_history_seed`]
    /// is called, avoiding transcript serialization on `Resume` and `ForkAt` fast paths.
    #[ext(skip = "driver navigation request")]
    pub fn with_lazy_seed(
        mode: DriverNavigateMode,
        target_cwd: PathBuf,
        has_history: bool,
        make_seed: impl FnOnce() -> Option<String> + Send + 'static,
    ) -> Self {
        Self {
            mode,
            target_cwd,
            has_history,
            seed: DriverNavigateSeed::Lazy(Box::new(make_seed)),
        }
    }

    /// Materializes and consumes the history seed. Subsequent calls return `None`.
    #[ext(skip = "driver navigation request")]
    pub fn take_history_seed(&mut self) -> Option<String> {
        match std::mem::replace(&mut self.seed, DriverNavigateSeed::Ready(None)) {
            DriverNavigateSeed::Ready(seed) => seed,
            DriverNavigateSeed::Lazy(make_seed) => make_seed(),
        }
    }
}

/// Result returned by [`SessionDriver::navigate`] before `Entry::Leaf` is committed.
#[derive(Debug, Clone)]
pub struct DriverNavigateOutcome {
    pub state: Option<Value>,
    pub fallback_notice: Option<String>,
}

/// Summary metadata for a registered [`SessionDriverFactory`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct DriverInfo {
    pub id: String,
    pub display_name: String,
    pub models: Vec<DriverModel>,
}

/// Live external harness driver attached to one [`crate::Session`].
#[async_trait]
pub trait SessionDriver: Send + Sync {
    fn capabilities(&self) -> SessionCapabilities;

    fn initial_model(&self) -> Option<DriverModel> {
        None
    }

    fn initial_thinking(&self) -> Option<ThinkingLevel> {
        None
    }

    /// Returns the opaque resume state for this newly created/resumed driver conversation,
    /// if already known before the first turn. `Session` persists it on both initial start/resume
    /// (when new or changed) and in-place backend switch; `create`/`resume` must not push
    /// `cx.save_state()` themselves.
    fn initial_state(&self) -> Option<Value> {
        None
    }

    fn available_models(&self) -> Vec<DriverModel> {
        Vec::new()
    }

    fn available_thinking(&self) -> Vec<ThinkingLevel> {
        Vec::new()
    }

    /// Runs one prompt/delivery batch to completion, streaming deltas and committing
    /// incremental rounds via `run`. Must honor `cancel` (`CancelReason::User` vs `Shutdown`).
    async fn run(
        &self,
        run: Arc<DriverRun>,
        input: Vec<QueuedMessage>,
        cancel: RunCancel,
    ) -> Result<RunOutcome, Error>;

    /// Non-blocking signal that new steering input was queued while a run is active.
    fn notify_steer(&self) {}

    /// Non-blocking signal that persona, mode, tools, or registrations changed.
    /// Never blocks or awaits (called cleanly alongside setup latches).
    fn notify_setup_changed(&self) {}

    async fn set_model(&self, _model_id: &str) -> Result<DriverModel, Error> {
        Err(Error::UnsupportedByBackend {
            capability: "set_model".into(),
            backend: "driver".into(),
        })
    }

    async fn set_thinking(&self, _level: ThinkingLevel) -> Result<ThinkingLevel, Error> {
        Err(Error::UnsupportedByBackend {
            capability: "set_thinking".into(),
            backend: "driver".into(),
        })
    }

    async fn fork_leaf(&self, _target_cwd: &Path) -> Result<Option<Value>, Error> {
        Ok(None)
    }

    /// Forks the external conversation at a previously committed `driver_checkpoint`.
    /// Returns `Ok(Some(saved_state))` on native fork, or `Ok(None)` when the driver
    /// cannot fork natively at this checkpoint (e.g. retired lineage or unsupported
    /// agent) so `Session::fork` falls back to a seeded fresh conversation.
    async fn fork_at(
        &self,
        _checkpoint: &Value,
        _target_cwd: &Path,
    ) -> Result<Option<Value>, Error> {
        Ok(None)
    }

    async fn side(
        &self,
        _request: &DriverSideRequest,
        _on_delta: Arc<dyn Fn(String) + Send + Sync>,
        _cancel: CancellationToken,
    ) -> Result<DriverAnswer, Error> {
        Err(Error::UnsupportedByBackend {
            capability: "side".into(),
            backend: "driver".into(),
        })
    }

    /// Extracts the driver's conversation id from a serialized `Entry::DriverState.state`
    /// payload for branch-progression checks during in-place navigation.
    fn state_conversation_id<'a>(&self, _state: &'a Value) -> Option<&'a str> {
        None
    }

    /// Moves the live external driver conversation in place to match a `Session::navigate`
    /// target before `Entry::Leaf` is committed to the journal.
    async fn navigate(&self, _req: DriverNavigateRequest) -> Result<DriverNavigateOutcome, Error> {
        Err(Error::UnsupportedByBackend {
            capability: "navigate".into(),
            backend: "driver".into(),
        })
    }

    /// Resets the external driver to a fresh conversation after `Entry::Compaction` is
    /// committed, seeding it from `DriverInitContext::compacted_context` and cleaning up
    /// the previous external conversation state.
    async fn reset_compacted(&self) -> Result<(), Error> {
        Err(Error::UnsupportedByBackend {
            capability: "compact".into(),
            backend: "driver".into(),
        })
    }

    async fn shutdown(&self) {}
}
