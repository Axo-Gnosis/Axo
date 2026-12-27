//! Per-session command, script and child-session jobs, and the session's incoming mail.
//! Rows own ordered messages with separate admission and delivery receipts;
//! rebuilding uses every raw journal entry.

pub(crate) mod child;
pub(crate) mod command;
pub(crate) mod task;

use child::{ChildMessage, ChildPhase, ChildRun};
pub use command::{CommandOutput, OutputProgress};
use command::{CommandRun, JobControl, LiveCommand, OutputState, Phase, Stop};

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};

use async_trait::async_trait;
use axo_agent::{AgentMessage, CustomMessage, MessageOrigin, QueuedMessage, ToolInvocationId};
use axo_ai::{JsonMap, Usage, UserBlock};
use axo_macros::expose;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, broadcast, watch};
use tokio::task::JoinHandle;

use crate::context::prompt::escape_wrappers;
use crate::error::Error;
use crate::schemes::artifact::Artifacts;
use crate::session::children::SessionTable;
use crate::session::{SessionEvent, journal};
use crate::store::{Entry, Header, SeqEntry, TeamRef};
use crate::tools::{FileRecord, file_records_in};

/// Custom type of the message that delivers background job results.
pub(crate) const JOB_RESULT: &str = "job_result";

/// The session side of a registry.
#[async_trait]
pub(crate) trait JobHost: Send + Sync {
    /// Results became pending; start delivery if the session is idle.
    fn results_ready(&self);
    /// Appends a job record through the session's write path.
    async fn journal(&self, entry: Entry) -> Result<(), Error>;
    /// The session's unread mail count changed to `unread`; called outside the registry's
    /// state lock, serialized so the last call carries the current count.
    fn mail_changed(&self, unread: u32);
    /// A child row's `tree_usage` changed; called outside the registry's state lock.
    fn tree_changed(&self);
    /// This session or a descendant persisted a file change; called outside the registry's state lock.
    fn tree_files_changed(&self, session_id: &str);
    /// Whether this session's backend accepts mid-turn steering deliveries.
    fn can_steer_mid_turn(&self) -> bool {
        true
    }
    /// Temporarily takes this child run's concurrency slot permit while blocked in `wait`.
    fn take_run_slot(&self) -> Option<OwnedSemaphorePermit> {
        None
    }
    /// The shared child concurrency semaphore, when this session is a child.
    fn run_slots(&self) -> Option<Arc<Semaphore>> {
        None
    }
    /// Restores a previously taken child run concurrency slot permit.
    fn restore_run_slot(&self, _permit: OwnedSemaphorePermit) {}
    /// Commits drained mail submissions directly to the journal (used for inline `wait`
    /// delivery on `!can_steer_mid_turn` drivers).
    async fn commit_mail(&self, _messages: Vec<QueuedMessage>) -> Result<(), Error> {
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum Namespace {
    Bg,
    Agent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct JobId {
    pub(crate) ns: Namespace,
    pub(crate) n: u64,
}

/// `digits` as a number, if written in canonical decimal: no sign or leading zeros.
fn canonical(digits: &str) -> Option<u64> {
    let n: u64 = digits.parse().ok()?;
    (n.to_string() == digits).then_some(n)
}

impl JobId {
    pub(crate) fn parse(name: &str) -> Option<Self> {
        let (ns, digits) = if let Some(digits) = name.strip_prefix("bg_") {
            (Namespace::Bg, digits)
        } else {
            (Namespace::Agent, name.strip_prefix("agent_")?)
        };
        let n = canonical(digits)?;
        Some(Self { ns, n })
    }
}

impl fmt::Display for JobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let prefix = match self.ns {
            Namespace::Bg => "bg",
            Namespace::Agent => "agent",
        };
        write!(f, "{prefix}_{}", self.n)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct MessageRef {
    pub(crate) job: JobId,
    pub(crate) seq: u32,
}

impl MessageRef {
    pub(crate) fn parse(text: &str) -> Option<Self> {
        match text.split_once('/') {
            None => Some(Self {
                job: JobId::parse(text)?,
                seq: 1,
            }),
            Some((job, digits)) => {
                let seq: u32 = digits.parse().ok()?;
                (seq >= 2 && seq.to_string() == digits).then_some(Self {
                    job: JobId::parse(job)?,
                    seq,
                })
            }
        }
    }
}

impl fmt::Display for MessageRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.job.fmt(f)?;
        if self.seq != 1 {
            write!(f, "/{}", self.seq)?;
        }
        Ok(())
    }
}

/// A job's `job_start`, written with the result of the call that started it.
struct JobStarted {
    ids: Vec<JobId>,
    /// A promoted job's result carries the receipt; a retained command only reserves its id.
    admits: bool,
    entry: Option<Entry>,
}

/// Who holds pending messages: a `wait` call or a queued delivery message.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum DeliveryKey {
    Invocation(ToolInvocationId),
    Input(String),
}

/// A job's state, as `proc://` shows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub enum JobStatus {
    Queued,
    Running,
    /// The command exited; processes it started are still running.
    HelpersRunning,
    Finished,
    /// Exited with an error, was stopped, or was interrupted when the session closed.
    Failed,
}

#[expose]
impl JobStatus {
    /// The `proc://` label: `"queued"`, `"running"`, `"helpers running"`, `"finished"` or `"failed"`.
    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn label(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::HelpersRunning => "helpers running",
            Self::Finished => "finished",
            Self::Failed => "failed",
        }
    }

    pub(crate) fn is_active(self) -> bool {
        matches!(self, Self::Queued | Self::Running | Self::HelpersRunning)
    }
}

/// One job, for hosts.
#[derive(Debug, Clone, PartialEq, Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct JobInfo {
    /// The row name, `bg_N` or `agent_N`.
    pub id: String,
    pub status: JobStatus,
    /// The tool call that started or spawned it; `None` for host spawns.
    pub call_id: Option<String>,
    /// Command or script start, or child admission time, in milliseconds since the epoch.
    pub started_at: i64,
    pub kind: JobKind,
    pub messages: Vec<JobMessageInfo>,
}

#[derive(Debug, Clone, PartialEq, Serialize, specta::Type)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum JobKind {
    Command {
        /// The display label supplied by the tool.
        command: String,
        tool: String,
        cwd: PathBuf,
        artifact: u64,
        /// `None` for foreground commands retained for their helpers.
        promotion: Option<Promotion>,
        promoted_at: Option<i64>,
        ended_at: Option<i64>,
        exit: Option<CommandExit>,
    },
    /// A script running as a job (the `codemode` tool).
    Script {
        /// The display label supplied by the tool.
        label: String,
        artifact: u64,
        promotion: Option<Promotion>,
        promoted_at: Option<i64>,
        ended_at: Option<i64>,
        exit: Option<ScriptExit>,
    },
    /// `model` is the expanded `provider/id`.
    Child {
        session_id: String,
        path: PathBuf,
        depth: u32,
        agent: Option<String>,
        model: String,
        team: Option<TeamRef>,
        resident: bool,
        /// Boxed so a child row stays near a command row's size.
        progress: Option<Box<ChildProgress>>,
        /// Teammate mail waiting in the child's own queue; kept while the child is idle.
        unread_mail: u32,
        /// The child's whole-subtree usage: its own journal (maintenance included) plus
        /// every descendant's.
        tree_usage: Usage,
        /// True when the child's latest finished run was stopped/killed rather than completed or errored.
        #[serde(default)]
        stopped: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct ToolActivity {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
}

fn truncate_chars(text: &str, max_chars: usize) -> String {
    let text = text.trim();
    match text.char_indices().nth(max_chars) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text.to_owned(),
    }
}

fn short_path(raw: &str) -> Option<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return None;
    }
    let mut parts = trimmed.split('/').filter(|part| !part.is_empty()).rev();
    let last = parts.next()?;
    if let Some(prev) = parts.next()
        && prev.chars().count() + 1 + last.chars().count() <= 32
    {
        return Some(format!("{prev}/{last}"));
    }
    Some(last.to_owned())
}

pub(crate) fn tool_activity(name: &str, args: &JsonMap) -> ToolActivity {
    let str_arg = |key: &str| {
        args.get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
    };
    let target = match name {
        "read" | "edit" | "write" => str_arg("path")
            .or_else(|| str_arg("file_path"))
            .and_then(short_path),
        "bash" => str_arg("command")
            .and_then(|cmd| cmd.lines().map(str::trim).find(|line| !line.is_empty()))
            .map(|line| truncate_chars(line, 40)),
        "grep" | "find" => str_arg("pattern").map(|pat| truncate_chars(pat, 32)),
        "send" => str_arg("to").map(|to| truncate_chars(to, 32)),
        "spawn" => {
            if args.get("members").is_some_and(|v| !v.is_null()) {
                Some("team".to_owned())
            } else {
                str_arg("agent").map(|agent| truncate_chars(agent, 32))
            }
        }
        "wait" => None,
        _ => None,
    };
    ToolActivity {
        name: name.to_owned(),
        target,
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct ChildProgress {
    pub turns: u32,
    pub max_turns: u32,
    pub wrapping_up: bool,
    pub yield_failures: u32,
    pub usage: Usage,
    /// Tools executing now, in start order; parallel and nested calls list each.
    pub tools: Vec<ToolActivity>,
    /// True while at least one executing tool is `wait`.
    pub waiting: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct JobMessageInfo {
    /// The `job_end` message id, including its sequence suffix when present.
    pub id: String,
    pub note: bool,
    pub is_error: bool,
    pub partial: bool,
    pub run_id: Option<String>,
    pub delivery: MessageDelivery,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub enum MessageDelivery {
    Held,
    Writing,
    Pending,
    Reserved,
    Delivered,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub enum Promotion {
    Async,
    Timer,
    Steer,
    Host,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, specta::Type)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum CommandExit {
    Exited { code: i32 },
    Signaled { signal: i32 },
    TimedOut { after_secs: f64 },
    Killed { by: Killer },
    Aborted,
    Interrupted,
}

/// How a script ended.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, specta::Type)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum ScriptExit {
    Returned,
    /// The script threw, or its result could not be recorded.
    Failed,
    TimedOut {
        after_secs: f64,
    },
    Killed {
        by: Killer,
    },
    Aborted,
    Interrupted,
}

impl ScriptExit {
    /// The `job_end` form: only how a script was stopped; a normal end is told by `is_error`.
    fn stopped(&self) -> Option<CommandExit> {
        match self {
            Self::Returned | Self::Failed => None,
            Self::TimedOut { after_secs } => Some(CommandExit::TimedOut {
                after_secs: *after_secs,
            }),
            Self::Killed { by } => Some(CommandExit::Killed { by: *by }),
            Self::Aborted => Some(CommandExit::Aborted),
            Self::Interrupted => Some(CommandExit::Interrupted),
        }
    }

    /// Reads [`ScriptExit::stopped`] back from a `job_end`.
    fn ended(stopped: Option<&CommandExit>, is_error: bool) -> Self {
        match stopped {
            Some(CommandExit::TimedOut { after_secs }) => Self::TimedOut {
                after_secs: *after_secs,
            },
            Some(CommandExit::Killed { by }) => Self::Killed { by: *by },
            Some(CommandExit::Aborted) => Self::Aborted,
            Some(CommandExit::Interrupted) => Self::Interrupted,
            _ if is_error => Self::Failed,
            _ => Self::Returned,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub enum Killer {
    Model,
    Host,
}

pub(crate) struct ChildRef {
    pub(crate) id: JobId,
    pub(crate) session_id: String,
    pub(crate) path: PathBuf,
    pub(crate) admitted: bool,
    pub(crate) team: Option<TeamRef>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Foreground,
    Promoted,
    /// The foreground waiter owns the result.
    Done,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Admission {
    Pending,
    Admitted,
    Never,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Delivery {
    /// A child message recorded before its row's admission commits; not journaled yet.
    Held,
    NotDeliverable,
    Pending,
    Reserved(DeliveryKey),
    Delivered,
}

struct JobMessage {
    is_error: bool,
    stopped: bool,
    partial: bool,
    run_id: Option<String>,
    note: bool,
    usage: Option<Usage>,
    value: Option<Value>,
    files: Vec<FileRecord>,
    /// `None` once delivered: the transcript holds it.
    text: Option<String>,
    delivery: Delivery,
}

impl JobMessage {
    fn command(text: String, is_error: bool, files: Vec<FileRecord>) -> Self {
        Self {
            is_error,
            stopped: false,
            partial: false,
            run_id: None,
            note: false,
            usage: None,
            value: None,
            files,
            text: Some(text),
            delivery: Delivery::NotDeliverable,
        }
    }

    fn to_job_end_entry(&self, msg: MessageRef) -> Entry {
        Entry::JobEnd {
            base: journal::base(),
            job_id: msg.to_string(),
            text: self.text.clone().unwrap_or_default(),
            is_error: self.is_error,
            partial: self.partial,
            run_id: self.run_id.clone(),
            note: self.note,
            exit: self.stopped.then_some(CommandExit::Aborted),
            usage: self.usage.clone(),
            value: self.value.clone(),
            files: Vec::new(),
        }
    }
}

/// The lifecycle command and script rows share: foreground, promotion, end and close.
struct BgRun {
    /// The display label supplied by the tool.
    label: String,
    tool: String,
    call_id: String,
    started_at: i64,
    artifact: u64,
    promotion: Option<Promotion>,
    promoted_at: Option<i64>,
    ended_at: Option<i64>,
    mode: Mode,
    phase: Phase,
    /// `None` for replayed rows and once closed.
    control: Option<Arc<JobControl>>,
    task: Option<JoinHandle<()>>,
}

impl BgRun {
    fn replayed(
        label: String,
        tool: String,
        call_id: String,
        started_at: i64,
        artifact: u64,
    ) -> Self {
        Self {
            label,
            tool,
            call_id,
            started_at,
            artifact,
            promotion: None,
            promoted_at: None,
            ended_at: None,
            mode: Mode::Promoted,
            phase: Phase::Closed,
            control: None,
            task: None,
        }
    }
}

struct ScriptRun {
    bg: BgRun,
    exit: Option<ScriptExit>,
    /// Absent for replayed or closed rows.
    output: Option<Arc<OutputState>>,
}

/// A new foreground command or script row.
struct Register {
    label: String,
    tool: String,
    call_id: String,
    started_at: i64,
    artifact: u64,
    control: Arc<JobControl>,
}

/// `Child` is boxed: a `ChildRun` is over twice a `CommandRun`, and most rows are commands.
enum Kind {
    Command(CommandRun),
    Script(ScriptRun),
    Child(Box<ChildRun>),
}

impl Kind {
    /// The command or script lifecycle; `None` for children.
    fn bg(&self) -> Option<&BgRun> {
        match self {
            Kind::Command(run) => Some(&run.bg),
            Kind::Script(run) => Some(&run.bg),
            Kind::Child(_) => None,
        }
    }

    fn bg_mut(&mut self) -> Option<&mut BgRun> {
        match self {
            Kind::Command(run) => Some(&mut run.bg),
            Kind::Script(run) => Some(&mut run.bg),
            Kind::Child(_) => None,
        }
    }
}

enum OutputKey<'a> {
    Call(&'a str),
    Job(JobId),
}

struct Job {
    kind: Kind,
    admission: Admission,
    messages: BTreeMap<u32, JobMessage>,
}

impl Job {
    fn view(&self, id: JobId) -> JobInfo {
        let last = match &self.kind {
            Kind::Command(_) | Kind::Script(_) => {
                self.messages.last_key_value().map(|(_, message)| message)
            }
            Kind::Child(_) => self.messages.values().rev().find(|message| !message.note),
        };
        let ended_status = || match last {
            Some(message) if !message.is_error => JobStatus::Finished,
            _ => JobStatus::Failed,
        };
        let bg_status = |bg: &BgRun| match bg.phase {
            Phase::Retained => JobStatus::HelpersRunning,
            // Also an unreconciled row replayed from a closed session.
            _ if last.is_none() => JobStatus::Running,
            _ => ended_status(),
        };
        let (status, kind) = match &self.kind {
            Kind::Command(CommandRun { bg, cwd, exit, .. }) => (
                bg_status(bg),
                JobKind::Command {
                    command: bg.label.clone(),
                    tool: bg.tool.clone(),
                    cwd: cwd.clone(),
                    promotion: bg.promotion,
                    promoted_at: bg.promoted_at,
                    ended_at: bg.ended_at,
                    exit: exit.clone(),
                    artifact: bg.artifact,
                },
            ),
            Kind::Script(ScriptRun { bg, exit, .. }) => (
                bg_status(bg),
                JobKind::Script {
                    label: bg.label.clone(),
                    promotion: bg.promotion,
                    promoted_at: bg.promoted_at,
                    ended_at: bg.ended_at,
                    exit: exit.clone(),
                    artifact: bg.artifact,
                },
            ),
            Kind::Child(run) => {
                let (idle_status, idle_stopped) = match run.last_idle_outcome {
                    Some((is_error, stopped)) => (
                        if is_error {
                            JobStatus::Failed
                        } else {
                            JobStatus::Finished
                        },
                        stopped,
                    ),
                    None => (ended_status(), last.is_some_and(|message| message.stopped)),
                };
                (
                    match run.phase {
                        ChildPhase::Queued => JobStatus::Queued,
                        ChildPhase::Running => JobStatus::Running,
                        ChildPhase::Idle => idle_status,
                    },
                    JobKind::Child {
                        session_id: run.session_id.clone(),
                        path: run.path.clone(),
                        depth: run.depth,
                        agent: run.agent.clone(),
                        model: run.model.clone(),
                        team: run.team.clone(),
                        resident: run.resident,
                        progress: run.progress.clone().map(Box::new),
                        unread_mail: run.unread_mail,
                        tree_usage: run.tree_usage.clone(),
                        stopped: run.phase == ChildPhase::Idle && idle_stopped,
                    },
                )
            }
        };
        let (call_id, started_at) = match &self.kind {
            Kind::Command(CommandRun { bg, .. }) | Kind::Script(ScriptRun { bg, .. }) => {
                (Some(bg.call_id.clone()), bg.started_at)
            }
            Kind::Child(run) => (run.call_id.clone(), run.started_at),
        };
        JobInfo {
            id: id.to_string(),
            status,
            call_id,
            started_at,
            kind,
            messages: self
                .messages
                .iter()
                .map(|(seq, message)| JobMessageInfo {
                    id: MessageRef { job: id, seq: *seq }.to_string(),
                    note: message.note,
                    is_error: message.is_error,
                    partial: message.partial,
                    run_id: message.run_id.clone(),
                    delivery: match message.delivery {
                        Delivery::Held => MessageDelivery::Held,
                        Delivery::NotDeliverable => MessageDelivery::Writing,
                        Delivery::Pending => MessageDelivery::Pending,
                        Delivery::Reserved(_) => MessageDelivery::Reserved,
                        Delivery::Delivered => MessageDelivery::Delivered,
                    },
                })
                .collect(),
        }
    }

    /// Releases a stored message after its journal attempt and admission.
    fn release_message(&mut self, seq: u32) -> bool {
        if self.admission == Admission::Admitted
            && let Some(message) = self.messages.get_mut(&seq)
            && message.delivery == Delivery::NotDeliverable
        {
            message.delivery = Delivery::Pending;
            true
        } else {
            false
        }
    }
}

#[derive(Default)]
struct State {
    jobs: BTreeMap<JobId, Job>,
    mail: VecDeque<QueuedMessage>,
    next_bg: u64,
    next_agent: u64,
    next_team: u64,
    admissions: HashMap<ToolInvocationId, JobStarted>,
    shut_down: bool,
    /// The listed rows as last sent to the session's events.
    announced: BTreeMap<JobId, JobInfo>,
}

/// One per session; forks get their own. Nothing awaits while `state` is locked.
pub struct JobRegistry {
    session_id: String,
    state: Mutex<State>,
    changed: watch::Sender<u64>,
    events: broadcast::Sender<Arc<SessionEvent>>,
    host: OnceLock<Weak<dyn JobHost>>,
    /// Serializes `JobHost::mail_changed` calls; never held with `state`.
    mail_notify: Mutex<()>,
    sessions: Arc<SessionTable>,
}

/// A command's first line, cut at 120 characters.
pub(crate) fn headline(command: &str) -> &str {
    let line = command.lines().next().unwrap_or("");
    line.char_indices()
        .nth(120)
        .map_or(line, |(end, _)| &line[..end])
}

pub(crate) struct ReservedMessage {
    pub(crate) msg: MessageRef,
    pub(crate) label: String,
    pub(crate) text: String,
    pub(crate) is_error: bool,
    pub(crate) value: Option<Value>,
    pub(crate) files: Vec<FileRecord>,
}

/// Adds file records to the message that delivers these results.
pub(crate) fn add_result_files(details: &mut Value, results: &[ReservedMessage]) {
    let files: Vec<_> = results.iter().flat_map(|result| &result.files).collect();
    if !files.is_empty() {
        details["files"] = serde_json::json!(files);
    }
}

/// Journal metadata reserved for one result; settled only after its append completes.
#[derive(Default)]
pub(crate) struct Receipts {
    pub start: Option<Entry>,
    pub admitted_jobs: Vec<String>,
    pub delivered_jobs: Vec<String>,
    pub submission_id: Option<String>,
    key: Option<DeliveryKey>,
    admitted: Vec<JobId>,
}

/// Renders reserved messages as `[{row}] {label}\n{text}`, joined by blank lines.
pub(crate) fn render_results(results: &[ReservedMessage]) -> String {
    results
        .iter()
        .map(|r| format!("[{}] {}\n{}", r.msg.job, r.label, r.text))
        .collect::<Vec<_>>()
        .join("\n\n")
}

struct Replayed {
    jobs: BTreeMap<JobId, Job>,
    next_bg: u64,
    next_agent: u64,
    next_team: u64,
    unended: Vec<JobId>,
}

fn interrupted_script_files(entries: &[SeqEntry], session_id: &str, id: JobId) -> Vec<FileRecord> {
    let Some((start, call_id)) = entries
        .iter()
        .enumerate()
        .rev()
        .find_map(|(at, seq)| match &*seq.entry {
            Entry::JobStart {
                session_id: owner,
                job_id,
                call_id,
                ..
            } if owner == session_id && JobId::parse(job_id) == Some(id) => Some((at, call_id)),
            _ => None,
        })
    else {
        return Vec::new();
    };
    // Preserve access order so a later write or read can supersede an earlier hash.
    entries[start + 1..]
        .iter()
        .flat_map(|seq| match &*seq.entry {
            Entry::NestedToolCall {
                root_call_id,
                details,
                ..
            } if root_call_id == call_id => file_records_in(details.as_ref()),
            _ => Vec::new(),
        })
        .collect()
}

/// Rebuilds listed jobs from the journal without opening a session.
/// Live-only residency and progress are not available in this view.
pub fn jobs_from_entries(header: &Header, entries: &[SeqEntry]) -> Vec<JobInfo> {
    replay(
        &header.id,
        header.spawn.as_ref().map_or(1, |spawn| spawn.depth + 1),
        entries,
    )
    .jobs
    .iter()
    .filter(|(_, job)| listed(job))
    .map(|(id, job)| job.view(*id))
    .collect()
}

fn replay(session_id: &str, child_depth: u32, entries: &[SeqEntry]) -> Replayed {
    let mut max_bg = 0;
    let mut max_agent = 0;
    let mut max_team = 0;
    let mut observe = |id: JobId| match id.ns {
        Namespace::Bg => max_bg = max_bg.max(id.n),
        Namespace::Agent => max_agent = max_agent.max(id.n),
    };
    let mut jobs = BTreeMap::new();
    let mut admitted = HashSet::new();
    let mut tool_spawned = HashSet::new();
    let mut delivered = HashSet::new();
    let mut ended = HashMap::new();
    for SeqEntry { entry, .. } in entries {
        match &**entry {
            Entry::JobStart {
                base,
                call_id,
                started_at,
                tool,
                cwd,
                promotion,
                session_id: owner,
                job_id,
                command,
                artifact,
                script,
            } => {
                let Some(id) = JobId::parse(job_id) else {
                    continue;
                };
                observe(id);
                if *owner == session_id {
                    let bg = BgRun {
                        promotion: *promotion,
                        promoted_at: promotion.and_then(|_| base.timestamp_ms()),
                        ..BgRun::replayed(
                            command.clone(),
                            tool.clone().unwrap_or_default(),
                            call_id.clone(),
                            *started_at,
                            *artifact,
                        )
                    };
                    jobs.insert(
                        id,
                        Job {
                            kind: if *script {
                                Kind::Script(ScriptRun {
                                    bg,
                                    exit: None,
                                    output: None,
                                })
                            } else {
                                Kind::Command(CommandRun {
                                    bg,
                                    cwd: cwd.clone().unwrap_or_default(),
                                    exit: None,
                                    live: None,
                                })
                            },
                            admission: Admission::Pending,
                            messages: BTreeMap::new(),
                        },
                    );
                }
            }
            Entry::ChildStart {
                base,
                session_id: owner,
                job_id,
                call_id,
                child_session_id,
                child_path,
                agent,
                model,
                team,
                ..
            } => {
                if let Some(n) = team
                    .as_ref()
                    .and_then(|team| team.id.strip_prefix("team_"))
                    .and_then(canonical)
                {
                    max_team = max_team.max(n);
                }
                let Some(id) = JobId::parse(job_id) else {
                    continue;
                };
                observe(id);
                if *owner == session_id {
                    if call_id.is_some() {
                        tool_spawned.insert(id);
                    } else {
                        admitted.insert(id);
                    }
                    jobs.insert(
                        id,
                        Job {
                            kind: Kind::Child(Box::new(ChildRun {
                                session_id: child_session_id.clone(),
                                call_id: call_id.clone(),
                                depth: child_depth,
                                started_at: base.timestamp_ms().unwrap_or_default(),
                                path: child_path.clone(),
                                agent: agent.clone(),
                                model: model.clone(),
                                phase: ChildPhase::Idle,
                                resident: false,
                                progress: None,
                                unread_mail: 0,
                                tree_usage: Usage::default(),
                                team: team.clone(),
                                last_idle_outcome: None,
                            })),
                            admission: Admission::Pending,
                            messages: BTreeMap::new(),
                        },
                    );
                }
            }
            other if other.job_receipts().is_some() => {
                let (admitted_jobs, delivered_jobs) = other.job_receipts().unwrap();
                for id in admitted_jobs.iter().filter_map(|j| JobId::parse(j)) {
                    observe(id);
                    admitted.insert(id);
                }
                for msg in delivered_jobs.iter().filter_map(|j| MessageRef::parse(j)) {
                    observe(msg.job);
                    delivered.insert(msg);
                }
            }
            Entry::JobEnd {
                base,
                exit,
                job_id,
                text,
                is_error,
                partial,
                run_id,
                note,
                usage,
                value,
                files,
            } => {
                if let Some(msg) = MessageRef::parse(job_id) {
                    observe(msg.job);
                    ended.insert(
                        msg,
                        (
                            text,
                            *is_error,
                            *partial,
                            run_id,
                            *note,
                            exit,
                            base.timestamp_ms(),
                            usage,
                            value,
                            files,
                        ),
                    );
                }
            }
            _ => {}
        }
    }
    // Tool-spawned pending rows survive so a replay can adopt the same child.
    jobs.retain(|id, _| admitted.contains(id) || tool_spawned.contains(id));
    for (id, job) in &mut jobs {
        if admitted.contains(id) {
            job.admission = Admission::Admitted;
        }
    }
    for (msg, (text, is_error, partial, run_id, note, exit, ended_at, usage, value, files)) in ended
    {
        if let Some(job) = jobs.get_mut(&msg.job) {
            if job.kind.bg().is_some() && msg.seq != 1 {
                continue;
            }
            match &mut job.kind {
                Kind::Command(run) => run.exit = exit.clone(),
                Kind::Script(run) => run.exit = Some(ScriptExit::ended(exit.as_ref(), is_error)),
                Kind::Child(_) => {}
            }
            if let Some(bg) = job.kind.bg_mut() {
                bg.ended_at = ended_at;
            }
            let was_delivered = delivered.contains(&msg);
            let stopped = matches!(
                exit,
                Some(CommandExit::Aborted | CommandExit::Killed { .. } | CommandExit::Interrupted)
            );
            job.messages.insert(
                msg.seq,
                JobMessage {
                    is_error,
                    stopped,
                    partial,
                    run_id: run_id.clone(),
                    note,
                    usage: usage.clone(),
                    value: value.clone(),
                    files: if was_delivered {
                        Vec::new()
                    } else {
                        files.clone()
                    },
                    text: (!was_delivered).then(|| text.clone()),
                    delivery: if was_delivered {
                        Delivery::Delivered
                    } else {
                        Delivery::Pending
                    },
                },
            );
        }
    }
    let unended = jobs
        .iter()
        .filter(|(_, job)| job.kind.bg().is_some() && !job.messages.contains_key(&1))
        .map(|(id, _)| *id)
        .collect();
    Replayed {
        jobs,
        next_bg: max_bg + 1,
        next_agent: max_agent + 1,
        next_team: max_team + 1,
        unended,
    }
}

impl JobRegistry {
    /// Reserves the metadata carried by a message before its atomic append.
    pub(crate) fn receipts(&self, origin: &MessageOrigin) -> Receipts {
        let (key, started) = match origin {
            MessageOrigin::Input(Some(id)) => (Some(DeliveryKey::Input(id.clone())), None),
            MessageOrigin::Input(None) | MessageOrigin::Run => (None, None),
            // A tool reserves during its execution, which has finished by now.
            MessageOrigin::Tool(invocation) => (
                Some(DeliveryKey::Invocation(*invocation)),
                self.take_start(*invocation),
            ),
        };
        let delivered_jobs = key
            .as_ref()
            .map(|key| self.reserved_ids(key))
            .unwrap_or_default();
        // With nothing reserved, `settle` need not scan for the key again, and an input
        // keeps its own submission id.
        let key = key.filter(|_| !delivered_jobs.is_empty());
        let submission_id = match origin {
            MessageOrigin::Input(Some(id)) if key.is_none() => Some(id.clone()),
            _ => None,
        };
        let admitted = started
            .as_ref()
            .filter(|started| started.admits)
            .map(|started| started.ids.clone())
            .unwrap_or_default();
        Receipts {
            start: started.and_then(|started| started.entry),
            admitted_jobs: admitted.iter().map(ToString::to_string).collect(),
            delivered_jobs,
            submission_id,
            key,
            admitted,
        }
    }

    /// Settles receipts after their message append, awaiting any newly due `job_end`.
    pub(crate) async fn settle(&self, receipts: Receipts, committed: bool) {
        if committed {
            if let Some(key) = &receipts.key {
                self.commit(key);
            }
            for id in receipts.admitted {
                match id.ns {
                    Namespace::Agent => self.admit_child(id).await,
                    Namespace::Bg => {
                        if let Some((text, is_error, exit, files)) = self.admitted(id) {
                            self.command_done(id, text, is_error, exit, files).await;
                        }
                    }
                }
            }
        } else {
            if let Some(key) = &receipts.key {
                self.release(key);
            }
            for id in receipts.admitted {
                self.admission_failed(id);
            }
        }
    }

    pub(crate) fn delivery_message(&self) -> Option<QueuedMessage> {
        if !self.pending_message() {
            return None;
        }
        let id = format!("delivery-{}", uuid::Uuid::now_v7());
        let results = self.reserve(DeliveryKey::Input(id.clone()));
        if results.is_empty() {
            return None;
        }
        let jobs: Vec<String> = results.iter().map(|r| r.msg.to_string()).collect();
        let text = format!("Background job results:\n\n{}", render_results(&results));
        let mut details = serde_json::json!({ "jobs": jobs });
        add_result_files(&mut details, &results);
        Some(QueuedMessage {
            message: AgentMessage::Custom(CustomMessage {
                custom_type: JOB_RESULT.into(),
                content: vec![UserBlock::Text { text }],
                display: true,
                details: Some(details),
                timestamp: axo_ai::now_ms(),
            }),
            id: Some(id),
        })
    }

    pub(crate) fn reserve_for(&self, invocation: ToolInvocationId) -> Vec<ReservedMessage> {
        self.reserve(DeliveryKey::Invocation(invocation))
    }

    /// Ends interrupted jobs without starting delivery during session open.
    pub(crate) async fn reconcile(
        &self,
        unfinished: Vec<JobId>,
        entries: &[SeqEntry],
        artifacts: &Artifacts,
        host: &dyn JobHost,
    ) -> Result<(), Error> {
        for id in unfinished {
            let Some((job, _)) = self.get(id) else {
                continue;
            };
            let (text, files) = match job.kind {
                JobKind::Script { artifact, .. } => (
                    format!(
                        "Script was interrupted when the session closed; it may have partially run. Output so far: artifact://{artifact}"
                    ),
                    interrupted_script_files(entries, &self.session_id, id),
                ),
                JobKind::Command { artifact, .. } => (
                    if artifacts.find(artifact).is_some() {
                        format!(
                            "Command was interrupted when the session closed; it may have partially run. Output so far: artifact://{artifact}"
                        )
                    } else {
                        "Command was interrupted when the session closed; it may have partially run. Its output is unavailable.".to_owned()
                    },
                    Vec::new(),
                ),
                JobKind::Child { .. } => continue,
            };
            let base = journal::base();
            let ended_at = base.timestamp_ms();
            host.journal(Entry::JobEnd {
                base,
                job_id: id.to_string(),
                text: text.clone(),
                is_error: true,
                partial: false,
                run_id: None,
                note: false,
                exit: Some(CommandExit::Interrupted),
                usage: None,
                value: None,
                files: files.clone(),
            })
            .await?;
            self.recovered_end(id, text, ended_at, files);
        }
        Ok(())
    }

    /// Rebuilds from every raw entry, returning admitted unfinished commands and scripts for reconciliation.
    pub(crate) fn new(
        session_id: String,
        child_depth: u32,
        entries: &[SeqEntry],
        sessions: Arc<SessionTable>,
        events: broadcast::Sender<Arc<SessionEvent>>,
    ) -> (Arc<Self>, Vec<JobId>) {
        let Replayed {
            jobs,
            next_bg,
            next_agent,
            next_team,
            unended,
        } = replay(&session_id, child_depth, entries);
        let announced = jobs
            .iter()
            .filter(|(_, job)| listed(job))
            .map(|(id, job)| (*id, job.view(*id)))
            .collect();
        let registry = Arc::new(Self {
            session_id,
            state: Mutex::new(State {
                jobs,
                next_bg,
                next_agent,
                next_team,
                announced,
                ..State::default()
            }),
            changed: watch::Sender::new(0),
            events,
            host: OnceLock::new(),
            mail_notify: Mutex::new(()),
            sessions,
        });
        (registry, unended)
    }

    pub(crate) fn attach(&self, host: Weak<dyn JobHost>) {
        let _ = self.host.set(host);
    }

    /// Bumped on every state change.
    pub(crate) fn subscribe(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn host(&self) -> Option<Arc<dyn JobHost>> {
        self.host.get().and_then(Weak::upgrade)
    }

    /// Sends a `Job` event for each listed row that appeared or changed and `JobGone` for
    /// each that left the list, under the lock so events keep the registry's order. Never
    /// call with `state` locked.
    fn bump(&self) {
        let mut state = self.lock();
        let State {
            jobs, announced, ..
        } = &mut *state;
        // ponytail: rebuilds every listed row's view per change (O(rows)); track dirty row ids in State if sessions keep hundreds of rows.
        for (id, job) in jobs.iter().filter(|(_, job)| listed(job)) {
            let info = job.view(*id);
            if announced.get(id) != Some(&info) {
                announced.insert(*id, info.clone());
                let _ = self.events.send(Arc::new(SessionEvent::Job(info)));
            }
        }
        announced.retain(|id, _| {
            let keep = jobs.get(id).is_some_and(listed);
            if !keep {
                let _ = self
                    .events
                    .send(Arc::new(SessionEvent::JobGone { id: id.to_string() }));
            }
            keep
        });
        self.changed.send_modify(|n| *n = n.wrapping_add(1));
    }

    /// The listed rows as last announced, with `f` run under the same lock: a
    /// subscription taken in `f` receives exactly the changes after these rows.
    pub(crate) fn announced_with<R>(&self, f: impl FnOnce() -> R) -> (Vec<JobInfo>, R) {
        let state = self.lock();
        let r = f();
        (state.announced.values().cloned().collect(), r)
    }

    fn results_ready(&self) {
        if let Some(host) = self.host() {
            host.results_ready();
        }
    }

    /// A newly started foreground command.
    fn register_command(&self, request: Register, cwd: PathBuf, live: LiveCommand) -> JobId {
        self.register(request, |bg| {
            Kind::Command(CommandRun {
                bg,
                cwd,
                exit: None,
                live: Some(live),
            })
        })
    }

    /// A newly started foreground script.
    fn register_script(&self, request: Register, path: PathBuf) -> (JobId, Arc<OutputState>) {
        let output = OutputState::new_merged(path);
        let id = self.register(request, |bg| {
            Kind::Script(ScriptRun {
                bg,
                exit: None,
                output: Some(output.clone()),
            })
        });
        (id, output)
    }

    fn register(&self, request: Register, kind: impl FnOnce(BgRun) -> Kind) -> JobId {
        let Register {
            label,
            tool,
            call_id,
            started_at,
            artifact,
            control,
        } = request;
        let mut state = self.lock();
        let id = JobId {
            ns: Namespace::Bg,
            n: state.next_bg,
        };
        state.next_bg += 1;
        if state.shut_down {
            control.stop(Stop::Shutdown);
        }
        state.jobs.insert(
            id,
            Job {
                kind: kind(BgRun {
                    mode: Mode::Foreground,
                    phase: Phase::Running,
                    control: Some(control),
                    ..BgRun::replayed(label, tool, call_id, started_at, artifact)
                }),
                admission: Admission::Pending,
                messages: BTreeMap::new(),
            },
        );
        drop(state);
        self.bump();
        id
    }

    fn set_task(&self, id: JobId, task: JoinHandle<()>) {
        if let Some(bg) = self
            .lock()
            .jobs
            .get_mut(&id)
            .and_then(|job| job.kind.bg_mut())
            && bg.phase != Phase::Closed
        {
            bg.task = Some(task);
        }
    }

    /// `None` for children.
    fn start_entry(&self, id: JobId, kind: &mut Kind, call_id: &str) -> Option<Entry> {
        let base = journal::base();
        let (cwd, script) = match kind {
            Kind::Command(run) => (Some(run.cwd.clone()), false),
            Kind::Script(_) => (None, true),
            Kind::Child(_) => return None,
        };
        let bg = kind.bg_mut()?;
        if bg.promotion.is_some() {
            bg.promoted_at = base.timestamp_ms();
        }
        Some(Entry::JobStart {
            base,
            session_id: self.session_id.clone(),
            job_id: id.to_string(),
            call_id: call_id.to_owned(),
            command: bg.label.clone(),
            artifact: bg.artifact,
            started_at: bg.started_at,
            tool: Some(bg.tool.clone()),
            cwd,
            promotion: bg.promotion,
            script,
        })
    }

    /// The tool result's atomic batch writes both the start and admission receipt.
    fn promote(
        &self,
        id: JobId,
        invocation: ToolInvocationId,
        call_id: &str,
        cause: Promotion,
    ) -> bool {
        let promoted = {
            let mut state = self.lock();
            let Some(job) = state.jobs.get_mut(&id) else {
                return false;
            };
            match job.kind.bg_mut() {
                Some(bg) if bg.mode == Mode::Foreground => {
                    bg.mode = Mode::Promoted;
                    bg.promotion = Some(cause);
                    let entry = self.start_entry(id, &mut job.kind, call_id);
                    state.admissions.insert(
                        invocation,
                        JobStarted {
                            ids: vec![id],
                            admits: true,
                            entry,
                        },
                    );
                    true
                }
                _ => false,
            }
        };
        if promoted {
            self.bump();
        }
        promoted
    }

    /// A retained foreground command reserves its name without admitting its result.
    fn retain_on_commit(&self, invocation: ToolInvocationId, id: JobId, call_id: &str) {
        let mut state = self.lock();
        let Some(entry) = state
            .jobs
            .get_mut(&id)
            .and_then(|job| self.start_entry(id, &mut job.kind, call_id))
        else {
            return;
        };
        state.admissions.insert(
            invocation,
            JobStarted {
                ids: vec![id],
                admits: false,
                entry: Some(entry),
            },
        );
    }

    /// Fixes who owns the result before it is rendered; true if already promoted.
    fn finishing(&self, id: JobId) -> bool {
        let mut state = self.lock();
        let Some(bg) = state.jobs.get_mut(&id).and_then(|job| job.kind.bg_mut()) else {
            return false;
        };
        match bg.mode {
            Mode::Foreground => {
                bg.mode = Mode::Done;
                drop(state);
                self.bump();
                false
            }
            Mode::Promoted => true,
            Mode::Done => false,
        }
    }

    /// Whichever arrives second (result or admission) journals the end.
    async fn command_done(
        &self,
        id: JobId,
        text: String,
        is_error: bool,
        exit: Option<CommandExit>,
        files: Vec<FileRecord>,
    ) {
        let (end, ready) = {
            let mut state = self.lock();
            let shut_down = state.shut_down;
            let Some(job) = state.jobs.get_mut(&id) else {
                return;
            };
            match &mut job.kind {
                Kind::Command(run) => run.exit = exit.clone(),
                Kind::Script(run) => run.exit = Some(ScriptExit::ended(exit.as_ref(), is_error)),
                Kind::Child(_) => return,
            }
            let Some(bg) = job.kind.bg_mut() else { return };
            let mut base = journal::base();
            if let Some(ended_at) = bg.ended_at {
                base.timestamp = jiff::Timestamp::from_millisecond(ended_at)
                    .expect("recorded command timestamp")
                    .strftime(crate::store::TIMESTAMP_FORMAT)
                    .to_string();
            } else {
                bg.ended_at = base.timestamp_ms();
            }
            let end =
                (!shut_down && bg.mode == Mode::Promoted && job.admission == Admission::Admitted)
                    .then(|| Entry::JobEnd {
                        base,
                        job_id: id.to_string(),
                        text: text.clone(),
                        is_error,
                        partial: false,
                        run_id: None,
                        note: false,
                        exit,
                        usage: None,
                        value: None,
                        files: files.clone(),
                    });
            job.messages
                .insert(1, JobMessage::command(text, is_error, files));
            (end, shut_down && job.release_message(1))
        };
        self.bump();
        if ready {
            self.results_ready();
        }
        let Some(entry) = end else { return };
        if !self.lock().shut_down {
            match self.host() {
                Some(host) => {
                    if let Err(err) = host.journal(entry).await {
                        tracing::error!("cannot journal the end of {id}: {err}");
                    }
                }
                None => tracing::error!("cannot journal the end of {id}: session gone"),
            }
        }
        let ready = self
            .lock()
            .jobs
            .get_mut(&id)
            .is_some_and(|job| job.release_message(1));
        self.bump();
        if ready {
            self.results_ready();
        }
    }

    /// Already journaled; opening never starts delivery.
    fn recovered_end(
        &self,
        id: JobId,
        text: String,
        ended_at: Option<i64>,
        files: Vec<FileRecord>,
    ) {
        if let Some(job) = self.lock().jobs.get_mut(&id) {
            match &mut job.kind {
                Kind::Command(run) => run.exit = Some(CommandExit::Interrupted),
                Kind::Script(run) => run.exit = Some(ScriptExit::Interrupted),
                Kind::Child(_) => {}
            }
            if let Some(bg) = job.kind.bg_mut() {
                bg.ended_at = ended_at;
                bg.phase = Phase::Closed;
            }
            job.messages
                .insert(1, JobMessage::command(text, true, files));
            job.release_message(1);
        }
        self.bump();
    }

    fn retained(&self, id: JobId) {
        if let Some(bg) = self
            .lock()
            .jobs
            .get_mut(&id)
            .and_then(|job| job.kind.bg_mut())
        {
            bg.phase = Phase::Retained;
        }
        self.bump();
    }

    /// A never-promoted command or script leaves no state after it closes.
    fn closed(&self, id: JobId) {
        let mut state = self.lock();
        let Some(job) = state.jobs.get_mut(&id) else {
            return;
        };
        if let Kind::Script(run) = &mut job.kind
            && let Some(output) = run.output.take()
        {
            output.progress.send_modify(|p| p.done = true);
        }
        let Some(bg) = job.kind.bg_mut() else {
            return;
        };
        bg.phase = Phase::Closed;
        bg.control = None;
        bg.task = None;
        if bg.mode != Mode::Promoted {
            state.jobs.remove(&id);
        }
        drop(state);
        self.bump();
    }

    fn stop(&self, id: JobId, reason: Stop) -> bool {
        let state = self.lock();
        match state.jobs.get(&id).and_then(|job| job.kind.bg()) {
            Some(BgRun {
                phase: Phase::Running | Phase::Retained,
                control: Some(control),
                ..
            }) => {
                control.stop(reason);
                true
            }
            _ => false,
        }
    }

    /// Stops a listed command, a script or the current run of a live child.
    pub(crate) fn kill(&self, id: JobId, by: Killer) -> bool {
        let child_id = {
            let state = self.lock();
            let Some(job) = state.jobs.get(&id).filter(|job| listed(job)) else {
                return false;
            };
            match (&job.kind, job.kind.bg()) {
                (
                    _,
                    Some(BgRun {
                        phase: Phase::Running | Phase::Retained,
                        control: Some(control),
                        ..
                    }),
                ) => {
                    control.stop(Stop::Killed(by));
                    return true;
                }
                (Kind::Child(run), _) if run.phase != ChildPhase::Idle => run.session_id.clone(),
                _ => return false,
            }
        };
        if let Some(session) = self.sessions.live(&child_id) {
            session.abort();
            true
        } else {
            false
        }
    }

    /// Stops every active member of `team_id`. Returns `None` if no listed child belongs to
    /// `team_id`, otherwise `Some(count)` of members signaled to stop.
    pub(crate) fn kill_team(&self, team_id: &str) -> Option<usize> {
        let (found, active_ids) = {
            let state = self.lock();
            let mut found = false;
            let mut active = Vec::new();
            for job in state.jobs.values().filter(|job| listed(job)) {
                if let Kind::Child(run) = &job.kind
                    && run.team.as_ref().is_some_and(|team| team.id == team_id)
                {
                    found = true;
                    if run.phase != ChildPhase::Idle {
                        active.push(run.session_id.clone());
                    }
                }
            }
            (found, active)
        };
        if !found {
            return None;
        }
        let mut stopped = 0usize;
        for child_id in active_ids {
            if let Some(session) = self.sessions.live(&child_id) {
                session.abort();
                stopped += 1;
            }
        }
        Some(stopped)
    }

    fn take_start(&self, invocation: ToolInvocationId) -> Option<JobStarted> {
        self.lock().admissions.remove(&invocation)
    }

    /// Commits admission, returning an already-ended background result for `command_done`.
    fn admitted(&self, id: JobId) -> Option<(String, bool, Option<CommandExit>, Vec<FileRecord>)> {
        let (end, ready) = {
            let mut state = self.lock();
            let shut_down = state.shut_down;
            let job = state.jobs.get_mut(&id)?;
            if job.admission == Admission::Never {
                return None;
            }
            job.admission = Admission::Admitted;
            let end = job
                .messages
                .get(&1)
                .filter(|_| job.kind.bg().is_some_and(|bg| bg.mode == Mode::Promoted) && !shut_down)
                .map(|result| {
                    let exit = match &job.kind {
                        Kind::Command(run) => run.exit.clone(),
                        Kind::Script(run) => run.exit.as_ref().and_then(ScriptExit::stopped),
                        Kind::Child(_) => None,
                    };
                    (
                        result.text.clone().unwrap_or_default(),
                        result.is_error,
                        exit,
                        result.files.clone(),
                    )
                });
            (end, shut_down && job.release_message(1))
        };
        self.bump();
        if ready {
            self.results_ready();
        }
        end
    }

    fn admission_failed(&self, id: JobId) {
        let mut state = self.lock();
        state
            .admissions
            .retain(|_, admission| !admission.ids.contains(&id));
        let child = fail_admission(&mut state, id);
        drop(state);
        if let Some(session) = child.and_then(|id| self.sessions.live(&id)) {
            session.abort();
        }
        self.bump();
    }

    /// Reserves pending messages in row and sequence order.
    fn reserve(&self, key: DeliveryKey) -> Vec<ReservedMessage> {
        let mut state = self.lock();
        let mut reserved = Vec::new();
        for (id, job) in &mut state.jobs {
            for (seq, message) in &mut job.messages {
                if message.delivery != Delivery::Pending {
                    continue;
                }
                let Some(text) = message.text.as_deref() else {
                    continue;
                };
                let label = match &job.kind {
                    Kind::Command(CommandRun { bg, .. }) | Kind::Script(ScriptRun { bg, .. }) => {
                        headline(&bg.label).to_owned()
                    }
                    Kind::Child(run) => {
                        let name = match &run.team {
                            Some(team) => format!("{} of {}", team.member, team.id),
                            None => run.agent.as_deref().unwrap_or("subagent").to_owned(),
                        };
                        let mut label = if message.note {
                            format!("message from {name}")
                        } else {
                            name
                        };
                        if !message.note && message.partial {
                            if let Some(limit) = run
                                .progress
                                .as_ref()
                                .map(|progress| progress.max_turns)
                                .filter(|&limit| limit > 0)
                            {
                                label.push_str(&format!(
                                    " (paused at {limit}-turn limit; context intact, use `send` to continue)"
                                ));
                            } else {
                                label.push_str(
                                    " (paused at turn limit; context intact, use `send` to continue)",
                                );
                            }
                        }
                        label
                    }
                };
                let text = match &job.kind {
                    Kind::Command(_) | Kind::Script(_) => escape_wrappers(text).into_owned(),
                    Kind::Child(_) => escape_wrappers(&child::capped(text, *id)).into_owned(),
                };
                message.delivery = Delivery::Reserved(key.clone());
                reserved.push(ReservedMessage {
                    msg: MessageRef {
                        job: *id,
                        seq: *seq,
                    },
                    label,
                    text,
                    is_error: message.is_error,
                    value: message.value.clone(),
                    files: message.files.clone(),
                });
            }
        }
        drop(state);
        if !reserved.is_empty() {
            self.bump();
        }
        reserved
    }

    fn reserved_ids(&self, key: &DeliveryKey) -> Vec<String> {
        self.lock().jobs.iter().flat_map(|(id, job)| {
            job.messages.iter()
                .filter(|(_, message)| matches!(&message.delivery, Delivery::Reserved(k) if k == key))
                .map(move |(seq, _)| MessageRef { job: *id, seq: *seq }.to_string())
        }).collect()
    }

    fn move_reserved(&self, matches: impl Fn(&DeliveryKey) -> bool, to: Delivery) {
        let mut changed = false;
        for job in self.lock().jobs.values_mut() {
            for message in job.messages.values_mut() {
                if matches!(&message.delivery, Delivery::Reserved(key) if matches(key)) {
                    message.delivery = to.clone();
                    if to == Delivery::Delivered {
                        message.text = None;
                        message.files = Vec::new();
                    }
                    changed = true;
                }
            }
        }
        if changed {
            self.bump();
        }
    }

    fn commit(&self, key: &DeliveryKey) {
        self.move_reserved(|reserved| reserved == key, Delivery::Delivered);
    }
    fn release(&self, key: &DeliveryKey) {
        self.move_reserved(|reserved| reserved == key, Delivery::Pending);
    }

    /// At settle, return reservations and drop admissions whose receipt was never written.
    /// Check invocation liveness under the registry lock: new nested calls mark themselves
    /// active before they can add a reservation or admission here.
    pub(crate) fn release_uncommitted(&self, active_nested: impl Fn(ToolInvocationId) -> bool) {
        let mut state = self.lock();
        let mut dropped = Vec::new();
        state.admissions.retain(|invocation, admission| {
            if active_nested(*invocation) {
                return true;
            }
            if admission.admits {
                dropped.append(&mut admission.ids);
            }
            false
        });
        let children: Vec<String> = dropped
            .iter()
            .filter_map(|&id| fail_admission(&mut state, id))
            .collect();
        drop(state);
        for id in children {
            if let Some(session) = self.sessions.live(&id) {
                session.abort();
            }
        }
        if !dropped.is_empty() {
            self.bump();
        }
        self.move_reserved(
            |key| match key {
                DeliveryKey::Invocation(invocation) => !active_nested(*invocation),
                DeliveryKey::Input(_) => true,
            },
            Delivery::Pending,
        );
    }

    /// Queues a saved teammate message; the next turn boundary, run start or `wait` takes it.
    pub(crate) fn post_mail(&self, message: QueuedMessage) {
        self.lock().mail.push_back(message);
        self.bump();
        self.mail_changed();
    }

    pub(crate) fn restore_mail(&self, messages: Vec<QueuedMessage>) {
        if messages.is_empty() {
            return;
        }
        {
            let mut state = self.lock();
            for message in messages.into_iter().rev() {
                state.mail.push_front(message);
            }
        }
        self.bump();
        self.mail_changed();
    }

    pub(crate) fn take_mail(&self) -> Vec<QueuedMessage> {
        let messages: Vec<_> = self.lock().mail.drain(..).collect();
        if !messages.is_empty() {
            self.bump();
            self.mail_changed();
        }
        messages
    }

    /// Reports the current mail count to the host. Each call re-reads the count under
    /// `mail_notify`, so whichever concurrent post/take notifies last sends the final count.
    fn mail_changed(&self) {
        let Some(host) = self.host() else { return };
        let _order = self
            .mail_notify
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let unread = u32::try_from(self.lock().mail.len()).unwrap_or(u32::MAX);
        host.mail_changed(unread);
    }

    /// Ids of the queued mail messages.
    pub(crate) fn mail_ids(&self) -> Vec<String> {
        self.lock()
            .mail
            .iter()
            .filter_map(|m| m.id.clone())
            .collect()
    }

    pub(crate) fn has_mail(&self) -> bool {
        !self.lock().mail.is_empty()
    }

    pub(crate) fn has_pending(&self) -> bool {
        let state = self.lock();
        !state.mail.is_empty()
            || state.jobs.values().any(|job| {
                job.messages
                    .values()
                    .any(|message| message.delivery == Delivery::Pending)
            })
    }

    fn pending_message(&self) -> bool {
        self.lock().jobs.values().any(|job| {
            job.messages
                .values()
                .any(|message| message.delivery == Delivery::Pending)
        })
    }

    /// Includes jobs with their end write in flight, but not unreconciled closed commands.
    /// Skips the script started by `except_call`, so a script's own `wait` never waits on
    /// itself.
    pub(crate) fn running_admitted(&self, except_call: Option<&str>) -> Vec<JobId> {
        self.lock()
            .jobs
            .iter()
            .filter(|(_, job)| {
                job.admission == Admission::Admitted
                    && match &job.kind {
                        Kind::Child(run) => {
                            run.phase != ChildPhase::Idle
                                || job
                                    .messages
                                    .values()
                                    .any(|m| m.delivery == Delivery::NotDeliverable)
                        }
                        Kind::Script(ScriptRun { bg, .. })
                            if except_call.is_some_and(|call| call == bg.call_id) =>
                        {
                            false
                        }
                        Kind::Command(CommandRun { bg, .. })
                        | Kind::Script(ScriptRun { bg, .. }) => {
                            bg.mode == Mode::Promoted
                                && job
                                    .messages
                                    .get(&1)
                                    .is_none_or(|m| m.delivery == Delivery::NotDeliverable)
                                && (bg.phase != Phase::Closed || job.messages.contains_key(&1))
                        }
                    }
            })
            .map(|(id, _)| *id)
            .collect()
    }

    pub(crate) fn list(&self) -> Vec<JobInfo> {
        self.lock()
            .jobs
            .iter()
            .filter(|(_, job)| listed(job))
            .map(|(id, job)| job.view(*id))
            .collect()
    }

    pub(crate) fn command_output(
        &self,
        call_id: &str,
        artifacts_dir: &Path,
    ) -> Option<CommandOutput> {
        self.find_output(artifacts_dir, OutputKey::Call(call_id))
    }

    pub(crate) fn job_output(&self, job_id: &str, artifacts_dir: &Path) -> Option<CommandOutput> {
        self.find_output(artifacts_dir, OutputKey::Job(JobId::parse(job_id)?))
    }

    pub(crate) fn command_jobs(&self, call_id: &str) -> Vec<String> {
        self.lock()
            .jobs
            .iter()
            .filter_map(|(id, job)| match &job.kind {
                Kind::Command(run) if run.bg.call_id == call_id => Some(id.to_string()),
                _ => None,
            })
            .collect()
    }

    fn find_output(&self, artifacts_dir: &Path, key: OutputKey<'_>) -> Option<CommandOutput> {
        let (id, artifact, path, progress) = {
            let state = self.lock();
            let (id, bg, output) = match key {
                OutputKey::Job(id) => match &state.jobs.get(&id)?.kind {
                    Kind::Command(run) => {
                        (id, &run.bg, run.live.as_ref().map(|l| l.output.as_ref()))
                    }
                    Kind::Script(run) => (id, &run.bg, run.output.as_deref()),
                    _ => return None,
                },
                OutputKey::Call(call) => {
                    state
                        .jobs
                        .iter()
                        .rev()
                        .find_map(|(id, job)| match &job.kind {
                            Kind::Command(run) if run.bg.call_id == call => {
                                Some((*id, &run.bg, run.live.as_ref().map(|l| l.output.as_ref())))
                            }
                            Kind::Script(run) if run.bg.call_id == call => {
                                Some((*id, &run.bg, run.output.as_deref()))
                            }
                            _ => None,
                        })?
                }
            };
            let (path, progress) = match output {
                Some(output) => (output.path.clone(), Some(output.progress.subscribe())),
                None => {
                    let tail = crate::schemes::artifact::command_log_tail(&bg.tool, &bg.call_id);
                    (artifacts_dir.join(format!("{}.{tail}", bg.artifact)), None)
                }
            };
            (id, bg.artifact, path, progress)
        };
        let Some(progress) = progress else {
            return CommandOutput::open(id.to_string(), artifact, &path).ok();
        };
        let file = std::fs::File::open(&path).ok()?;
        let index = std::fs::File::open(crate::schemes::artifact::stream_index_path(&path)).ok();
        Some(CommandOutput::new(
            id.to_string(),
            artifact,
            path,
            file,
            index,
            progress,
        ))
    }

    pub(crate) fn background(&self, call_id: &str) -> bool {
        let state = self.lock();
        let mut matched = false;
        for job in state.jobs.values() {
            let Some(run) = job.kind.bg() else {
                continue;
            };
            if run.call_id == call_id
                && run.mode == Mode::Foreground
                && let Some(control) = &run.control
                && control.host_promotable
            {
                control.promote.notify_one();
                matched = true;
            }
        }
        matched
    }

    /// A listed row and its highest-sequence undelivered text.
    pub(crate) fn get(&self, id: JobId) -> Option<(JobInfo, Option<String>)> {
        self.lock()
            .jobs
            .get(&id)
            .filter(|job| listed(job))
            .map(|job| {
                let text = job
                    .messages
                    .values()
                    .rev()
                    .find_map(|message| message.text.clone());
                (job.view(id), text)
            })
    }

    pub(crate) fn reserve_team(&self) -> String {
        let mut state = self.lock();
        let id = format!("team_{}", state.next_team);
        state.next_team += 1;
        id
    }

    pub(crate) fn reserve_child(&self, run: ChildRun) -> JobId {
        let mut state = self.lock();
        let id = JobId {
            ns: Namespace::Agent,
            n: state.next_agent,
        };
        state.next_agent += 1;
        state.jobs.insert(
            id,
            Job {
                kind: Kind::Child(Box::new(run)),
                admission: Admission::Pending,
                messages: BTreeMap::new(),
            },
        );
        drop(state);
        self.bump();
        id
    }

    /// Admits a child row: journals its held messages (`job_end`), then releases them for delivery.
    pub(crate) async fn admit_child(&self, id: JobId) {
        let (held, shut_down) = {
            let mut state = self.lock();
            let shut_down = state.shut_down;
            let Some(job) = state.jobs.get_mut(&id) else {
                return;
            };
            if job.admission == Admission::Never {
                return;
            }
            job.admission = Admission::Admitted;
            let held: Vec<_> = job
                .messages
                .iter_mut()
                .filter_map(|(seq, message)| {
                    if message.delivery != Delivery::Held {
                        return None;
                    }
                    message.delivery = Delivery::NotDeliverable;
                    Some((
                        *seq,
                        message.to_job_end_entry(MessageRef { job: id, seq: *seq }),
                    ))
                })
                .collect();
            (held, shut_down)
        };
        self.bump();
        let mut released = false;
        for (seq, entry) in held {
            if !shut_down {
                let result = match self.host() {
                    Some(host) => host.journal(entry).await.map_err(|error| error.to_string()),
                    None => Err("session gone".to_owned()),
                };
                if let Err(error) = result {
                    if let Some(job) = self.lock().jobs.get_mut(&id) {
                        job.messages.remove(&seq);
                    }
                    tracing::warn!(%error, %id, "cannot journal held child message");
                    continue;
                }
            }
            released |= self
                .lock()
                .jobs
                .get_mut(&id)
                .is_some_and(|job| job.release_message(seq));
        }
        self.bump();
        if released && !shut_down {
            self.results_ready();
        }
    }

    pub(crate) fn admit_on_result(&self, invocation: ToolInvocationId, ids: Vec<JobId>) {
        self.lock().admissions.insert(
            invocation,
            JobStarted {
                ids,
                admits: true,
                entry: None,
            },
        );
    }

    /// The child rows a tool call `call_id` spawned; pending ones are admitted again by `invocation`'s result.
    pub(crate) fn adopt(&self, call_id: &str, invocation: ToolInvocationId) -> Vec<ChildRef> {
        let mut state = self.lock();
        let children: Vec<_> = state
            .jobs
            .iter()
            .filter_map(|(id, job)| {
                let Kind::Child(run) = &job.kind else {
                    return None;
                };
                (run.call_id.as_deref() == Some(call_id) && job.admission != Admission::Never).then(
                    || ChildRef {
                        id: *id,
                        session_id: run.session_id.clone(),
                        path: run.path.clone(),
                        admitted: job.admission == Admission::Admitted,
                        team: run.team.clone(),
                    },
                )
            })
            .collect();
        let pending: Vec<_> = children
            .iter()
            .filter(|child| !child.admitted)
            .map(|child| child.id)
            .collect();
        if !pending.is_empty() {
            state.admissions.insert(
                invocation,
                JobStarted {
                    ids: pending,
                    admits: true,
                    entry: None,
                },
            );
        }
        children
    }

    /// A listed child row's view and session file.
    pub(crate) fn child(&self, id: JobId) -> Option<(JobInfo, PathBuf)> {
        let state = self.lock();
        let job = state.jobs.get(&id).filter(|job| listed(job))?;
        let Kind::Child(run) = &job.kind else {
            return None;
        };
        Some((job.view(id), run.path.clone()))
    }

    pub(crate) fn child_result_value(&self, id: JobId, run_id: Option<&str>) -> Option<Value> {
        self.lock()
            .jobs
            .get(&id)?
            .messages
            .values()
            .rev()
            .find(|message| !message.note && message.run_id.as_deref() == run_id)?
            .value
            .clone()
    }

    pub(crate) fn child_rejected(&self, id: JobId) {
        self.lock().jobs.remove(&id);
        self.bump();
    }

    /// Also stamps the row's `started_at` with the entry's time, as replay reads it.
    pub(crate) fn child_start_entry(&self, id: JobId) -> Entry {
        let mut state = self.lock();
        let Some(Job {
            kind: Kind::Child(run),
            ..
        }) = state.jobs.get_mut(&id)
        else {
            panic!("child_start_entry requires a reserved child row");
        };
        let base = journal::base();
        run.started_at = base.timestamp_ms().unwrap_or_default();
        Entry::ChildStart {
            base,
            session_id: self.session_id.clone(),
            job_id: id.to_string(),
            call_id: run.call_id.clone(),
            child_session_id: run.session_id.clone(),
            child_path: run.path.clone(),
            agent: run.agent.clone(),
            model: run.model.clone(),
            team: run.team.clone(),
        }
    }

    pub(crate) fn children(&self) -> Vec<ChildRef> {
        self.lock()
            .jobs
            .iter()
            .filter_map(|(id, job)| match &job.kind {
                Kind::Child(run) => Some(ChildRef {
                    id: *id,
                    session_id: run.session_id.clone(),
                    path: run.path.clone(),
                    admitted: job.admission == Admission::Admitted,
                    team: run.team.clone(),
                }),
                Kind::Command(_) | Kind::Script(_) => None,
            })
            .collect()
    }

    fn set_child_phase(&self, child_session_id: &str, phase: ChildPhase) {
        let now = axo_ai::now_ms();
        for job in self.lock().jobs.values_mut() {
            if let Kind::Child(run) = &mut job.kind
                && run.session_id == child_session_id
            {
                if run.phase == ChildPhase::Idle {
                    run.started_at = now;
                }
                run.phase = phase;
            }
        }
        self.bump();
    }

    pub(crate) fn child_running(&self, child_session_id: &str) {
        self.set_child_phase(child_session_id, ChildPhase::Running);
    }

    pub(crate) fn child_queued(&self, child_session_id: &str) {
        self.set_child_phase(child_session_id, ChildPhase::Queued);
    }

    /// Marks a child idle when a run ends without recording a parent `JobEnd` (peer-woken,
    /// Board-woken, or direct side-chat runs).
    pub(crate) fn child_idle(&self, child_session_id: &str, is_error: bool, stopped: bool) {
        let mut changed = false;
        for job in self.lock().jobs.values_mut() {
            if let Kind::Child(run) = &mut job.kind
                && run.session_id == child_session_id
            {
                run.set_idle(Some((is_error, stopped)));
                changed = true;
            }
        }
        if changed {
            self.bump();
        }
    }

    pub(crate) fn child_progress(&self, child_session_id: &str, mut progress: ChildProgress) {
        {
            let mut state = self.lock();
            for job in state.jobs.values_mut() {
                if let Kind::Child(run) = &mut job.kind
                    && run.session_id == child_session_id
                {
                    if let Some(prev) = &mut run.progress {
                        prev.turns = progress.turns;
                        prev.max_turns = progress.max_turns;
                        prev.wrapping_up = progress.wrapping_up;
                        prev.yield_failures = progress.yield_failures;
                        prev.usage = progress.usage;
                    } else {
                        progress.tools.clear();
                        progress.waiting = false;
                        run.progress = Some(progress);
                    }
                    break;
                }
            }
        }
        self.bump();
    }

    /// Sets the tools child `child_session_id` is executing, lazily initializing progress
    /// when external drivers emit tools before their first assistant `MessageEnd`.
    pub(crate) fn child_tools(
        &self,
        child_session_id: &str,
        tools: Vec<ToolActivity>,
        max_turns: u32,
    ) {
        let waiting = tools.iter().any(|tool| tool.name == "wait");
        let changed = self
            .lock()
            .jobs
            .values_mut()
            .find_map(|job| match &mut job.kind {
                Kind::Child(run) if run.session_id == child_session_id => {
                    if run.progress.is_none() && tools.is_empty() {
                        return None;
                    }
                    Some(run.progress.get_or_insert_with(|| ChildProgress {
                        turns: 0,
                        max_turns,
                        wrapping_up: false,
                        yield_failures: 0,
                        usage: Usage::default(),
                        tools: Vec::new(),
                        waiting: false,
                    }))
                }
                _ => None,
            })
            .is_some_and(|progress| {
                let changed = progress.tools != tools || progress.waiting != waiting;
                progress.tools = tools;
                progress.waiting = waiting;
                changed
            });
        if changed {
            self.bump();
        }
    }

    /// Sets child `child_session_id`'s unread mail count.
    pub(crate) fn child_mail(&self, child_session_id: &str, unread: u32) {
        for job in self.lock().jobs.values_mut() {
            if let Kind::Child(run) = &mut job.kind
                && run.session_id == child_session_id
            {
                run.unread_mail = unread;
                break;
            }
        }
        self.bump();
    }

    /// Sets child `child_session_id`'s subtree usage; on a change, announces the row and
    /// tells the host after the state lock is released.
    pub(crate) fn child_tree_usage(&self, child_session_id: &str, usage: Usage) {
        let changed = self
            .lock()
            .jobs
            .values_mut()
            .any(|job| match &mut job.kind {
                Kind::Child(run)
                    if run.session_id == child_session_id && run.tree_usage != usage =>
                {
                    run.tree_usage = usage.clone();
                    true
                }
                _ => false,
            });
        if !changed {
            return;
        }
        self.bump();
        if let Some(host) = self.host() {
            host.tree_changed();
        }
    }

    /// Notifies this session's host that a descendant persisted a file change.
    pub(crate) fn child_files_changed(&self, session_id: &str) {
        if let Some(host) = self.host() {
            host.tree_files_changed(session_id);
        }
    }

    /// Sum of every child row's `tree_usage`.
    pub(crate) fn children_tree_usage(&self) -> Usage {
        let mut total = Usage::default();
        for job in self.lock().jobs.values() {
            if let Kind::Child(run) = &job.kind {
                total += &run.tree_usage;
            }
        }
        total
    }

    pub(crate) fn set_resident(&self, child_session_id: &str, resident: bool) {
        for job in self.lock().jobs.values_mut() {
            if let Kind::Child(run) = &mut job.kind
                && run.session_id == child_session_id
            {
                run.resident = resident;
            }
        }
        self.bump();
    }

    /// Run ids the row for child `child_session_id` already has a result for.
    pub(crate) fn reported_runs(&self, child_session_id: &str) -> HashSet<String> {
        self.lock()
            .jobs
            .values()
            .find(|job| {
                job.admission != Admission::Never
                    && matches!(&job.kind, Kind::Child(run) if run.session_id == child_session_id)
            })
            .map(|job| {
                job.messages
                    .values()
                    .filter(|message| !message.note)
                    .filter_map(|message| message.run_id.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Pending child rows that tool call `call_id` spawned.
    pub(crate) fn spawned_pending(&self, call_id: &str) -> Vec<JobId> {
        self.lock()
            .jobs
            .iter()
            .filter(|(_, job)| {
                job.admission == Admission::Pending
                    && matches!(&job.kind, Kind::Child(run) if run.call_id.as_deref() == Some(call_id))
            })
            .map(|(id, _)| *id)
            .collect()
    }

    /// Every pending tool-spawned child row (`(call_id, job_id)`), for external-driver crash recovery.
    pub(crate) fn all_pending_children(&self) -> Vec<(String, JobId)> {
        self.lock()
            .jobs
            .iter()
            .filter_map(|(id, job)| {
                if job.admission != Admission::Pending {
                    return None;
                }
                match &job.kind {
                    Kind::Child(run) => run.call_id.clone().map(|call_id| (call_id, *id)),
                    _ => None,
                }
            })
            .collect()
    }

    /// Durable child notes and one result per run, shared by live completion and reconciliation.
    pub(crate) async fn child_message(
        &self,
        child_session_id: &str,
        message: ChildMessage,
        wake: bool,
    ) -> Result<Option<MessageRef>, Error> {
        let (msg, entry) =
            {
                let mut state = self.lock();
                let Some((id, job)) = state.jobs.iter_mut().find(|(_, job)| {
                job.admission != Admission::Never
                    && matches!(&job.kind, Kind::Child(run) if run.session_id == child_session_id)
            }) else { return Ok(None) };
                if !message.note
                    && let Some((seq, _)) = job.messages.iter().find(|(_, saved)| {
                        message.run_id.is_some() && saved.run_id == message.run_id
                    })
                {
                    if let Kind::Child(run) = &mut job.kind {
                        run.set_idle(None);
                    }
                    let existing = MessageRef {
                        job: *id,
                        seq: *seq,
                    };
                    drop(state);
                    self.bump();
                    return Ok(Some(existing));
                }
                let seq = job.messages.last_key_value().map_or(1, |(seq, _)| seq + 1);
                let msg = MessageRef { job: *id, seq };
                let note = message.note;
                let saved = JobMessage {
                    text: Some(message.text),
                    is_error: message.is_error,
                    stopped: message.stopped,
                    partial: message.partial,
                    run_id: message.run_id,
                    note,
                    usage: message.usage,
                    value: message.value,
                    files: Vec::new(),
                    delivery: if job.admission == Admission::Pending {
                        Delivery::Held
                    } else {
                        Delivery::NotDeliverable
                    },
                };
                if !note && let Kind::Child(run) = &mut job.kind {
                    run.set_idle(None);
                }
                if job.admission == Admission::Pending {
                    job.messages.insert(seq, saved);
                    drop(state);
                    self.bump();
                    return Ok(Some(msg));
                }
                let entry = saved.to_job_end_entry(msg);
                job.messages.insert(seq, saved);
                (msg, entry)
            };
        self.bump();
        if !self.lock().shut_down {
            let Some(host) = self.host() else {
                // The parent no longer tracks this child.
                if let Some(job) = self.lock().jobs.get_mut(&msg.job) {
                    job.messages.remove(&msg.seq);
                }
                self.bump();
                return Ok(None);
            };
            if let Err(error) = host.journal(entry).await {
                if let Some(job) = self.lock().jobs.get_mut(&msg.job) {
                    job.messages.remove(&msg.seq);
                }
                self.bump();
                return Err(error);
            }
        }
        let wake = {
            let mut state = self.lock();
            if let Some(job) = state.jobs.get_mut(&msg.job) {
                job.release_message(msg.seq);
            }
            wake && !state.shut_down
        };
        self.bump();
        if wake {
            self.results_ready();
        }
        Ok(Some(msg))
    }

    pub(crate) fn open(&self) -> bool {
        self.lock().jobs.values().any(|job| match &job.kind {
            Kind::Child(run) => run.phase != ChildPhase::Idle,
            kind => kind
                .bg()
                .is_some_and(|bg| matches!(bg.phase, Phase::Running | Phase::Retained)),
        })
    }

    /// Stops commands and scripts and awaits their tasks; the parent session shuts down children.
    pub(crate) async fn shutdown(&self) {
        let tasks: Vec<_> = {
            let mut state = self.lock();
            state.shut_down = true;
            state
                .jobs
                .values_mut()
                .filter_map(|job| {
                    let run = job.kind.bg_mut()?;
                    if run.phase != Phase::Closed
                        && let Some(control) = &run.control
                    {
                        control.stop(Stop::Shutdown);
                    }
                    run.task.take()
                })
                .collect()
        };
        self.bump();
        for task in tasks {
            let _ = task.await;
        }
    }

    /// Kills command processes and cancels scripts without waiting; for `Drop`.
    pub(crate) fn kill_all(&self) {
        let mut state = self.lock();
        state.shut_down = true;
        for job in state.jobs.values() {
            match &job.kind {
                Kind::Command(CommandRun {
                    bg,
                    live: Some(live),
                    ..
                }) if bg.phase != Phase::Closed => live.container.kill(),
                Kind::Script(ScriptRun {
                    bg:
                        BgRun {
                            phase: Phase::Running | Phase::Retained,
                            control: Some(control),
                            ..
                        },
                    ..
                }) => control.stop(Stop::Shutdown),
                _ => {}
            }
        }
        drop(state);
        self.bump();
    }
}

fn listed(job: &Job) -> bool {
    match job.kind.bg() {
        Some(bg) => bg.mode == Mode::Promoted || bg.phase == Phase::Retained,
        None => job.admission == Admission::Admitted,
    }
}

fn fail_admission(state: &mut State, id: JobId) -> Option<String> {
    let job = state.jobs.get_mut(&id)?;
    job.admission = Admission::Never;
    match &job.kind {
        Kind::Child(run) => Some(run.session_id.clone()),
        Kind::Command(_) | Kind::Script(_) => None,
    }
}
