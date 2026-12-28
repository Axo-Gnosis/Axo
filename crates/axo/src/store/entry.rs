//! The session file format: pi's v3 JSONL tree (`session-manager.ts:41-180`,
//! `plan/pi/session.md` §2) as axo format version 1, plus axo's navigation,
//! run and submission entries.

use std::borrow::Borrow;
use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;

use axo_agent::AgentMessage;
use axo_ai::{JsonMap, Message, ServiceTier, SystemMessage, ThinkingLevel, Usage, UserBlock};
use axo_macros::expose;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

use crate::context::agents::AgentSpec;
use crate::context::modes::{BashAccess, ToolLimits};
use crate::input::PromptPart;
use crate::session::SessionBackend;
use crate::tools::{self, FileChange, FileRecord, WriteScope};

/// The `version` written into new session headers.
pub const FORMAT_VERSION: u32 = 1;

/// `strftime` format of every timestamp axo writes: ISO-8601 UTC with
/// milliseconds, identical to JavaScript's `Date.toISOString()`.
pub const TIMESTAMP_FORMAT: &str = "%Y-%m-%dT%H:%M:%S%.3fZ";

/// An entry id: pi's 8 random hex characters, or a full UUID after 100 collisions.
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize, specta::Type,
)]
#[serde(transparent)]
pub struct EntryId(pub String);

#[expose]
impl EntryId {
    /// A fresh id for which `taken` returns false (pi `SM:277-284`).
    #[ext(skip = "construction or internal state rebuilding with no meaning across the wire")]
    pub fn generate(taken: impl Fn(&str) -> bool) -> Self {
        for _ in 0..100 {
            let id = format!("{:08x}", rand::random::<u32>());
            if !taken(&id) {
                return Self(id);
            }
        }
        Self(uuid::Uuid::now_v7().to_string())
    }

    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for EntryId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Borrow<str> for EntryId {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl From<String> for EntryId {
    fn from(id: String) -> Self {
        Self(id)
    }
}

/// Line 1 of a session file.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, specta::Type)]
#[serde(tag = "type", rename = "session", rename_all = "camelCase")]
pub struct Header {
    #[serde(default)]
    pub version: u32,
    /// UUIDv7.
    pub id: String,
    /// ISO-8601, see [`TIMESTAMP_FORMAT`].
    pub timestamp: String,
    pub cwd: PathBuf,
    /// Path of the session file this one was forked from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session: Option<PathBuf>,
    /// The entry of `parent_session` the fork was taken at.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forked_from: Option<EntryId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spawn: Option<SpawnLink>,
    /// Execution backend that owns this session (`native`, `driven`, or external driver).
    #[serde(default)]
    pub backend: SessionBackend,
}

/// How a child session was spawned; stored in its header.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct SpawnLink {
    /// The root session's header id; empty in legacy headers (fall back to `parent_session_id`).
    #[serde(default)]
    pub root_session_id: String,
    /// The parent's header id.
    pub parent_session_id: String,
    /// The parent's tool call that spawned it; `None` for host spawns.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call_id: Option<String>,
    /// 1 for a root session's children.
    pub depth: u32,
    /// The catalog agent; `None` for inline specs and plain delegates.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    /// Short display name for a solo subagent; `None` for teams or legacy headers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// The selector that chose the model; `None` when the parent's live model was inherited.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// The spec the child runs, after defaults and spawn hooks; reopening reuses it.
    pub spec: AgentSpec,
    /// Tool limits of the root mode this child was spawned under; every descendant inherits them.
    #[serde(default, skip_serializing_if = "ToolLimits::is_empty")]
    pub limits: ToolLimits,
    /// The parent's effective bash access at spawn; a ceiling every descendant inherits.
    #[serde(default, skip_serializing_if = "BashAccess::is_full")]
    pub bash: BashAccess,
    /// The parent's effective write scope at spawn; a ceiling every descendant inherits.
    /// `local://` resolves to the shared session-tree local directory (isolated on fork).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_write_ceiling"
    )]
    #[specta(type = specta_serde::Phased<Option<WriteScope>, WriteCeilingInput>)]
    pub writes: Option<WriteScope>,
    /// The member's team; `None` outside teams.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team: Option<TeamLink>,
}

#[axo_macros::expose]
impl SpawnLink {
    /// The root session's header id, falling back to `parent_session_id` for legacy headers.
    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn root_id(&self) -> &str {
        if self.root_session_id.is_empty() {
            &self.parent_session_id
        } else {
            &self.root_session_id
        }
    }
}

/// A present scope must contain at least one layer.
#[allow(dead_code)]
#[derive(Deserialize, specta::Type)]
#[serde(untagged)]
enum WriteCeilingInput {
    Null(()),
    Scope(WriteScope),
}

fn deserialize_write_ceiling<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<WriteScope>, D::Error> {
    let scope = Option::<WriteScope>::deserialize(deserializer)?;
    // Legacy `[]` denied all writes; treating it as zero layers would allow all writes.
    if scope.as_ref().is_some_and(|scope| scope.layers.is_empty()) {
        return Err(serde::de::Error::custom(
            "a persisted write ceiling must contain at least one layer",
        ));
    }
    Ok(scope)
}

/// Type-only shape of [`Entry::Unknown`]: a line whose tag or fields this build cannot decode.
#[allow(dead_code)]
#[derive(Deserialize, specta::Type)]
pub(crate) struct RawEntry {
    r#type: String,
    #[serde(flatten)]
    fields: std::collections::BTreeMap<String, Value>,
}

/// A team member's identity in its parent's registry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct TeamRef {
    /// `team_N`, numbered per parent session.
    pub id: String,
    /// The roster name.
    pub member: String,
    /// The catalog team; `None` for ad-hoc teams.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

/// A team member's place in its team; stored in its spawn link.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct TeamLink {
    pub id: String,
    pub member: String,
    /// The catalog team; `None` for ad-hoc teams.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub charter: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub brief: Option<String>,
    /// Every member, in roster order, this one included.
    pub roster: Vec<RosterEntry>,
}

impl TeamLink {
    pub(crate) fn team_ref(&self) -> TeamRef {
        TeamRef {
            id: self.id.clone(),
            member: self.member.clone(),
            name: self.name.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct RosterEntry {
    pub name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    pub session_id: String,
}

#[expose]
impl Header {
    /// A header for a new session with a fresh UUIDv7 id, timestamped now.
    #[ext(skip = "construction or internal state rebuilding with no meaning across the wire")]
    pub fn new(
        cwd: PathBuf,
        parent_session: Option<PathBuf>,
        forked_from: Option<EntryId>,
    ) -> Self {
        Self {
            version: FORMAT_VERSION,
            id: uuid::Uuid::now_v7().to_string(),
            timestamp: jiff::Timestamp::now()
                .strftime(TIMESTAMP_FORMAT)
                .to_string(),
            cwd,
            parent_session,
            forked_from,
            spawn: None,
            backend: SessionBackend::Native,
        }
    }
}

/// Fields every entry shares.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct EntryBase {
    pub id: EntryId,
    /// `None` makes the entry a root.
    #[serde(default)]
    pub parent_id: Option<EntryId>,
    /// ISO-8601, see [`TIMESTAMP_FORMAT`].
    pub timestamp: String,
}

#[expose]
impl EntryBase {
    /// A base timestamped now.
    #[ext(skip = "construction or internal state rebuilding with no meaning across the wire")]
    pub fn new(id: EntryId, parent_id: Option<EntryId>) -> Self {
        Self {
            id,
            parent_id,
            timestamp: jiff::Timestamp::now()
                .strftime(TIMESTAMP_FORMAT)
                .to_string(),
        }
    }

    /// The entry's timestamp as Unix milliseconds, if it is valid.
    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn timestamp_ms(&self) -> Option<i64> {
        self.timestamp
            .parse::<jiff::Timestamp>()
            .ok()
            .map(|timestamp| timestamp.as_millisecond())
    }
}

fn is_zero(value: &i64) -> bool {
    *value == 0
}

/// Model, thinking level and service tier to restore when leaving a mode.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct ModeRestore {
    pub provider: String,
    pub model_id: String,
    /// Absent when the backend had no thinking level selected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_level: Option<ThinkingLevel>,
    #[serde(default)]
    pub service_tier: ServiceTier,
}

/// Why a setup change was journaled. Absent means an explicit choice through the API or a
/// command.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum ChangeCause {
    /// The model selector of persona `name`.
    Agent { name: String },
    /// Entering mode `name` applied its model selector.
    ModeEntered { name: String },
    /// Leaving mode `name` restored the selection saved on entry.
    ModeExited { name: String },
    /// Keyword `name` on submission `submission_id` named a model.
    Keyword { name: String, submission_id: String },
    /// Adjusted to fit a model the user picked (thinking clamp, tier reset).
    Model,
    /// The model registry's definition changed.
    Registry,
    /// Re-recorded on the branch navigation moved to.
    Navigation,
    /// A model tool call: `enter_mode`, or the `yield` whose result ended the mode. Only on `ModeChange`.
    Tool { call_id: String },
}

/// The persona and mode an assistant reply ran under.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct ReplySetup {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
}

/// Lifecycle status of one item in an [`Entry::Steps`] checklist.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "snake_case")]
pub enum StepStatus {
    Pending,
    InProgress,
    Done,
    Skipped,
    Failed,
}

/// One ordered item in an [`Entry::Steps`] checklist.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct StepItem {
    pub title: String,
    pub status: StepStatus,
}

/// One line after the header.
///
/// A line whose `type` is unknown, or a known type whose fields do not parse,
/// is kept as [`Entry::Unknown`] and serializes back unchanged.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, specta::Type)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum Entry {
    /// A finished message. `submission_id` names the submission it came from;
    /// `admitted_jobs` and `delivered_jobs` are background-job receipts.
    Message {
        #[serde(flatten)]
        base: EntryBase,
        message: AgentMessage,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        submission_id: Option<String>,
        /// Jobs this message's tool result made deliverable.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        admitted_jobs: Vec<String>,
        /// Jobs whose results this message delivered.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        delivered_jobs: Vec<String>,
        /// The persona and mode an assistant reply ran under; absent on other messages
        /// and in older files.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        setup: Option<ReplySetup>,
        /// Local token estimate of the prompt an assistant reply answered; absent on other
        /// messages and in older files.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        prompt_estimate: Option<u64>,
        /// Opaque external-driver fork checkpoint (e.g. conversation lineage + step/cursor id);
        /// never in model context. Drivers MUST NEVER store secrets, tokens, or credentials here.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        driver_checkpoint: Option<Value>,
    },
    ThinkingLevelChange {
        #[serde(flatten)]
        base: EntryBase,
        thinking_level: ThinkingLevel,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        service_tier: Option<ServiceTier>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cause: Option<ChangeCause>,
    },
    ServiceTierChange {
        #[serde(flatten)]
        base: EntryBase,
        service_tier: ServiceTier,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cause: Option<ChangeCause>,
    },
    ModelChange {
        #[serde(flatten)]
        base: EntryBase,
        provider: String,
        model_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        context_window: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cause: Option<ChangeCause>,
    },
    /// The root persona's catalog name; `None` removes the persona.
    AgentChange {
        #[serde(flatten)]
        base: EntryBase,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cause: Option<ChangeCause>,
    },
    /// The active mode and its saved selection; `None` removes the mode.
    ModeChange {
        #[serde(flatten)]
        base: EntryBase,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mode: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        restore: Option<ModeRestore>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cause: Option<ChangeCause>,
        /// The reviewed result whose acceptance ended the mode; an accepted `null` is
        /// `Some(Value::Null)`.
        #[serde(
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        #[specta(type = Option<Value>)]
        result: Option<Value>,
    },
    /// Usage outside the transcript (e.g. `cache_warm`); never in context.
    Usage {
        #[serde(flatten)]
        base: EntryBase,
        kind: String,
        provider: String,
        model: String,
        usage: Usage,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        note: Option<String>,
    },
    Compaction {
        #[serde(flatten)]
        base: EntryBase,
        summary: String,
        first_kept_entry_id: EntryId,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        preserved_user_ids: Vec<EntryId>,
        tokens_before: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        details: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        usage: Option<Usage>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        from_hook: Option<bool>,
        /// Why the checkpoint ran; `None` in entries written before axo recorded it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<CompactionReason>,
        /// The user's focus for a manual `/compact`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        focus: Option<String>,
        /// Complete prompt and tool state at this boundary.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        system_message: Option<SystemMessage>,
    },
    BranchSummary {
        #[serde(flatten)]
        base: EntryBase,
        /// The abandoned leaf's id, or `"root"`.
        from_id: String,
        summary: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        details: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        usage: Option<Usage>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        from_hook: Option<bool>,
        /// The user's focus for the summary.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        focus: Option<String>,
    },
    /// Host state; never in context.
    Custom {
        #[serde(flatten)]
        base: EntryBase,
        custom_type: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        data: Option<Value>,
    },
    /// The script store changes one successful `codemode` script committed: `set`
    /// then `delete`, folded along the branch. Never in context.
    ScriptStore {
        #[serde(flatten)]
        base: EntryBase,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        set: BTreeMap<String, Value>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        delete: Vec<String>,
    },
    /// A host message that is in context.
    CustomMessage {
        #[serde(flatten)]
        base: EntryBase,
        custom_type: String,
        #[serde(deserialize_with = "user_content")]
        #[specta(type = specta_serde::Phased<Vec<UserBlock>, CustomMessageContent>)]
        content: Vec<UserBlock>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        details: Option<Value>,
        display: bool,
    },
    /// Replaces or (with `None`) omits `target_id`'s contribution to context.
    ContextEdit {
        #[serde(flatten)]
        base: EntryBase,
        target_id: EntryId,
        #[serde(default)]
        replacement: Option<ContextReplacement>,
    },
    Label {
        #[serde(flatten)]
        base: EntryBase,
        target_id: EntryId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
    },
    SessionInfo {
        #[serde(flatten)]
        base: EntryBase,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        /// Host-defined icon name; axo never interprets it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        icon: Option<String>,
        /// Who set this name and icon; absent in files written before it was recorded.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source: Option<NameSource>,
    },
    /// Whole-list execution checklist snapshot; branch-scoped and never in model context.
    /// When emitted by a tool, `call_id` identifies the tool call so hosts can align the
    /// transition in-place within a parallel tool batch; `None` for direct host writes.
    Steps {
        #[serde(flatten)]
        base: EntryBase,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        call_id: Option<String>,
        steps: Vec<StepItem>,
    },
    /// One side request's exchange (`Session::side`); never in context.
    Side {
        #[serde(flatten)]
        base: EntryBase,
        /// The request id its events carried.
        side_id: String,
        prompt: String,
        text: String,
        /// The schema-checked answer of a request with an output schema.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value: Option<Value>,
        /// The `side` entry this one replies to.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reply_to: Option<EntryId>,
        /// The host's purpose label (`title`, `btw`, ...).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
        /// The last entry in the journal when the context was read.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        asked_at: Option<EntryId>,
        provider: String,
        model: String,
        usage: Usage,
    },
    /// A navigation: the position moves to `base.parent_id` (`None` = before
    /// the first entry). Produces no message.
    Leaf {
        #[serde(flatten)]
        base: EntryBase,
    },
    /// Appended before a run's first request.
    RunStart {
        #[serde(flatten)]
        base: EntryBase,
        run_id: String,
    },
    /// Appended when a run settles.
    RunEnd {
        #[serde(flatten)]
        base: EntryBase,
        run_id: String,
        outcome: RunOutcome,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        /// Assistant-message usage for this run, excluding maintenance requests.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        usage: Option<Usage>,
        /// Submission ids still queued when the run ended; reopening requeues those no
        /// `message` consumed. Empty when the run's leftovers are dropped (fork, `MarkInterrupted`).
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        queued: Vec<String>,
    },
    /// One recovery of an unfinished run.
    RunResumed {
        #[serde(flatten)]
        base: EntryBase,
        run_id: String,
        attempt: u32,
    },
    /// Durable input, appended before it is queued.
    Submission {
        #[serde(flatten)]
        base: EntryBase,
        submission_id: String,
        kind: SubmissionKind,
        /// Old sessions stored text-only `content` blocks, which read as `Text` parts.
        #[serde(alias = "content")]
        parts: Vec<PromptPart>,
        /// Names of the keywords that fired for this submission, deduplicated, in first-occurrence order.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        keywords: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        request_id: Option<String>,
        /// Originating session and routing mode for inter-agent submissions.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        provenance: Option<crate::coordination::SubmissionProvenance>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        custom: Option<SubmittedCustom>,
    },
    /// A queued submission the host took back before delivery; reopening never requeues it.
    SubmissionWithdrawn {
        #[serde(flatten)]
        base: EntryBase,
        submission_id: String,
    },
    /// A command or script promoted to a background job; never in context.
    JobStart {
        #[serde(flatten)]
        base: EntryBase,
        session_id: String,
        job_id: String,
        call_id: String,
        command: String,
        artifact: u64,
        #[serde(default, skip_serializing_if = "is_zero")]
        started_at: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tool: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<PathBuf>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        promotion: Option<crate::jobs::Promotion>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        script: bool,
    },
    /// A child session admitted as row `job_id` (`agent_N`); never in context.
    ChildStart {
        #[serde(flatten)]
        base: EntryBase,
        /// The parent, which owns the row.
        session_id: String,
        job_id: String,
        /// The tool call whose result admits the row; `None`: admitted by this entry.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        call_id: Option<String>,
        child_session_id: String,
        child_path: PathBuf,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent: Option<String>,
        /// The expanded `provider/id`.
        model: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        team: Option<TeamRef>,
    },
    /// One job result or child message; `job_id` names it
    /// (`<row>` is message 1, `<row>/<n>` is message n ≥ 2).
    JobEnd {
        #[serde(flatten)]
        base: EntryBase,
        job_id: String,
        text: String,
        is_error: bool,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        partial: bool,
        /// The child run the message reports.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        run_id: Option<String>,
        /// A child's mid-run message (`send` to parent), not a run result.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        note: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        exit: Option<crate::jobs::CommandExit>,
        /// Assistant-message usage for the child run, excluding maintenance requests.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        usage: Option<Usage>,
        /// The child's structured result, if one was yielded.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value: Option<Value>,
        /// File records not reported before promotion.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        files: Vec<FileRecord>,
    },
    /// One finished tool call made from inside another call; never in context.
    NestedToolCall {
        #[serde(flatten)]
        base: EntryBase,
        /// The model-issued call it ran under.
        root_call_id: String,
        call_id: String,
        name: String,
        /// Bounded copy of the arguments.
        arguments: JsonMap,
        /// The first 2 KiB of the result's text.
        result: String,
        is_error: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        duration_ms: Option<u64>,
        /// The result's details, unchanged.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        details: Option<Value>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        admitted_jobs: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        delivered_jobs: Vec<String>,
    },
    /// Files restored on disk by the host (`Session::restore_files`); never enters context.
    FileRestore {
        #[serde(flatten)]
        base: EntryBase,
        changes: Vec<FileChange>,
    },
    /// One top-level tool call executed outside the model turn loop (such as in a `Driven`
    /// session or via `Session::call_tool`); never in model context.
    HostToolCall {
        #[serde(flatten)]
        base: EntryBase,
        call_id: String,
        name: String,
        arguments: JsonMap,
        content: Vec<UserBlock>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        details: Option<Value>,
        is_error: bool,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        admitted_jobs: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        delivered_jobs: Vec<String>,
    },
    /// Background-job admission and delivery receipts settled immediately during an
    /// external driver tool call before its round commits; never in model context.
    JobReceipt {
        #[serde(flatten)]
        base: EntryBase,
        call_id: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        admitted_jobs: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        delivered_jobs: Vec<String>,
    },
    /// Opaque external-driver resume state (such as a remote session id); never in context.
    /// Drivers MUST NEVER store secrets, tokens, or credentials here.
    DriverState {
        #[serde(flatten)]
        base: EntryBase,
        driver: String,
        state: Value,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last_dispatched_submission_id: Option<String>,
    },
    /// In-place switch of the session's execution backend (e.g. `agy` <-> `native`).
    /// Persisted so reopening restores the active backend and UIs can show a transition band.
    BackendChange {
        #[serde(flatten)]
        base: EntryBase,
        from: SessionBackend,
        to: SessionBackend,
        /// True when the target external driver started a fresh seeded conversation rather
        /// than resuming an existing one or running natively.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        seeded: bool,
    },
    #[serde(untagged)]
    Unknown(#[specta(type = RawEntry)] Value),
}

#[expose]
impl Entry {
    /// Whether this entry makes a session worth keeping: a submission, a non-system
    /// message, a spawned child, a file restore, a host tool call, or a job receipt.
    /// The seed system prompt and driver state alone are not.
    pub(crate) fn persists_session(&self) -> bool {
        match self {
            Entry::Submission { .. }
            | Entry::ChildStart { .. }
            | Entry::FileRestore { .. }
            | Entry::HostToolCall { .. }
            | Entry::JobReceipt { .. } => true,
            Entry::Message { message, .. } => {
                !matches!(message, AgentMessage::Llm(Message::System(_)))
            }
            Entry::ThinkingLevelChange { .. }
            | Entry::ServiceTierChange { .. }
            | Entry::ModelChange { .. }
            | Entry::AgentChange { .. }
            | Entry::ModeChange { .. }
            | Entry::Usage { .. }
            | Entry::Compaction { .. }
            | Entry::BranchSummary { .. }
            | Entry::Custom { .. }
            | Entry::ScriptStore { .. }
            | Entry::CustomMessage { .. }
            | Entry::ContextEdit { .. }
            | Entry::Label { .. }
            | Entry::SessionInfo { .. }
            | Entry::Steps { .. }
            | Entry::Side { .. }
            | Entry::Leaf { .. }
            | Entry::RunStart { .. }
            | Entry::RunEnd { .. }
            | Entry::RunResumed { .. }
            | Entry::SubmissionWithdrawn { .. }
            | Entry::JobStart { .. }
            | Entry::JobEnd { .. }
            | Entry::NestedToolCall { .. }
            | Entry::DriverState { .. }
            | Entry::BackendChange { .. }
            | Entry::Unknown(_) => false,
        }
    }

    /// Usage incurred by this entry, including failed assistant responses.
    ///
    /// Run and job totals are derived summaries, not additional usage.
    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn usage(&self) -> Option<&Usage> {
        match self {
            Self::Message {
                message: AgentMessage::Llm(Message::Assistant(message)),
                ..
            } => Some(&message.usage),
            Self::Usage { usage, .. } | Self::Side { usage, .. } => Some(usage),
            Self::Compaction { usage, .. } | Self::BranchSummary { usage, .. } => usage.as_ref(),
            _ => None,
        }
    }

    /// Whether appending this entry must complete durable storage before returning.
    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn requires_sync(&self) -> bool {
        match self {
            Entry::RunStart { .. }
            | Entry::RunEnd { .. }
            | Entry::JobStart { .. }
            | Entry::ChildStart { .. }
            | Entry::JobEnd { .. }
            | Entry::FileRestore { .. }
            | Entry::JobReceipt { .. }
            | Entry::DriverState { .. }
            | Entry::BackendChange { .. } => true,
            Entry::Message {
                admitted_jobs,
                delivered_jobs,
                ..
            }
            | Entry::NestedToolCall {
                admitted_jobs,
                delivered_jobs,
                ..
            }
            | Entry::HostToolCall {
                admitted_jobs,
                delivered_jobs,
                ..
            } => !admitted_jobs.is_empty() || !delivered_jobs.is_empty(),
            Entry::ThinkingLevelChange { .. }
            | Entry::ServiceTierChange { .. }
            | Entry::ModelChange { .. }
            | Entry::AgentChange { .. }
            | Entry::ModeChange { .. }
            | Entry::Usage { .. }
            | Entry::Compaction { .. }
            | Entry::BranchSummary { .. }
            | Entry::Custom { .. }
            | Entry::ScriptStore { .. }
            | Entry::CustomMessage { .. }
            | Entry::ContextEdit { .. }
            | Entry::Label { .. }
            | Entry::SessionInfo { .. }
            | Entry::Steps { .. }
            | Entry::Side { .. }
            | Entry::Leaf { .. }
            | Entry::RunResumed { .. }
            | Entry::Submission { .. }
            | Entry::SubmissionWithdrawn { .. }
            | Entry::Unknown(_) => false,
        }
    }

    /// Background-job admission and delivery receipts carried by this entry, if any.
    pub(crate) fn job_receipts(&self) -> Option<(&[String], &[String])> {
        match self {
            Entry::Message {
                admitted_jobs,
                delivered_jobs,
                ..
            }
            | Entry::NestedToolCall {
                admitted_jobs,
                delivered_jobs,
                ..
            }
            | Entry::HostToolCall {
                admitted_jobs,
                delivered_jobs,
                ..
            }
            | Entry::JobReceipt {
                admitted_jobs,
                delivered_jobs,
                ..
            } => Some((admitted_jobs, delivered_jobs)),
            Entry::ThinkingLevelChange { .. }
            | Entry::ServiceTierChange { .. }
            | Entry::ModelChange { .. }
            | Entry::AgentChange { .. }
            | Entry::ModeChange { .. }
            | Entry::Usage { .. }
            | Entry::Compaction { .. }
            | Entry::BranchSummary { .. }
            | Entry::Custom { .. }
            | Entry::ScriptStore { .. }
            | Entry::CustomMessage { .. }
            | Entry::ContextEdit { .. }
            | Entry::Label { .. }
            | Entry::SessionInfo { .. }
            | Entry::Steps { .. }
            | Entry::Side { .. }
            | Entry::Leaf { .. }
            | Entry::RunStart { .. }
            | Entry::RunEnd { .. }
            | Entry::RunResumed { .. }
            | Entry::Submission { .. }
            | Entry::SubmissionWithdrawn { .. }
            | Entry::JobStart { .. }
            | Entry::ChildStart { .. }
            | Entry::JobEnd { .. }
            | Entry::FileRestore { .. }
            | Entry::DriverState { .. }
            | Entry::BackendChange { .. }
            | Entry::Unknown(_) => None,
        }
    }

    /// File access/mutation records carried by this entry (excluding `FileRestore` changes).
    pub(crate) fn file_records(&self) -> Vec<FileRecord> {
        match self {
            Entry::Message { message, .. } => tools::message_file_records(message),
            Entry::CustomMessage { details, .. }
            | Entry::NestedToolCall { details, .. }
            | Entry::HostToolCall { details, .. } => tools::file_records_in(details.as_ref()),
            Entry::JobEnd { files, .. } => files.clone(),
            Entry::ThinkingLevelChange { .. }
            | Entry::ServiceTierChange { .. }
            | Entry::ModelChange { .. }
            | Entry::AgentChange { .. }
            | Entry::ModeChange { .. }
            | Entry::Usage { .. }
            | Entry::Compaction { .. }
            | Entry::BranchSummary { .. }
            | Entry::Custom { .. }
            | Entry::ScriptStore { .. }
            | Entry::ContextEdit { .. }
            | Entry::Label { .. }
            | Entry::SessionInfo { .. }
            | Entry::Steps { .. }
            | Entry::Side { .. }
            | Entry::Leaf { .. }
            | Entry::RunStart { .. }
            | Entry::RunEnd { .. }
            | Entry::RunResumed { .. }
            | Entry::Submission { .. }
            | Entry::SubmissionWithdrawn { .. }
            | Entry::JobStart { .. }
            | Entry::ChildStart { .. }
            | Entry::FileRestore { .. }
            | Entry::JobReceipt { .. }
            | Entry::DriverState { .. }
            | Entry::BackendChange { .. }
            | Entry::Unknown(_) => Vec::new(),
        }
    }

    /// `(call_id, is_error, details)` when this entry is a `yield` tool result.
    pub(crate) fn yield_result(&self) -> Option<(&str, bool, Option<&Value>)> {
        match self {
            Entry::Message {
                message: AgentMessage::Llm(Message::ToolResult(result)),
                ..
            } if result.tool_name == crate::tools::output::YIELD => Some((
                result.tool_call_id.as_str(),
                result.is_error,
                result.details.as_ref(),
            )),
            Entry::HostToolCall {
                call_id,
                name,
                is_error,
                details,
                ..
            } if name == crate::tools::output::YIELD => {
                Some((call_id.as_str(), *is_error, details.as_ref()))
            }
            Entry::Message { .. }
            | Entry::HostToolCall { .. }
            | Entry::ThinkingLevelChange { .. }
            | Entry::ServiceTierChange { .. }
            | Entry::ModelChange { .. }
            | Entry::AgentChange { .. }
            | Entry::ModeChange { .. }
            | Entry::Usage { .. }
            | Entry::Compaction { .. }
            | Entry::BranchSummary { .. }
            | Entry::Custom { .. }
            | Entry::ScriptStore { .. }
            | Entry::CustomMessage { .. }
            | Entry::ContextEdit { .. }
            | Entry::Label { .. }
            | Entry::SessionInfo { .. }
            | Entry::Steps { .. }
            | Entry::Side { .. }
            | Entry::Leaf { .. }
            | Entry::RunStart { .. }
            | Entry::RunEnd { .. }
            | Entry::RunResumed { .. }
            | Entry::Submission { .. }
            | Entry::SubmissionWithdrawn { .. }
            | Entry::JobStart { .. }
            | Entry::ChildStart { .. }
            | Entry::JobEnd { .. }
            | Entry::NestedToolCall { .. }
            | Entry::FileRestore { .. }
            | Entry::JobReceipt { .. }
            | Entry::DriverState { .. }
            | Entry::BackendChange { .. }
            | Entry::Unknown(_) => None,
        }
    }

    pub(crate) fn rewrites_context(&self) -> bool {
        matches!(
            self,
            Entry::Leaf { .. }
                | Entry::ContextEdit { .. }
                | Entry::Compaction { .. }
                | Entry::BranchSummary { .. }
        )
    }

    /// The shared fields; `None` for [`Entry::Unknown`].
    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn base(&self) -> Option<&EntryBase> {
        match self {
            Entry::Message { base, .. }
            | Entry::ThinkingLevelChange { base, .. }
            | Entry::ServiceTierChange { base, .. }
            | Entry::ModelChange { base, .. }
            | Entry::AgentChange { base, .. }
            | Entry::ModeChange { base, .. }
            | Entry::Usage { base, .. }
            | Entry::Compaction { base, .. }
            | Entry::BranchSummary { base, .. }
            | Entry::Custom { base, .. }
            | Entry::ScriptStore { base, .. }
            | Entry::CustomMessage { base, .. }
            | Entry::ContextEdit { base, .. }
            | Entry::Label { base, .. }
            | Entry::SessionInfo { base, .. }
            | Entry::Steps { base, .. }
            | Entry::Side { base, .. }
            | Entry::Leaf { base }
            | Entry::RunStart { base, .. }
            | Entry::RunEnd { base, .. }
            | Entry::RunResumed { base, .. }
            | Entry::Submission { base, .. }
            | Entry::SubmissionWithdrawn { base, .. }
            | Entry::JobStart { base, .. }
            | Entry::ChildStart { base, .. }
            | Entry::JobEnd { base, .. }
            | Entry::NestedToolCall { base, .. }
            | Entry::FileRestore { base, .. }
            | Entry::HostToolCall { base, .. }
            | Entry::JobReceipt { base, .. }
            | Entry::DriverState { base, .. }
            | Entry::BackendChange { base, .. } => Some(base),
            Entry::Unknown(_) => None,
        }
    }

    /// The shared fields, mutably; `None` for [`Entry::Unknown`].
    pub(crate) fn base_mut(&mut self) -> Option<&mut EntryBase> {
        match self {
            Entry::Message { base, .. }
            | Entry::ThinkingLevelChange { base, .. }
            | Entry::ServiceTierChange { base, .. }
            | Entry::ModelChange { base, .. }
            | Entry::AgentChange { base, .. }
            | Entry::ModeChange { base, .. }
            | Entry::Usage { base, .. }
            | Entry::Compaction { base, .. }
            | Entry::BranchSummary { base, .. }
            | Entry::Custom { base, .. }
            | Entry::ScriptStore { base, .. }
            | Entry::CustomMessage { base, .. }
            | Entry::ContextEdit { base, .. }
            | Entry::Label { base, .. }
            | Entry::SessionInfo { base, .. }
            | Entry::Steps { base, .. }
            | Entry::Side { base, .. }
            | Entry::Leaf { base }
            | Entry::RunStart { base, .. }
            | Entry::RunEnd { base, .. }
            | Entry::RunResumed { base, .. }
            | Entry::Submission { base, .. }
            | Entry::SubmissionWithdrawn { base, .. }
            | Entry::JobStart { base, .. }
            | Entry::ChildStart { base, .. }
            | Entry::JobEnd { base, .. }
            | Entry::NestedToolCall { base, .. }
            | Entry::FileRestore { base, .. }
            | Entry::HostToolCall { base, .. }
            | Entry::JobReceipt { base, .. }
            | Entry::DriverState { base, .. }
            | Entry::BackendChange { base, .. } => Some(base),
            Entry::Unknown(_) => None,
        }
    }

    /// The entry's id, read from the raw object for [`Entry::Unknown`].
    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn id(&self) -> Option<&str> {
        match self {
            Entry::Unknown(value) => value.get("id").and_then(Value::as_str),
            known => known.base().map(|base| base.id.as_str()),
        }
    }

    /// The entry's parent id, read from the raw object for [`Entry::Unknown`].
    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn parent_id(&self) -> Option<&str> {
        match self {
            Entry::Unknown(value) => value.get("parentId").and_then(Value::as_str),
            known => known
                .base()
                .and_then(|base| base.parent_id.as_ref())
                .map(EntryId::as_str),
        }
    }
}

/// `context_edit` replacement: user, assistant, tool-result or custom
/// content, a string or a block array, kept raw.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, specta::Type)]
pub struct ContextReplacement {
    pub content: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "snake_case")]
pub enum RunOutcome {
    Done,
    Aborted,
    Failed,
    Interrupted,
}

/// Who set a session's name and icon.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "snake_case")]
pub enum NameSource {
    /// Typed or picked by the user.
    User,
    /// Written by a model.
    Generated,
}

/// What started a compaction checkpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "snake_case")]
pub enum CompactionReason {
    /// `Session::compact` or `/compact`.
    Manual,
    /// Context crossed the automatic compaction threshold.
    Threshold,
    /// Overflow recovery after a context-pressure response.
    Overflow,
    /// Seeded a fresh external-driver conversation on an in-place backend switch.
    BackendSwitch,
    /// Seeded a fresh external-driver conversation when native turn-level fork was unavailable.
    Fork,
}
/// The host-defined presentation of a submitted custom message.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct SubmittedCustom {
    pub custom_type: String,
    pub display: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "snake_case")]
pub enum SubmissionKind {
    Prompt,
    Steer,
    FollowUp,
    /// Held until a turn boundary or the next run; never starts a run.
    Quiet,
    /// A teammate's message (`send`): delivered at the next turn boundary or
    /// by `wait`, never as a steer.
    Mail,
}

/// An entry with its position: the 0-based line index after the header.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, specta::Type)]
pub struct SeqEntry {
    pub seq: u64,
    pub entry: Arc<Entry>,
}

/// One listed session, built from its header line, its latest `session_info` entry and
/// file metadata.
#[derive(Debug, Clone, PartialEq, Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct SessionInfo {
    pub path: PathBuf,
    pub id: String,
    pub timestamp: String,
    pub cwd: PathBuf,
    pub parent_session: Option<PathBuf>,
    pub spawn: Option<SpawnLink>,
    pub backend: SessionBackend,
    pub name: Option<String>,
    pub icon: Option<String>,
    pub source: Option<NameSource>,
    /// File modification time in Unix milliseconds.
    pub modified_at: i64,
}

#[derive(Deserialize, specta::Type)]
#[serde(untagged)]
enum CustomMessageContent {
    Text(String),
    Blocks(Vec<UserBlock>),
}

/// Reads a present field, `null` included, as `Some`; pair with `#[serde(default)]` so only
/// a missing field is `None`.
pub(crate) fn present<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(d).map(Some)
}

/// pi stores `custom_message` content as a string or a block array.
fn user_content<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<UserBlock>, D::Error> {
    Ok(match CustomMessageContent::deserialize(deserializer)? {
        CustomMessageContent::Text(text) => vec![UserBlock::Text { text }],
        CustomMessageContent::Blocks(blocks) => blocks,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn persisted_write_ceiling_rejects_zero_layers() {
        let mut link = json!({"parentSessionId": "parent", "depth": 1, "spec": {}});
        let read = |link: &Value| SpawnLink::deserialize(link).map(|link| link.writes);

        assert_eq!(read(&link).unwrap(), None);
        link["writes"] = Value::Null;
        assert_eq!(read(&link).unwrap(), None);

        link["writes"] = json!([]);
        assert!(read(&link).is_err());
        for old_root in [json!({"path": "/repo/plans"}), json!({"url": "local://"})] {
            link["writes"] = json!([[old_root]]);
            assert!(read(&link).is_err());
        }

        link["writes"] = json!([[]]);
        assert_eq!(
            read(&link).unwrap(),
            Some(WriteScope {
                layers: vec![Vec::new()],
            })
        );
    }
}
