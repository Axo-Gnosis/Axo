//! axo's coding-agent core: the built-in tools, Nix dev-shell exec, prompt and context
//! assembly, config, and sessions on top of `axo-ai` and `axo-agent`.

mod axo;
mod commands;
mod compaction;
mod config;
pub mod context;
mod coordination;
mod error;
pub mod exec;
pub mod ext;
mod host;
mod input;
mod jobs;
mod models;
mod oneshot;
mod recovery;
pub mod schemes;
pub mod script;
mod session;
pub mod store;
pub mod tools;

pub use axo::{Axo, AxoBuilder, Catalog};
pub use commands::{
    Command, CommandHandler, CommandInfo, CommandKind, CommandPolicy, RegisteredCommand,
    valid_command_name,
};
pub use config::{
    AskSettings, BashSettings, CacheTtl, CacheTtlSettings, CacheWarming, CodemodeSettings,
    CompactionSettings, ConfigLayer, ConfigSource, DevShellMode, EffectiveConfig, EnabledExtension,
    ExtensionListError, PROMPT_NAMES, ProjectAccess, ProjectFiles, ProjectSettings, PromptOverride,
    ReadSettings, RetrySettings, ServiceTierSettings, Settings, SubagentSettings, SubagentTier,
    SummaryRequest, TargetChoice, TierOnModelChange, USER_ONLY_KEYS, UserConfig,
    valid_extension_id,
};
pub use context::agents::{AgentSpec, RunAs};
pub use context::definitions::Definitions;
pub use context::keywords::{KeywordMatch, KeywordSettings, KeywordSpec};
pub use context::modes::{BashAccess, ModeResult, ModeSpec, ToolLimits};
pub use context::prompt::valid_section_name;
pub use context::skills::{Skill, SkillReader};
pub use context::{Diagnostic, DiagnosticOrigin};
pub use coordination::{
    CoordinationEvent, CoordinationMessage, CoordinationPage, CoordinationReceiptUpdate,
    CoordinationSnapshot, KillReceipt, MessageKind, ParticipantRecord, RecipientDelivery,
    RecipientStatus, RoomScope, SendKind, SendReceipt, Sender, SpawnReceipt, SubmissionProvenance,
    TeamSummary, WaitReason, WaitReceipt,
};
pub use error::{CompletionDetails, Error, ErrorCode};
pub use exec::devshell::DevShellEnv;
pub use exec::host::{
    OutputChunk, OutputError, OutputStream, Pipe, PipeChunk, ProcessSupervisor, Sandbox,
    Supervision,
};
pub use exec::{EnvMap, ExecEnv, Resolved, StaticEnv};
pub use host::SessionPage;
pub use input::{PromptInput, PromptPart};
pub use jobs::{
    ChildProgress, CommandExit, CommandOutput, JobInfo, JobKind, JobMessageInfo, JobStatus, Killer,
    MessageDelivery, OutputProgress, Promotion, ScriptExit, ToolActivity, jobs_from_entries,
};
pub use models::CompletionRequest;
pub use schemes::{
    Scheme, SchemeContext, SchemeRead, SchemeUrl, Schemes, Target, valid_scheme_name,
};
pub use session::transfer::{Packed, Unpacked};
pub use session::wire::{EntryPage, OutputPage};
pub use session::{
    AcceptResultOptions, AckedMidTurn, ActiveModel, Activity, Attach, AttributedChange,
    ChangeAnchor, ChangeOutcome, ChangeScope, ChildHandle, CollectedChanges,
    ContextFilesInspection, ContextUsage, DeliveryMode, DriverAnswer, DriverCompleteRequest,
    DriverInfo, DriverInitContext, DriverModel, DriverNavigateMode, DriverNavigateOutcome,
    DriverNavigateRequest, DriverRegistry, DriverRun, DriverSideRequest, DriverToolOutcome,
    ExpectedDisk, Fork, ForkOutcome, GuidanceOptions, HostDelivery, HostMessage, LiveSide,
    LiveSnapshot, MaintenanceKind, MidTurnAck, ModeGuidance, PendingMidTurn, PendingNestedCall,
    PendingResult, PromptInspection, PromptRequest, PromptResult, QueuedInput, RecoveryPolicy,
    Registrations, RequestSetup, RequestedTarget, RestoreConflict, RestoreError, RestoreFile,
    RestoreRequest, RestoreResult, RestoreTarget, ResultAccepted, ResultResolution, RunCancel,
    SelectionSkip, Session, SessionBackend, SessionCapabilities, SessionDriver,
    SessionDriverFactory, SessionEvent, SessionEventKind, SessionGuidance, SessionOptions,
    SessionToolInfo, SetupSnapshot, ShakeMode, SideRequest, SideResult, SideUpdate, SkipReason,
    SpawnContext, SpawnDecision, SpawnHook, SpawnOrigin, SpawnRequest, SpawnTeam,
    SquashedTreeChange, StoredBlob, TeamHandle, TeamMemberRequest, TeamRequest, ToolCallOutcome,
    ToolInvocationStyle, ToolPolicy, ToolScope, load_coordination, load_coordination_history,
};
pub use store::{
    ChangeCause, CompactionReason, ContextReplacement, Entry, EntryBase, EntryId, FORMAT_VERSION,
    Header, JsonlStore, ModeRestore, NameSource, ProjectedDriverState, ProjectedSource, Projection,
    ReplySetup, RosterEntry, RunOutcome, SeqEntry, SessionInfo, SessionStore, SessionWriter,
    SpawnLink, StepItem, StepStatus, SubmissionKind, SubmittedCustom, TIMESTAMP_FORMAT, TeamLink,
    TeamRef, project,
};
pub use tools::{
    Answer, AnswerValue, AskBlock, BashRequest, ChangeSource, ChoiceQuestion, CommandRequest,
    Exposure, FileAccess, FileChange, FileRead, FileRecord, FileWrite, HostTool, LedgerRecord,
    LineDiff, MAX_SNAPSHOT_BYTES, MarkdownBlock, NumberQuestion, Omitted, OutputSlot,
    ProcessedImage, QuestionOption, SessionTools, ShellKind, ShellUnit, SnapshotBlob,
    SnapshotStore, SquashedChange, TextQuestion, ToolAccess, ToolFactory, ToolGroupLoader,
    WriteRoot, WriteScope, Written, classify_bash, detect_image_mime, file_changes, file_details,
    file_records, file_records_in, process_image, squash, valid_tool_name,
};

#[cfg(doctest)]
mod markdown_doctests {
    #[doc = include_str!("../../../README.md")]
    mod readme {}

    #[doc = include_str!("../docs/README.md")]
    mod docs_readme {}

    #[doc = include_str!("../docs/configuration.md")]
    mod configuration {}

    #[doc = include_str!("../docs/prompts-and-context.md")]
    mod prompts_and_context {}

    #[doc = include_str!("../docs/sessions-and-compaction.md")]
    mod sessions_and_compaction {}

    #[doc = include_str!("../docs/extension-api.md")]
    mod extension_api {}
}
