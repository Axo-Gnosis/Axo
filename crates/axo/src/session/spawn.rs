//! Child derivation, host spawn policy, and asynchronous admission.

use std::borrow::Cow;
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock, PoisonError, Weak};

use async_trait::async_trait;
use axo_agent::{
    QueuedMessage, Replay, Tool, ToolContext, ToolError, ToolInvocationId, ToolOutput,
};
use axo_ai::{ServiceTier, ThinkingLevel, ToolCall, UserBlock};
use axo_macros::expose;
use indexmap::IndexMap;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::oneshot;
use tracing::warn;

use super::children::ChildSeed;
use super::coordination::format_catchup;
use super::coordination_log::NewCoordinationMessage;
use super::delivery::{FirstPrompt, plain_text};
use super::driver::{ActiveModel, SessionBackend};
use super::modes::ENTER_MODE;
use super::{Engine, Inherited, Layers, Registrations, Session, SessionHooks, SessionSetup};
use crate::config::{SubagentSettings, SubagentTier};
use crate::context::agents::{AgentDef, AgentSpec, member_name_problem};
use crate::context::definitions::FileDefinitions;
use crate::context::modes::{BashAccess, ModeSpec, ToolLimits};
use crate::coordination::{
    MessageKind, ParticipantRecord, RecipientDelivery, RecipientStatus, RoomScope, SendKind,
    Sender, SpawnReceipt, SubmissionProvenance, TeamSummary,
};
use crate::error::Error;
use crate::input::{PromptInput, PromptPart};
use crate::jobs::JobRegistry;
use crate::jobs::child::{ChildMessage, ChildPhase, ChildRun};
use crate::store::{Entry, Header, Projection, RosterEntry, SpawnLink, TeamLink};
use crate::tools::WriteScope;
use crate::tools::ask::ASK;
use crate::tools::call::CALL;
use crate::tools::output::YIELD;

pub(crate) const SPAWN: &str = "spawn";

const SOLO_FALLBACK_NAMES: &[&str] = &[
    "amber", "ash", "birch", "brook", "cedar", "cinder", "clover", "coral", "crane", "dune",
    "fern", "finch", "flint", "frost", "grove", "hazel", "heron", "jade", "lark", "linden",
    "maple", "moss", "onyx", "otter", "pine", "quartz", "reed", "robin", "sage", "slate", "spruce",
    "wren",
];

fn deduplicate_name(base: &str, taken: &HashSet<String>) -> String {
    if !taken.contains(base) {
        return base.to_owned();
    }
    let mut suffix = 2u32;
    loop {
        let candidate = format!("{base}-{suffix}");
        if !taken.contains(&candidate) {
            return candidate;
        }
        suffix += 1;
    }
}

fn resolve_solo_name(requested: Option<&str>, taken: &HashSet<String>) -> String {
    if let Some(raw) = requested {
        let candidate = raw.trim().to_ascii_lowercase();
        if !candidate.is_empty() && member_name_problem(&candidate).is_none() {
            return deduplicate_name(&candidate, taken);
        }
    }
    let start = (rand::random::<u32>() as usize) % SOLO_FALLBACK_NAMES.len();
    for offset in 0..SOLO_FALLBACK_NAMES.len() {
        let word = SOLO_FALLBACK_NAMES[(start + offset) % SOLO_FALLBACK_NAMES.len()];
        if !taken.contains(word) {
            return word.to_owned();
        }
    }
    let base = SOLO_FALLBACK_NAMES[start];
    deduplicate_name(base, taken)
}

/// Strip exactly one explicit `agent://` reference with the shared URL parser; any other selector is
/// returned unchanged. The catalog lookup validates the entire remaining name.
fn catalog_name(selector: &str) -> &str {
    match crate::schemes::split(selector) {
        Some((scheme, name)) if scheme == "agent" => name,
        _ => selector,
    }
}

#[derive(Debug, Clone, Default, serde::Deserialize, specta::Type)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct SpawnRequest {
    /// Short one-word display name for this solo subagent; a friendly word is picked when omitted.
    pub name: Option<String>,
    /// A catalog name or `agent://<name>`. Omit to delegate to a copy of this session.
    pub agent: Option<String>,
    /// Role or standing instructions for this subagent; appended to the catalog agent's body when `agent` is also set.
    pub instructions: Option<String>,
    /// Subset of available tools to expose; narrows the catalog agent's tools when `agent` is also set.
    pub tools: Option<Vec<String>>,
    /// The child's first prompt.
    pub task: PromptInput,
    /// A model selector; wins over every other model source.
    pub model: Option<String>,
    /// JSON Schema of the result; overrides the agent's own `output`.
    pub output: Option<Value>,
}

#[derive(Debug, Clone, Default, serde::Deserialize, specta::Type)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct TeamRequest {
    /// A catalog team name or `agent://<name>`; exclusive with `members`.
    pub team: Option<String>,
    /// An ad-hoc roster, in order; exclusive with `team`.
    pub members: Vec<TeamMemberRequest>,
    /// Shared task given to every member; combined with per-member `member.task` or `tasks[name]` when both are set.
    pub task: Option<PromptInput>,
    /// Per-member first prompts by roster name (useful for catalog teams).
    pub tasks: IndexMap<String, PromptInput>,
}

#[derive(Debug, Clone, Default, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct TeamMemberRequest {
    pub name: String,
    /// A catalog name or `agent://<name>`; omit to delegate to a copy of this session.
    pub agent: Option<String>,
    /// Role or standing instructions for this member; appended to the catalog agent's body when `agent` is also set.
    pub instructions: Option<String>,
    /// Subset of available tools to expose; narrows the catalog agent's tools when `agent` is also set.
    pub tools: Option<Vec<String>>,
    /// A model selector; wins over every other model source.
    pub model: Option<String>,
    /// JSON Schema of the result; overrides the agent's own `output`.
    pub output: Option<Value>,
    /// This member's specific assignment (optional when `TeamRequest::task` is set).
    pub task: Option<PromptInput>,
}

pub struct TeamHandle {
    /// `team_N`.
    pub team: String,
    /// Roster order.
    pub members: Vec<(String, ChildHandle)>,
}

fn prompt_has_content(input: &PromptInput) -> bool {
    input.parts.iter().any(|part| match part {
        PromptPart::Text { text } | PromptPart::Paste { text } => !text.trim().is_empty(),
        PromptPart::File { .. } | PromptPart::Content { .. } | PromptPart::Saved { .. } => true,
    })
}

fn combine_prompt(
    shared: Option<&PromptInput>,
    specific: Option<PromptInput>,
) -> Option<PromptInput> {
    let shared = shared.filter(|input| prompt_has_content(input));
    let specific = specific.filter(prompt_has_content);
    match (shared, specific) {
        (Some(shared), Some(specific)) => {
            if let ([PromptPart::Text { text: a }], [PromptPart::Text { text: b }]) =
                (shared.parts.as_slice(), specific.parts.as_slice())
            {
                return Some(format!("{}\n\n{}", a.trim_end(), b.trim_start()).into());
            }
            let mut parts = shared.parts.clone();
            parts.push(PromptPart::Text {
                text: "\n\n".into(),
            });
            parts.extend(specific.parts);
            Some(PromptInput { parts })
        }
        (Some(shared), None) => Some(shared.clone()),
        (None, Some(specific)) => Some(specific),
        (None, None) => None,
    }
}

fn append_context(mut input: PromptInput, context: Option<&str>) -> PromptInput {
    let Some(context) = context.filter(|c| !c.trim().is_empty()) else {
        return input;
    };
    if let [PromptPart::Text { text }] = input.parts.as_mut_slice() {
        text.push_str("\n\nContext:\n");
        text.push_str(context);
    } else {
        input.parts.push(PromptPart::Text {
            text: format!("\n\nContext:\n{context}"),
        });
    }
    input
}

pub struct ChildHandle {
    /// The parent's row, `agent_N`.
    pub job: String,
    /// Short display name for this child (roster name for team members, solo name otherwise).
    pub name: String,
    pub session: Arc<Session>,
}

#[expose]
impl ChildHandle {
    #[ext(skip = "live child handle; session.spawn returns the receipt")]
    pub fn receipt(&self) -> SpawnReceipt {
        SpawnReceipt::Child {
            job: self.job.clone(),
            name: Some(self.name.clone()),
        }
    }
}

#[expose]
impl TeamHandle {
    #[ext(skip = "live team handle; session.spawnTeam returns the receipt")]
    pub fn receipt(&self) -> SpawnReceipt {
        SpawnReceipt::Team {
            team: self.team.clone(),
            jobs: self
                .members
                .iter()
                .map(|(name, child)| (name.clone(), child.job.clone()))
                .collect(),
        }
    }
}

/// Host spawn policy; hooks run in order, the first `Block` wins and `Replace` feeds the next hook.
#[async_trait]
pub trait SpawnHook: Send + Sync {
    async fn before_spawn(&self, spawn: &SpawnContext<'_>) -> SpawnDecision;
}

/// Who asked for a spawn.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, specta::Type)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum SpawnOrigin {
    /// `Session::spawn` or `Session::spawn_team`.
    Host,
    /// The model's `spawn` tool call.
    Tool { call_id: String },
}

/// A team member being spawned, for spawn hooks.
#[derive(Debug, Clone, Copy, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct SpawnTeam<'a> {
    /// The catalog team; `None` for ad-hoc teams.
    pub name: Option<&'a str>,
    /// The roster name.
    pub member: &'a str,
}

#[derive(serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct SpawnContext<'a> {
    /// The resolved spec, subagent defaults applied.
    pub spec: &'a AgentSpec,
    /// The catalog name; `None` for inline specs and plain delegates.
    pub agent: Option<&'a str>,
    /// The parent's mode applied to this spawn: selected for host spawns, effective for tool spawns.
    pub mode: Option<&'a ModeSpec>,
    /// The inherited tool ceiling the child will run under.
    pub limits: &'a ToolLimits,
    /// The parent's effective bash access, under `mode`; the child's ceiling, never loosened below.
    pub bash: BashAccess,
    /// The parent's effective write scope, under `mode`; the child's ceiling, never loosened below.
    pub writes: Option<&'a WriteScope>,
    pub model: &'a ActiveModel,
    pub thinking: ThinkingLevel,
    /// The child's chosen service tier; it applies only on models that support it.
    pub service_tier: ServiceTier,
    pub task: &'a PromptInput,
    /// The child's depth (1 for a root session's child).
    pub depth: u32,
    pub parent_session_id: &'a str,
    pub origin: &'a SpawnOrigin,
    pub team: Option<SpawnTeam<'a>>,
}

#[allow(clippy::large_enum_variant)] // One owned policy result; boxing adds an allocation per replacement.
pub enum SpawnDecision {
    Allow,
    Block(String),
    Replace(AgentSpec),
}

fn normalize(spec: &mut AgentSpec, settings: &SubagentSettings) {
    if spec.context_files.is_none() {
        spec.context_files = settings.context_files.clone();
    }
    spec.max_turns = Some(spec.max_turns.unwrap_or(settings.max_turns));
}

fn validate_output(output: Option<&Value>) -> Result<(), Error> {
    if let Some(output) = output {
        jsonschema::validator_for(output)
            .map_err(|error| Error::InvalidInput(format!("Invalid output schema: {error}")))?;
    }
    Ok(())
}

pub(super) fn child_seed(hooks: &SessionHooks, path: PathBuf, link: SpawnLink) -> ChildSeed {
    let parent = &hooks.inherited;
    let defs = hooks.definitions.get();
    let (sections, tools) = {
        let base = hooks
            .shape_base
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        (base.host_sections.clone(), base.host_tool_factories.clone())
    };
    let inherited = Arc::new(Inherited {
        cwd: parent.cwd.clone(),
        config: parent.config.clone(),
        docs_dir: parent.docs_dir.clone(),
        harness_name: parent.harness_name.clone(),
        files: Arc::new(FileDefinitions {
            agents: defs.agents.clone(),
            skills: defs.skills.clone(),
            ..Default::default()
        }),
        definition_diagnostics: Vec::new(),
        agent: Some(link.spec.clone()),
        streamer: parent.streamer.clone(),
        models: parent.models.clone(),
        drivers: parent.drivers.clone(),
        exec: parent.exec.clone(),
        supervisor: parent.supervisor.clone(),
        script_pool: parent.script_pool.clone(),
        ask_enabled: false,
        store: parent.store.clone(),
        sessions: parent.sessions.clone(),
        run_slots: parent.run_slots.clone(),
        docs: Some(hooks.prompt.sources.docs),
        local_dir: Some(hooks.local_dir.clone()),
    });
    ChildSeed {
        path,
        link,
        inherited,
        registrations: Registrations {
            sections,
            tools,
            tool_group_loaders: hooks.tools.deferred.loaders(),
            schemes: hooks.host_schemes(),
            tool_policies: hooks.policies(),
            spawn_hooks: hooks.spawn_hooks(),
            ..Default::default()
        },
    }
}

#[expose(block = SESSION_SPAWN, object = "session")]
impl Session {
    #[ext(skip = "returns live child sessions; the wire method returns the receipt")]
    pub async fn spawn(&self, request: SpawnRequest) -> Result<ChildHandle, Error> {
        self.hooks.spawn(request, None).await
    }

    #[ext(skip = "returns live child sessions; the wire method returns the receipt")]
    pub async fn spawn_team(&self, request: TeamRequest) -> Result<TeamHandle, Error> {
        self.hooks.spawn_team(request, None, None).await
    }
}

pub(super) struct ToolAdmission {
    pub(super) call_id: String,
    pub(super) invocation: ToolInvocationId,
}

struct Resolved {
    spec: AgentSpec,
    agent: Option<String>,
    model: ActiveModel,
    thinking: ThinkingLevel,
    tier: ServiceTier,
    selector: Option<String>,
    limits: ToolLimits,
    bash: BashAccess,
    writes: Option<WriteScope>,
}

struct Launch {
    resolved: Resolved,
    name: Option<String>,
    task: PromptInput,
    header: Header,
    team: Option<TeamLink>,
}

impl SessionHooks {
    fn child_depth(&self) -> Result<u32, Error> {
        if self.shutdown.load(Ordering::Acquire) {
            return Err(Error::SpawnBlocked("The session is shutting down".into()));
        }
        let settings = &self.inherited.config.settings;
        let depth = self.child.as_ref().map_or(0, |child| child.link.depth) + 1;
        if depth > settings.subagents.max_depth {
            return Err(Error::SpawnBlocked(format!(
                "Spawn depth limit {} reached",
                settings.subagents.max_depth
            )));
        }
        Ok(depth)
    }

    fn parent_tools(&self) -> Vec<String> {
        let shape = self
            .prompt
            .shape
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        shape
            .tools
            .iter()
            .chain(shape.deferred.iter().map(|entry| &entry.tool))
            .map(|tool| tool.name())
            .filter(|name| !matches!(*name, ASK | YIELD | CALL | ENTER_MODE))
            .map(str::to_owned)
            .collect()
    }

    fn base_spec(
        &self,
        agent: Option<&str>,
        instructions: Option<&str>,
        tools: Option<Vec<String>>,
        output: Option<Value>,
        parent_tools: &[String],
        origin: &SpawnOrigin,
    ) -> Result<AgentSpec, Error> {
        let mut spec = match agent {
            Some(selector) => {
                let name = catalog_name(selector);
                let defs = self.definitions.get();
                let Some(definition @ AgentDef::Agent(spec)) = defs.agent_def(name) else {
                    return Err(Error::AgentNotFound(name.to_owned()));
                };
                if !definition.allows_subagent() {
                    return Err(Error::AgentNotSubagent(name.to_owned()));
                }
                spec.clone()
            }
            None => {
                let persona = match origin {
                    SpawnOrigin::Host => self.selected_agent(),
                    SpawnOrigin::Tool { .. } => self.effective_agent(),
                };
                AgentSpec {
                    tools: persona.and_then(|a| a.tools),
                    ..Default::default()
                }
            }
        };
        if let Some(extra) = instructions.map(str::trim).filter(|s| !s.is_empty()) {
            if spec.body.trim().is_empty() {
                spec.body = extra.to_owned();
            } else {
                spec.body = format!("{}\n\n{extra}", spec.body.trim_end());
            }
        }
        if let Some(requested_tools) = tools {
            for tool in &requested_tools {
                if !parent_tools.contains(tool) {
                    return Err(Error::InvalidInput(format!(
                        "Tool \"{tool}\" is not available to this session"
                    )));
                }
                if let Some(allowed) = &spec.tools
                    && !allowed
                        .iter()
                        .any(|pattern| crate::context::modes::tool_pattern_matches(pattern, tool))
                {
                    return Err(Error::InvalidInput(format!(
                        "Tool \"{tool}\" is not allowed by agent \"{}\"",
                        spec.name
                    )));
                }
            }
            spec.tools = Some(requested_tools);
        }
        if let Some(output) = output {
            validate_output(Some(&output))?;
            spec.output = Some(output);
        }
        Ok(spec)
    }

    async fn resolve(
        &self,
        mut spec: AgentSpec,
        requested_model: Option<&str>,
        task: &PromptInput,
        depth: u32,
        origin: &SpawnOrigin,
        team: Option<SpawnTeam<'_>>,
    ) -> Result<Resolved, Error> {
        // Only catalog specs have a name. Keep that identity even if a hook replaces the spec.
        let agent = (!spec.name.is_empty()).then(|| spec.name.clone());
        let settings = &self.inherited.config.settings;
        let (persona, mode) = match origin {
            SpawnOrigin::Host => (self.selected_agent(), self.selected_mode()),
            SpawnOrigin::Tool { .. } => (self.effective_agent(), self.effective_mode()),
        };
        let limits = match &self.child {
            Some(child) => child.link.limits.clone(),
            None => mode
                .as_ref()
                .map(|mode| mode.tools.clone())
                .unwrap_or_default(),
        };
        let (bash, writes) = self.restrictions_with(persona.as_ref(), mode.as_deref());
        normalize(&mut spec, &settings.subagents);
        let select = |spec: &AgentSpec| -> Result<_, Error> {
            let cascade = settings.first_target(
                &self.inherited.models,
                &self.inherited.drivers,
                [
                    requested_model,
                    agent
                        .as_ref()
                        .and_then(|name| settings.subagents.models.get(name))
                        .map(String::as_str),
                    spec.model.as_deref(),
                    settings.subagents.default_model.as_deref(),
                ],
            )?;
            let parent = self.selection();
            let selector = cascade
                .target
                .as_ref()
                .and(cascade.selector)
                .map(str::to_owned);
            let mut extra_thinking = cascade.thinking;
            let mut extra_tier = cascade.tier;
            let model = match cascade.target.or(parent.model) {
                Some(model) => model,
                None => {
                    let choice = crate::axo::default_target(
                        &self.inherited.config,
                        &self.inherited.models,
                        &self.inherited.drivers,
                    )?
                    .ok_or(Error::NoModel)?;
                    extra_thinking = extra_thinking.or(choice.thinking);
                    extra_tier = extra_tier.or(choice.tier);
                    choice.target.ok_or(Error::NoModel)?
                }
            };
            let parent_thinking = parent.thinking.unwrap_or(settings.default_thinking_level);
            let parent_tier = parent.tier.unwrap_or(ServiceTier::Standard);
            let thinking = model.clamp_thinking(extra_thinking.unwrap_or(parent_thinking));
            let tier = extra_tier.unwrap_or(match settings.subagents.service_tier {
                SubagentTier::Inherit => parent_tier,
                SubagentTier::Standard => ServiceTier::Standard,
            });
            Ok((model, thinking, tier, selector))
        };
        let (mut model, mut thinking, mut tier, mut selector) = select(&spec)?;
        for hook in self.spawn_hooks() {
            match hook
                .before_spawn(&SpawnContext {
                    spec: &spec,
                    agent: agent.as_deref(),
                    mode: mode.as_deref(),
                    limits: &limits,
                    bash,
                    writes: writes.as_ref(),
                    model: &model,
                    thinking,
                    service_tier: tier,
                    task,
                    depth,
                    parent_session_id: &self.session_id,
                    origin,
                    team,
                })
                .await
            {
                SpawnDecision::Allow => {}
                SpawnDecision::Block(reason) => return Err(Error::SpawnBlocked(reason)),
                SpawnDecision::Replace(replacement) => {
                    spec = replacement;
                    normalize(&mut spec, &settings.subagents);
                    validate_output(spec.output.as_ref())?;
                    (model, thinking, tier, selector) = select(&spec)?;
                }
            }
        }
        Ok(Resolved {
            spec,
            agent,
            model,
            thinking,
            tier,
            selector,
            limits,
            bash,
            writes,
        })
    }

    async fn launch(
        &self,
        children: Vec<Launch>,
        depth: u32,
        tool: Option<ToolAdmission>,
    ) -> Result<Vec<ChildHandle>, Error> {
        struct PreparedChild {
            child: Arc<Session>,
            seed: Arc<ChildSeed>,
            model: String,
            first: FirstPrompt,
            task_text: String,
            board_max_seq: Option<u64>,
        }
        struct ClaimedChild {
            child: Arc<Session>,
            seed: Arc<ChildSeed>,
            model: String,
            message: QueuedMessage,
            first_sub_id: Option<String>,
            task_text: String,
            board_max_seq: Option<u64>,
        }

        let root_log = self.coordination_log();
        let sender = self.self_sender(root_log.as_deref());
        let parent_label = match &sender {
            Sender::Agent { label, .. } => label.clone(),
            Sender::User => "user".to_owned(),
        };
        let mut prepared = Vec::with_capacity(children.len());
        for Launch {
            resolved,
            name,
            task,
            mut header,
            team,
        } in children
        {
            let Resolved {
                spec,
                agent,
                model,
                thinking,
                tier,
                selector,
                limits,
                bash,
                writes,
            } = resolved;
            let link = SpawnLink {
                root_session_id: self.root_session_id.clone(),
                parent_session_id: self.session_id.clone(),
                call_id: tool.as_ref().map(|tool| tool.call_id.clone()),
                depth,
                agent,
                name,
                model: selector,
                spec,
                limits,
                bash,
                writes,
                team,
            };
            let backend = model.backend();
            let driver_factory = match &backend {
                SessionBackend::Driver { driver } => Some(
                    self.inherited
                        .drivers
                        .get(driver)
                        .ok_or_else(|| Error::DriverNotFound(driver.clone()))?,
                ),
                SessionBackend::Native | SessionBackend::Driven => None,
            };
            header.backend = backend.clone();
            header.spawn = Some(link.clone());
            let child_id = header.id.clone();
            let writer = self.inherited.store.create(header).await?;
            let seed = Arc::new(child_seed(self, writer.path().to_path_buf(), link));
            let expanded_model = model.selector();
            let child_tier = backend.is_native().then_some(tier);
            let child = Arc::new(
                Session::start(SessionSetup {
                    inherited: seed.inherited.clone(),
                    layers: Layers {
                        host: seed.registrations.clone(),
                        ..Default::default()
                    },
                    merged: None,
                    initial_backend: backend.clone(),
                    backend,
                    driver_factory,
                    driver_launch: crate::session::DriverLaunch::Create,
                    model: Some(model),
                    thinking: Some(thinking),
                    tier: child_tier,
                    session_id: child_id.clone(),
                    writer,
                    entries: Vec::new(),
                    projection: Projection::default(),
                    recovery: None,
                    link: Some(seed.link.clone()),
                })
                .await?,
            );
            let task_text = plain_text(&task.parts);
            let mut effective_task = task;
            let board_max_seq = if let Some(log) = &root_log {
                let (board_msgs, board_omitted) = log.unread_wave_board_messages(&child_id);
                if let Some(last) = board_msgs.last() {
                    let block = format_catchup(&RoomScope::Board, &board_msgs, board_omitted);
                    effective_task.parts.push(PromptPart::Text {
                        text: format!("\n\n{block}"),
                    });
                    Some(last.seq)
                } else {
                    None
                }
            } else {
                None
            };
            let parent_provenance = SubmissionProvenance::Agent {
                session_id: self.session_id.clone(),
                route: SendKind::FollowUp,
                name: Some(parent_label.clone()),
                call_id: tool.as_ref().map(|t| t.call_id.clone()),
                coordination_id: None,
                room: Some(RoomScope::Board),
            };
            let first = child
                .prepare_first(effective_task, Some(parent_provenance))
                .await?;
            prepared.push(PreparedChild {
                child,
                seed,
                model: expanded_model,
                first,
                task_text,
                board_max_seq,
            });
        }
        // ponytail: an I/O failure from here until the parent's child_start leaves unreachable
        // child files; add SessionStore::delete if that shows up.
        let mut claimed = Vec::with_capacity(prepared.len());
        for item in prepared {
            let first_sub_id = item.first.submission_id().map(str::to_owned);
            let message = item.child.claim_first(item.first).await?;
            claimed.push(ClaimedChild {
                child: item.child,
                seed: item.seed,
                model: item.model,
                message,
                first_sub_id,
                task_text: item.task_text,
                board_max_seq: item.board_max_seq,
            });
        }
        let jobs = &self.tools.runner.jobs;
        let ids: Vec<_> = claimed
            .iter()
            .map(|item| {
                let link = &item.seed.link;
                jobs.reserve_child(ChildRun {
                    session_id: item.child.hooks.session_id.clone(),
                    call_id: tool.as_ref().map(|tool| tool.call_id.clone()),
                    depth: link.depth,
                    // Stamped by `child_start_entry`.
                    started_at: 0,
                    path: item.child.path().to_path_buf(),
                    agent: link.agent.clone(),
                    model: item.model.clone(),
                    phase: ChildPhase::Queued,
                    // Live from creation; the session table re-pins and parks it later.
                    resident: true,
                    progress: None,
                    unread_mail: 0,
                    tree_usage: Default::default(),
                    team: link.team.as_ref().map(TeamLink::team_ref),
                    last_idle_outcome: None,
                })
            })
            .collect();
        if let Err(error) = self
            .append(ids.iter().map(|id| jobs.child_start_entry(*id)).collect())
            .await
        {
            for id in ids {
                jobs.child_rejected(id);
            }
            return Err(error);
        }
        if let Some(tool) = tool {
            jobs.admit_on_result(tool.invocation, ids.clone());
        } else {
            for id in &ids {
                jobs.admit_child(*id).await;
            }
        }
        let is_team = claimed
            .first()
            .is_some_and(|item| item.seed.link.team.is_some());
        let mut handles = Vec::with_capacity(claimed.len());
        let mut first_runs = Vec::with_capacity(claimed.len());
        for (item, id) in claimed.into_iter().zip(ids) {
            let job_id = id.to_string();
            let child_id = item.child.hooks.session_id.clone();
            let label = item
                .seed
                .link
                .team
                .as_ref()
                .map(|t| t.member.clone())
                .or_else(|| item.seed.link.name.clone())
                .unwrap_or_else(|| job_id.clone());
            if let Some(log) = &root_log {
                log.record_participant(ParticipantRecord {
                    session_id: child_id.clone(),
                    parent_session_id: Some(self.session_id.clone()),
                    job_id: Some(job_id),
                    label: label.clone(),
                    agent: item.seed.link.agent.clone(),
                    model: Some(item.model),
                    team: item.seed.link.team.as_ref().map(|t| TeamSummary {
                        owner_session_id: self.session_id.clone(),
                        team_id: t.id.clone(),
                        name: t.name.clone(),
                        member: t.member.clone(),
                    }),
                });
                log.append_message(NewCoordinationMessage {
                    scope: RoomScope::Board,
                    from: sender.clone(),
                    kind: MessageKind::Task,
                    wake: Vec::new(),
                    text: item.task_text,
                    ref_id: None,
                    recipients: vec![RecipientDelivery {
                        session_id: child_id.clone(),
                        label: label.clone(),
                        submission_id: item.first_sub_id.clone(),
                        message_ref: None,
                        status: RecipientStatus::Queued,
                    }],
                });
                if let (Some(sub_id), Some(max_seq)) =
                    (item.first_sub_id.as_deref(), item.board_max_seq)
                {
                    log.reserve_cursors(sub_id, vec![(child_id.clone(), "board".into(), max_seq)]);
                }
            }
            self.inherited
                .sessions
                .insert_live(child_id, item.seed, item.child.clone());
            first_runs.push(item.message);
            handles.push(ChildHandle {
                job: id.to_string(),
                name: label,
                session: item.child,
            });
        }
        if is_team {
            let mut senders = Vec::with_capacity(handles.len());
            for handle in &handles {
                let (sender, receiver) = oneshot::channel();
                *handle
                    .session
                    .hooks
                    .child
                    .as_ref()
                    .expect("child session")
                    .first_slot
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) = Some(receiver);
                senders.push(sender);
            }
            let run_slots = self.inherited.run_slots.clone();
            tokio::spawn(async move {
                let mut permit = run_slots
                    .acquire_many_owned(senders.len() as u32)
                    .await
                    .expect("never closed");
                for sender in senders {
                    let _ = sender.send(permit.split(1).expect("one permit per member"));
                }
            });
        }
        for (handle, message) in handles.iter().zip(first_runs) {
            start_first_run(&handle.session, message, jobs.clone());
        }
        Ok(handles)
    }

    pub(super) async fn spawn(
        &self,
        request: SpawnRequest,
        tool: Option<ToolAdmission>,
    ) -> Result<ChildHandle, Error> {
        let depth = self.child_depth()?;
        let parent_tools = self.parent_tools();
        let SpawnRequest {
            name,
            agent,
            instructions,
            tools,
            task,
            model,
            output,
        } = request;
        let origin = tool
            .as_ref()
            .map_or(SpawnOrigin::Host, |tool| SpawnOrigin::Tool {
                call_id: tool.call_id.clone(),
            });
        let spec = self.base_spec(
            agent.as_deref(),
            instructions.as_deref(),
            tools,
            output,
            &parent_tools,
            &origin,
        )?;
        let resolved = self
            .resolve(spec, model.as_deref(), &task, depth, &origin, None)
            .await?;
        let taken = self
            .coordination_log()
            .map(|log| log.participant_labels())
            .unwrap_or_default();
        let chosen_name = resolve_solo_name(name.as_deref(), &taken);
        let mut handles = self
            .launch(
                vec![Launch {
                    resolved,
                    name: Some(chosen_name),
                    task,
                    header: Header::new(self.inherited.cwd.clone(), None, None),
                    team: None,
                }],
                depth,
                tool,
            )
            .await?;
        Ok(handles.remove(0))
    }

    pub(super) async fn spawn_team(
        &self,
        request: TeamRequest,
        context: Option<&str>,
        tool: Option<ToolAdmission>,
    ) -> Result<TeamHandle, Error> {
        let depth = self.child_depth()?;
        let TeamRequest {
            team,
            members,
            task: shared_task,
            mut tasks,
        } = request;
        struct MemberPlan {
            request: TeamMemberRequest,
            /// Defined team file `brief` (unused for ad-hoc teams).
            brief: Option<String>,
        }
        let (members, charter, team_name) = match (team, members.is_empty()) {
            (Some(selector), true) => {
                let name = catalog_name(&selector);
                let defs = self.definitions.get();
                let definition = defs
                    .agent_def(name)
                    .ok_or_else(|| Error::AgentNotFound(name.to_owned()))?;
                let AgentDef::Team(team) = definition else {
                    return Err(Error::InvalidInput(format!(
                        "{name} is an agent, not a team"
                    )));
                };
                let members = team
                    .members
                    .iter()
                    .map(|member| MemberPlan {
                        request: TeamMemberRequest {
                            name: member.roster_name().to_owned(),
                            agent: Some(member.agent.clone()),
                            ..Default::default()
                        },
                        brief: member.brief.clone(),
                    })
                    .collect::<Vec<_>>();
                (members, team.body.clone(), Some(team.name.clone()))
            }
            (None, false) => {
                let mut names = HashSet::new();
                for member in &members {
                    let name = &member.name;
                    if let Some(problem) = member_name_problem(name) {
                        return Err(Error::InvalidInput(format!(
                            "Invalid member name \"{name}\": {problem}"
                        )));
                    }
                    if !names.insert(name) {
                        return Err(Error::InvalidInput(format!("Duplicate member \"{name}\"")));
                    }
                }
                (
                    members
                        .into_iter()
                        .map(|request| MemberPlan {
                            request,
                            brief: None,
                        })
                        .collect(),
                    String::new(),
                    None,
                )
            }
            (Some(_), false) => {
                return Err(Error::InvalidInput(
                    "TeamRequest takes team or members, not both".into(),
                ));
            }
            (None, true) => {
                return Err(Error::InvalidInput(
                    "A team needs at least one member".into(),
                ));
            }
        };
        let n = members.len();
        let max = self
            .inherited
            .config
            .settings
            .subagents
            .max_concurrent
            .max(1);
        if n > max {
            return Err(Error::SpawnBlocked(format!(
                "A team of {n} members exceeds subagents.maxConcurrent ({max})"
            )));
        }
        for key in tasks.keys() {
            if !members.iter().any(|member| &member.request.name == key) {
                return Err(Error::InvalidInput(format!(
                    "tasks names {key}, which is not a member"
                )));
            }
        }
        let mut member_tasks = Vec::with_capacity(n);
        for plan in &members {
            let name = &plan.request.name;
            let map_task = tasks.shift_remove(name).filter(prompt_has_content);
            let inline_task = plan
                .request
                .task
                .as_ref()
                .filter(|t| prompt_has_content(t))
                .cloned();
            if map_task.is_some() && inline_task.is_some() {
                return Err(Error::InvalidInput(format!(
                    "Member {name} has both member.task and tasks[{name}]; set one"
                )));
            }
            let combined = combine_prompt(shared_task.as_ref(), map_task.or(inline_task))
                .ok_or_else(|| {
                    Error::InvalidInput(format!(
                        "No task for member {name} (pass a shared task, member.task, or tasks[{name}])"
                    ))
                })?;
            member_tasks.push(append_context(combined, context));
        }
        let origin = tool
            .as_ref()
            .map_or(SpawnOrigin::Host, |tool| SpawnOrigin::Tool {
                call_id: tool.call_id.clone(),
            });
        let parent_tools = self.parent_tools();
        let mut resolved_members = Vec::with_capacity(n);
        for (plan, task) in members.into_iter().zip(member_tasks) {
            let member = plan.request;
            let spec = self.base_spec(
                member.agent.as_deref(),
                member.instructions.as_deref(),
                member.tools,
                member.output,
                &parent_tools,
                &origin,
            )?;
            let resolved = self
                .resolve(
                    spec,
                    member.model.as_deref(),
                    &task,
                    depth,
                    &origin,
                    Some(SpawnTeam {
                        name: team_name.as_deref(),
                        member: &member.name,
                    }),
                )
                .await?;
            resolved_members.push((member.name, plan.brief, resolved, task));
        }
        let id = self.tools.runner.jobs.reserve_team();
        let headers: Vec<_> = (0..n)
            .map(|_| Header::new(self.inherited.cwd.clone(), None, None))
            .collect();
        let roster: Vec<_> = resolved_members
            .iter()
            .zip(&headers)
            .map(|((name, _, resolved, _), header)| RosterEntry {
                name: name.clone(),
                description: resolved.spec.description.clone(),
                session_id: header.id.clone(),
            })
            .collect();
        let mut names = Vec::with_capacity(n);
        let children = resolved_members
            .into_iter()
            .zip(headers)
            .map(|((name, brief, resolved, task), header)| {
                names.push(name.clone());
                Launch {
                    resolved,
                    name: None,
                    task,
                    header,
                    team: Some(TeamLink {
                        id: id.clone(),
                        member: name,
                        name: team_name.clone(),
                        charter: charter.clone(),
                        brief,
                        roster: roster.clone(),
                    }),
                }
            })
            .collect();
        let handles = self.launch(children, depth, tool).await?;
        Ok(TeamHandle {
            team: id,
            members: names.into_iter().zip(handles).collect(),
        })
    }
}

fn start_first_run(child: &Session, message: QueuedMessage, jobs: Arc<JobRegistry>) {
    // The residency slot and host handles own the session, not the task it must cancel on drop.
    let hooks = child.hooks.clone();
    tokio::spawn(async move {
        let mut messages = hooks.reserve_delivery();
        messages.push(message);
        let Some(engine) = hooks.current_engine() else {
            return;
        };
        if matches!(engine, Engine::Driven) {
            return;
        }
        let outcome = engine.run_prompt(hooks.clone(), messages).await;
        if let Err(error) = outcome {
            let started = hooks
                .journal
                .view()
                .entries
                .iter()
                .any(|entry| matches!(*entry.entry, Entry::RunStart { .. }));
            if !started {
                if let Err(error) = jobs
                    .child_message(
                        &hooks.session_id,
                        ChildMessage {
                            run_id: None,
                            text: format!("The task could not start: {error}"),
                            is_error: true,
                            stopped: false,
                            partial: false,
                            note: false,
                            usage: None,
                            value: None,
                        },
                        true,
                    )
                    .await
                {
                    warn!(%error, "child startup failure delivery failed");
                }
            } else {
                warn!(%error, "child run failed");
            }
        }
    });
}

pub(crate) const PUSH_RESULT_CLAUSE: &str =
    "its result arrives automatically as a message when it finishes, so keep working or call wait.";
pub(crate) const PULL_RESULT_CLAUSE: &str =
    "call wait or read proc://agent_N/result to retrieve its result when it finishes.";
const SPAWN_DESCRIPTION: &str = "Spawn a background subagent or team (agent_N / team_N). Always give solo agents a short one-word name (e.g. auth, tests, parser). Pass agent://<name> for defined agents/teams, members for an ad-hoc team, or omit to copy yourself. Results arrive when runs finish; read proc://agent_N for status or transcript.";
const SPAWN_GUIDELINES: &[Cow<'static, str>] = &[
    Cow::Borrowed(
        "Subagents stay Idle with full context after finishing; call send to continue or follow up instead of redoing work or respawning.",
    ),
    Cow::Borrowed(
        "spawn runs in the background and wakes you when results land; keep working, call wait, or end your turn.",
    ),
];

pub(super) struct SpawnTool {
    hooks: OnceLock<Weak<SessionHooks>>,
    description: String,
    parameters: Value,
}

impl SpawnTool {
    pub(super) fn new(agents: &[AgentDef], roles: &IndexMap<String, String>) -> Self {
        let mut description = SPAWN_DESCRIPTION.to_owned();
        let mut defined = false;
        for definition in agents {
            if let AgentDef::Agent(spec) = definition {
                if !definition.allows_subagent() || spec.hidden {
                    continue;
                }
                if !defined {
                    description.push_str("\n\nListed agents:");
                    defined = true;
                }
                description.push_str("\n- ");
                description.push_str(&spec.name);
                if !spec.description.is_empty() {
                    description.push_str(": ");
                    description.push_str(&spec.description);
                }
            }
        }
        if !defined {
            description.push_str("\n\nListed agents: none.");
        }
        let mut defined_teams = false;
        for definition in agents {
            if let AgentDef::Team(team) = definition {
                if !defined_teams {
                    description.push_str("\n\nDefined teams:");
                    defined_teams = true;
                }
                description.push_str("\n- ");
                description.push_str(&team.name);
                if !team.description.is_empty() {
                    description.push_str(": ");
                    description.push_str(&team.description);
                }
                description.push_str(" (members: ");
                for (index, member) in team.members.iter().enumerate() {
                    if index > 0 {
                        description.push_str(", ");
                    }
                    description.push_str(member.roster_name());
                }
                description.push(')');
            }
        }
        if !roles.is_empty() {
            description.push_str("\nModel roles: ");
            for (index, name) in roles.keys().enumerate() {
                if index > 0 {
                    description.push_str(", ");
                }
                description.push('@');
                description.push_str(name);
            }
        }
        Self {
            hooks: OnceLock::new(),
            description,
            parameters: json!({
                "type": "object",
                "properties": {
                    "name": {
                        "type": "string",
                        "description": "Single agents only: a short one-word name (lowercase letters, digits and -, e.g. auth, tests, parser). Always provide a descriptive name; omit for teams."
                    },
                    "agent": {
                        "type": "string",
                        "description": "Catalog agent or team name (or agent://<name>), including unlisted ones. Omit agent and members to delegate to a copy of yourself."
                    },
                    "instructions": {
                        "type": "string",
                        "description": "Single agents only: role or standing instructions (appended to agent's instructions when agent is also set)."
                    },
                    "tools": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "Single agents only: subset of your tools to expose (narrows agent's tools when agent is set); omit to keep defaults."
                    },
                    "model": {
                        "type": "string",
                        "description": "Single agents only: a model selector (provider/model or @role, optional :thinking). Omit to use the agent's or your own."
                    },
                    "output": {
                        "type": "object",
                        "description": "Single agents only: JSON Schema the result must match; overrides the agent's own."
                    },
                    "task": {
                        "type": "string",
                        "description": "What the agent or team must do. For teams, shared goal given to every member (combined with per-member task if also set)."
                    },
                    "tasks": {
                        "type": "object",
                        "additionalProperties": {"type": "string"},
                        "description": "Teams only (useful for defined teams): per-member task by member name."
                    },
                    "members": {
                        "type": "array",
                        "description": "An ad-hoc team (when no defined team fits): its members, in order.",
                        "items": {
                            "type": "object",
                            "properties": {
                                "name": {
                                    "type": "string",
                                    "description": "The member's name in the team: lowercase letters, digits and -."
                                },
                                "agent": {
                                    "type": "string",
                                    "description": "Optional catalog agent name or agent://<name>; omit for a copy of yourself."
                                },
                                "instructions": {
                                    "type": "string",
                                    "description": "Optional role or standing instructions (appended to agent's instructions if agent is also set)."
                                },
                                "tools": {
                                    "type": "array",
                                    "items": {"type": "string"},
                                    "description": "Optional subset of your tools to expose (narrows agent's tools if agent is set)."
                                },
                                "model": {
                                    "type": "string",
                                    "description": "Optional model selector (provider/model or @role, optional :thinking)."
                                },
                                "output": {
                                    "type": "object",
                                    "description": "Optional JSON Schema the member's result must match."
                                },
                                "task": {
                                    "type": "string",
                                    "description": "This member's specific assignment (optional when top-level task is set)."
                                }
                            },
                            "required": ["name"],
                            "additionalProperties": false
                        }
                    },
                    "context": {
                        "type": "string",
                        "description": "Background the agent or team needs: findings, paths, constraints."
                    }
                },
                "additionalProperties": false
            }),
        }
    }

    pub(super) fn attach(&self, hooks: Weak<SessionHooks>) {
        let _ = self.hooks.set(hooks);
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SpawnArguments {
    name: Option<String>,
    agent: Option<String>,
    instructions: Option<String>,
    tools: Option<Vec<String>>,
    task: Option<String>,
    tasks: Option<IndexMap<String, String>>,
    members: Option<Vec<TeamMemberRequest>>,
    context: Option<String>,
    model: Option<String>,
    output: Option<Value>,
}

fn single_output(id: String, name: Option<String>) -> ToolOutput {
    let text = match name.as_deref().filter(|n| !n.is_empty() && *n != id) {
        Some(name) => format!("Spawned {id} ({name})."),
        None => format!("Spawned {id}."),
    };
    ToolOutput {
        content: vec![UserBlock::Text { text }],
        details: Some(
            serde_json::to_value(SpawnReceipt::Child { job: id, name })
                .expect("serializable spawn receipt"),
        ),
        ..ToolOutput::default()
    }
}

fn team_output(
    team: &str,
    name: Option<&str>,
    members: impl Iterator<Item = (String, String)>,
) -> ToolOutput {
    let jobs: IndexMap<_, _> = members.collect();
    let list = jobs
        .iter()
        .map(|(member, id)| format!("{member} {id}"))
        .collect::<Vec<_>>()
        .join(", ");
    let text = match name.filter(|name| !name.is_empty()) {
        Some(name) => format!("Spawned {team} ({name}): {list}."),
        None => format!("Spawned {team}: {list}."),
    };
    ToolOutput {
        content: vec![UserBlock::Text { text }],
        details: Some(
            serde_json::to_value(SpawnReceipt::Team {
                team: team.to_owned(),
                jobs,
            })
            .expect("serializable spawn receipt"),
        ),
        ..ToolOutput::default()
    }
}

#[async_trait]
impl Tool for SpawnTool {
    fn name(&self) -> &str {
        SPAWN
    }

    fn description(&self) -> &str {
        &self.description
    }

    fn prompt_guidelines(&self) -> &[Cow<'static, str>] {
        SPAWN_GUIDELINES
    }

    fn parameters(&self) -> &Value {
        &self.parameters
    }

    fn output_schema(&self) -> Option<&Value> {
        static SCHEMA: std::sync::LazyLock<Value> =
            std::sync::LazyLock::new(crate::tools::result_schema::<SpawnReceipt>);
        Some(&SCHEMA)
    }

    fn replay(&self, _call: &ToolCall) -> Replay {
        Replay::Safe
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        let structured = |mut output: ToolOutput| {
            if cx.parent.is_some() {
                output.structured_content.clone_from(&output.details);
            }
            output
        };
        let SpawnArguments {
            name,
            agent,
            instructions,
            tools,
            task,
            tasks,
            members,
            context,
            model,
            output,
        } = serde_json::from_value(Value::Object(cx.call.arguments.clone()))
            .map_err(|error| ToolError(error.to_string()))?;
        if cx.cancel.is_cancelled() {
            return Err(ToolError("Operation aborted".into()));
        }
        let hooks = self
            .hooks
            .get()
            .and_then(Weak::upgrade)
            .ok_or_else(|| ToolError("The session is closed".into()))?;
        let children = hooks.tools.runner.jobs.adopt(&cx.call.id, cx.invocation);
        if let Some(first) = children.first() {
            for child in &children {
                hooks.reconcile_child(child).await;
            }
            return Ok(structured(match &first.team {
                Some(team) => team_output(
                    &team.id,
                    team.name.as_deref(),
                    children.iter().map(|child| {
                        (
                            child.team.as_ref().expect("team member").member.clone(),
                            child.id.to_string(),
                        )
                    }),
                ),
                None => {
                    let adopted_name = hooks
                        .coordination_log()
                        .and_then(|log| log.participant(&first.session_id))
                        .map(|p| p.label);
                    single_output(first.id.to_string(), adopted_name)
                }
            }));
        }
        let defs = hooks.definitions.get();
        let named_team =
            agent
                .as_deref()
                .map(catalog_name)
                .and_then(|name| match defs.agent_def(name) {
                    Some(AgentDef::Team(team)) => Some(team),
                    _ => None,
                });
        let is_team = if members.is_some() {
            if agent.is_some() {
                return Err(ToolError(
                    "members defines an ad-hoc team; drop top-level agent".into(),
                ));
            }
            true
        } else {
            named_team.is_some()
        };
        let admission = Some(ToolAdmission {
            call_id: cx.parent.as_deref().unwrap_or(&cx.call.id).to_owned(),
            invocation: cx.invocation,
        });
        if !is_team {
            if tasks.is_some() {
                return Err(ToolError("tasks applies only to teams".into()));
            }
            let task = task
                .filter(|task| !task.trim().is_empty())
                .ok_or_else(|| ToolError("task is empty".into()))?;
            let handle = hooks
                .spawn(
                    SpawnRequest {
                        name,
                        agent,
                        instructions,
                        tools,
                        task: append_context(task.into(), context.as_deref()),
                        model,
                        output,
                    },
                    admission,
                )
                .await
                .map_err(|error| ToolError(error.to_string()))?;
            return Ok(structured(single_output(handle.job, Some(handle.name))));
        }
        if instructions.is_some() || tools.is_some() || model.is_some() || output.is_some() {
            return Err(ToolError(
                "instructions, tools, model, and output apply to a single agent; set them on each member in members[]"
                    .into(),
            ));
        }
        let shared_task: Option<PromptInput> =
            task.filter(|t| !t.trim().is_empty()).map(PromptInput::from);
        let provided_tasks: IndexMap<String, PromptInput> = tasks
            .unwrap_or_default()
            .into_iter()
            .map(|(k, v)| (k, PromptInput::from(v)))
            .collect();
        let named_team_name = named_team.map(|team| team.name.clone());
        let handle = hooks
            .spawn_team(
                TeamRequest {
                    team: agent,
                    members: members.unwrap_or_default(),
                    task: shared_task,
                    tasks: provided_tasks,
                },
                context.as_deref(),
                admission,
            )
            .await
            .map_err(|error| ToolError(error.to_string()))?;
        Ok(structured(team_output(
            &handle.team,
            named_team_name.as_deref(),
            handle
                .members
                .into_iter()
                .map(|(name, child)| (name, child.job)),
        )))
    }
}
