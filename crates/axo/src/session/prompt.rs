use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

use crate::commands;
use crate::config::EffectiveConfig;
use crate::context::agents::{AgentSpec, ContextFiles};
use crate::context::definitions::merge;
use crate::context::files::{ContextFile, context_file_names, load_context_files};
use crate::context::modes::{ToolLimits, tool_pattern_matches};
use crate::context::{Diagnostic, DiagnosticOrigin, home_agents_dir, project_root};
use crate::schemes::{Scheme, SchemeContext};
use crate::tools::call::CALL;
use crate::tools::deferred::DeferredEntry;
use crate::tools::kill::KILL;
use crate::tools::output::YIELD;
use crate::tools::send::SEND;
use crate::tools::{self, Exposure, HostTool, Hosted};
use axo_agent::{AgentMessage, Tool};
use axo_ai::{Message, SystemMessage, ToolSpec, now_ms};
use axo_macros::expose;
use tokio_util::sync::CancellationToken;

use super::modes::EnterModeTool;
use super::spawn::{SPAWN, SpawnTool};
use super::{Session, SessionHooks, journal};
use crate::context::prompt::{
    PromptShape, PromptSources, Sections, build_section_bodies, build_sections, system_message,
};
use crate::error::Error;
use crate::store::Entry;

/// How background job results and teammate mail reach the caller/model.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    Hash,
    serde::Serialize,
    serde::Deserialize,
    specta::Type,
)]
#[serde(rename_all = "camelCase")]
pub enum DeliveryMode {
    /// Background results and mail arrive automatically as messages (Native, ACP with hooks).
    #[default]
    Push,
    /// Caller retrieves results via `wait` or `read proc://` (standalone MCP / Driven sessions).
    PullOnly,
}

/// How tools (and mode `yield`) are invoked by the consumer of [`SessionGuidance`].
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    Hash,
    serde::Serialize,
    serde::Deserialize,
    specta::Type,
)]
#[serde(rename_all = "camelCase")]
pub enum ToolInvocationStyle {
    /// Tools are called directly by name (e.g. MCP `tools/call`).
    #[default]
    Direct,
    /// Deferred tools are called through `call {"tool": ..., "args": ...}` + `tool://<name>`.
    CallEnvelope,
}

fn default_true() -> bool {
    true
}

/// Options controlling [`Session::guidance`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, specta::Type)]
#[serde(rename_all = "camelCase", default)]
pub struct GuidanceOptions {
    pub delivery: DeliveryMode,
    pub invocation: ToolInvocationStyle,
    /// Include the `tools` guideline section. Defaults to `true`.
    #[serde(default = "default_true")]
    pub include_tools: bool,
    /// Include the `system` section. Defaults to `true`.
    #[serde(default = "default_true")]
    pub include_system: bool,
}

impl Default for GuidanceOptions {
    fn default() -> Self {
        Self {
            delivery: DeliveryMode::Push,
            invocation: ToolInvocationStyle::Direct,
            include_tools: true,
            include_system: true,
        }
    }
}

/// Active mode guidance returned inside [`SessionGuidance`].
#[derive(Debug, Clone, PartialEq, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct ModeGuidance {
    pub name: String,
    pub body: String,
    pub tools: ToolLimits,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_schema: Option<serde_json::Value>,
    pub review: bool,
}

/// Structured session guidance (unwrapped section bodies + active mode) for MCP servers,
/// ACP drivers, and host UIs.
#[derive(Debug, Clone, PartialEq, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct SessionGuidance {
    /// Unwrapped section bodies in prompt order.
    pub sections: indexmap::IndexMap<String, String>,
    /// Active effective mode, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<ModeGuidance>,
    pub delivery: DeliveryMode,
    pub invocation: ToolInvocationStyle,
}

pub(super) fn render_mode_block(
    name: &str,
    body: &str,
    tools: &ToolLimits,
    has_result: bool,
    invocation: ToolInvocationStyle,
) -> String {
    let mut text = format!("<mode name=\"{name}\">\n{body}\n</mode>");
    if let Some(allow) = &tools.allow {
        text.push_str(&format!(
            "\nOnly these tools run while this mode is active: {}.",
            allow.join(", ")
        ));
    }
    if !tools.deny.is_empty() {
        text.push_str(&format!(
            "\nThese tools do not run while this mode is active: {}.",
            tools.deny.join(", ")
        ));
    }
    if has_result {
        match invocation {
            ToolInvocationStyle::Direct => {
                text.push_str("\nFinish this mode by calling yield with its result.");
            }
            ToolInvocationStyle::CallEnvelope => {
                text.push_str(
                    "\nFinish this mode by calling yield with its result: call {\"tool\": \"yield\", \"args\": …}; read tool://yield for the arguments.",
                );
            }
        }
    } else {
        text.push_str("\nThis mode stays active until the user ends it.");
    }
    text
}

#[expose]
impl SessionGuidance {
    /// Renders sections as `<name>\n{body}\n</name>` blocks followed by active mode
    /// instructions (if any), formatted for `self.invocation`.
    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn render(&self) -> String {
        let mut blocks: Vec<String> = self
            .sections
            .iter()
            .map(|(name, body)| format!("<{name}>\n{body}\n</{name}>"))
            .collect();
        if let Some(mode) = &self.mode {
            blocks.push(render_mode_block(
                &mode.name,
                &mode.body,
                &mode.tools,
                mode.result_schema.is_some(),
                self.invocation,
            ));
        }
        blocks.join("\n\n")
    }
}
/// Session-owned inputs reused when deriving a new persona shape.
#[derive(Clone)]
pub(crate) struct ShapeBase {
    pub config: Arc<EffectiveConfig>,
    pub cwd: PathBuf,
    pub project: bool,
    pub(super) tool_base: Arc<ToolBase>,
    pub host_tool_factories: Vec<HostTool>,
    pub host_sections: Vec<(String, Option<String>)>,
    /// The live schemes' prompt docs.
    pub scheme_docs: Vec<String>,
}

#[derive(Clone)]
pub(super) struct ToolBase {
    pub builtin: Vec<Arc<dyn Tool>>,
    pub host_tools: Vec<Hosted>,
    pub host_deferred: Vec<Hosted>,
    pub max_depth: u32,
    pub depth: u32,
    pub has_peers: bool,
    pub call: Arc<dyn Tool>,
    pub enter_mode: Option<Arc<dyn Tool>>,
    pub reserve_mode_tools: bool,
    /// True when at least one `ToolGroupLoader` is registered, so `call` is declared up front
    /// for agents whose allowlist can match lazily loaded tools.
    pub has_tool_group_loaders: bool,
    pub yield_tool: Option<Arc<dyn Tool>>,
    /// The inherited mode ceiling of a child; empty on a root.
    pub limits: ToolLimits,
    /// Built-ins a setting withheld; an agent allowlist may still name them.
    pub withheld: Vec<&'static str>,
}

/// Discovery inputs and startup files installed together in nested context.
#[derive(Default)]
pub(crate) struct NestedParts {
    pub root: Option<PathBuf>,
    pub names: Vec<PathBuf>,
    pub startup: Vec<ContextFile>,
    /// Paths pre-marked as seen without reading them.
    pub seen: Vec<PathBuf>,
}

struct ShapedTools {
    tools: Vec<Arc<dyn Tool>>,
    deferred: Vec<DeferredEntry>,
    origins: HashMap<String, String>,
    diagnostics: Vec<Diagnostic>,
}

/// Derives the mutable prompt and tool surface without changing live session state.
/// Context-file loading performs blocking file I/O.
pub(crate) fn shape(
    base: &ShapeBase,
    agent: Option<&AgentSpec>,
) -> (PromptShape, NestedParts, Vec<Diagnostic>) {
    let settings = &base.config.settings;
    let mut context = Vec::new();
    let mut names = settings.context_files.clone();
    let switch = agent.and_then(|spec| spec.context_files.as_ref());
    if let Some(ContextFiles::Names(overrides)) = switch {
        names.extend(
            overrides
                .iter()
                .map(|(name, enabled)| (name.clone(), *enabled)),
        );
    }
    let root = (base.project && settings.nested_context_files).then(|| project_root(&base.cwd));
    let home_agents = settings.home_agents_dir.then(home_agents_dir).flatten();
    let nested = if matches!(switch, Some(ContextFiles::Off)) {
        NestedParts::default()
    } else {
        let (names, name_diagnostics) = context_file_names(&names);
        context.extend(name_diagnostics);
        // Nested: files at or above the root (home, user and root-directory files) never
        // attach; directories between the root and the cwd still do.
        let (startup, seen) = if matches!(switch, Some(ContextFiles::Nested)) {
            let seen = home_agents
                .iter()
                .map(|home| home.join("AGENTS.md"))
                .chain(base.config.context_files.iter().cloned())
                .chain(
                    root.iter()
                        .flat_map(|root| names.iter().map(move |name| root.join(name))),
                )
                .collect();
            (Vec::new(), seen)
        } else {
            let (startup, file_diagnostics) = load_context_files(
                &base.config.context_files,
                home_agents.as_deref(),
                &base.cwd,
                base.project,
                &names,
            );
            context.extend(file_diagnostics);
            (startup, Vec::new())
        };
        NestedParts {
            root,
            names,
            startup,
            seen,
        }
    };
    let agent_sections = agent
        .into_iter()
        .flat_map(|spec| &spec.sections)
        .filter(|(_, enabled)| !**enabled)
        .map(|(name, _)| (name.clone(), None))
        .collect();
    let shaped = shape_tools(&base.tool_base, agent);
    let shape = PromptShape {
        prompts: base.config.prompts.clone(),
        agent: agent
            .map(|spec| spec.body.trim())
            .filter(|body| !body.is_empty())
            .map(str::to_owned),
        tools: shaped.tools,
        deferred: shaped.deferred,
        origins: shaped.origins,
        tool_diagnostics: shaped.diagnostics,
        context_files: nested.startup.clone(),
        agent_sections,
        host_sections: base.host_sections.clone(),
        scheme_docs: base.scheme_docs.clone(),
    };
    (shape, nested, context)
}

fn shape_tools(base: &ToolBase, agent: Option<&AgentSpec>) -> ShapedTools {
    let (mut tools, mut diagnostics) = tools::merge_tools(base.builtin.clone(), &base.host_tools);
    let reserved = |hosted: &Hosted, message: &str| Diagnostic {
        origin: hosted.origin.clone().map(DiagnosticOrigin::Host),
        message: message.into(),
    };
    if let Some(hosted) = base
        .host_tools
        .iter()
        .chain(&base.host_deferred)
        .find(|hosted| hosted.tool.name() == CALL)
    {
        diagnostics.push(reserved(
            hosted,
            "host tool \"call\" is reserved for deferred tools; ignored",
        ));
    }
    tools.retain(|tool| tool.name() != CALL);
    if base.reserve_mode_tools {
        if let Some(hosted) = base
            .host_tools
            .iter()
            .chain(&base.host_deferred)
            .find(|hosted| hosted.tool.name() == YIELD)
        {
            diagnostics.push(reserved(
                hosted,
                "host tool \"yield\" is reserved for modes; ignored",
            ));
        }
        tools.retain(|tool| tool.name() != YIELD);
    }
    let mut deferred: Vec<DeferredEntry> = Vec::new();
    let mut deferred_owners: HashMap<&str, Option<&str>> = HashMap::new();
    for hosted in &base.host_deferred {
        let name = hosted.tool.name();
        if name == CALL || (base.reserve_mode_tools && name == YIELD) {
            continue;
        }
        let origin = hosted.origin.clone().map(DiagnosticOrigin::Host);
        if tools.iter().any(|direct| direct.name() == name) {
            diagnostics.push(Diagnostic {
                origin,
                message: format!("deferred tool \"{name}\" has the name of a direct tool; ignored"),
            });
            continue;
        }
        if let Some(loser) = deferred_owners.get(name) {
            diagnostics.push(Diagnostic {
                origin,
                message: format!(
                    "deferred tool \"{name}\" from {} replaces the one from {}",
                    tools::who(hosted.origin.as_deref()),
                    tools::who(*loser)
                ),
            });
        }
        deferred_owners.insert(name, hosted.origin.as_deref());
        let entry = DeferredEntry::new(hosted.tool.clone(), hosted.exposure, hosted.group.clone());
        tools::replace_or_push(&mut deferred, entry, |existing| existing.tool.name());
    }
    if let Some(enter_mode) = &base.enter_mode
        && !deferred_owners.contains_key(enter_mode.name())
    {
        if tools
            .iter()
            .any(|direct| direct.name() == enter_mode.name())
        {
            diagnostics.push(Diagnostic {
                origin: None,
                message: format!(
                    "deferred tool \"{}\" has the name of a direct tool; ignored",
                    enter_mode.name()
                ),
            });
        } else {
            deferred.push(DeferredEntry::new(
                enter_mode.clone(),
                Exposure::Deferred,
                None,
            ));
        }
    }
    // Collect every known built-in and already-registered tool name from `base` BEFORE filtering,
    // so `can_allow_lazy_tools` never mistakes a filtered-out built-in (`spawn` at max depth,
    // `ask`, `kill`, `send`, or a tool denied by `limits.deny`) for a potential lazy tool.
    let mut known_tools: HashSet<&str> = base
        .builtin
        .iter()
        .map(|tool| tool.name())
        .chain(base.host_tools.iter().map(|hosted| hosted.tool.name()))
        .chain(base.host_deferred.iter().map(|hosted| hosted.tool.name()))
        .collect();
    known_tools.extend([CALL, YIELD, KILL, SEND, SPAWN, "ask", "enter_mode"]);

    if let Some(spec) = agent
        && let Some(allow) = &spec.tools
    {
        for name in allow {
            if !name.contains('*')
                && !base.withheld.contains(&name.as_str())
                && !tools
                    .iter()
                    .chain(deferred.iter().map(|entry| &entry.tool))
                    .any(|tool| tool.name() == name)
            {
                diagnostics.push(Diagnostic {
                    origin: spec.path.clone().map(DiagnosticOrigin::Path),
                    message: format!("agent \"{}\": unknown tool \"{name}\"", spec.name),
                });
            }
        }
        tools.retain(|tool| {
            matches!(tool.name(), KILL | SEND)
                || allow
                    .iter()
                    .any(|pattern| tool_pattern_matches(pattern, tool.name()))
        });
        deferred.retain(|entry| {
            allow
                .iter()
                .any(|pattern| tool_pattern_matches(pattern, entry.tool.name()))
        });
    }
    // An inherited mode ceiling, unlike a persona allowlist, also removes kill and send.
    if !base.limits.is_empty() {
        tools.retain(|tool| base.limits.permits(tool.name()));
        deferred.retain(|entry| base.limits.permits(entry.tool.name()));
    }
    if base.depth >= base.max_depth {
        tools.retain(|tool| tool.name() != SPAWN);
    }
    let has_spawn = tools.iter().any(|tool| tool.name() == SPAWN);
    // Each of these can leave a background job for `kill` to stop.
    let has_jobs = has_spawn
        || tools
            .iter()
            .any(|tool| matches!(tool.name(), "bash" | "codemode"));
    tools.retain(|tool| match tool.name() {
        KILL => has_jobs,
        SEND => has_spawn || base.has_peers,
        _ => true,
    });
    if let Some(yield_tool) = &base.yield_tool {
        tools.retain(|tool| tool.name() != YIELD);
        tools.push(yield_tool.clone());
    }
    let allow_lazy_call = base.has_tool_group_loaders
        && can_allow_lazy_tools(
            &known_tools,
            &base.withheld,
            agent.and_then(|spec| spec.tools.as_deref()),
            &base.limits,
        );
    if !deferred.is_empty() || base.reserve_mode_tools || allow_lazy_call {
        tools.push(base.call.clone());
    }
    // Labels of the host registrations that survived, matched by instance.
    let origins = tools
        .iter()
        .chain(deferred.iter().map(|entry| &entry.tool))
        .filter_map(|tool| {
            let hosted = base
                .host_tools
                .iter()
                .chain(&base.host_deferred)
                .find(|hosted| Arc::ptr_eq(&hosted.tool, tool))?;
            Some((tool.name().to_owned(), hosted.origin.clone()?))
        })
        .collect();
    ShapedTools {
        tools,
        deferred,
        origins,
        diagnostics,
    }
}

/// The last prompt build and the exec-environment note and local date it used.
pub(super) struct PromptState {
    pub(super) note: Option<String>,
    pub(super) date: String,
    /// `None` until the first build.
    pub(super) sections: Option<Sections>,
    /// Diffs waiting to enter the transcript before the next request.
    pub(super) pending: Vec<AgentMessage>,
}

/// The session's system prompt: its inputs and its last build.
pub(super) struct SessionPrompt {
    pub(super) sources: PromptSources,
    pub(super) shape: Mutex<PromptShape>,
    pub(super) state: Mutex<PromptState>,
}

impl SessionPrompt {
    fn state(&self) -> std::sync::MutexGuard<'_, PromptState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Rebuilds the prompt and queues its diff when the environment note or date changes.
    pub(super) fn refresh(&self, note: Option<String>) {
        let date = today();
        let shape = self.shape.lock().unwrap_or_else(PoisonError::into_inner);
        let mut state = self.state();
        if state.sections.is_some() && state.note == note && state.date == date {
            return;
        }
        Self::build(&self.sources, &shape, &mut state, note, date);
    }

    /// Rebuilds after a shape change even when the environment note and date are unchanged.
    pub(super) fn rebuild(&self) {
        let shape = self.shape.lock().unwrap_or_else(PoisonError::into_inner);
        let mut state = self.state();
        let note = state.note.clone();
        Self::build(&self.sources, &shape, &mut state, note, today());
    }

    fn build(
        sources: &PromptSources,
        shape: &PromptShape,
        state: &mut PromptState,
        note: Option<String>,
        date: String,
    ) {
        let sections = build_sections(sources, shape, note.as_deref(), &date);
        if let Some(message) = system_message(state.sections.as_ref(), &sections) {
            state
                .pending
                .push(AgentMessage::Llm(Message::System(message)));
        }
        state.note = note;
        state.date = date;
        state.sections = Some(sections);
    }

    /// The exec-environment note of the last build.
    pub(super) fn note(&self) -> Option<String> {
        self.state().note.clone()
    }

    /// The last build's sections; `None` before the first.
    pub(super) fn sections(&self) -> Option<Sections> {
        self.state().sections.clone()
    }

    pub(super) fn take_pending(&self) -> Vec<AgentMessage> {
        std::mem::take(&mut self.state().pending)
    }
}

fn today() -> String {
    jiff::Zoned::now().date().to_string()
}

fn recorded_prompt(messages: &[AgentMessage]) -> Option<(Sections, Vec<ToolSpec>)> {
    let system = axo_ai::transcript::replay_system_message(messages.iter().filter_map(
        |message| match message {
            AgentMessage::Llm(Message::System(system)) => Some(system),
            _ => None,
        },
    ))?;
    let sections = system
        .sections
        .unwrap_or_default()
        .into_iter()
        .filter_map(|(name, body)| body.map(|body| (name, body)))
        .collect();
    Some((sections, system.tools_added))
}

impl SessionHooks {
    /// Derives `spec`'s prompt and tool shape from the current base on a blocking thread:
    /// context-file loading does blocking file I/O. Logs context and tool diagnostics.
    pub(super) async fn reshape(&self, spec: Option<AgentSpec>) -> (PromptShape, NestedParts) {
        let base = self
            .shape_base
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let (new_shape, nested, diagnostics) =
            match tokio::task::spawn_blocking(move || shape(&base, spec.as_ref())).await {
                Ok(shaped) => shaped,
                Err(join) => std::panic::resume_unwind(join.into_panic()),
            };
        for diagnostic in diagnostics.iter().chain(&new_shape.tool_diagnostics) {
            tracing::warn!("{diagnostic}");
        }
        (new_shape, nested)
    }

    /// Puts the joined host and layer sections in the base and the live shape without
    /// rebuilding the prompt. Callers validate names and hold `selection_order`.
    pub(super) fn stage_sections(&self, sections: Vec<(String, Option<String>)>) {
        self.shape_base
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .host_sections = sections.clone();
        self.prompt
            .shape
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .host_sections = sections;
    }

    /// Installs the joined host and layer schemes over the built-ins and stages their prompt
    /// docs without rebuilding the prompt. An invalid or reserved name changes nothing.
    /// Callers hold `selection_order`.
    pub(super) fn stage_schemes(&self, schemes: Vec<Arc<dyn Scheme>>) -> Result<(), Error> {
        self.tools.schemes.set_host(&schemes)?;
        *self
            .host_schemes
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = schemes;
        let docs = self.tools.schemes.prompt_docs();
        self.shape_base
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .scheme_docs = docs.clone();
        self.prompt
            .shape
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .scheme_docs = docs;
        Ok(())
    }

    /// Re-merges file and code definitions while the caller holds selection_order.
    pub(super) fn stage_definitions(&self) -> (bool, Vec<Diagnostic>) {
        let (resolved, mut diagnostics) = {
            let layers = self.registrations();
            let chain = layers.definitions_chain();
            merge(&self.inherited.files, &chain)
        };
        diagnostics.extend(commands::reserved_skill_diagnostics(&resolved.skills));
        diagnostics.extend(commands::hidden_skill_diagnostics(
            &resolved.skills,
            &resolved.modes,
        ));
        if resolved == *self.definitions.get() {
            return (false, diagnostics);
        }
        let spawn = SpawnTool::new(
            &resolved.agents,
            &self.inherited.config.settings.model_roles,
        );
        spawn.attach(self.this.clone());
        let enter_mode = EnterModeTool::new(&resolved.modes).map(|tool| {
            tool.attach(self.this.clone());
            Arc::new(tool) as Arc<dyn Tool>
        });
        let reserve_mode_tools = self.child.is_none()
            && (!resolved.modes.is_empty() || {
                let setup = self.setup();
                setup.selected.mode.is_some() || setup.effective.mode.is_some()
            });
        {
            let mut base = self
                .shape_base
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let base = Arc::make_mut(&mut base.tool_base);
            if let Some(entry) = base.builtin.iter_mut().find(|tool| tool.name() == SPAWN) {
                *entry = Arc::new(spawn);
            }
            base.enter_mode = enter_mode;
            base.reserve_mode_tools = reserve_mode_tools;
        }
        self.definitions.set(resolved);
        (true, diagnostics)
    }

    /// Instantiates the joined host and layer tools, reshapes the tool lists under the
    /// current persona and installs them without rebuilding the prompt or emitting
    /// `ToolsChanged`; returns the tool diagnostics. Callers hold `selection_order` inside
    /// `detached`.
    pub(super) fn stage_tools_quiet(&self, tools: Vec<HostTool>) -> Vec<Diagnostic> {
        let (host, deferred) = tools::instantiate(&tools, &self.tools);
        {
            let mut base = self
                .shape_base
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            base.host_tool_factories = tools;
            let base = Arc::make_mut(&mut base.tool_base);
            base.host_tools = host;
            base.host_deferred = deferred;
        }
        self.restage_quiet()
    }
}

/// Outcome of [`SessionHooks::load_tool_group`] when `tool://<group>/` currently has no deferred
/// entries.
pub(crate) enum GroupLoadOutcome {
    /// No loader owns `group`, or this session's policy cannot allow any lazy tool.
    Unknown,
    /// A loader owns `group` and its tools (if any) are exposed through `deferred`.
    LoadedDeferred,
    /// A loader owns `group`, and its permitted tools are directly callable (`Exposure::Direct`).
    LoadedDirect(Vec<String>),
}

/// Returns `true` when `agent_allow` and `limits` can permit at least one lazily loaded tool that
/// is not already in `known_tools` or `withheld`.
fn can_allow_lazy_tools(
    known_tools: &HashSet<&str>,
    withheld: &[&str],
    agent_allow: Option<&[String]>,
    limits: &ToolLimits,
) -> bool {
    if limits.deny.iter().any(|pattern| pattern == "*") {
        return false;
    }
    let allow_matches = |allow: Option<&[String]>| {
        allow.is_none_or(|patterns| {
            patterns.iter().any(|pattern| {
                if pattern.contains('*') {
                    !limits
                        .deny
                        .iter()
                        .any(|deny| deny == pattern || deny == "*")
                } else {
                    !withheld.contains(&pattern.as_str())
                        && !known_tools.contains(pattern.as_str())
                        && !limits
                            .deny
                            .iter()
                            .any(|deny| tool_pattern_matches(deny, pattern))
                }
            })
        })
    };
    allow_matches(agent_allow) && allow_matches(limits.allow.as_deref())
}

impl SessionHooks {
    fn can_load_lazy_tools(&self) -> bool {
        let base = self
            .shape_base
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .tool_base
            .clone();
        if !base.has_tool_group_loaders {
            return false;
        }
        let agent = self.effective_agent();
        let mut known_tools: HashSet<&str> = base
            .builtin
            .iter()
            .map(|t| t.name())
            .chain(base.host_tools.iter().map(|h| h.tool.name()))
            .chain(base.host_deferred.iter().map(|h| h.tool.name()))
            .collect();
        known_tools.extend([CALL, YIELD, KILL, SEND, SPAWN, "ask", "enter_mode"]);
        can_allow_lazy_tools(
            &known_tools,
            &base.withheld,
            agent.as_ref().and_then(|spec| spec.tools.as_deref()),
            &base.limits,
        )
    }

    fn direct_tools_in_group(&self, group: &str) -> Vec<String> {
        let allowed_names: HashSet<String> = self
            .prompt
            .shape
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .tools
            .iter()
            .map(|t| t.name().to_owned())
            .collect();
        let base = self
            .shape_base
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        base.tool_base
            .host_tools
            .iter()
            .filter(|h| h.group.as_deref() == Some(group))
            .map(|h| h.tool.name().to_owned())
            .filter(|name| allowed_names.contains(name))
            .collect()
    }

    /// Loads a lazy tool `group` on demand via registered `ToolGroupLoader`s. Enforces the
    /// session's allowlist/`ToolLimits` before invoking any loader, imports allowed group tools
    /// from the root session on child sessions (persisting across park/revive), rebuilds the
    /// prompt and notifies drivers when the surface changes, and caches rejected groups on
    /// children to avoid repeated re-staging.
    pub(crate) async fn load_tool_group(
        &self,
        group: &str,
        cx: &SchemeContext,
    ) -> Result<GroupLoadOutcome, axo_agent::ToolError> {
        if !self.can_load_lazy_tools() {
            return Ok(GroupLoadOutcome::Unknown);
        }

        // Child fast path: if this group was already evaluated and yielded zero permitted tools
        // against root's current factories, avoid invoking loaders or re-staging.
        if self.child.is_some()
            && let Some(root_hooks) = self.inherited.sessions.open_hooks(&self.root_session_id)
        {
            let root_group_count = root_hooks
                .shape_base
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .host_tool_factories
                .iter()
                .filter(|t| t.group.as_deref() == Some(group))
                .count();
            if root_group_count > 0
                && self
                    .rejected_lazy_groups
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .get(group)
                    .is_some_and(|names| names.len() == root_group_count)
            {
                return Ok(GroupLoadOutcome::LoadedDeferred);
            }
        }

        let loaders = self.tools.deferred.loaders();
        let mut owned = false;
        for loader in loaders {
            if loader.load_group(group, cx).await? {
                owned = true;
                break;
            }
        }
        if !owned {
            return Ok(GroupLoadOutcome::Unknown);
        }

        if self.child.is_none() {
            if !self.tools.deferred.group(group).is_empty() {
                return Ok(GroupLoadOutcome::LoadedDeferred);
            }
            let direct = self.direct_tools_in_group(group);
            return Ok(if direct.is_empty() {
                GroupLoadOutcome::LoadedDeferred
            } else {
                GroupLoadOutcome::LoadedDirect(direct)
            });
        }

        let Some(root_hooks) = self.inherited.sessions.open_hooks(&self.root_session_id) else {
            return Ok(GroupLoadOutcome::LoadedDeferred);
        };
        let candidates: Vec<HostTool> = {
            let root_base = root_hooks
                .shape_base
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            root_base
                .host_tool_factories
                .iter()
                .filter(|tool| tool.group.as_deref() == Some(group))
                .cloned()
                .collect()
        };
        if candidates.is_empty() {
            return Ok(GroupLoadOutcome::LoadedDeferred);
        }

        let _order = self.selection_order.lock().await;
        let agent_allow = self.effective_agent().and_then(|spec| spec.tools);
        let limits = self
            .shape_base
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .tool_base
            .limits
            .clone();

        // Filter candidate group tools against this child's allowlist and inherited `ToolLimits`
        // before mutating `shape_base.host_tool_factories` or restaging.
        let mut candidate_names = Vec::with_capacity(candidates.len());
        let mut accepted = Vec::new();
        for factory in candidates {
            let tool = (factory.factory)(&self.tools);
            let name = tool.name().to_owned();
            candidate_names.push(name.clone());
            let allowed_by_agent = agent_allow.as_ref().is_none_or(|patterns| {
                patterns
                    .iter()
                    .any(|pattern| tool_pattern_matches(pattern, &name))
            });
            let allowed_by_limits = limits.is_empty() || limits.permits(&name);
            if allowed_by_agent && allowed_by_limits {
                accepted.push(factory);
            }
        }

        if accepted.is_empty() {
            self.rejected_lazy_groups
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(group.to_owned(), candidate_names);
            return Ok(GroupLoadOutcome::LoadedDeferred);
        }
        self.rejected_lazy_groups
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(group);

        let before = self.tool_surface_signature();
        let mut factories = {
            let base = self
                .shape_base
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            base.host_tool_factories.clone()
        };
        factories.retain(|tool| tool.group.as_deref() != Some(group));
        factories.extend(accepted.iter().cloned());
        let _ = self.stage_tools_quiet(factories);
        self.prompt.rebuild();
        self.inherited
            .sessions
            .update_child_tools(&self.session_id, group, &accepted);
        if self.tool_surface_signature() != before {
            self.emit_tools_changed();
            self.notify_driver_setup_changed();
        }

        if !self.tools.deferred.group(group).is_empty() {
            return Ok(GroupLoadOutcome::LoadedDeferred);
        }
        let direct = self.direct_tools_in_group(group);
        Ok(if direct.is_empty() {
            GroupLoadOutcome::LoadedDeferred
        } else {
            GroupLoadOutcome::LoadedDirect(direct)
        })
    }

    pub(super) fn restage(&self) -> Vec<Diagnostic> {
        let diagnostics = self.restage_quiet();
        self.emit_tools_changed();
        diagnostics
    }

    pub(super) fn restage_quiet(&self) -> Vec<Diagnostic> {
        let base = self
            .shape_base
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .tool_base
            .clone();
        let spec = self.effective_agent();
        let shaped = shape_tools(&base, spec.as_ref());
        for diagnostic in &shaped.diagnostics {
            tracing::warn!("{diagnostic}");
        }
        {
            let mut shape = self
                .prompt
                .shape
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            shape.tools = shaped.tools;
            shape.deferred = shaped.deferred;
            shape.origins = shaped.origins;
            shape.tool_diagnostics = shaped.diagnostics.clone();
        }
        self.install_tools_quiet();
        shaped.diagnostics
    }

    /// Rebuilds the prompt for `note` and today's date; a change goes out as a pending
    /// system diff.
    pub(super) fn refresh_prompt(&self, note: Option<String>) {
        self.prompt.refresh(note);
    }

    /// Reconciles the selected transcript with the latest prompt and tool definitions.
    /// Native sessions only: Driven and External sessions do not write transcript system diffs.
    pub(super) async fn sync_sections(&self) -> Result<(), Error> {
        if !self.backend().is_native() {
            return Ok(());
        }
        let Some(current) = self.prompt.sections() else {
            return Ok(());
        };
        let message = {
            let view = self.journal.view();
            let previous = recorded_prompt(&view.projection.messages);
            let tools: Vec<_> = self
                .declared_tools()
                .iter()
                .map(|tool| ToolSpec {
                    name: tool.name().to_owned(),
                    description: tool.description().to_owned(),
                    parameters: tool.parameters().clone(),
                    raw_input: tool.raw_input().map(str::to_owned),
                })
                .collect();
            let changes = axo_ai::transcript::tool_state_changes(
                previous.as_ref().map_or(&[], |(_, tools)| tools.as_slice()),
                &tools,
            );
            let system = system_message(previous.as_ref().map(|(sections, _)| sections), &current);
            if system.is_none()
                && changes.tools_added.is_empty()
                && changes.tools_removed.is_empty()
            {
                return Ok(());
            }
            let mut system = system.unwrap_or_else(|| SystemMessage {
                timestamp: now_ms(),
                ..SystemMessage::default()
            });
            system.tools_added = changes.tools_added;
            system.tools_removed = changes.tools_removed;
            AgentMessage::Llm(Message::System(system))
        };
        self.append(vec![Entry::Message {
            base: journal::base(),
            message,
            submission_id: None,
            admitted_jobs: Vec::new(),
            delivered_jobs: Vec::new(),
            setup: None,
            prompt_estimate: None,
            driver_checkpoint: None,
        }])
        .await?;
        Ok(())
    }

    pub(super) fn take_system(&self) -> Vec<AgentMessage> {
        self.prompt.take_pending()
    }

    pub(super) fn guidance(&self, opts: GuidanceOptions) -> SessionGuidance {
        let shape = self
            .prompt
            .shape
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let note = self.prompt.note();
        let date = today();
        let mut sections = build_section_bodies(
            &self.prompt.sources,
            &shape,
            note.as_deref(),
            &date,
            opts.delivery,
        );
        if !opts.include_tools {
            sections.shift_remove("tools");
        }
        if !opts.include_system {
            sections.shift_remove("system");
        }
        let mode = self.effective_mode().map(|spec| ModeGuidance {
            name: spec.name.clone(),
            body: spec.body.clone(),
            tools: spec.tools.clone(),
            result_schema: spec.result.as_ref().map(|r| r.schema.clone()),
            review: spec.result.as_ref().is_some_and(|r| r.review),
        });
        SessionGuidance {
            sections,
            mode,
            delivery: opts.delivery,
            invocation: opts.invocation,
        }
    }
}

/// Builder state and transcript state are intentionally separate; neither is a wire receipt.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct PromptInspection {
    /// Most recent local build, possibly awaiting recording.
    pub latest_built: Option<indexmap::IndexMap<String, String>>,
    /// Sections replayed from the currently selected recorded transcript.
    pub recorded: Option<indexmap::IndexMap<String, String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct ContextFilesInspection {
    /// Startup loader inventory. Overrides may omit these from `project_context`.
    pub startup: Vec<ContextFile>,
    /// Nested instruction blocks remaining in the selected transcript's tool results.
    /// Compaction/navigation may remove previously loaded files.
    pub projected_nested: Vec<ContextFile>,
}

#[expose(block = SESSION_PROMPT, object = "session")]
impl Session {
    /// Renders a discovered skill with command arguments, including skills hidden from the model.
    #[ext]
    pub async fn render_skill(&self, name: &str, args: &str) -> Result<String, Error> {
        let defs = self.hooks.definitions.get();
        let skill = defs
            .skills
            .iter()
            .find(|skill| skill.name == name)
            .cloned()
            .ok_or_else(|| Error::SkillNotFound(name.to_owned()))?;
        drop(defs);
        if let Some(path) = &skill.path {
            let raw = tokio::fs::read_to_string(path)
                .await
                .map_err(|source| Error::Io {
                    path: path.clone(),
                    source,
                })?;
            return Ok(crate::context::skills::render_block(&skill, &raw, args));
        }
        crate::context::skills::render_skill(&skill, args)
            .await
            .map_err(|err| Error::Host(Box::new(std::io::Error::other(err.0))))
    }

    /// Builds structured session guidance (unwrapped prompt sections and active mode) for
    /// MCP servers, external harness drivers, and host UIs without modifying session state.
    #[ext]
    pub fn guidance(&self, opts: GuidanceOptions) -> SessionGuidance {
        self.hooks.guidance(opts)
    }

    /// Inspects local builder and recorded prompt state without rebuilding or I/O.
    #[ext]
    pub fn inspect_prompt(&self) -> PromptInspection {
        let view = self.hooks.journal.view();
        let recorded = recorded_prompt(&view.projection.messages).map(|(sections, _)| sections);
        PromptInspection {
            latest_built: self.hooks.prompt.sections(),
            recorded,
        }
    }

    /// Inspects loaded startup files and recorded nested blocks, never rereading disk.
    /// This is not the set of files guaranteed to appear in a provider request.
    #[ext]
    pub fn context_files(&self) -> ContextFilesInspection {
        let startup = self
            .hooks
            .prompt
            .shape
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .context_files
            .clone();
        let view = self.hooks.journal.view();
        let mut projected_nested = Vec::new();
        crate::context::files::for_each_projected_context_file(
            &view.entries,
            &view.projection,
            |path, content| {
                projected_nested.push(ContextFile {
                    path,
                    content: content.to_owned(),
                });
            },
        );
        ContextFilesInspection {
            startup,
            projected_nested,
        }
    }

    /// Read-only copy of recorded full-file hashes, keyed by canonical file path.
    #[ext]
    pub fn file_ledger(&self) -> std::collections::HashMap<PathBuf, String> {
        self.hooks.tools.ledger.snapshot()
    }

    /// The snapshot blob `sha256` of this session, digest verified.
    #[ext(skip = "bytes cross as base64")]
    pub async fn read_snapshot(&self, sha256: &str) -> Result<Vec<u8>, Error> {
        self.hooks.tools.snapshots.read(sha256).await
    }

    /// The net change per file across `changes`, re-diffed from this session's blobs.
    #[ext]
    pub async fn squash_changes(
        &self,
        changes: &[tools::FileChange],
    ) -> Vec<tools::SquashedChange> {
        self.hooks.tools.snapshots.squash(changes).await
    }

    /// Drops the cached project environment and resolves it again now. When its prompt
    /// note or the date changed, the prompt diff reaches the model before its next request.
    #[ext]
    pub async fn reload_exec_env(&self) {
        self.inherited.exec.invalidate();
        let resolved = self
            .inherited
            .exec
            .resolve(
                &self.hooks.inherited.cwd,
                &CancellationToken::new(),
                &|_| {},
            )
            .await;
        self.hooks.refresh_prompt(resolved.prompt_note);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lazy_call_omits_filtered_builtins_and_deny_all_modes() {
        let known: HashSet<&str> = ["read", "bash", "spawn", "kill", "send", "ask", "call"]
            .into_iter()
            .collect();
        let withheld = ["codemode"];
        let no_limits = ToolLimits::default();

        // Only known built-ins (including `spawn` which may be filtered at max depth) -> false.
        let allow_builtins = vec!["read".to_owned(), "spawn".to_owned(), "ask".to_owned()];
        assert!(!can_allow_lazy_tools(
            &known,
            &withheld,
            Some(&allow_builtins),
            &no_limits
        ));

        // Wildcard deny-all mode -> false even with unrestricted agent allowlist.
        let deny_all = ToolLimits {
            allow: None,
            deny: vec!["*".to_owned()],
        };
        assert!(!can_allow_lazy_tools(&known, &withheld, None, &deny_all));

        // Specific lazy tool name denied by limits -> false.
        let deny_mcp = ToolLimits {
            allow: None,
            deny: vec!["mcp__*".to_owned()],
        };
        let allow_mcp = vec!["read".to_owned(), "mcp__srv__tool".to_owned()];
        assert!(!can_allow_lazy_tools(
            &known,
            &withheld,
            Some(&allow_mcp),
            &deny_mcp
        ));

        // Permitted lazy tool name or wildcard -> true.
        assert!(can_allow_lazy_tools(
            &known,
            &withheld,
            Some(&allow_mcp),
            &no_limits
        ));
        let allow_wild = vec!["read".to_owned(), "mcp__*".to_owned()];
        assert!(can_allow_lazy_tools(
            &known,
            &withheld,
            Some(&allow_wild),
            &no_limits
        ));
    }
}
