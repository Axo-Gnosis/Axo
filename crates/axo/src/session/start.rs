use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use axo_agent::{Agent, AgentConfig, AgentMessage, InputQueue, Tool, ToolHooks, ToolRuntime};
use axo_ai::{Message, Models, ServiceTier, Streamer, ThinkingLevel, Usage};
use futures::future::{BoxFuture, join_all};
use serde_json::Value;
use tokio::sync::{broadcast, watch};
use tokio_util::sync::CancellationToken;
use tracing::warn;

use super::children::{self, ChildState, SessionTable, TurnBudget};
use super::codemode::CodemodeTool;
use super::delivery::{ActivityState, enqueue};
use super::driver::{
    ActiveModel, DriverInitContext, DriverRegistry, SessionBackend, SessionCapabilities,
    SessionDriverFactory,
};
use super::events::ContextUsage;
use super::journal::Journal;
use super::maintenance::Maintenance;
use super::policy::{ModeGate, tool_hooks};
use super::prompt::{PromptState, SessionPrompt, ShapeBase, ToolBase, shape};
use super::registrations::check_section_name;
use super::resume::Resumption;
use super::run::{LiveRun, RunRequest, run_external_to_settle, run_to_settle};
use super::setup::{Setup, SetupState};
use super::spawn::SpawnTool;
use super::team::{self, TeamSeat};
use super::{
    AgentRoutes, BackendState, Engine, Layers, LiveSchemes, RecoveryPolicy, Selection, Session,
    SessionHooks, ToolScope, entries_usage, modes, session_schemes,
};
use crate::commands;
use crate::compaction;
use crate::config::{EffectiveConfig, ProjectAccess};
use crate::context::Diagnostic;
use crate::context::agents::AgentSpec;
use crate::context::definitions::{FileDefinitions, LiveDefinitions, ResolvedDefinitions, merge};
use crate::context::files::NestedContext;
use crate::context::prompt::PromptSources;
use crate::error::Error;
use crate::exec::ExecEnv;
use crate::exec::host::ProcessSupervisor;
use crate::jobs::{JobHost, JobRegistry};
use crate::schemes::SchemeContext;
use crate::store::{
    self, Entry, EntryId, Projection, SeqEntry, SessionStore, SessionWriter, SubmissionKind,
};
use crate::tools::output::{YieldState, YieldTool};
use crate::tools::{self, PendingQuestions, SessionTools};

/// Immutable host inputs inherited by forks and child sessions.
#[derive(Clone)]
pub(crate) struct Inherited {
    pub(crate) cwd: PathBuf,
    /// Resolved once by `Axo` for this session; a fork inherits its parent's.
    pub(crate) config: Arc<EffectiveConfig>,
    /// Where bundled docs are materialized for the `docs` section and `axo://`; `None`
    /// omits both.
    pub(crate) docs_dir: Option<PathBuf>,
    pub(crate) harness_name: String,
    pub(crate) files: Arc<FileDefinitions>,
    pub(crate) definition_diagnostics: Vec<Diagnostic>,
    pub(crate) agent: Option<AgentSpec>,
    pub(crate) streamer: Arc<dyn Streamer>,
    /// Where `/model` looks up native models.
    pub(crate) models: Arc<Models>,
    /// Registered external session drivers.
    pub(crate) drivers: Arc<DriverRegistry>,
    pub(crate) exec: Arc<dyn ExecEnv>,
    /// Runs every local command in its own supervised container (process group or cgroup).
    pub(crate) supervisor: Arc<ProcessSupervisor>,
    /// Bounds the script VMs executing at once, shared by every session of the host.
    pub(crate) script_pool: crate::script::Pool,
    pub(crate) ask_enabled: bool,
    pub(crate) store: Arc<dyn SessionStore>,
    pub(crate) sessions: Arc<SessionTable>,
    /// Child runs streaming at once under one root session and its live forks.
    pub(crate) run_slots: Arc<tokio::sync::Semaphore>,
    /// Some for children: the parent's docs flag; skips docs materialization.
    pub(crate) docs: Option<bool>,
    /// Shared `local://` scratch directory inherited from the root session; `None` for roots.
    pub(crate) local_dir: Option<PathBuf>,
}

/// How a newly attached external driver conversation should be initialized.
pub(crate) enum DriverLaunch {
    Create,
    Resume(Option<Value>),
}

/// Everything `Axo` resolved for a new, opened or forked session.
pub(crate) struct SessionSetup {
    pub(crate) inherited: Arc<Inherited>,
    pub(crate) layers: Layers,
    pub(crate) merged: Option<(ResolvedDefinitions, Vec<Diagnostic>)>,
    pub(crate) initial_backend: SessionBackend,
    pub(crate) backend: SessionBackend,
    pub(crate) driver_factory: Option<Arc<dyn SessionDriverFactory>>,
    pub(crate) driver_launch: DriverLaunch,
    pub(crate) model: Option<ActiveModel>,
    /// Already clamped to the model when present.
    pub(crate) thinking: Option<ThinkingLevel>,
    pub(crate) tier: Option<ServiceTier>,
    /// The header id, forwarded to providers as the session id.
    pub(crate) session_id: String,
    pub(crate) writer: Box<dyn SessionWriter>,
    /// Entries already in the session; empty for a new one.
    pub(crate) entries: Vec<SeqEntry>,
    /// `project(&entries, None)`.
    pub(crate) projection: Projection,
    /// Recovery to run on `entries`; `None` for new sessions and forks.
    pub(crate) recovery: Option<RecoveryPolicy>,
    pub(crate) link: Option<store::SpawnLink>,
}

/// The own usage of the session file at `path` (spawn depth `depth`) plus, while
/// `depth < max_depth`, every child it started, read recursively from their files. Parked
/// files are immutable, so this equals what the live tree would report. An unreadable file
/// counts as zero.
fn subtree_usage<'a>(
    store: &'a dyn SessionStore,
    path: &'a Path,
    depth: u32,
    max_depth: u32,
) -> BoxFuture<'a, Usage> {
    Box::pin(async move {
        let (header, entries) = match store.open_read(path).await {
            Ok(read) => read,
            Err(err) => {
                warn!(
                    %err,
                    path = %path.display(),
                    "child session unreadable; its usage counts as zero"
                );
                return Usage::default();
            }
        };
        let mut usage = entries_usage(&entries);
        if depth < max_depth {
            // Only children this session owns; a fork's copied `child_start`s are its source's.
            let children = entries.iter().filter_map(|seq| match &*seq.entry {
                Entry::ChildStart {
                    session_id,
                    child_path,
                    ..
                } if *session_id == header.id => {
                    Some(subtree_usage(store, child_path, depth + 1, max_depth))
                }
                _ => None,
            });
            for child in join_all(children).await {
                usage += &child;
            }
        }
        usage
    })
}

impl Session {
    /// Builds the tools, loads context files and skills, resolves the exec environment
    /// once for its prompt note, restores the transcript and the read record, records
    /// model, thinking and prompt changes, and runs recovery. A resumed run, or requeued
    /// prompts, run in a spawned task.
    pub(crate) async fn start(setup: SessionSetup) -> Result<Session, Error> {
        let SessionSetup {
            inherited,
            mut layers,
            merged,
            initial_backend,
            backend,
            driver_factory,
            driver_launch,
            model,
            thinking,
            tier,
            session_id,
            writer,
            entries,
            projection,
            recovery,
            link,
        } = setup;
        let Inherited {
            cwd,
            config,
            docs_dir,
            exec,
            ..
        } = inherited.as_ref();
        let mut section_diagnostics = Vec::new();
        for sections in std::iter::once(&mut layers.host.sections)
            .chain(layers.layers.values_mut().map(|layer| &mut layer.sections))
        {
            sections.retain(|(name, _)| match check_section_name(name) {
                Ok(()) => true,
                Err(message) => {
                    section_diagnostics.push(Diagnostic {
                        origin: None,
                        message,
                    });
                    false
                }
            });
        }
        let (resolved, merge_diagnostics) = merged.unwrap_or_else(|| {
            let chain = layers.definitions_chain();
            merge(&inherited.files, &chain)
        });
        let definitions = Arc::new(LiveDefinitions::new(resolved));
        let resolved = definitions.get();
        let joined_tools = layers.joined(|r| &r.tools);
        let joined_policies = layers.joined(|r| &r.tool_policies);
        let joined_schemes = layers.joined(|r| &r.schemes);
        let joined_commands = layers.joined(|r| &r.commands);

        let path = writer.path().to_path_buf();
        let (events, _) = broadcast::channel(1024);
        let questions = Arc::new(PendingQuestions::new(events.clone()));
        let settings = &config.settings;
        let project = config.access != ProjectAccess::Ignore;
        let root_agent = inherited.agent.as_ref();
        let (jobs, unfinished) = JobRegistry::new(
            session_id.clone(),
            link.as_ref().map_or(1, |link| link.depth + 1),
            &entries,
            inherited.sessions.clone(),
            events.clone(),
        );
        // Before the host attaches, so seeding never notifies; a revived child pushes its
        // reseeded total to its parent once started.
        let store = inherited.store.as_ref();
        let max_depth = settings.subagents.max_depth;
        let child_depth = link.as_ref().map_or(1, |link| link.depth + 1);
        let seeds = jobs.children().into_iter().map(|child| async move {
            let usage = subtree_usage(store, &child.path, child_depth, max_depth).await;
            (child.session_id, usage)
        });
        for (child, usage) in join_all(seeds).await {
            jobs.child_tree_usage(&child, usage);
        }
        let own_usage = entries_usage(&entries);
        let mut tree_usage = own_usage.clone();
        tree_usage += &jobs.children_tree_usage();
        let root_session_id = link
            .as_ref()
            .map(|link| link.root_id().to_owned())
            .unwrap_or_else(|| session_id.clone());
        let coordination = if link.is_none() {
            let log = Arc::new(super::coordination_log::CoordinationLog::open(
                session_id.clone(),
                &path,
            ));
            log.ensure_participant(crate::coordination::ParticipantRecord {
                session_id: session_id.clone(),
                parent_session_id: None,
                job_id: None,
                label: "main".to_owned(),
                agent: root_agent.map(|a| a.name.clone()),
                model: model.as_ref().map(ActiveModel::selector),
                team: None,
            });
            Some(log)
        } else {
            inherited.sessions.coordination(&root_session_id)
        };
        let deferred = Arc::new(tools::deferred::Deferred::default());
        deferred.set_loaders(layers.joined(|r| &r.tool_group_loaders));
        let tool_scheme = Arc::new(crate::schemes::tool::ToolScheme::new(deferred.clone()));
        let board_team = link.as_ref().and_then(|l| {
            l.team
                .as_ref()
                .map(|t| (l.parent_session_id.clone(), t.id.clone()))
        });
        let local_dir = inherited
            .local_dir
            .clone()
            .unwrap_or_else(|| path.with_extension("").join(super::LOCAL_DIR));
        let (schemes, scheme_diagnostics, docs) = session_schemes(
            docs_dir.as_deref(),
            &inherited.harness_name,
            SchemeContext {
                session_id: session_id.clone(),
                root_session_id: root_session_id.clone(),
                session_dir: path.with_extension(""),
                cwd: cwd.clone(),
            },
            local_dir.clone(),
            &joined_schemes,
            Some(LiveSchemes {
                jobs: jobs.clone(),
                sessions: inherited.sessions.clone(),
                store: inherited.store.clone(),
                tool_scheme: tool_scheme.clone(),
                root_session_id: root_session_id.clone(),
                board_team,
            }),
            definitions.clone(),
            inherited.docs,
        )?;
        let (summary_prompts, mut prompt_diagnostics) =
            compaction::summary::SummaryPrompts::load(&config.prompts, &inherited.harness_name);
        let side_rules = crate::context::prompt::required_prompt(
            &config.prompts,
            "SIDE",
            "side",
            include_str!("../../prompts/SIDE.md"),
            &mut prompt_diagnostics,
        );
        let runner = crate::jobs::command::CommandRunner {
            jobs: jobs.clone(),
            outputs: schemes.outputs().clone(),
            supervisor: inherited.supervisor.clone(),
            ci: settings.bash.ci,
            promote_after: Duration::from_millis(settings.bash.promote_after_ms),
            ledger: crate::tools::FileLedger::default(),
            snapshots: crate::tools::SnapshotStore::for_session(&path),
        };
        let selected_mode = if link.is_none() {
            projection.mode.as_ref().and_then(|name| {
                resolved
                    .modes
                    .iter()
                    .find(|spec| &spec.name == name)
                    .cloned()
            })
        } else {
            None
        };
        let session_tools = SessionTools::new(
            cwd.clone(),
            exec.clone(),
            NestedContext::disabled(),
            schemes,
            runner,
            deferred,
        );
        let scope = ToolScope::assemble(
            &session_tools,
            root_agent.cloned(),
            selected_mode.clone(),
            link.as_ref(),
        );
        scope.install_tool_limits(&session_tools);
        let depth = scope.depth;
        let scope = Arc::new(Mutex::new(Arc::new(scope)));
        let session_tools = Arc::new(session_tools);
        let yield_state = link
            .as_ref()
            .and_then(|link| link.spec.output.as_ref())
            .map(|_| Arc::new(YieldState::default()));
        let team = link.as_ref().and_then(|link| {
            link.team
                .as_ref()
                .map(|team| inherited.sessions.team(&link.parent_session_id, team))
        });
        let (host, host_deferred) = tools::instantiate(&joined_tools, &session_tools);
        let spawn_tool = Arc::new(SpawnTool::new(&resolved.agents, &settings.model_roles));
        let codemode_tool = settings.codemode.enabled.then(|| {
            Arc::new(CodemodeTool::new(
                session_tools.clone(),
                settings.codemode.clone(),
                inherited.script_pool.clone(),
            ))
        });
        let codemode = codemode_tool
            .as_ref()
            .map(|tool| tool.clone() as Arc<dyn Tool>);
        let routes = AgentRoutes {
            root_session_id: root_session_id.clone(),
            session_id: session_id.clone(),
            parent: link.as_ref().map(|link| link.parent_session_id.clone()),
            team: link.as_ref().and_then(|link| link.team.clone()),
        };
        let has_peers = routes.parent.is_some() || routes.team.is_some();
        let send = (depth < settings.subagents.max_depth || has_peers).then(|| {
            Arc::new(tools::send::SendTool::new(
                jobs.clone(),
                inherited.sessions.clone(),
                routes,
            )) as Arc<dyn Tool>
        });
        let ask = inherited.ask_enabled.then(|| {
            Arc::new(tools::ask::AskTool::new(
                questions.clone(),
                settings.ask.timeout_ms.map(Duration::from_millis),
            )) as Arc<dyn Tool>
        });
        let team_room = link.as_ref().and_then(|l| {
            let team = l.team.as_ref()?;
            let log = coordination.clone()?;
            let label = team
                .name
                .as_deref()
                .filter(|n| !n.is_empty())
                .unwrap_or(&team.id)
                .to_owned();
            let scope = crate::coordination::RoomScope::Team {
                owner_session_id: l.parent_session_id.clone(),
                team_id: team.id.clone(),
                name: team.name.clone(),
            };
            Some((log, scope, label))
        });
        let builtin = tools::builtin(
            &session_tools,
            Some(spawn_tool.clone()),
            send,
            team.clone().map(|team| TeamSeat {
                team,
                member: session_id.clone(),
                sessions: inherited.sessions.clone(),
                room: team_room,
            }),
            ask,
            codemode,
            settings,
        );
        let yield_tool: Option<Arc<dyn Tool>> = link
            .as_ref()
            .and_then(|link| link.spec.output.as_ref())
            .zip(yield_state.as_ref())
            .map(|(output, state)| {
                Arc::new(YieldTool::new(output, state.clone())) as Arc<dyn Tool>
            });
        let enter_mode = link
            .is_none()
            .then(|| modes::EnterModeTool::new(&resolved.modes))
            .flatten()
            .map(Arc::new);
        let shape_base = ShapeBase {
            config: config.clone(),
            cwd: cwd.clone(),
            project,
            host_tool_factories: joined_tools,
            host_sections: layers.joined(|r| &r.sections),
            scheme_docs: session_tools.schemes.prompt_docs(),
            tool_base: Arc::new(ToolBase {
                builtin,
                host_tools: host,
                host_deferred,
                depth,
                max_depth,
                has_peers,
                call: Arc::new(tools::call::CallTool::new()),
                enter_mode: enter_mode
                    .as_ref()
                    .map(|tool| tool.clone() as Arc<dyn Tool>),
                reserve_mode_tools: link.is_none() && !resolved.modes.is_empty(),
                has_tool_group_loaders: !session_tools.deferred.loaders().is_empty(),
                yield_tool,
                limits: link
                    .as_ref()
                    .map(|link| link.limits.clone())
                    .unwrap_or_default(),
                withheld: if config.settings.codemode.enabled {
                    vec![]
                } else {
                    vec!["codemode"]
                },
            }),
        };
        let (prompt_shape, nested, context_diagnostics) = shape(&shape_base, root_agent);
        session_tools
            .context
            .reset(nested.root, nested.names, &nested.startup, &nested.seen);
        let tools = prompt_shape.tools.clone();
        let mode_diagnostic = projection
            .mode
            .as_ref()
            .filter(|_| selected_mode.is_none())
            .map(|name| Diagnostic {
                origin: None,
                message: format!(
                    "mode \"{name}\" from the session is unavailable; running without it"
                ),
            });
        let diagnostics: Vec<_> = context_diagnostics
            .into_iter()
            .chain(prompt_shape.tool_diagnostics.iter().cloned())
            .chain(scheme_diagnostics)
            .chain(commands::reserved_skill_diagnostics(&resolved.skills))
            .chain(commands::hidden_skill_diagnostics(
                &resolved.skills,
                &resolved.modes,
            ))
            .chain(commands::registered_diagnostics(
                &joined_commands,
                &resolved.modes,
                &resolved.skills,
            ))
            .chain(prompt_diagnostics)
            .chain(section_diagnostics)
            .chain(inherited.definition_diagnostics.iter().cloned())
            .chain(merge_diagnostics)
            .chain(mode_diagnostic)
            .collect();
        for diagnostic in &diagnostics {
            warn!("{diagnostic}");
        }

        let initial_driver_context = if matches!(backend, SessionBackend::Driver { .. }) {
            projection
                .driver_context_used
                .zip(projection.context_window)
                .map(|(tokens, window)| ContextUsage {
                    tokens,
                    window,
                    trigger: None,
                    reserve: None,
                })
        } else {
            None
        };
        let journal = Journal::start(writer, entries, projection, events.clone());
        let child = link.map(|link| ChildState {
            budget: Arc::new(TurnBudget::new(
                link.spec.max_turns.unwrap_or(settings.subagents.max_turns),
            )),
            output: yield_state,
            team,
            first_slot: Mutex::new(None),
            active_slot: Mutex::new(None),
            link,
        });
        let mut fixed_hooks: Vec<Arc<dyn ToolHooks>> = Vec::new();
        if let Some(child) = &child {
            fixed_hooks.push(child.budget.clone());
        }
        fixed_hooks.push(Arc::new(ModeGate {
            scope: scope.clone(),
        }));
        let tool_hooks = tool_hooks(&fixed_hooks, &scope, &joined_policies);
        let queue = InputQueue::new(settings.steering_mode, settings.follow_up_mode);
        let runtime = ToolRuntime::new(tool_hooks);
        let registry_model = model
            .as_ref()
            .and_then(ActiveModel::as_registry)
            .and_then(|native| inherited.models.lookup(&native.provider, &native.id));
        let canonical_path = tokio::task::spawn_blocking({
            let path = path.clone();
            move || crate::tools::file_key(&path)
        })
        .await
        .unwrap_or_else(|_| path.clone());
        let engine = Arc::new(Mutex::new(Engine::Driven));
        let engine_slot = Arc::downgrade(&engine);
        let initial_caps = match &backend {
            SessionBackend::Native => SessionCapabilities::native(),
            SessionBackend::Driven => SessionCapabilities::driven(),
            SessionBackend::Driver { .. } => SessionCapabilities::default(),
        };
        let hooks = Arc::new_cyclic(|this: &Weak<SessionHooks>| {
            session_tools.attach(this.clone());
            tool_scheme.attach(this.clone());
            jobs.attach(this.clone() as Weak<dyn JobHost>);
            spawn_tool.attach(this.clone());
            if let Some(tool) = &codemode_tool {
                tool.attach(this.clone());
            }
            if let Some(tool) = &enter_mode {
                tool.attach(this.clone());
            }
            SessionHooks {
                events: events.clone(),
                inherited: inherited.clone(),
                initial_backend: initial_backend.clone(),
                backend_state: Mutex::new(BackendState {
                    backend: backend.clone(),
                    capabilities: initial_caps,
                }),
                engine_slot,
                queue: queue.clone(),
                runtime: runtime.clone(),
                run_active: AtomicBool::new(false),
                active_driver_run: Mutex::new(None),
                detached_teardowns: tokio::sync::Mutex::new(Vec::new()),
                driver_context: Mutex::new(initial_driver_context),
                definitions: definitions.clone(),
                session_id: session_id.clone(),
                shape_base: Mutex::new(shape_base),
                promoted: Mutex::new(Vec::new()),
                setup: Mutex::new(SetupState::new(
                    Setup {
                        agent: root_agent.cloned(),
                        mode: selected_mode,
                        selection: Selection {
                            model: model.clone(),
                            thinking,
                            tier,
                        },
                    },
                    this.clone(),
                )),
                scope,
                path,
                local_dir,
                canonical_path,
                tools: session_tools.clone(),
                questions,
                announced_result: Mutex::new(None),
                shutdown: AtomicBool::new(false),
                journal,
                live: Mutex::new(LiveRun::default()),
                activity: ActivityState::new(events.clone()),
                sides: watch::Sender::new(Vec::new()),
                side_rules,
                queue_order: tokio::sync::Mutex::new(()),
                quiet: Mutex::new(Vec::new()),
                selection_order: tokio::sync::Mutex::new(()),
                registry_model: Mutex::new(registry_model),
                maintenance: Maintenance {
                    settings: settings.compaction.clone(),
                    prompts: summary_prompts,
                    cancel: Mutex::new(None),
                },
                cache: Default::default(),
                stop_requested: AtomicBool::new(false),
                preparing: AtomicUsize::new(0),
                prompt: SessionPrompt {
                    sources: PromptSources {
                        delegation: child.is_some(),
                        team: child
                            .as_ref()
                            .and_then(|child| child.link.team.as_ref())
                            .map(team::section),
                        name: inherited.harness_name.clone(),
                        cwd: cwd.clone(),
                        docs,
                        definitions,
                    },
                    shape: Mutex::new(prompt_shape),
                    state: Mutex::new(PromptState {
                        note: None,
                        date: String::new(),
                        sections: None,
                        pending: Vec::new(),
                    }),
                },
                auto_paused: AtomicBool::new(false),
                this: this.clone(),
                own_usage: Mutex::new(own_usage),
                last_tree: Mutex::new(tree_usage),
                policies: Mutex::new(joined_policies),
                fixed_hooks,
                spawn_hooks: Mutex::new(layers.joined(|r| &r.spawn_hooks)),
                host_schemes: Mutex::new(joined_schemes),
                commands: Mutex::new(joined_commands),
                registrations: Mutex::new(layers),
                rejected_lazy_groups: Mutex::new(std::collections::HashMap::new()),
                root_session_id,
                coordination,
                child,
            }
        });
        if backend.is_native() {
            hooks.rebase_promoted();
        }
        hooks.install_tools();
        // The baseline later announcements compare against.
        hooks.sync_pending_result();
        inherited
            .sessions
            .register_open(hooks.canonical_path.clone(), Arc::downgrade(&hooks));
        if hooks.child.is_some() {
            tokio::spawn(children::park_when_idle(
                Arc::downgrade(&hooks),
                hooks.activity.subscribe(),
                jobs.subscribe(),
            ));
            // Reseeded from the journal; the parent's row may hold an older total.
            let last = hooks
                .last_tree
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some(parent) = hooks.parent_registry() {
                parent.child_tree_usage(&hooks.session_id, last.clone());
            }
        }

        let resolved = inherited
            .exec
            .resolve(&hooks.inherited.cwd, &CancellationToken::new(), &|_| {})
            .await;
        hooks.prompt.refresh(resolved.prompt_note);
        hooks.prompt.take_pending();

        enum DeferredRun {
            Native(Arc<Agent>, Box<RunRequest>),
            External(
                Arc<dyn super::driver::SessionDriver>,
                Vec<axo_agent::QueuedMessage>,
            ),
        }

        fn restore_tool_state(hooks: &SessionHooks) -> crate::store::Projection {
            let view = hooks.journal.view();
            hooks
                .tools
                .ledger
                .restore_from_projection(&view.entries, &view.projection);
            hooks
                .tools
                .context
                .restore_from_projection(&view.entries, &view.projection);
            view.projection.clone()
        }

        fn requeue_after_recovery(
            hooks: &SessionHooks,
            queued: Vec<(SubmissionKind, axo_agent::QueuedMessage)>,
            wake: bool,
        ) -> Option<Vec<axo_agent::QueuedMessage>> {
            let mut prompts = Vec::new();
            for (kind, message) in queued {
                match kind {
                    SubmissionKind::Prompt | SubmissionKind::Mail if wake => {
                        prompts.push(message);
                    }
                    _ => enqueue(hooks, kind, message),
                }
            }
            if prompts.is_empty() {
                if wake {
                    hooks.release_or_deliver();
                }
                None
            } else {
                let mut input = hooks.reserve_delivery();
                input.extend(prompts);
                Some(input)
            }
        }

        struct StartContext<'a> {
            hooks: &'a Arc<SessionHooks>,
            model: &'a Option<ActiveModel>,
            thinking: Option<ThinkingLevel>,
            tier: Option<ServiceTier>,
            recovery: Option<RecoveryPolicy>,
            unfinished: Vec<crate::jobs::JobId>,
        }

        async fn start_native(
            ctx: StartContext<'_>,
            tools: Vec<Arc<dyn Tool>>,
        ) -> Result<Option<DeferredRun>, Error> {
            let native_model = ctx
                .model
                .as_ref()
                .and_then(ActiveModel::as_registry)
                .cloned()
                .ok_or(Error::NoModel)?;
            let agent = ctx
                .hooks
                .build_native_engine(native_model, ctx.thinking, ctx.tier, tools);
            let _ = ctx.hooks.swap_engine(
                SessionBackend::Native,
                Engine::Native(agent.clone()),
                SessionCapabilities::native(),
            )?;
            ctx.hooks.install_tools();

            // Nothing else runs on the session yet: these writes go in order.
            ctx.hooks.record_current_selection(None).await?;
            ctx.hooks.sync_sections().await?;
            if ctx.recovery.is_some() {
                ctx.hooks.reconcile_jobs(ctx.unfinished).await?;
            }
            let resume = match ctx.recovery {
                Some(policy) => ctx.hooks.recover(policy).await?,
                None => None,
            };
            // After recovery's results, so a replayed `write` finds the file it saw.
            let projection = restore_tool_state(ctx.hooks);
            agent.set_messages(projection.messages);

            let request = match resume {
                None => None,
                Some(Resumption::RecoverResponse(request)) => Some(request),
                Some(Resumption::Continue(queued)) => {
                    let has_turns = agent
                        .messages()
                        .iter()
                        .any(|message| !matches!(message, AgentMessage::Llm(Message::System(_))));
                    // With no turn to continue, the requeued input starts the run instead.
                    let mut first = Vec::new();
                    for (kind, message) in queued {
                        if has_turns || kind == SubmissionKind::Quiet {
                            enqueue(ctx.hooks, kind, message);
                        } else {
                            first.push(message);
                        }
                    }
                    Some(if first.is_empty() {
                        RunRequest::Continue
                    } else {
                        let mut input = ctx.hooks.reserve_delivery();
                        input.extend(first);
                        RunRequest::Prompt(input)
                    })
                }
                Some(Resumption::Requeue { queued, wake }) => {
                    requeue_after_recovery(ctx.hooks, queued, wake).map(RunRequest::Prompt)
                }
            };
            let deferred = request.map(|req| DeferredRun::Native(agent.clone(), Box::new(req)));
            Ok(deferred)
        }

        async fn start_driven(ctx: StartContext<'_>) -> Result<(), Error> {
            let _ = ctx.hooks.swap_engine(
                SessionBackend::Driven,
                Engine::Driven,
                SessionCapabilities::driven(),
            )?;
            ctx.hooks.record_current_selection(None).await?;
            if ctx.recovery.is_some() {
                ctx.hooks.reconcile_jobs(ctx.unfinished).await?;
            }
            restore_tool_state(ctx.hooks);
            Ok(())
        }

        async fn start_driver(
            ctx: StartContext<'_>,
            driver_id: &str,
            driver_factory: Option<Arc<dyn super::driver::SessionDriverFactory>>,
            driver_launch: DriverLaunch,
        ) -> Result<Option<DeferredRun>, Error> {
            let factory =
                driver_factory.ok_or_else(|| Error::DriverNotFound(driver_id.to_owned()))?;
            // Keep reconcile + recover before factory.resume/create so Entry::RunEnd(Interrupted)
            // lands before new DriverState writes and FileLedger is populated before MCP starts.
            if ctx.recovery.is_some() {
                ctx.hooks.reconcile_jobs(ctx.unfinished).await?;
            }
            let resume = match ctx.recovery {
                Some(policy) => ctx.hooks.recover(policy).await?,
                None => None,
            };
            restore_tool_state(ctx.hooks);
            let resumed_state = match &driver_launch {
                DriverLaunch::Resume(state) => state.clone(),
                DriverLaunch::Create => None,
            };
            let driver = ctx
                .hooks
                .build_driver_engine(
                    &factory,
                    driver_launch,
                    ctx.model.as_ref().map(|m| m.id().to_owned()),
                    ctx.thinking,
                    None,
                    None,
                )
                .await?;
            let caps = driver.capabilities();
            let _ = ctx.hooks.swap_engine(
                SessionBackend::Driver {
                    driver: driver_id.to_owned(),
                },
                Engine::External(driver.clone()),
                caps,
            )?;

            {
                let mut setup = ctx.hooks.setup();
                setup.selected.selection.adopt_driver_initial(&*driver);
                setup.effective.selection.adopt_driver_initial(&*driver);
            }
            ctx.hooks.record_current_selection(None).await?;
            if let Some(state) = driver.initial_state()
                && resumed_state.as_ref() != Some(&state)
            {
                ctx.hooks
                    .append(vec![Entry::DriverState {
                        base: super::journal::base(),
                        driver: driver_id.to_owned(),
                        state,
                        last_dispatched_submission_id: None,
                    }])
                    .await?;
            }

            let deferred = match resume {
                Some(Resumption::Requeue { queued, wake }) => {
                    requeue_after_recovery(ctx.hooks, queued, wake)
                        .map(|input| DeferredRun::External(driver.clone(), input))
                }
                _ => None,
            };
            Ok(deferred)
        }

        let start_ctx = StartContext {
            hooks: &hooks,
            model: &model,
            thinking,
            tier,
            recovery,
            unfinished,
        };
        let deferred_run = match &backend {
            SessionBackend::Native => start_native(start_ctx, tools).await?,
            SessionBackend::Driven => {
                start_driven(start_ctx).await?;
                None
            }
            SessionBackend::Driver { driver: driver_id } => {
                start_driver(start_ctx, driver_id, driver_factory, driver_launch).await?
            }
        };

        let session = Session {
            engine,
            hooks,
            inherited,
            diagnostics,
        };
        if let Some(deferred_run) = deferred_run {
            let hooks = session.hooks.clone();
            tokio::spawn(async move {
                let outcome = match deferred_run {
                    DeferredRun::Native(agent, request) => {
                        run_to_settle(agent, hooks, *request).await
                    }
                    DeferredRun::External(driver, input) => {
                        run_external_to_settle(driver, hooks, input).await
                    }
                };
                if let Err(err) = outcome {
                    warn!(%err, "resumed run failed");
                }
            });
        }
        if recovery.is_some() {
            let reconciling = session.hooks.inherited.sessions.reconciling();
            let reconcile = children::reconcile_children(Arc::downgrade(&session.hooks));
            tokio::spawn(async move {
                reconcile.await;
                drop(reconciling);
            });
        }
        Ok(session)
    }
}

impl SessionHooks {
    /// Constructs a native [`Agent`] and starts its `prompt_cache::keep_warm` task.
    pub(super) fn build_native_engine(
        self: &Arc<Self>,
        native_model: axo_ai::Model,
        thinking: Option<ThinkingLevel>,
        tier: Option<ServiceTier>,
        tools: Vec<Arc<dyn Tool>>,
    ) -> Arc<Agent> {
        let agent = Agent::new(AgentConfig {
            thinking: thinking.unwrap_or_default(),
            service_tier: tier.unwrap_or_default(),
            tools,
            hooks: self.clone(),
            persist: Some(self.clone()),
            queue: self.queue.clone(),
            runtime: self.runtime.clone(),
            session_id: Some(self.session_id.clone()),
            ..AgentConfig::new(self.inherited.streamer.clone(), native_model)
        });
        tokio::spawn(super::prompt_cache::keep_warm(
            Arc::downgrade(self),
            agent.last_request(),
        ));
        agent
    }

    /// Creates or resumes an external [`SessionDriver`] using `factory`.
    pub(super) async fn build_driver_engine(
        self: &Arc<Self>,
        factory: &Arc<dyn SessionDriverFactory>,
        launch: DriverLaunch,
        initial_model_id: Option<String>,
        initial_thinking: Option<ThinkingLevel>,
        seed_override: Option<(EntryId, String)>,
        cancel: Option<tokio_util::sync::CancellationToken>,
    ) -> Result<Arc<dyn super::driver::SessionDriver>, Error> {
        let mut cx = DriverInitContext::new(
            Arc::downgrade(self),
            self.session_id.clone(),
            factory.id().to_owned(),
            self.inherited.cwd.clone(),
            self.inherited.supervisor.clone(),
            self.tools.clone(),
            initial_model_id,
            initial_thinking,
        )
        .with_seed_override(seed_override);
        if let Some(token) = cancel {
            cx = cx.with_cancel(token);
        }
        match launch {
            DriverLaunch::Resume(saved) => factory.resume(cx, saved).await,
            DriverLaunch::Create => factory.create(cx).await,
        }
    }
}
