//! The process-wide entry point: models, the session store, the host's configuration
//! source and the host environment.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use axo_ai::thinking::clamp_level;
use axo_ai::{Models, Streamer, ThinkingLevel};
use axo_macros::expose;
use serde_json::Value;

use crate::config::{
    ConfigLayer, ConfigSource, DevShellMode, EffectiveConfig, ProjectAccess, UserConfig,
};
use crate::context::Diagnostic;
use crate::context::agents::{AgentDef, RunAs};
use crate::context::definitions::{
    Definitions, LiveDefinitions, ResolvedDefinitions, load_files, merge, skill_files,
};
use crate::context::keywords::KeywordSpec;
use crate::context::modes::ModeSpec;
use crate::context::skills::Skill;
use crate::error::Error;
use crate::exec::devshell::DevShellEnv;
use crate::exec::host::{ProcessSupervisor, Supervision};
use crate::exec::{EnvMap, ExecEnv, StaticEnv};
use crate::ext::{Caller, HOST, InvokeError, MODELS};
use crate::schemes::{Scheme, SchemeContext, Schemes};
use crate::session::children::SessionTable;
use crate::session::transfer::{self, Packed, Unpacked};
use crate::session::{
    ActiveModel, AttributedChange, ChangeScope, CollectedChanges, DriverLaunch, DriverModel,
    DriverRegistry, Inherited, Layers, RecoveryPolicy, Session, SessionBackend,
    SessionDriverFactory, SessionOptions, SessionSetup, SquashedTreeChange, session_schemes,
};
use crate::store::{
    Header, Projection, SeqEntry, SessionInfo, SessionStore, SessionWriter, project,
};
use crate::tools::{FileChange, SnapshotStore, SquashedChange};

/// Resolves a recorded `<driver>/<id>` selector against `settings`/`drivers`, falling back
/// to a synthetic `DriverModel` seeded from `projection` when the model is no longer registered.
/// Returns `(model, thinking_suffix)` where `thinking_suffix` is populated ONLY when the
/// resolved target belongs to `driver` (preventing native `:high` leakage into driver sessions).
pub(crate) fn resolve_recorded_driver_model(
    settings: &crate::config::Settings,
    models: &Models,
    drivers: &DriverRegistry,
    driver: &str,
    selector: &str,
    projection: &Projection,
) -> Result<(Option<DriverModel>, Option<ThinkingLevel>), Error> {
    match settings.recorded_target(models, drivers, selector) {
        Ok(choice) => match choice.target {
            Some(ActiveModel::Driver(dm)) if dm.driver == driver => Ok((Some(dm), choice.thinking)),
            _ => Ok((None, None)),
        },
        Err(Error::ModelNotFound(_)) => Ok((
            selector
                .split_once('/')
                .filter(|(d, _)| *d == driver)
                .map(|(_, id)| DriverModel {
                    driver: driver.to_owned(),
                    id: id.to_owned(),
                    name: projection
                        .model_name
                        .clone()
                        .unwrap_or_else(|| id.to_owned()),
                    context_window: projection.context_window,
                    thinking_levels: Vec::new(),
                }),
            None,
        )),
        Err(error) => Err(error),
    }
}

/// Resolves `config.default_model()` through `settings.resolve_target`.
pub(crate) fn default_target(
    config: &EffectiveConfig,
    models: &Models,
    drivers: &DriverRegistry,
) -> Result<Option<crate::config::TargetChoice>, Error> {
    let Some(selector) = config.default_model()? else {
        return Ok(None);
    };
    config
        .settings
        .resolve_target(models, drivers, &selector)
        .map(Some)
}

struct BackendSelection {
    backend: SessionBackend,
    driver_factory: Option<Arc<dyn SessionDriverFactory>>,
    model: Option<ActiveModel>,
    thinking: Option<ThinkingLevel>,
    tier: Option<axo_ai::ServiceTier>,
}

#[allow(clippy::too_many_arguments)]
fn resolve_backend_selection(
    config: &EffectiveConfig,
    models: &Models,
    drivers: &DriverRegistry,
    target_backend: Option<SessionBackend>,
    model: Option<&str>,
    thinking: Option<ThinkingLevel>,
    agent: Option<&crate::context::agents::AgentSpec>,
    projection: &Projection,
    diagnostics: &mut Vec<Diagnostic>,
) -> Result<BackendSelection, Error> {
    let settings = &config.settings;
    match target_backend {
        Some(SessionBackend::Driven) => {
            if model.is_some() {
                return Err(Error::UnsupportedByBackend {
                    capability: "model".into(),
                    backend: "driven".into(),
                });
            }
            if thinking.is_some() {
                return Err(Error::UnsupportedByBackend {
                    capability: "thinking".into(),
                    backend: "driven".into(),
                });
            }
            Ok(BackendSelection {
                backend: SessionBackend::Driven,
                driver_factory: None,
                model: None,
                thinking: None,
                tier: None,
            })
        }
        Some(SessionBackend::Driver { driver }) => {
            let factory = drivers
                .get(&driver)
                .ok_or_else(|| Error::DriverNotFound(driver.clone()))?;
            let mut chosen: Option<DriverModel> = None;
            let mut suffix = None;
            if let Some(selector) = model {
                let choice = settings.resolve_target(models, drivers, selector)?;
                match choice.target {
                    Some(ActiveModel::Driver(dm)) if dm.driver == driver => {
                        chosen = Some(dm);
                        suffix = suffix.or(choice.thinking);
                    }
                    Some(other) => {
                        return Err(Error::InvalidInput(format!(
                            "model \"{}\" belongs to backend \"{}\", not \"{}\"",
                            other.selector(),
                            other.backend().label(),
                            driver
                        )));
                    }
                    None => suffix = suffix.or(choice.thinking),
                }
            }
            if chosen.is_none()
                && let Some(selector) = projection.model.as_deref()
            {
                let (recorded, recorded_thinking) = resolve_recorded_driver_model(
                    settings, models, drivers, &driver, selector, projection,
                )?;
                if recorded.is_some() {
                    chosen = recorded;
                    suffix = suffix.or(recorded_thinking);
                }
            }
            if chosen.is_none()
                && let Some(agent_sel) = agent.and_then(|spec| spec.model.as_deref())
                && let Ok(choice) = settings.resolve_target(models, drivers, agent_sel)
                && let Some(ActiveModel::Driver(dm)) = choice.target
                && dm.driver == driver
            {
                chosen = Some(dm);
                suffix = suffix.or(choice.thinking);
            }
            if chosen.is_none()
                && let Ok(Some(choice)) = default_target(config, models, drivers)
                && let Some(ActiveModel::Driver(dm)) = choice.target
                && dm.driver == driver
            {
                chosen = Some(dm);
                suffix = suffix.or(choice.thinking);
            }
            let level = thinking
                .or(suffix)
                .or(projection.thinking)
                .map(|level| chosen.as_ref().map_or(level, |dm| dm.clamp_thinking(level)));
            Ok(BackendSelection {
                backend: SessionBackend::Driver { driver },
                driver_factory: Some(factory),
                model: chosen.map(ActiveModel::Driver),
                thinking: level,
                tier: None,
            })
        }
        Some(SessionBackend::Native) => {
            let mut cascade = settings.first_target(models, drivers, [model])?;
            if let Some(ActiveModel::Driver(dm)) = &cascade.target {
                return Err(Error::InvalidInput(format!(
                    "model \"{}\" belongs to backend \"{}\", not \"native\"",
                    dm.selector(),
                    dm.driver
                )));
            }
            let mut missing_model = None;
            if cascade.target.is_none()
                && let Some(selector) = projection.model.as_deref()
            {
                match settings.recorded_target(models, drivers, selector) {
                    Ok(choice) => match choice.target {
                        Some(ActiveModel::Registry(m)) => {
                            cascade.target = Some(ActiveModel::Registry(m));
                            cascade.thinking = cascade.thinking.or(choice.thinking);
                            cascade.tier = cascade.tier.or(choice.tier);
                        }
                        Some(ActiveModel::Driver(_)) => {
                            // Explicit Native takeover over a driver session: fall through.
                            missing_model = Some(selector);
                        }
                        None => {
                            cascade.thinking = cascade.thinking.or(choice.thinking);
                            cascade.tier = cascade.tier.or(choice.tier);
                        }
                    },
                    Err(Error::ModelNotFound(_)) => missing_model = Some(selector),
                    Err(error) => return Err(error),
                }
            }
            if cascade.target.is_none() {
                let agent_model = agent.and_then(|spec| spec.model.as_deref());
                let choice = settings.first_target(models, drivers, [agent_model])?;
                if let Some(ActiveModel::Driver(dm)) = &choice.target {
                    return Err(Error::InvalidInput(format!(
                        "agent model \"{}\" belongs to backend \"{}\", not \"native\"",
                        dm.selector(),
                        dm.driver
                    )));
                }
                cascade.target = choice.target;
                cascade.thinking = cascade.thinking.or(choice.thinking);
                cascade.tier = cascade.tier.or(choice.tier);
            }
            let mut suffix = cascade.thinking;
            let mut tier_suffix = cascade.tier;
            let native_model = match cascade.target {
                Some(ActiveModel::Registry(model)) => model,
                _ => {
                    let choice = default_target(config, models, drivers)?.ok_or(Error::NoModel)?;
                    suffix = suffix.or(choice.thinking);
                    tier_suffix = tier_suffix.or(choice.tier);
                    match choice.target {
                        Some(ActiveModel::Registry(model)) => model,
                        Some(ActiveModel::Driver(dm)) => {
                            return Err(Error::InvalidInput(format!(
                                "default model \"{}\" belongs to backend \"{}\", not \"native\"",
                                dm.selector(),
                                dm.driver
                            )));
                        }
                        None => return Err(Error::NoModel),
                    }
                }
            };
            if let Some(selector) = missing_model {
                diagnostics.push(Diagnostic {
                    origin: None,
                    message: format!(
                        "model \"{selector}\" from the session is unavailable; using {}/{}",
                        native_model.provider, native_model.id
                    ),
                });
            }
            let tier = settings.service_tier.on_model_change.select_tier(
                projection.model.as_deref().and_then(|s| s.split_once('/')),
                &native_model.provider,
                &native_model.id,
                projection.tier.unwrap_or_default(),
                tier_suffix,
            );
            let level = clamp_level(
                &native_model,
                thinking
                    .or(suffix)
                    .or(projection.thinking)
                    .unwrap_or(settings.default_thinking_level),
            );
            Ok(BackendSelection {
                backend: SessionBackend::Native,
                driver_factory: None,
                model: Some(ActiveModel::Registry(native_model)),
                thinking: Some(level),
                tier: Some(tier),
            })
        }
        None => {
            // New session with inferred backend from target cascade.
            let agent_model = agent.and_then(|spec| spec.model.as_deref());
            let mut cascade = settings.first_target(models, drivers, [model, agent_model])?;
            let mut suffix = cascade.thinking;
            let mut tier_suffix = cascade.tier;
            let target = match cascade.target.take() {
                Some(target) => target,
                None => {
                    let choice = default_target(config, models, drivers)?.ok_or(Error::NoModel)?;
                    suffix = suffix.or(choice.thinking);
                    tier_suffix = tier_suffix.or(choice.tier);
                    choice.target.ok_or(Error::NoModel)?
                }
            };
            match target {
                ActiveModel::Registry(native_model) => {
                    let tier = settings.service_tier.on_model_change.select_tier(
                        None,
                        &native_model.provider,
                        &native_model.id,
                        axo_ai::ServiceTier::Standard,
                        tier_suffix,
                    );
                    let level = clamp_level(
                        &native_model,
                        thinking
                            .or(suffix)
                            .unwrap_or(settings.default_thinking_level),
                    );
                    Ok(BackendSelection {
                        backend: SessionBackend::Native,
                        driver_factory: None,
                        model: Some(ActiveModel::Registry(native_model)),
                        thinking: Some(level),
                        tier: Some(tier),
                    })
                }
                ActiveModel::Driver(dm) => {
                    let factory = drivers
                        .get(&dm.driver)
                        .ok_or_else(|| Error::DriverNotFound(dm.driver.clone()))?;
                    let level = thinking.or(suffix).map(|level| dm.clamp_thinking(level));
                    let driver = dm.driver.clone();
                    Ok(BackendSelection {
                        backend: SessionBackend::Driver { driver },
                        driver_factory: Some(factory),
                        model: Some(ActiveModel::Driver(dm)),
                        thinking: level,
                        tier: None,
                    })
                }
            }
        }
    }
}

pub struct Axo {
    name: String,
    models: Arc<Models>,
    pub(crate) drivers: Arc<DriverRegistry>,
    /// Test/host override for streaming; when `None`, each session or completion streams
    /// through its own `Models` (the host's or its scoped view).
    pub(crate) store: Arc<dyn SessionStore>,
    /// Sampled at every `create_session`, `open_session`, `schemes`, `catalog` and model completion.
    pub(crate) config: Arc<dyn ConfigSource>,
    /// Where axo materializes its docs (`axo://`) and dev-shell captures.
    cache_dir: Option<PathBuf>,
    /// Host environment snapshot taken at `build`.
    base_env: Arc<EnvMap>,
    /// Supervises every local command (bash and dev-shell capture) in its own container
    /// (process group or cgroup).
    supervisor: Arc<ProcessSupervisor>,
    /// Bounds the script VMs executing at once across every session.
    script_pool: crate::script::Pool,
    sessions: Arc<SessionTable>,
}

pub(crate) fn load_catalog(
    config: &dyn ConfigSource,
    cwd: &Path,
    project_access: Option<ProjectAccess>,
    definitions: &Definitions,
) -> Result<Catalog, Error> {
    let config = Arc::new(EffectiveConfig::resolve(config, cwd, project_access)?);
    let (files, mut diagnostics) = load_files(&config, cwd, true);
    let (resolved, merge_diagnostics) = merge(&files, &[definitions]);
    diagnostics.extend(merge_diagnostics);
    Ok(Catalog {
        config,
        agents: resolved.agents,
        modes: resolved.modes,
        keywords: resolved.keywords,
        skills: resolved.skills,
        diagnostics,
    })
}

/// Configuration and definitions resolved without starting a session.
#[derive(serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct Catalog {
    pub config: Arc<EffectiveConfig>,
    pub agents: Vec<AgentDef>,
    pub modes: Vec<Arc<ModeSpec>>,
    pub keywords: Vec<Arc<KeywordSpec>>,
    pub skills: Vec<Skill>,
    pub diagnostics: Vec<Diagnostic>,
}

/// Builds an [`Axo`]. Nothing here reads configuration: without [`AxoBuilder::config`]
/// sessions run with default settings and no project layer; without
/// [`AxoBuilder::cache_dir`] there is no `docs` prompt section, no `axo://` scheme, and
/// `bash.devShell` `nix` falls back to the host environment.
pub struct AxoBuilder {
    name: String,
    models: Arc<Models>,
    drivers: Arc<DriverRegistry>,
    store: Arc<dyn SessionStore>,
    config: Option<Arc<dyn ConfigSource>>,
    cache_dir: Option<PathBuf>,
    supervision: Option<Supervision>,
    script_pool: Option<crate::script::Pool>,
}

/// The configuration of a host that supplies none: defaults and an empty project layer.
struct NoConfig;

impl ConfigSource for NoConfig {
    fn user(&self) -> Result<UserConfig, Error> {
        Ok(UserConfig::default())
    }

    fn project(&self, _cwd: &Path) -> Result<ConfigLayer, Error> {
        Ok(ConfigLayer::default())
    }
}

#[expose]
impl AxoBuilder {
    /// Names the harness in model-facing text: the docs scheme (`<name>://`), the `docs`
    /// section, and the bundled `SYSTEM`/`SUMMARY` prompts. Defaults to `axo`.
    #[ext(skip = "host construction")]
    pub fn name(mut self, name: impl Into<String>) -> Result<Self, Error> {
        let name = name.into();
        crate::schemes::check_harness_name(&name)?;
        self.name = name;
        Ok(self)
    }

    /// The host's configuration, sampled per session (see [`ConfigSource`]).
    #[ext(skip = "host construction")]
    pub fn config(mut self, config: Arc<dyn ConfigSource>) -> Self {
        self.config = Some(config);
        self
    }

    /// A directory axo owns for caches: bundled docs under `docs/`, dev-shell captures
    /// under `devshell/`.
    #[ext(skip = "host construction")]
    pub fn cache_dir(mut self, cache_dir: PathBuf) -> Self {
        self.cache_dir = Some(cache_dir);
        self
    }

    /// Defaults to [`Supervision::ProcessGroup`].
    #[ext(skip = "host construction")]
    pub fn supervision(mut self, supervision: Supervision) -> Self {
        self.supervision = Some(supervision);
        self
    }

    /// Bounds how many `codemode` scripts execute at once across every session; a
    /// script waiting on a tool call holds no slot. Defaults to
    /// [`script::Pool::default`](crate::script::Pool).
    #[ext(skip = "host construction")]
    pub fn script_pool(mut self, pool: crate::script::Pool) -> Self {
        self.script_pool = Some(pool);
        self
    }

    /// Registers an external [`SessionDriverFactory`] (e.g. an ACP harness).
    /// Fails if the factory's id is empty or contains `:`, `/`, or whitespace.
    #[ext(skip = "host construction")]
    pub fn driver(self, factory: Arc<dyn SessionDriverFactory>) -> Result<Self, Error> {
        self.drivers.register(factory)?;
        Ok(self)
    }

    #[ext(skip = "host construction")]
    pub fn build(self) -> Axo {
        let base_env = StaticEnv::host().0;
        // Never fails here: supervision is checked on the first command, so hosts that
        // never run commands keep working.
        let supervisor = ProcessSupervisor::new(self.supervision.unwrap_or_default());
        Axo {
            name: self.name,
            models: self.models,
            drivers: self.drivers,
            store: self.store,
            config: self.config.unwrap_or_else(|| Arc::new(NoConfig)),
            cache_dir: self.cache_dir,
            base_env,
            supervisor,
            script_pool: self.script_pool.unwrap_or_default(),
            sessions: Arc::new(SessionTable::default()),
        }
    }
}

#[expose(block = AXO, object = "host")]
impl Axo {
    #[ext(skip = "host construction")]
    pub fn builder(models: Arc<Models>, store: Arc<dyn SessionStore>) -> AxoBuilder {
        AxoBuilder {
            name: "axo".into(),
            models,
            drivers: DriverRegistry::new(),
            store,
            config: None,
            cache_dir: None,
            supervision: None,
            script_pool: None,
        }
    }

    /// The host's shared model registry.
    #[ext(skip = "live registry; reached through the models object")]
    pub fn models(&self) -> &Arc<Models> {
        &self.models
    }

    /// The host's external session driver registry.
    #[ext(skip = "live registry; host manages external drivers")]
    pub fn drivers(&self) -> &Arc<DriverRegistry> {
        &self.drivers
    }

    /// Calls an extension-accessible host method with positional JSON arguments.
    #[ext(skip = "the dispatcher itself")]
    pub async fn invoke(
        &self,
        method: &str,
        args: Vec<Value>,
        caller: &Caller,
    ) -> Result<Value, InvokeError> {
        HOST.invoke(self, method, args, caller).await
    }

    /// Calls an extension-accessible `models` method against `models` (for example a scoped
    /// `Models` view) with positional JSON arguments.
    #[ext(skip = "the dispatcher itself")]
    pub async fn invoke_models(
        &self,
        models: Arc<Models>,
        method: &str,
        args: Vec<Value>,
        caller: &Caller,
    ) -> Result<Value, InvokeError> {
        let target = crate::models::ModelsTarget {
            models,
            drivers: self.drivers.clone(),
            config: self.config.clone(),
        };
        MODELS.invoke(&target, method, args, caller).await
    }

    /// The supervisor every local command runs under, for hosts that run other
    /// processes (such as extension runners) in the same containers.
    #[ext(skip = "live process handles; commands go through tools.runBash")]
    pub fn supervisor(&self) -> Arc<ProcessSupervisor> {
        self.supervisor.clone()
    }

    /// Samples the configuration source, resolves the model, thinking level, exec
    /// environment, tools and system prompt, and returns an idle session. Its file may
    /// not exist yet (see [`SessionStore::create`]). Resolving the exec environment
    /// may capture a Nix dev shell, which can take minutes on a cold cache.
    #[ext(
        skip = "returns an owned session; host.createSession and host.openSession go through the host's lifecycle hook"
    )]
    pub async fn create_session(&self, options: SessionOptions) -> Result<Session, Error> {
        self.start_new(options).await
    }

    /// Opens a saved session for writing (`Error::SessionBusy` while another writer holds
    /// it) in the cwd it was started in, with configuration sampled afresh. The
    /// transcript, model and thinking level come from the session; `options.model`/
    /// `thinking` override them. A run left unfinished, or input submitted after the last
    /// run settled, is handled per `options.recovery`; a resumed run (or one started for
    /// requeued prompts) continues in the background, so this returns right away (watch
    /// for its `run_end` via `Session::attach`).
    /// Child files return [`Error::ChildSession`] with the owning root's path when
    /// its ancestry is available; open that root, then use [`Axo::session`].
    #[ext(
        skip = "returns an owned session; host.createSession and host.openSession go through the host's lifecycle hook"
    )]
    pub async fn open_session(
        &self,
        path: &Path,
        options: SessionOptions,
    ) -> Result<Session, Error> {
        let (header, entries, writer) = self.store.open_write(path).await?;
        if let Some(spawn) = &header.spawn {
            let root = self.child_root(&header.cwd, &spawn.parent_session_id).await;
            return Err(Error::ChildSession {
                path: path.to_path_buf(),
                root,
            });
        }
        let projection = project(&entries, None);
        let initial_backend = header.backend;
        let recovery = options.recovery;
        self.start_existing(
            SessionOptions {
                cwd: header.cwd,
                ..options
            },
            header.id,
            initial_backend,
            writer,
            entries,
            projection,
            recovery,
        )
        .await
    }

    /// The root session file above a child whose parent is `parent`, through the sessions
    /// listed in `cwd`; `None` when the listing fails or the chain breaks.
    async fn child_root(&self, cwd: &Path, parent: &str) -> Option<PathBuf> {
        let sessions = match self.store.list(cwd).await {
            Ok(sessions) => sessions,
            Err(error) => {
                tracing::warn!(%error, "cannot list sessions to find a child's root");
                return None;
            }
        };
        let by_id: HashMap<&str, &SessionInfo> = sessions
            .iter()
            .map(|info| (info.id.as_str(), info))
            .collect();
        let mut parent = parent;
        // Bounded by the listing so a corrupt parent cycle cannot loop forever.
        for _ in 0..sessions.len() {
            let info = by_id.get(parent)?;
            match &info.spawn {
                Some(spawn) => parent = &spawn.parent_session_id,
                None => return Some(info.path.clone()),
            }
        }
        None
    }

    /// A live child session, or a parked one revived (its unfinished run resumes). Children
    /// are known once their parent is open in this process; an unknown id first waits for
    /// reopened sessions to finish registering their children.
    #[ext(skip = "returns a live session; ctx.session(id) reaches it")]
    pub async fn session(&self, id: &str) -> Result<Arc<Session>, Error> {
        self.sessions.session(id).await
    }

    /// Observes a currently resident child without reviving it. The token is canceled
    /// when this residency ends; canceling it does not affect the child or other observers.
    #[ext(skip = "live receiver; the bridge serves session.subscribe")]
    pub fn observe_child(
        &self,
        id: &str,
    ) -> Option<(
        tokio::sync::broadcast::Receiver<Arc<crate::SessionEvent>>,
        tokio_util::sync::CancellationToken,
    )> {
        self.sessions.observe(id)
    }

    /// The parent session id of a known child, live or parked, without reviving it. `None`
    /// for a root session or an unknown id; an unknown id first waits for reopened sessions
    /// to finish registering their children.
    #[ext]
    pub async fn spawn_parent(&self, id: &str) -> Option<String> {
        self.sessions.parent_of(id).await
    }

    /// Reads a saved session without locking it.
    #[ext(skip = "a whole journal can exceed a frame; host.readSession pages it")]
    pub async fn open_session_read(&self, path: &Path) -> Result<(Header, Vec<SeqEntry>), Error> {
        self.store.open_read(path).await
    }

    /// The snapshot blob `sha256` of a session file (open, closed, or child), digest
    /// verified. Takes no lock.
    #[ext(skip = "bytes cross as base64")]
    pub async fn read_snapshot(&self, session: &Path, sha256: &str) -> Result<Vec<u8>, Error> {
        SnapshotStore::for_session(session).read(sha256).await
    }

    /// `SnapshotStore::squash` over a session file's blobs: the net change per file across
    /// `changes`. Takes no lock.
    #[ext]
    pub async fn squash_changes(
        &self,
        session: &Path,
        changes: &[FileChange],
    ) -> Vec<SquashedChange> {
        SnapshotStore::for_session(session).squash(changes).await
    }

    /// Collects and squashes file changes across a session and its descendants for `scope`.
    /// Reads live in-memory journals when open and falls back to stored files without taking
    /// a session lock.
    #[ext]
    pub async fn collect_changes(
        &self,
        session: &Path,
        scope: ChangeScope,
    ) -> Result<CollectedChanges, Error> {
        crate::session::changes::collect_changes(
            self.store.as_ref(),
            &self.sessions,
            session,
            None,
            scope,
        )
        .await
    }

    /// Net change per file over `changes`, re-diffed across each change's session store.
    /// `changes` must be in write order: any subset of a `CollectedChanges.changes`, kept in
    /// the order it was returned. Takes no lock.
    #[ext]
    pub async fn squash_tree_changes(
        &self,
        changes: &[AttributedChange],
    ) -> Vec<SquashedTreeChange> {
        crate::session::changes::squash_tree_changes(changes).await
    }

    /// Sessions started in `cwd`, most recently modified first.
    #[ext]
    pub async fn list_sessions(&self, cwd: &Path) -> Result<Vec<SessionInfo>, Error> {
        self.store.list(cwd).await
    }

    /// Every session in the store, newest file first. `cwd` comes from each header.
    #[ext]
    pub async fn list_all_sessions(&self) -> Result<Vec<SessionInfo>, Error> {
        self.store.list_all().await
    }

    /// Writes the root session at `path`, every descendant session and their side
    /// directories to a gzip tar at `archive`. Reads committed lines only. Skips
    /// missing children but returns [`Error::InvalidInput`] before creating the archive
    /// if any included journal lacks an entry that would create a lazy session file
    /// (see [`SessionStore::create`]).
    #[ext(skip = "lifecycle belongs to the host")]
    pub async fn pack_session(&self, path: &Path, archive: &Path) -> Result<Packed, Error> {
        transfer::pack(self.store.as_ref(), path, archive).await
    }

    /// Installs a packed tree as new sessions whose working directory is `cwd`.
    /// Returns [`Error::InvalidArchive`] before installation if any journal lacks
    /// an entry that would create a lazy session file (see [`SessionStore::create`]).
    #[ext(skip = "lifecycle belongs to the host")]
    pub async fn unpack_session(&self, archive: &Path, cwd: &Path) -> Result<Unpacked, Error> {
        transfer::unpack(self.store.clone(), archive, cwd).await
    }

    /// The URL schemes of a saved session that is not open, for hosts resolving links in
    /// it: the file-backed schemes an open session has (`out://`, `local://`,
    /// `skill://` over the skills on disk now, `axo://` with a cache directory), plus
    /// `host`. Reads only the header, samples the configuration source, and materializes
    /// bundled docs when a cache directory is configured: no lock, recovery, or model.
    /// The job registry (`proc://`) and merged agent catalog (`agent://`) require an open session.
    /// Resolve for display; write to a session's files through an open `Session`.
    /// `project_access` is the `SessionOptions::project_access` the host
    /// opens this session with (`None` uses the user policy). Only file-discovered skills
    /// are available here; code-supplied skills belong to the open session.
    #[ext(skip = "takes host scheme objects; a live session's schemes are reached through tools")]
    pub async fn schemes(
        &self,
        path: &Path,
        project_access: Option<ProjectAccess>,
        host: &[Arc<dyn Scheme>],
    ) -> Result<Schemes, Error> {
        let header = self.store.read_header(path).await?;
        let config = EffectiveConfig::resolve(&*self.config, &header.cwd, project_access)?;
        let (skills, skill_diagnostics) = skill_files(&config, &header.cwd);
        let definitions = Arc::new(LiveDefinitions::new(ResolvedDefinitions {
            skills,
            ..Default::default()
        }));
        let local_base = match &header.spawn {
            Some(spawn) => self
                .child_root(&header.cwd, &spawn.parent_session_id)
                .await
                .unwrap_or_else(|| path.to_path_buf()),
            None => path.to_path_buf(),
        };
        let root_session_id = header
            .spawn
            .as_ref()
            .map(|spawn| spawn.root_id().to_owned())
            .unwrap_or_else(|| header.id.clone());
        let (schemes, diagnostics, _) = session_schemes(
            self.docs_dir().as_deref(),
            &self.name,
            SchemeContext {
                session_id: header.id,
                root_session_id,
                session_dir: path.with_extension(""),
                cwd: header.cwd,
            },
            local_base.with_extension("").join("local"),
            host,
            None,
            definitions,
            None,
        )?;
        for diagnostic in skill_diagnostics.into_iter().chain(diagnostics) {
            tracing::warn!("{diagnostic}");
        }
        Ok(schemes)
    }

    /// Resolves configuration and definitions using blocking file I/O, without a session.
    /// Model roles are available in `config.settings.model_roles`.
    #[ext(skip = "takes the host's programmatic definitions; the wire method resolves files only")]
    pub fn catalog(
        &self,
        cwd: &Path,
        project_access: Option<ProjectAccess>,
        definitions: &Definitions,
    ) -> Result<Catalog, Error> {
        load_catalog(&*self.config, cwd, project_access, definitions)
    }

    /// Where bundled docs are materialized; `None` without a cache directory.
    fn docs_dir(&self) -> Option<PathBuf> {
        self.cache_dir.as_ref().map(|cache| cache.join("docs"))
    }

    async fn start_new(&self, options: SessionOptions) -> Result<Session, Error> {
        let resolved = self.resolve_start(options, None, &Projection::default())?;
        let mut header = Header::new(resolved.inherited.cwd.clone(), None, None);
        header.backend = resolved.backend.clone();
        let session_id = header.id.clone();
        let writer = self.store.create(header).await?;
        Session::start(SessionSetup {
            inherited: resolved.inherited,
            layers: resolved.layers,
            merged: Some(resolved.merged),
            initial_backend: resolved.backend.clone(),
            backend: resolved.backend,
            driver_factory: resolved.driver_factory,
            driver_launch: DriverLaunch::Create,
            model: resolved.model,
            thinking: resolved.thinking,
            tier: resolved.tier,
            session_id,
            writer,
            entries: Vec::new(),
            projection: Projection::default(),
            recovery: None,
            link: None,
        })
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn start_existing(
        &self,
        options: SessionOptions,
        session_id: String,
        initial_backend: SessionBackend,
        writer: Box<dyn SessionWriter>,
        entries: Vec<SeqEntry>,
        projection: Projection,
        recovery: RecoveryPolicy,
    ) -> Result<Session, Error> {
        let saved_backend = projection
            .backend
            .clone()
            .unwrap_or_else(|| initial_backend.clone());
        let resolved = self.resolve_start(options, Some(saved_backend), &projection)?;
        let driver_launch = if let SessionBackend::Driver { driver } = &resolved.backend {
            DriverLaunch::Resume(
                projection
                    .resumable_driver_state(driver)
                    .map(|ds| ds.state.clone()),
            )
        } else {
            DriverLaunch::Create
        };
        Session::start(SessionSetup {
            inherited: resolved.inherited,
            layers: resolved.layers,
            merged: Some(resolved.merged),
            initial_backend,
            backend: resolved.backend,
            driver_factory: resolved.driver_factory,
            driver_launch,
            model: resolved.model,
            thinking: resolved.thinking,
            tier: resolved.tier,
            session_id,
            writer,
            entries,
            projection,
            recovery: Some(recovery),
            link: None,
        })
        .await
    }

    /// Resolves effective configuration, backend, driver factory, model, thinking level,
    /// service tier and exec environment for a session.
    fn resolve_start(
        &self,
        options: SessionOptions,
        saved_backend: Option<SessionBackend>,
        projection: &Projection,
    ) -> Result<ResolvedStart, Error> {
        let SessionOptions {
            cwd,
            backend: requested_backend,
            model,
            models,
            agent,
            keywords_enabled,
            thinking,
            ask_enabled,
            project_access,
            exec_env,
            host,
            layers: extra_layers,
            recovery: _,
        } = options;
        let models = models.unwrap_or_else(|| self.models.clone());
        let streamer: Arc<dyn Streamer> = models.clone();

        let config = Arc::new(EffectiveConfig::resolve(
            &*self.config,
            &cwd,
            project_access,
        )?);
        let (files, mut definition_diagnostics) = load_files(&config, &cwd, keywords_enabled);
        let layers = Layers {
            host,
            layers: extra_layers,
        };
        let def_chain = layers.definitions_chain();
        let (resolved, merge_diagnostics) = merge(&files, &def_chain);
        let explicit_agent = agent.is_some();
        let agent = match agent.as_ref().or(projection.agent.as_ref()) {
            Some(name) => {
                let spec = resolved
                    .agents
                    .iter()
                    .find_map(|definition| match definition {
                        AgentDef::Agent(spec) if spec.name == *name => Some(spec),
                        _ => None,
                    });
                match spec {
                    Some(spec) if spec.run_as != RunAs::Subagent => Some(spec.clone()),
                    Some(_) if explicit_agent => return Err(Error::AgentNotRoot(name.clone())),
                    None if explicit_agent => return Err(Error::AgentNotFound(name.clone())),
                    _ => {
                        definition_diagnostics.push(Diagnostic {
                            origin: None,
                            message: format!("agent \"{name}\" from the session is unavailable; running without it"),
                        });
                        None
                    }
                }
            }
            None => None,
        };
        let settings = &config.settings;

        // Determine the effective backend constraint from saved header + requested override.
        let target_backend: Option<SessionBackend> = match (saved_backend, requested_backend) {
            (None, req) => req,
            (Some(saved), None) => Some(saved),
            (Some(SessionBackend::Driver { .. }), Some(SessionBackend::Native)) => {
                // Explicit Native takeover when opening a driver session without its driver.
                Some(SessionBackend::Native)
            }
            (Some(saved), Some(req)) if saved == req => Some(req),
            (Some(saved), Some(req)) => {
                return Err(Error::InvalidInput(format!(
                    "session is on backend \"{}\", cannot open on \"{}\"",
                    saved.label(),
                    req.label()
                )));
            }
        };

        let BackendSelection {
            backend,
            driver_factory,
            model: resolved_model,
            thinking: resolved_thinking,
            tier: resolved_tier,
        } = resolve_backend_selection(
            &config,
            &models,
            &self.drivers,
            target_backend,
            model.as_deref(),
            thinking,
            agent.as_ref(),
            projection,
            &mut definition_diagnostics,
        )?;

        let mode = settings.bash.dev_shell;
        let host_exec = || -> Arc<dyn ExecEnv> { Arc::new(StaticEnv(self.base_env.clone())) };
        let exec: Arc<dyn ExecEnv> = match exec_env {
            Some(exec) => exec,
            None if mode == DevShellMode::Off => host_exec(),
            None if mode == DevShellMode::Nix && self.cache_dir.is_none() => {
                tracing::warn!(concat!(
                    "bash.devShell \"nix\" needs a cache directory (AxoBuilder::cache_dir); ",
                    "using the host environment"
                ));
                host_exec()
            }
            None => Arc::new(DevShellEnv::new(
                self.base_env.clone(),
                settings.bash.clone(),
                self.cache_dir.as_ref().map(|cache| cache.join("devshell")),
                self.supervisor.clone(),
            )),
        };

        let run_slots = Arc::new(tokio::sync::Semaphore::new(
            settings.subagents.max_concurrent.max(1),
        ));
        Ok(ResolvedStart {
            inherited: Arc::new(Inherited {
                cwd,
                config,
                docs_dir: self.docs_dir(),
                harness_name: self.name.clone(),
                files: Arc::new(files),
                definition_diagnostics,
                agent,
                streamer,
                models,
                drivers: self.drivers.clone(),
                exec,
                supervisor: self.supervisor.clone(),
                script_pool: self.script_pool.clone(),
                ask_enabled,
                store: self.store.clone(),
                sessions: self.sessions.clone(),
                run_slots,
                docs: None,
                local_dir: None,
            }),
            layers,
            merged: (resolved, merge_diagnostics),
            backend,
            driver_factory,
            model: resolved_model,
            thinking: resolved_thinking,
            tier: resolved_tier,
        })
    }
}

struct ResolvedStart {
    inherited: Arc<Inherited>,
    layers: Layers,
    merged: (ResolvedDefinitions, Vec<Diagnostic>),
    backend: SessionBackend,
    driver_factory: Option<Arc<dyn SessionDriverFactory>>,
    model: Option<ActiveModel>,
    thinking: Option<axo_ai::ThinkingLevel>,
    tier: Option<axo_ai::ServiceTier>,
}
