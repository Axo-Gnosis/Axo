//! [`Agy`], the single runtime owner of everything Antigravity, and the driver factory it
//! hands to `axo`.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use axo::{
    DriverAnswer, DriverCompleteRequest, DriverInitContext, DriverModel, EnvMap, HostTool,
    ProcessSupervisor, SessionDriver, SessionDriverFactory,
};
use axo_acp::{AcpDriverFactory, BuiltinToolPolicy};
use axo_ai::auth::provider::LoginInteraction;
use axo_ai::{AccountUsage, AuthMethodInfo, ProviderStatus};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::adapter::AgyAdapter;
use crate::binary::{
    ACP_REGISTRY_URL, BinaryPolicy, BinaryState, ResolvedBinary, resolve_existing,
};
use crate::error::Error;
use crate::search::{
    DEFAULT_SEARCH_MODEL, DEFAULT_SEARCH_THINKING, SearchRequest, SearchResult, SearchToolOptions,
    build_search_tool,
};
use crate::worker::{WarmAcpWorker, WarmProfile, WarmPromptRequest};
use crate::{auth, binary, models, plugin, usage};

/// Driver id under which [`Agy::driver_factory`] registers (model selectors `agy/<model>`).
pub const DRIVER_ID: &str = "agy";

const LOG_KEEP_COUNT: usize = 10;
const WARM_IDLE_TIMEOUT: Duration = Duration::from_secs(5 * 60);
/// How long one `agy login --status` answer is reused.
const AUTH_STATUS_TTL: Duration = Duration::from_secs(30);

/// Where `agy` keeps sign-in credentials.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Credentials {
    /// Reuse the system `agy` CLI's login (OS keyring and `~/.gemini/`). Signing in or out
    /// through [`Agy`] affects the system `agy` CLI and vice versa.
    #[default]
    Shared,
    /// Keep `agy` credentials isolated inside [`AgyOptions::data_dir`] using file-based token
    /// storage (`AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1` and isolated `HOME` / XDG directories).
    /// Never reads or writes the system `agy` CLI's login or the OS keyring.
    Separate,
}

/// Configuration for [`Agy`].
#[derive(Debug, Clone)]
pub struct AgyOptions {
    /// Directory owned by `axo-agy` for isolated `gemini/` plugin state and `empty-ws/`.
    pub data_dir: PathBuf,
    /// Where the `agy` binary comes from (default [`BinaryPolicy::Auto`] under `<data_dir>/bin`).
    pub binary: BinaryPolicy,
    /// Explicit path to `axo-agy-hook`; when `None`, looked up next to the current executable,
    /// then on `PATH`. Driver sessions need it; search and completion do not.
    pub hook_binary: Option<PathBuf>,
    /// Environment overrides applied over the host environment for every `agy` subprocess;
    /// its `PATH` is the one searched for `agy`.
    pub env: EnvMap,
    /// Where `agy` keeps sign-in credentials (default: [`Credentials::Shared`]).
    pub credentials: Credentials,
    /// Policy governing `agy` built-in tools (default: [`BuiltinToolPolicy::BlockAll`]).
    ///
    /// [`BuiltinToolPolicy::AllowList`] exposes those built-in tool names on the staged `axo`
    /// agent profile and permits them in `PreToolUse`; all other variants keep built-ins
    /// blocked so tool execution goes through `axo`'s MCP server.
    pub builtin_policy: BuiltinToolPolicy,
    /// ACP Registry JSON endpoint used when downloading or updating a managed `agy` binary.
    pub registry_url: String,
}

impl AgyOptions {
    /// Default options rooted at `data_dir`: [`BinaryPolicy::Auto`] under `<data_dir>/bin`,
    /// [`Credentials::Shared`], and [`BuiltinToolPolicy::BlockAll`].
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        let data_dir = data_dir.into();
        let managed_dir = data_dir.join("bin");
        Self {
            data_dir,
            binary: BinaryPolicy::Auto { managed_dir },
            hook_binary: None,
            env: EnvMap::new(),
            credentials: Credentials::Shared,
            builtin_policy: BuiltinToolPolicy::BlockAll,
            registry_url: ACP_REGISTRY_URL.to_owned(),
        }
    }
}

/// Host handle for Google Antigravity: the `agy` driver factory, binary state and managed
/// installs, sign-in, quota usage, toolless completion, and web search. Cheap to clone; all
/// clones share one runtime.
#[derive(Clone)]
pub struct Agy {
    inner: Arc<AgyInner>,
}

pub(crate) struct AgyInner {
    pub(crate) opts: AgyOptions,
    supervisor: Arc<ProcessSupervisor>,
    http: reqwest::Client,
    /// [`AgyOptions::env`] plus any [`Credentials::Separate`] isolation variables.
    pub(crate) env_overrides: EnvMap,
    /// Host environment with `env_overrides` applied.
    env: EnvMap,
    pub(crate) gemini_dir: PathBuf,
    empty_ws: PathBuf,
    binary: watch::Sender<BinaryState>,
    /// Last subscription tier name seen in `_meta.antigravity.tier.name`.
    pub(crate) cached_plan: Mutex<Option<String>>,
    /// Last model catalog fetched from `agy models`.
    pub(crate) cached_models: Mutex<Option<Vec<DriverModel>>>,
    /// Last `agy login --status` answer; held while probing so concurrent readers share one.
    auth: tokio::sync::Mutex<Option<CachedAuth>>,
    search: WorkerSlot,
    complete: WorkerSlot,
}

struct CachedAuth {
    binary: PathBuf,
    at: Instant,
    status: ProviderStatus,
}

impl Agy {
    /// Stages the isolated `home/.gemini/` and `empty-ws/` directories under `opts.data_dir`. Needs
    /// neither the `agy` binary nor `axo-agy-hook`; fails only on file-system errors.
    ///
    /// The binary state starts [`BinaryState::Missing`] until [`Agy::ensure_binary`] or the
    /// first operation that needs the binary resolves it.
    pub fn new(
        supervisor: Arc<ProcessSupervisor>,
        http: reqwest::Client,
        opts: AgyOptions,
    ) -> Result<Self, Error> {
        let base = plugin::stage_base(&opts.data_dir, opts.credentials, &opts.builtin_policy)?;
        plugin::prune_logs(&base.gemini_dir, LOG_KEEP_COUNT);
        let mut env_overrides = opts.env.clone();
        if let Some(auth_home) = base.auth_home.as_deref() {
            apply_separate_credential_env(&mut env_overrides, auth_home);
        }
        let mut env: EnvMap = std::env::vars_os().collect();
        env.extend(env_overrides.iter().map(|(k, v)| (k.clone(), v.clone())));
        Ok(Self {
            inner: Arc::new(AgyInner {
                opts,
                supervisor,
                http,
                env_overrides,
                env,
                gemini_dir: base.gemini_dir,
                empty_ws: base.empty_ws,
                binary: watch::channel(BinaryState::Missing).0,
                cached_plan: Mutex::new(None),
                cached_models: Mutex::new(None),
                auth: tokio::sync::Mutex::new(None),
                search: WorkerSlot::default(),
                complete: WorkerSlot::default(),
            }),
        })
    }

    /// A [`SessionDriverFactory`] for [`DRIVER_ID`], ready for [`axo::AxoBuilder::driver`] or
    /// `DriverRegistry::register`. Register it as soon as `agy` is enabled: it answers account
    /// hooks (usage, sign-in, completion) from this handle, and driver sessions resolve the
    /// binary when they start.
    pub fn driver_factory(&self) -> Arc<dyn SessionDriverFactory> {
        let adapter = AgyAdapter { agy: self.clone() };
        Arc::new(AgyDriverFactory {
            agy: self.clone(),
            acp: AcpDriverFactory::new(Arc::new(adapter)),
        })
    }

    /// The current binary state.
    pub fn binary_state(&self) -> BinaryState {
        self.inner.binary.borrow().clone()
    }

    /// Follows the binary state: resolutions, download progress, and failures.
    pub fn subscribe_binary(&self) -> watch::Receiver<BinaryState> {
        self.inner.binary.subscribe()
    }

    /// Makes a binary available per [`AgyOptions::binary`]: an existing one when it resolves,
    /// else (under `Auto` or `Managed`) a verified managed download from the ACP Registry.
    /// Publishes progress and the result to [`Agy::subscribe_binary`]. Dropping the future
    /// cancels a download.
    pub async fn ensure_binary(&self) -> Result<ResolvedBinary, Error> {
        self.inner.binary.send_replace(BinaryState::Checking);
        let existing = self.resolve().await;
        let result = match (existing, managed_dir(&self.inner.opts.binary)) {
            (Ok(found), _) => Ok(found),
            (Err(_), Some(dir)) => self.install(dir).await,
            (Err(err), None) => Err(err),
        };
        self.publish(&result);
        result
    }

    /// Installs or updates the managed binary (policies `Auto` and `Managed` only), then
    /// publishes the binary now in effect: under `Auto` a supported `PATH` binary still wins.
    pub async fn update_managed(&self) -> Result<ResolvedBinary, Error> {
        let Some(dir) = managed_dir(&self.inner.opts.binary) else {
            return Err(Error::CommandFailed(format!(
                "{:?} has no managed binary to update",
                self.inner.opts.binary
            )));
        };
        let result = self.install(dir).await;
        // A failed update leaves any working binary in place.
        match &result {
            Ok(_) => self.publish(&result),
            Err(_) => {
                if let Ok(existing) = self.resolve().await {
                    self.publish(&Ok(existing));
                }
            }
        }
        result
    }

    /// Where `axo-agy-hook` resolves (see [`AgyOptions::hook_binary`]), or why it does not.
    /// Driver sessions fail to start without it; search and completion do not need it.
    pub fn hook_status(&self) -> Result<PathBuf, Error> {
        plugin::resolve_hook_binary(self.inner.opts.hook_binary.as_deref())
    }

    /// Sign-in state from `agy login --status`, cached briefly per binary and refreshed after
    /// [`Agy::login`] or [`Agy::logout`]. Without a binary: signed out, no actions.
    pub async fn auth_status(&self) -> Result<ProviderStatus, Error> {
        let Ok(binary) = self.binary().await else {
            return auth::auth_status(None, &self.inner.supervisor, &self.inner.env).await;
        };
        let mut cache = self.inner.auth.lock().await;
        if let Some(cached) = cache.as_ref()
            && cached.binary == binary.path
            && cached.at.elapsed() < AUTH_STATUS_TTL
        {
            return Ok(cached.status.clone());
        }
        let status =
            auth::auth_status(Some(&binary.path), &self.inner.supervisor, &self.inner.env).await?;
        *cache = Some(CachedAuth {
            binary: binary.path,
            at: Instant::now(),
            status: status.clone(),
        });
        Ok(status)
    }

    /// Interactive OAuth sign-in through `agy login --no-browser`.
    pub async fn login(&self, interaction: &dyn LoginInteraction) -> Result<(), Error> {
        let binary = self.binary().await?;
        auth::login(
            &binary.path,
            &self.inner.supervisor,
            &self.inner.env,
            interaction,
        )
        .await?;
        *self.inner.auth.lock().await = None;
        Ok(())
    }

    /// Signs out through `agy logout`.
    pub async fn logout(&self) -> Result<(), Error> {
        let binary = self.binary().await?;
        auth::logout(&binary.path, &self.inner.supervisor, &self.inner.env).await?;
        *self.inner.auth.lock().await = None;
        *self
            .inner
            .cached_models
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = None;
        Ok(())
    }

    /// Last live model catalog fetched from `agy models`, or the offline fallback list.
    pub(crate) fn cached_models(&self) -> Vec<DriverModel> {
        self.inner
            .cached_models
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .unwrap_or_else(models::builtin_models)
    }

    /// Fetches the live model catalog from `agy models` and updates the cached list.
    pub async fn refresh_models(&self) -> Result<Vec<DriverModel>, Error> {
        let binary = self.binary().await?;
        let fetched =
            models::fetch_models(&binary.path, &self.inner.supervisor, &self.inner.env).await?;
        *self
            .inner
            .cached_models
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(fetched.clone());
        Ok(fetched)
    }

    /// Account quota from `agy usage --json`, with the last seen plan name. `Ok(None)` without
    /// a binary or when the account has no quota pools (API-key sign-in).
    pub async fn usage(&self) -> Result<Option<AccountUsage>, Error> {
        let Ok(binary) = self.binary().await else {
            return Ok(None);
        };
        let plan = self.cached_plan();
        usage::fetch_usage(&binary.path, &self.inner.supervisor, &self.inner.env, plan).await
    }

    /// One toolless completion on the warm `agy acp --agent axo-complete` worker (every tool
    /// request is rejected), streaming text deltas to `on_delta`.
    pub async fn complete(
        &self,
        req: DriverCompleteRequest,
        on_delta: Arc<dyn Fn(String) + Send + Sync>,
        cancel: CancellationToken,
    ) -> Result<DriverAnswer, Error> {
        let worker = self
            .warm(&self.inner.complete, &WarmProfile::COMPLETE)
            .await?;
        let prompt = match req.system.as_deref().map(str::trim) {
            Some(system) if !system.is_empty() => format!("{system}\n\n{}", req.prompt),
            _ => req.prompt,
        };
        let answer = worker
            .run_prompt(
                WarmPromptRequest {
                    prompt,
                    model: req.model_id.clone(),
                    thinking: req.thinking,
                },
                Some(on_delta),
                cancel,
            )
            .await?;
        Ok(DriverAnswer {
            text: answer.text,
            usage: answer.usage,
            model_id: req.model_id,
        })
    }

    /// One web search on the warm `agy acp --agent axo-search` worker.
    pub async fn search(
        &self,
        req: SearchRequest,
        cancel: CancellationToken,
    ) -> Result<SearchResult, Error> {
        let worker = self.warm(&self.inner.search, &WarmProfile::SEARCH).await?;
        let answer = worker
            .run_prompt(
                WarmPromptRequest {
                    prompt: req.query,
                    model: Some(req.model.unwrap_or_else(|| DEFAULT_SEARCH_MODEL.to_owned())),
                    thinking: Some(req.thinking.unwrap_or(DEFAULT_SEARCH_THINKING)),
                },
                None,
                cancel,
            )
            .await?;
        Ok(SearchResult {
            text: answer.text,
            usage: answer.usage,
        })
    }

    /// An [`axo::HostTool`] running [`Agy::search`].
    pub fn search_tool(&self, opts: SearchToolOptions) -> HostTool {
        build_search_tool(self.clone(), opts)
    }

    /// Stops the warm `axo-search` and `axo-complete` subprocesses, if running.
    pub async fn shutdown(&self) {
        for slot in [&self.inner.search, &self.inner.complete] {
            if let Some(worker) = slot.take() {
                worker.shutdown().await;
            }
        }
    }

    pub(crate) fn cached_plan(&self) -> Option<String> {
        self.inner
            .cached_plan
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn inner(&self) -> &AgyInner {
        &self.inner
    }

    /// The binary to run now: the published one while it still exists, else a fresh
    /// resolution, published unless an install is in progress.
    pub(crate) async fn binary(&self) -> Result<ResolvedBinary, Error> {
        if let BinaryState::Ready(ready) = &*self.inner.binary.borrow()
            && ready.path.is_file()
        {
            return Ok(ready.clone());
        }
        let result = self.resolve().await;
        self.inner.binary.send_if_modified(|state| {
            let next = match (&result, &*state) {
                (
                    Ok(found),
                    BinaryState::Missing | BinaryState::Failed(_) | BinaryState::Ready(_),
                ) => BinaryState::Ready(found.clone()),
                (Err(_), BinaryState::Ready(_)) => BinaryState::Missing,
                _ => return false,
            };
            let changed = *state != next;
            *state = next;
            changed
        });
        result
    }

    async fn resolve(&self) -> Result<ResolvedBinary, Error> {
        resolve_existing(
            &self.inner.opts.binary,
            &self.inner.supervisor,
            &self.inner.env,
        )
        .await
    }

    /// Downloads into `dir`, then resolves the binary in effect.
    async fn install(&self, dir: &Path) -> Result<ResolvedBinary, Error> {
        let installed = binary::update_managed(
            dir,
            &self.inner.http,
            &self.inner.opts.registry_url,
            Some(&self.inner.binary),
        )
        .await?;
        Ok(self.resolve().await.unwrap_or(installed))
    }

    fn publish(&self, result: &Result<ResolvedBinary, Error>) {
        self.inner.binary.send_replace(match result {
            Ok(found) => BinaryState::Ready(found.clone()),
            Err(err) => BinaryState::Failed(err.to_string()),
        });
    }

    async fn warm(
        &self,
        slot: &WorkerSlot,
        profile: &'static WarmProfile,
    ) -> Result<Arc<WarmAcpWorker>, Error> {
        let binary = self.binary().await?;
        let (worker, replaced) = slot.get_or_replace(&binary.path, || {
            WarmAcpWorker::new(
                profile,
                binary.path.clone(),
                self.inner.gemini_dir.clone(),
                self.inner.empty_ws.clone(),
                Arc::clone(&self.inner.supervisor),
                self.inner.env.clone(),
                WARM_IDLE_TIMEOUT,
            )
        });
        if let Some(old) = replaced {
            old.shutdown().await;
        }
        Ok(worker)
    }
}

fn apply_separate_credential_env(env: &mut EnvMap, auth_home: &Path) {
    env.insert(OsString::from("HOME"), auth_home.as_os_str().to_os_string());
    env.insert(
        OsString::from("XDG_CONFIG_HOME"),
        auth_home.join(".config").into_os_string(),
    );
    env.insert(
        OsString::from("XDG_DATA_HOME"),
        auth_home.join(".local").join("share").into_os_string(),
    );
    env.insert(
        OsString::from("XDG_CACHE_HOME"),
        auth_home.join(".cache").into_os_string(),
    );
    env.insert(
        OsString::from("AGY_CLI_FORCE_FILE_TOKEN_STORAGE"),
        OsString::from("1"),
    );
    #[cfg(windows)]
    {
        env.insert(
            OsString::from("USERPROFILE"),
            auth_home.as_os_str().to_os_string(),
        );
        env.insert(
            OsString::from("APPDATA"),
            auth_home.join(".config").into_os_string(),
        );
        env.insert(
            OsString::from("LOCALAPPDATA"),
            auth_home.join(".local").join("share").into_os_string(),
        );
    }
}

fn managed_dir(policy: &BinaryPolicy) -> Option<&Path> {
    match policy {
        BinaryPolicy::Auto { managed_dir } | BinaryPolicy::Managed(managed_dir) => {
            Some(managed_dir)
        }
        BinaryPolicy::PathOnly | BinaryPolicy::System(_) => None,
    }
}

/// One warm worker per binary path; a binary change replaces the worker.
#[derive(Default)]
struct WorkerSlot {
    inner: Mutex<Option<(PathBuf, Arc<WarmAcpWorker>)>>,
}

impl WorkerSlot {
    fn get_or_replace(
        &self,
        binary: &Path,
        build: impl FnOnce() -> Arc<WarmAcpWorker>,
    ) -> (Arc<WarmAcpWorker>, Option<Arc<WarmAcpWorker>>) {
        let mut slot = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((path, worker)) = slot.as_ref()
            && path == binary
        {
            return (Arc::clone(worker), None);
        }
        let fresh = build();
        let replaced = slot
            .replace((binary.to_path_buf(), Arc::clone(&fresh)))
            .map(|(_, old)| old);
        (fresh, replaced)
    }

    fn take(&self) -> Option<Arc<WarmAcpWorker>> {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .map(|(_, worker)| worker)
    }
}

/// The `agy` [`SessionDriverFactory`]: sessions run through `axo-acp`, account hooks through
/// [`Agy`].
struct AgyDriverFactory {
    agy: Agy,
    acp: AcpDriverFactory,
}

#[async_trait]
impl SessionDriverFactory for AgyDriverFactory {
    fn id(&self) -> &str {
        self.acp.id()
    }

    fn display_name(&self) -> &str {
        self.acp.display_name()
    }

    fn models(&self) -> Vec<DriverModel> {
        self.acp.models()
    }

    async fn refresh_models(&self) -> Result<Vec<DriverModel>, axo::Error> {
        self.acp.refresh_models().await
    }

    async fn create(&self, cx: DriverInitContext) -> Result<Arc<dyn SessionDriver>, axo::Error> {
        self.acp.create(cx).await
    }

    async fn resume(
        &self,
        cx: DriverInitContext,
        saved_state: Option<Value>,
    ) -> Result<Arc<dyn SessionDriver>, axo::Error> {
        self.acp.resume(cx, saved_state).await
    }

    async fn delete_session(&self, saved_state: Value) -> Result<(), axo::Error> {
        self.acp.delete_session(saved_state).await
    }

    async fn usage(&self) -> Result<Option<AccountUsage>, axo::Error> {
        Ok(self.agy.usage().await?)
    }

    async fn complete(
        &self,
        req: DriverCompleteRequest,
        on_delta: Arc<dyn Fn(String) + Send + Sync>,
        cancel: CancellationToken,
    ) -> Result<DriverAnswer, axo::Error> {
        Ok(self.agy.complete(req, on_delta, cancel).await?)
    }

    fn auth_methods(&self) -> Vec<AuthMethodInfo> {
        vec![AuthMethodInfo::Login]
    }

    async fn auth_status(&self) -> Result<ProviderStatus, axo::Error> {
        Ok(self.agy.auth_status().await?)
    }

    async fn login(&self, interaction: &dyn LoginInteraction) -> Result<(), axo::Error> {
        Ok(self.agy.login(interaction).await?)
    }

    async fn logout(&self) -> Result<(), axo::Error> {
        Ok(self.agy.logout().await?)
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    use std::os::unix::fs::PermissionsExt;

    use axo::Supervision;

    use super::*;
    use crate::binary::BinarySource;

    fn script(dir: &Path, body: &str) -> PathBuf {
        std::fs::create_dir_all(dir).unwrap();
        let path = dir.join("agy");
        std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    fn agy_with(root: &Path, policy: BinaryPolicy, path_dir: &Path) -> Agy {
        let mut opts = AgyOptions::new(root.join("data"));
        opts.binary = policy;
        opts.env
            .insert(OsString::from("PATH"), path_dir.as_os_str().to_owned());
        Agy::new(
            ProcessSupervisor::new(Supervision::ProcessGroup),
            reqwest::Client::new(),
            opts,
        )
        .unwrap()
    }

    /// `ensure_binary`, retrying the `ETXTBSY` a just-written script can hit while other
    /// tests fork.
    async fn ensure(agy: &Agy) -> Result<ResolvedBinary, Error> {
        for _ in 0..10 {
            match agy.ensure_binary().await {
                Err(Error::CommandFailed(msg)) if msg.contains("Text file busy") => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                other => return other,
            }
        }
        agy.ensure_binary().await
    }

    #[tokio::test]
    async fn binary_state_follows_policy_and_minimum_version() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let empty_path = root.join("empty-path");
        std::fs::create_dir_all(&empty_path).unwrap();

        // An explicit binary that does not exist fails; the handle reports it.
        let agy = agy_with(
            root,
            BinaryPolicy::System(root.join("missing")),
            &empty_path,
        );
        let mut rx = agy.subscribe_binary();
        assert_eq!(*rx.borrow_and_update(), BinaryState::Missing);
        assert!(matches!(ensure(&agy).await, Err(Error::BinaryNotFound(_))));
        assert!(rx.has_changed().unwrap());
        assert!(matches!(*rx.borrow_and_update(), BinaryState::Failed(_)));

        // PATH-only with no `agy` on PATH fails with axo-agy's message and never downloads.
        let agy = agy_with(root, BinaryPolicy::PathOnly, &empty_path);
        assert!(ensure(&agy).await.is_err());
        match agy.binary_state() {
            BinaryState::Failed(msg) => assert!(msg.contains("no `agy` on PATH"), "{msg}"),
            other => panic!("expected Failed, got {other:?}"),
        }

        // PATH-only with a supported `agy` resolves it with its version.
        let new_dir = root.join("new");
        let new_bin = script(&new_dir, "echo 1.6.1");
        let agy = agy_with(root, BinaryPolicy::PathOnly, &new_dir);
        let resolved = ensure(&agy).await.unwrap();
        assert_eq!(
            resolved,
            ResolvedBinary {
                path: new_bin,
                source: BinarySource::System,
                version: Some("1.6.1".into()),
            }
        );
        assert_eq!(agy.binary_state(), BinaryState::Ready(resolved));

        // An `agy` older than the minimum is refused on PATH...
        let old_dir = root.join("old");
        script(&old_dir, "echo agy 1.0.0");
        let agy = agy_with(root, BinaryPolicy::PathOnly, &old_dir);
        assert!(matches!(
            ensure(&agy).await,
            Err(Error::UnsupportedVersion { .. })
        ));

        // ...and under Auto falls through to the managed install.
        let managed_dir = root.join("managed");
        script(&managed_dir.join("1.6.1"), "echo 1.6.1");
        std::fs::write(
            managed_dir.join("current.json"),
            r#"{"version":"1.6.1","binary":"1.6.1/agy"}"#,
        )
        .unwrap();
        let agy = agy_with(
            root,
            BinaryPolicy::Auto {
                managed_dir: managed_dir.clone(),
            },
            &old_dir,
        );
        let resolved = ensure(&agy).await.unwrap();
        assert_eq!(resolved.source, BinarySource::Managed);
        assert_eq!(resolved.path, managed_dir.join("1.6.1/agy"));
        assert_eq!(agy.binary_state(), BinaryState::Ready(resolved));
    }

    #[tokio::test]
    async fn credentials_separate_isolates_home_xdg_and_token_storage() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();

        // Fake `agy` that records the env it received when `login --status` runs.
        let env_dump = root.join("seen-env.txt");
        let bin = script(
            &root.join("bin"),
            &format!(
                "if [ \"$1\" = \"login\" ] && [ \"$2\" = \"--status\" ]; then\n  printf 'HOME=%s\\nXDG_CONFIG_HOME=%s\\nXDG_DATA_HOME=%s\\nXDG_CACHE_HOME=%s\\nFORCE=%s\\n' \"$HOME\" \"$XDG_CONFIG_HOME\" \"$XDG_DATA_HOME\" \"$XDG_CACHE_HOME\" \"$AGY_CLI_FORCE_FILE_TOKEN_STORAGE\" > '{}'\n  exit 1\nfi\necho 1.6.3",
                env_dump.display()
            ),
        );

        let caller_home = root.join("caller-home");
        let caller_xdg = root.join("caller-xdg");

        // Shared (default): uses `<data_dir>/home/.gemini` (same conversation root as Separate)
        // and does not inject file-token isolation.
        let mut shared_opts = AgyOptions::new(root.join("shared-data"));
        assert_eq!(shared_opts.credentials, Credentials::Shared);
        shared_opts.binary = BinaryPolicy::System(bin.clone());
        shared_opts
            .env
            .insert(OsString::from("HOME"), caller_home.as_os_str().to_owned());
        let shared = Agy::new(
            ProcessSupervisor::new(Supervision::ProcessGroup),
            reqwest::Client::new(),
            shared_opts,
        )
        .unwrap();
        assert_eq!(
            shared.inner().gemini_dir,
            std::fs::canonicalize(root.join("shared-data/home/.gemini")).unwrap()
        );
        assert!(
            !shared
                .inner()
                .env_overrides
                .contains_key(&OsString::from("AGY_CLI_FORCE_FILE_TOKEN_STORAGE"))
        );
        assert_eq!(
            shared.inner().env_overrides.get(&OsString::from("HOME")),
            Some(&caller_home.as_os_str().to_owned())
        );

        // Separate: stages `<data_dir>/home` (0700) + `<data_dir>/home/.gemini` and overrides
        // caller-supplied HOME / XDG_* so CLI commands and ACP sessions share one isolated store.
        let mut sep_opts = AgyOptions::new(root.join("sep-data"));
        sep_opts.credentials = Credentials::Separate;
        sep_opts.binary = BinaryPolicy::System(bin);
        sep_opts
            .env
            .insert(OsString::from("HOME"), caller_home.as_os_str().to_owned());
        sep_opts.env.insert(
            OsString::from("XDG_CONFIG_HOME"),
            caller_xdg.as_os_str().to_owned(),
        );
        let separate = Agy::new(
            ProcessSupervisor::new(Supervision::ProcessGroup),
            reqwest::Client::new(),
            sep_opts,
        )
        .unwrap();

        let expected_home = std::fs::canonicalize(root.join("sep-data/home")).unwrap();
        let expected_gemini = expected_home.join(".gemini");
        assert_eq!(separate.inner().gemini_dir, expected_gemini);
        assert_eq!(
            std::fs::metadata(&expected_home)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
        assert_eq!(
            separate.inner().env_overrides.get(&OsString::from("HOME")),
            Some(&expected_home.as_os_str().to_owned())
        );
        assert_eq!(
            separate
                .inner()
                .env_overrides
                .get(&OsString::from("XDG_CONFIG_HOME")),
            Some(&expected_home.join(".config").into_os_string())
        );
        assert_eq!(
            separate
                .inner()
                .env_overrides
                .get(&OsString::from("AGY_CLI_FORCE_FILE_TOKEN_STORAGE")),
            Some(&OsString::from("1"))
        );

        // Verify the subprocess actually receives the isolated env on `auth_status`.
        let status = loop {
            match separate.auth_status().await {
                Err(Error::CommandFailed(msg)) if msg.contains("Text file busy") => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                other => break other.unwrap(),
            }
        };
        assert_eq!(status.state, axo_ai::AuthState::SignedOut);
        let seen = std::fs::read_to_string(&env_dump).unwrap();
        assert_eq!(
            seen,
            format!(
                "HOME={}\nXDG_CONFIG_HOME={}\nXDG_DATA_HOME={}\nXDG_CACHE_HOME={}\nFORCE=1\n",
                expected_home.display(),
                expected_home.join(".config").display(),
                expected_home.join(".local/share").display(),
                expected_home.join(".cache").display(),
            )
        );

        // Verify `stage_for` (used by `AgyAdapter::prepare_launch`) resolves the same gemini_dir.
        let fake_hook = script(&root.join("hook"), "echo '{}'");
        let staged = plugin::stage_for(
            &root.join("sep-data"),
            Credentials::Separate,
            Some(&fake_hook),
            &BuiltinToolPolicy::BlockAll,
        )
        .unwrap();
        assert_eq!(staged.gemini_dir, expected_gemini);
    }
}
