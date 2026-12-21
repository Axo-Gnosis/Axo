//! [`AgyAdapter`] (implementing [`axo_acp::AcpAdapter`]) and the top-level [`Agy`] host handle.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use axo::exec::host::ExecSpec;
use axo::{
    DeliveryMode, DriverInitContext, DriverModel, EnvMap, HostTool, ProcessSupervisor,
    SessionDriverFactory,
};
use axo_acp::adapter::{default_parse_prompt_usage, default_unwrap_tool_call};
use axo_acp::{
    AcpAdapter, AcpDriverFactory, AcpLaunchSpec, AcpMcpEndpoint, AgentVersionInfo,
    BuiltinToolPolicy, HookBridge, ParsedToolCall, ParsedUsage,
};
use axo_ai::{AccountUsage, JsonMap, ThinkingLevel};
use serde_json::{Value, json};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::binary::{
    ACP_REGISTRY_URL, BinaryPolicy, BinaryState, ResolvedBinary, ensure_binary, resolve_existing,
    update_managed,
};
use crate::bridge::AgyHookBridge;
use crate::error::Error;
use crate::plugin;
use crate::prompt;
use crate::search::{
    SearchRequest, SearchResult, SearchTarget, SearchToolOptions, SearchWorker,
    build_search_tool_with_target,
};
use crate::usage;

const DRIVER_ID: &str = "agy";
const DISPLAY_NAME: &str = "Google Antigravity";
const GEMINI_CONTEXT_WINDOW: u64 = 1_048_576;

/// Configuration for [`Agy`] and [`AgyAdapter`].
#[derive(Debug, Clone)]
pub struct AgyOptions {
    /// Directory owned by `axo-agy` for isolated `gemini/` plugin state and `empty-ws/`.
    pub data_dir: PathBuf,
    /// Binary discovery and managed-download policy.
    pub binary: BinaryPolicy,
    /// Explicit path to `axo-agy-hook`; when `None`, resolved next to the current executable.
    pub hook_binary: Option<PathBuf>,
    /// Extra environment variables overlaid onto the host environment for `agy` subprocesses.
    pub env: EnvMap,
    /// Policy governing `agy` built-in tools (default: [`BuiltinToolPolicy::BlockAll`]).
    ///
    /// In `axo-agy`, [`BuiltinToolPolicy::AllowList`] exposes those built-in tool names on the
    /// staged `axo` agent profile and permits them in `PreToolUse`; all other variants keep
    /// built-ins blocked so tool execution goes through `axo`'s MCP server.
    pub builtin_policy: BuiltinToolPolicy,
    /// ACP Registry JSON endpoint used when downloading or updating a managed `agy` binary.
    pub registry_url: String,
    /// Optional default model id used by [`Agy::search`] and [`Agy::search_tool`] when a
    /// request omits `model`.
    pub default_search_model: Option<String>,
}

impl AgyOptions {
    /// Builds default options rooted at `data_dir`, using [`BinaryPolicy::Auto`] under
    /// `<data_dir>/bin` and [`BuiltinToolPolicy::BlockAll`].
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        let data_dir = data_dir.into();
        let managed_dir = data_dir.join("bin");
        Self {
            data_dir,
            binary: BinaryPolicy::Auto { managed_dir },
            hook_binary: None,
            env: EnvMap::new(),
            builtin_policy: BuiltinToolPolicy::BlockAll,
            registry_url: ACP_REGISTRY_URL.to_owned(),
            default_search_model: None,
        }
    }
}

/// [`axo_acp::AcpAdapter`] for Google Antigravity (`agy acp`).
pub struct AgyAdapter {
    opts: AgyOptions,
    supervisor: Arc<ProcessSupervisor>,
    cached_plan: Arc<Mutex<Option<String>>>,
}

impl AgyAdapter {
    /// Creates a standalone [`AgyAdapter`].
    pub fn new(supervisor: Arc<ProcessSupervisor>, opts: AgyOptions) -> Self {
        Self {
            opts,
            supervisor,
            cached_plan: Arc::new(Mutex::new(None)),
        }
    }

    pub(crate) fn with_shared_plan(
        supervisor: Arc<ProcessSupervisor>,
        opts: AgyOptions,
        cached_plan: Arc<Mutex<Option<String>>>,
    ) -> Self {
        Self {
            opts,
            supervisor,
            cached_plan,
        }
    }

    /// Last observed Antigravity subscription tier name from `_meta.antigravity.tier.name`.
    pub fn cached_plan(&self) -> Option<String> {
        read_cached_plan(&self.cached_plan)
    }

    fn effective_env(&self) -> EnvMap {
        merge_host_env(&self.opts.env)
    }
}

pub(crate) fn agy_acp_args(gemini_dir: &Path, agent: &str) -> Vec<OsString> {
    vec![
        OsString::from("acp"),
        OsString::from("--stdio"),
        OsString::from("--disable-telemetry"),
        OsString::from("--include-default-customizations=false"),
        OsString::from("--gemini-dir"),
        gemini_dir.as_os_str().to_os_string(),
        OsString::from("--agent"),
        OsString::from(agent),
    ]
}

fn require_binary(policy: &BinaryPolicy) -> Result<ResolvedBinary, Error> {
    resolve_existing(policy).ok_or_else(|| {
        Error::BinaryNotFound(
            "no `agy` binary found; install `agy` on PATH or call Agy::ensure_binary".into(),
        )
    })
}

fn read_cached_plan(slot: &Mutex<Option<String>>) -> Option<String> {
    slot.lock().unwrap_or_else(PoisonError::into_inner).clone()
}

#[async_trait]
impl AcpAdapter for AgyAdapter {
    fn id(&self) -> &str {
        DRIVER_ID
    }

    fn display_name(&self) -> &str {
        DISPLAY_NAME
    }

    fn builtin_policy(&self) -> BuiltinToolPolicy {
        self.opts.builtin_policy.clone()
    }

    fn models(&self) -> Vec<DriverModel> {
        builtin_models()
    }

    async fn usage(&self) -> Result<Option<AccountUsage>, axo::Error> {
        let Some(resolved) = resolve_existing(&self.opts.binary) else {
            return Ok(None);
        };
        let env = self.effective_env();
        let plan = self.cached_plan();
        usage::fetch_usage(
            &resolved.path,
            &self.supervisor,
            &env,
            plan,
            CancellationToken::new(),
        )
        .await
        .map_err(Into::into)
    }

    async fn start_hook_bridge(
        &self,
        _cx: &DriverInitContext,
    ) -> Result<Option<Arc<dyn HookBridge>>, axo::Error> {
        let bridge =
            AgyHookBridge::start(self.mcp_server_name().to_owned(), &self.opts.builtin_policy)
                .await?;
        Ok(Some(Arc::new(bridge)))
    }

    async fn prepare_launch(
        &self,
        cx: &DriverInitContext,
        _mcp: &AcpMcpEndpoint,
        hook_env: &BTreeMap<String, String>,
    ) -> Result<AcpLaunchSpec, axo::Error> {
        let resolved = require_binary(&self.opts.binary)?;
        let staged = plugin::stage(
            &self.opts.data_dir,
            self.opts.hook_binary.as_deref(),
            &self.opts.builtin_policy,
        )?;

        let mut env = BTreeMap::new();
        for (key, value) in &self.opts.env {
            if let (Some(k), Some(v)) = (key.to_str(), value.to_str()) {
                env.insert(k.to_owned(), v.to_owned());
            }
        }
        // Inject hook bridge coordinates ONLY on the child process.
        for (key, value) in hook_env {
            env.insert(key.clone(), value.clone());
        }

        Ok(AcpLaunchSpec {
            program: resolved.path,
            args: agy_acp_args(&staged.gemini_dir, "axo")
                .into_iter()
                .map(|arg| arg.to_string_lossy().into_owned())
                .collect(),
            env,
            cwd: cx.cwd().to_path_buf(),
            session_cwd: Some(staged.empty_ws),
        })
    }

    fn session_new_meta(
        &self,
        cx: &DriverInitContext,
        agent_info: &AgentVersionInfo,
    ) -> Option<Value> {
        build_session_meta(cx, agent_info, self.mcp_server_name())
    }

    fn session_resume_meta(
        &self,
        cx: &DriverInitContext,
        agent_info: &AgentVersionInfo,
    ) -> Option<Value> {
        build_session_meta(cx, agent_info, self.mcp_server_name())
    }

    fn unwrap_tool_call(&self, title: &str, raw_input: Option<&Value>) -> Option<ParsedToolCall> {
        unwrap_agy_tool_call(self.mcp_server_name(), title, raw_input)
    }

    fn parse_usage_update(&self, used: u64, size: u64, meta: Option<&Value>) -> ParsedUsage {
        parse_agy_usage_update(used, size, meta)
    }

    fn on_session_meta(&self, meta: Option<&Value>) {
        if let Some(plan) = meta
            .and_then(|m| m.get("antigravity"))
            .and_then(|ag| ag.get("tier"))
            .and_then(|tier| tier.get("name"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|name| !name.is_empty())
        {
            *self
                .cached_plan
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some(plan.to_owned());
        }
    }
}

/// Top-level host handle bundling the `agy` driver factory, binary management, login,
/// quota usage, and warm web-search worker/tool.
#[derive(Clone)]
pub struct Agy {
    inner: Arc<AgyInner>,
}

struct AgyInner {
    opts: AgyOptions,
    supervisor: Arc<ProcessSupervisor>,
    http: reqwest::Client,
    gemini_dir: PathBuf,
    empty_ws: PathBuf,
    cached_plan: Arc<Mutex<Option<String>>>,
    search_worker: Mutex<Option<(PathBuf, Arc<SearchWorker>)>>,
}

impl Agy {
    /// Creates an [`Agy`] handle and stages the base isolated `gemini/` and `empty-ws/`
    /// directories under `opts.data_dir`.
    pub fn new(
        supervisor: Arc<ProcessSupervisor>,
        http: reqwest::Client,
        opts: AgyOptions,
    ) -> Result<Self, Error> {
        let base = plugin::stage_base(&opts.data_dir, &opts.builtin_policy)?;
        Ok(Self {
            inner: Arc::new(AgyInner {
                opts,
                supervisor,
                http,
                gemini_dir: base.gemini_dir,
                empty_ws: base.empty_ws,
                cached_plan: Arc::new(Mutex::new(None)),
                search_worker: Mutex::new(None),
            }),
        })
    }

    /// Returns a [`SessionDriverFactory`] ready to register on [`axo::AxoBuilder::driver`].
    pub fn driver_factory(&self) -> Arc<dyn SessionDriverFactory> {
        let adapter = AgyAdapter::with_shared_plan(
            Arc::clone(&self.inner.supervisor),
            self.inner.opts.clone(),
            Arc::clone(&self.inner.cached_plan),
        );
        Arc::new(AcpDriverFactory::new(Arc::new(adapter)))
    }

    /// Resolves an already-installed `agy` binary without touching the network.
    pub fn binary_status(&self) -> Option<ResolvedBinary> {
        resolve_existing(&self.inner.opts.binary)
    }

    /// Ensures an `agy` binary is available per [`AgyOptions::binary`], downloading a verified
    /// managed build from the ACP Registry when permitted.
    pub async fn ensure_binary(
        &self,
        progress: Option<&watch::Sender<BinaryState>>,
    ) -> Result<ResolvedBinary, Error> {
        ensure_binary(
            &self.inner.opts.binary,
            &self.inner.http,
            &self.inner.opts.registry_url,
            progress,
        )
        .await
    }

    /// Installs or updates the managed `agy` binary when using `BinaryPolicy::Auto` or
    /// `BinaryPolicy::Managed`.
    pub async fn update_managed(
        &self,
        progress: Option<&watch::Sender<BinaryState>>,
    ) -> Result<ResolvedBinary, Error> {
        let managed_dir = match &self.inner.opts.binary {
            BinaryPolicy::Auto { managed_dir } | BinaryPolicy::Managed(managed_dir) => managed_dir,
            BinaryPolicy::System(path) => {
                return Err(Error::CommandFailed(format!(
                    "cannot update managed binary under BinaryPolicy::System({})",
                    path.display()
                )));
            }
        };
        update_managed(
            managed_dir,
            &self.inner.http,
            &self.inner.opts.registry_url,
            progress,
        )
        .await
    }

    /// Runs `agy acp --login` under the host's [`ProcessSupervisor`].
    pub async fn login(&self) -> Result<(), Error> {
        let resolved = self.require_binary()?;
        let spec = ExecSpec {
            program: resolved.path,
            args: vec![OsString::from("acp"), OsString::from("--login")],
            cwd: self.inner.empty_ws.clone(),
            env: self.effective_env(),
            sandbox: None,
        };
        let output = self
            .inner
            .supervisor
            .output(spec, None)
            .await
            .map_err(|err| Error::CommandFailed(format!("agy acp --login failed: {err}")))?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
            let detail = if stderr.is_empty() {
                String::from_utf8_lossy(&output.stdout).trim().to_owned()
            } else {
                stderr
            };
            return Err(Error::CommandFailed(if detail.is_empty() {
                format!("agy acp --login exited with {}", output.status)
            } else {
                format!("agy acp --login exited with {}: {detail}", output.status)
            }));
        }
        Ok(())
    }

    /// Queries account quota usage via `agy usage --json` under [`ProcessSupervisor`].
    pub async fn usage(&self, cancel: CancellationToken) -> Result<Option<AccountUsage>, Error> {
        let resolved = self.require_binary()?;
        let plan = read_cached_plan(&self.inner.cached_plan);
        usage::fetch_usage(
            &resolved.path,
            &self.inner.supervisor,
            &self.effective_env(),
            plan,
            cancel,
        )
        .await
    }

    /// Runs a web search via the warm `agy acp --agent axo-search` worker.
    pub async fn search(
        &self,
        mut req: SearchRequest,
        cancel: CancellationToken,
    ) -> Result<SearchResult, Error> {
        if req.model.is_none() {
            req.model = self.inner.opts.default_search_model.clone();
        }
        let (worker, replaced) = self.get_or_create_search_worker()?;
        if let Some(old) = replaced {
            old.shutdown().await;
        }
        worker.search(req, cancel).await
    }

    /// Builds an [`axo::HostTool`] backed by this handle's warm search worker.
    /// Always routes through [`Agy::search`] so binary updates and shutdowns stay coherent.
    pub fn search_tool(&self, mut opts: SearchToolOptions) -> HostTool {
        if opts.model.is_none() {
            opts.model = self.inner.opts.default_search_model.clone();
        }
        build_search_tool_with_target(SearchTarget::Agy(self.clone()), opts)
    }

    /// Gracefully stops the warm `axo-search` subprocess, if running.
    pub async fn shutdown(&self) {
        let worker = self
            .inner
            .search_worker
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .map(|(_, worker)| worker);
        if let Some(worker) = worker {
            worker.shutdown().await;
        }
    }

    fn require_binary(&self) -> Result<ResolvedBinary, Error> {
        require_binary(&self.inner.opts.binary)
    }

    fn effective_env(&self) -> EnvMap {
        merge_host_env(&self.inner.opts.env)
    }

    fn get_or_create_search_worker(
        &self,
    ) -> Result<(Arc<SearchWorker>, Option<Arc<SearchWorker>>), Error> {
        let resolved = self.require_binary()?;
        let mut slot = self
            .inner
            .search_worker
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some((path, worker)) = slot.as_ref()
            && *path == resolved.path
        {
            return Ok((Arc::clone(worker), None));
        }
        let fresh = SearchWorker::new(
            resolved.path.clone(),
            self.inner.gemini_dir.clone(),
            self.inner.empty_ws.clone(),
            Arc::clone(&self.inner.supervisor),
            self.effective_env(),
        );
        let replaced = slot
            .replace((resolved.path, Arc::clone(&fresh)))
            .map(|(_, old)| old);
        Ok((fresh, replaced))
    }
}

/// Built-in offline `agy` model catalog matching observed `agy models`.
pub fn builtin_models() -> Vec<DriverModel> {
    let gemini_standard_thinking = vec![
        ThinkingLevel::Off,
        ThinkingLevel::Low,
        ThinkingLevel::Medium,
        ThinkingLevel::High,
    ];
    let gemini_fast_thinking = vec![
        ThinkingLevel::Off,
        ThinkingLevel::Minimal,
        ThinkingLevel::Low,
        ThinkingLevel::Medium,
        ThinkingLevel::High,
    ];
    let claude_thinking = vec![
        ThinkingLevel::Off,
        ThinkingLevel::Low,
        ThinkingLevel::Medium,
        ThinkingLevel::High,
        ThinkingLevel::XHigh,
        ThinkingLevel::Max,
    ];

    vec![
        DriverModel {
            driver: DRIVER_ID.into(),
            id: "gemini-4-neon".into(),
            name: "Gemini 4 Neon".into(),
            context_window: Some(GEMINI_CONTEXT_WINDOW),
            thinking_levels: gemini_standard_thinking.clone(),
        },
        DriverModel {
            driver: DRIVER_ID.into(),
            id: "gemini-4-carbon".into(),
            name: "Gemini 4 Carbon".into(),
            context_window: Some(GEMINI_CONTEXT_WINDOW),
            thinking_levels: gemini_standard_thinking.clone(),
        },
        DriverModel {
            driver: DRIVER_ID.into(),
            id: "gemini-helium".into(),
            name: "Gemini Helium".into(),
            context_window: Some(GEMINI_CONTEXT_WINDOW),
            thinking_levels: gemini_fast_thinking.clone(),
        },
        DriverModel {
            driver: DRIVER_ID.into(),
            id: "gemini-4-hydrogen".into(),
            name: "Gemini 4 Hydrogen".into(),
            context_window: Some(GEMINI_CONTEXT_WINDOW),
            thinking_levels: gemini_fast_thinking,
        },
        DriverModel {
            driver: DRIVER_ID.into(),
            id: "gemini-pro-orchestrator-neon".into(),
            name: "Gemini Pro Orchestrator Neon".into(),
            context_window: Some(GEMINI_CONTEXT_WINDOW),
            thinking_levels: gemini_standard_thinking.clone(),
        },
        DriverModel {
            driver: DRIVER_ID.into(),
            id: "gemini-pro-orchestrator".into(),
            name: "Gemini Pro Orchestrator".into(),
            context_window: Some(GEMINI_CONTEXT_WINDOW),
            thinking_levels: gemini_standard_thinking,
        },
        DriverModel {
            driver: DRIVER_ID.into(),
            id: "claude-opus-5-5".into(),
            name: "Claude Opus 5.5".into(),
            context_window: None,
            thinking_levels: claude_thinking.clone(),
        },
        DriverModel {
            driver: DRIVER_ID.into(),
            id: "claude-sonnet-5-5".into(),
            name: "Claude Sonnet 5.5".into(),
            context_window: None,
            thinking_levels: claude_thinking,
        },
    ]
}

fn build_session_meta(
    cx: &DriverInitContext,
    agent_info: &AgentVersionInfo,
    mcp_server_name: &str,
) -> Option<Value> {
    prompt::check_agent_version(agent_info);
    let opts = prompt::guidance_options();
    let guidance = cx.guidance(opts);
    let tools = cx.tool_catalog_for(DeliveryMode::Push);
    let append = prompt::render_append(&guidance, &tools, mcp_server_name);
    if append.trim().is_empty() {
        return None;
    }
    Some(json!({
        "antigravity": {
            "systemPrompt": {
                "append": append,
            }
        }
    }))
}

/// Unwraps `agy`'s `call_mcp_tool(ServerName, ToolName, Arguments)` envelopes and
/// `MCP Tool <name>` titles into [`ParsedToolCall`].
pub(crate) fn unwrap_agy_tool_call(
    mcp_server_name: &str,
    title: &str,
    raw_input: Option<&Value>,
) -> Option<ParsedToolCall> {
    if let Some((server, tool, arguments)) = unwrap_call_mcp_envelope(raw_input)
        && !server.is_empty()
        && !tool.is_empty()
    {
        let normalized_server = if server.eq_ignore_ascii_case(mcp_server_name) {
            mcp_server_name.to_owned()
        } else {
            server
        };
        return Some(ParsedToolCall {
            server: Some(normalized_server),
            tool,
            arguments,
        });
    }

    let trimmed = title.trim();
    if let Some(rest) = trimmed
        .strip_prefix("MCP Tool ")
        .or_else(|| trimmed.strip_prefix("MCP Tool: "))
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let arguments = extract_mcp_title_arguments(raw_input);
        for sep in ['/', ':', '.'] {
            if let Some((server, tool)) = rest.split_once(sep)
                && !server.is_empty()
                && !tool.is_empty()
            {
                let normalized_server = if server.eq_ignore_ascii_case(mcp_server_name) {
                    mcp_server_name.to_owned()
                } else {
                    server.to_owned()
                };
                return Some(ParsedToolCall {
                    server: Some(normalized_server),
                    tool: tool.to_owned(),
                    arguments,
                });
            }
        }
        return Some(ParsedToolCall {
            server: Some(mcp_server_name.to_owned()),
            tool: rest.to_owned(),
            arguments,
        });
    }

    default_unwrap_tool_call(mcp_server_name, title, raw_input)
}

/// Parses ACP `usage_update` plus `_meta.antigravity.turnUsage` into [`ParsedUsage`].
pub(crate) fn parse_agy_usage_update(used: u64, size: u64, meta: Option<&Value>) -> ParsedUsage {
    let turn_usage = meta
        .and_then(|m| m.get("antigravity"))
        .and_then(|ag| ag.get("turnUsage"))
        .and_then(|u| default_parse_prompt_usage(Some(u)));

    ParsedUsage {
        used: (used > 0 || size > 0).then_some(used),
        window: (size > 0).then_some(size),
        turn_usage,
    }
}

fn extract_mcp_title_arguments(raw_input: Option<&Value>) -> JsonMap {
    let Some(map) = parse_json_object(raw_input) else {
        return JsonMap::new();
    };
    if let Some(nested) = map.get("Arguments").or_else(|| map.get("arguments"))
        && let Some(obj) = parse_json_object(Some(nested))
    {
        return obj;
    }
    map
}

pub(crate) fn unwrap_call_mcp_envelope(
    raw_input: Option<&Value>,
) -> Option<(String, String, JsonMap)> {
    let input_map = parse_json_object(raw_input)?;
    let server = input_map
        .get("ServerName")
        .or_else(|| input_map.get("serverName"))
        .or_else(|| input_map.get("server_name"))
        .and_then(Value::as_str)?;
    let tool = input_map
        .get("ToolName")
        .or_else(|| input_map.get("toolName"))
        .or_else(|| input_map.get("tool_name"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let arguments = input_map
        .get("Arguments")
        .or_else(|| input_map.get("arguments"))
        .and_then(|v| parse_json_object(Some(v)))
        .unwrap_or_default();
    Some((server.to_owned(), tool.to_owned(), arguments))
}

pub(crate) fn parse_json_object(raw: Option<&Value>) -> Option<JsonMap> {
    match raw? {
        Value::Object(map) => Some(map.clone()),
        Value::String(text) => serde_json::from_str::<Value>(text)
            .ok()
            .and_then(|v| v.as_object().cloned()),
        _ => None,
    }
}

fn merge_host_env(overrides: &EnvMap) -> EnvMap {
    let mut env: EnvMap = std::env::vars_os().collect();
    for (k, v) in overrides {
        env.insert(k.clone(), v.clone());
    }
    env
}
