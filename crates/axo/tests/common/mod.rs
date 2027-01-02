#![allow(dead_code)]
//! Helpers shared by the session-level tests.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axo::{
    Axo, ConfigLayer, ConfigSource, Error, ProjectAccess, Session, SessionEvent, SessionOptions,
    SpawnRequest, StaticEnv, UserConfig,
};
use axo::{Entry, Header, JsonlStore, SeqEntry, SessionInfo, SessionStore, SessionWriter};
use axo_agent::{AgentMessage, Tool, ToolContext, ToolError, ToolOutput};
use axo_ai::testing::reply_text;
use axo_ai::{
    FileCredentialStore, Message, Models, ModelsConfig, ModelsOptions, ProviderFailure,
    ScriptedApi, ScriptedTurn, StopReason, Streamer, UserBlock,
};
use serde_json::{Value, json};
use tokio::sync::{Notify, broadcast};

/// Generous on purpose: a passing test never waits for it, and a short one fails healthy
/// tests whenever other builds share the machine.
const TIMEOUT: Duration = Duration::from_secs(30);

/// Answers a list-then-run runner (`cargo nextest`) on behalf of a harness-less binary. On
/// `--list` it reports `test` as the binary's single test (nothing for the `--ignored` pass)
/// and returns true, so `main` exits without running anything.
pub fn listed(test: &str) -> bool {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if !args.iter().any(|arg| arg == "--list") {
        return false;
    }
    if !args.iter().any(|arg| arg == "--ignored") {
        println!("{test}: test");
    }
    true
}

/// Holds the first append matching `stops` until released.
pub struct WriteGate {
    pub stops: fn(&Entry) -> bool,
    pub armed: AtomicBool,
    pub entered: Notify,
    pub release: Notify,
    pub fail: AtomicBool,
    pub open_write_attempts: AtomicUsize,
}

impl WriteGate {
    pub fn new(stops: fn(&Entry) -> bool) -> Arc<Self> {
        Arc::new(Self {
            stops,
            armed: AtomicBool::new(true),
            entered: Notify::new(),
            release: Notify::new(),
            fail: AtomicBool::new(false),
            open_write_attempts: AtomicUsize::new(0),
        })
    }
}

pub struct GatedWriter {
    pub inner: Box<dyn SessionWriter>,
    pub gate: Arc<WriteGate>,
}

#[async_trait]
impl SessionWriter for GatedWriter {
    async fn append(&mut self, entry: Entry) -> Result<SeqEntry, Error> {
        if (self.gate.stops)(&entry) && self.gate.armed.swap(false, Ordering::AcqRel) {
            self.gate.entered.notify_one();
            self.gate.release.notified().await;
            if self.gate.fail.swap(false, Ordering::AcqRel) {
                return Err(Error::InvalidInput("injected append failure".into()));
            }
        }
        self.inner.append(entry).await
    }

    fn path(&self) -> &Path {
        self.inner.path()
    }
}

/// A `JsonlStore` whose writers stop at `gate`.
pub struct GatedStore {
    pub inner: JsonlStore,
    pub gate: Arc<WriteGate>,
}

#[async_trait]
impl SessionStore for GatedStore {
    async fn create(&self, header: Header) -> Result<Box<dyn SessionWriter>, Error> {
        Ok(Box::new(GatedWriter {
            inner: self.inner.create(header).await?,
            gate: self.gate.clone(),
        }))
    }

    async fn open_write(
        &self,
        path: &Path,
    ) -> Result<(Header, Vec<SeqEntry>, Box<dyn SessionWriter>), Error> {
        self.gate
            .open_write_attempts
            .fetch_add(1, Ordering::Relaxed);
        let (header, entries, inner) = self.inner.open_write(path).await?;
        let writer = GatedWriter {
            inner,
            gate: self.gate.clone(),
        };
        Ok((header, entries, Box::new(writer)))
    }

    async fn open_read(&self, path: &Path) -> Result<(Header, Vec<SeqEntry>), Error> {
        self.inner.open_read(path).await
    }

    async fn read_header(&self, path: &Path) -> Result<Header, Error> {
        self.inner.read_header(path).await
    }

    async fn list(&self, cwd: &Path) -> Result<Vec<SessionInfo>, Error> {
        self.inner.list(cwd).await
    }

    async fn list_all(&self) -> Result<Vec<SessionInfo>, Error> {
        self.inner.list_all().await
    }
}

pub fn transient(delay: Option<u64>) -> ScriptedTurn {
    let mut message = reply_text("");
    message.stop_reason = StopReason::Error;
    message.error_message = Some("503 service unavailable".into());
    message.failure = Some(ProviderFailure {
        status: Some(503),
        code: None,
        retry_after_ms: delay,
        should_retry: None,
    });
    ScriptedTurn::Reply(message)
}

/// An in-memory [`ConfigSource`] that logs every call (`"user"`, `"project:<cwd>"`).
/// Acquiring a project for an unregistered cwd panics.
#[derive(Default)]
pub struct TestConfig {
    pub user: Mutex<UserConfig>,
    pub projects: Mutex<HashMap<PathBuf, ConfigLayer>>,
    pub calls: Mutex<Vec<String>>,
}

impl ConfigSource for TestConfig {
    fn user(&self) -> Result<UserConfig, Error> {
        self.calls.lock().unwrap().push("user".to_owned());
        Ok(self.user.lock().unwrap().clone())
    }

    fn project(&self, cwd: &Path) -> Result<ConfigLayer, Error> {
        self.calls
            .lock()
            .unwrap()
            .push(format!("project:{}", cwd.display()));
        Ok(self
            .projects
            .lock()
            .unwrap()
            .get(cwd)
            .unwrap_or_else(|| panic!("project config acquired for {}", cwd.display()))
            .clone())
    }
}

impl TestConfig {
    /// The user layer `settings` (origin `"user"`) with `<dir>/skills` and
    /// `<dir>/AGENTS.md` as user resources, and no registered projects.
    pub fn for_dir(dir: &Path, settings: serde_json::Value) -> Self {
        Self {
            user: Mutex::new(UserConfig {
                layer: ConfigLayer {
                    origin: "user".into(),
                    settings: Some(settings),
                    skill_roots: vec![dir.join("skills")],
                    ..Default::default()
                },
                context_files: vec![dir.join("AGENTS.md")],
            }),
            ..Default::default()
        }
    }

    /// Registers `layer` as the project contribution for sessions in `cwd`.
    pub fn set_project(&self, cwd: impl Into<PathBuf>, layer: ConfigLayer) {
        self.projects.lock().unwrap().insert(cwd.into(), layer);
    }

    /// The calls logged since the last take.
    pub fn take_calls(&self) -> Vec<String> {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }
}

pub struct Host {
    pub axo: Axo,
    pub api: Arc<ScriptedApi>,
    pub models: Arc<Models>,
    pub config: Arc<TestConfig>,
}

impl Host {
    /// Reloads `models.jsonc` as `config`. A provider id the host did not have at start is
    /// not scripted.
    pub async fn reload(&self, config: Value) {
        self.models
            .reload(serde_json::from_value(config).unwrap(), false)
            .await
            .unwrap();
    }
}

/// A host over `dir` with [`TestConfig::for_dir`] and `<dir>/cache` as its cache
/// directory.
pub async fn host_with(
    dir: &Path,
    models: serde_json::Value,
    settings: serde_json::Value,
    turns: Vec<ScriptedTurn>,
) -> Host {
    scripted_host(
        dir,
        models,
        settings,
        Arc::new(JsonlStore::new(dir.join("sessions"))),
        turns,
    )
    .await
}

pub async fn gated_host(
    dir: &Path,
    models: Value,
    gate: &Arc<WriteGate>,
    turns: Vec<ScriptedTurn>,
) -> Host {
    scripted_host(
        dir,
        models,
        json!({}),
        Arc::new(GatedStore {
            inner: JsonlStore::new(dir.join("sessions")),
            gate: gate.clone(),
        }),
        turns,
    )
    .await
}

async fn scripted_host(
    dir: &Path,
    models: Value,
    settings: Value,
    store: Arc<dyn SessionStore>,
    turns: Vec<ScriptedTurn>,
) -> Host {
    let api = Arc::new(ScriptedApi::new(turns));
    let (axo, models, config) = axo_with(dir, models, settings, store, api.clone()).await;
    Host {
        axo,
        api,
        models,
        config,
    }
}

/// An `Axo` over `store` streaming from `streamer`, with provider `test` serving `models`,
/// [`TestConfig::for_dir`] and `<dir>/cache` as its cache directory.
pub async fn axo_with(
    dir: &Path,
    models: serde_json::Value,
    settings: serde_json::Value,
    store: Arc<dyn SessionStore>,
    streamer: Arc<dyn Streamer>,
) -> (Axo, Arc<Models>, Arc<TestConfig>) {
    let config = ModelsConfig::parse_jsonc(
        &json!({"providers": {"test": {
            "api": "openai-completions",
            "baseUrl": "http://127.0.0.1:9/v1",
            "models": models,
        }}})
        .to_string(),
    )
    .unwrap();
    let models = Arc::new(
        Models::load(ModelsOptions {
            http_client: None,
            websocket_client: None,
            cache_dir: None,
            config,
            extended_context: false,
            credentials: Arc::new(FileCredentialStore::new(dir.join("auth.json"))),
        })
        .await
        .unwrap(),
    );
    let config = Arc::new(TestConfig::for_dir(dir, settings));
    axo_ai::testing::serve_scripted(&models, streamer);
    let axo = Axo::builder(models.clone(), store)
        .config(config.clone())
        .cache_dir(dir.join("cache"))
        .build();
    (axo, models, config)
}

/// The session file's entries as raw JSON, header excluded.
pub fn journal(session: &Session) -> Vec<Value> {
    std::fs::read_to_string(session.path())
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|value| value["type"] != "session")
        .collect()
}

/// The index of the only entry matching `pred`.
pub fn only(lines: &[Value], what: &str, pred: impl Fn(&Value) -> bool) -> usize {
    let found: Vec<usize> = (0..lines.len()).filter(|&i| pred(&lines[i])).collect();
    assert_eq!(found.len(), 1, "expected exactly one {what}: {lines:#?}");
    found[0]
}

/// A host whose sessions stream from `turns`, with one model `test/m`.
pub async fn host(dir: &Path, turns: Vec<ScriptedTurn>) -> Host {
    host_with(dir, json!([{"id":"m"}]), json!({}), turns).await
}

/// Options for a session in `<dir>/work` on `test/m`, without project resources or a
/// dev shell.
pub fn options(dir: &Path) -> SessionOptions {
    let cwd = dir.join("work");
    std::fs::create_dir_all(&cwd).unwrap();
    SessionOptions {
        cwd,
        model: Some("test/m".into()),
        project_access: Some(ProjectAccess::Ignore),
        exec_env: Some(Arc::new(StaticEnv(Arc::new(BTreeMap::new())))),
        ..SessionOptions::default()
    }
}

pub async fn read_scheme(schemes: &axo::Schemes, url: &str) -> Result<String, String> {
    let url = schemes.exact(url).expect("registered scheme");
    schemes.read_text(&url).await.map_err(|error| error.0)
}

pub async fn reopen(
    axo: &Axo,
    session: Session,
    options: impl FnOnce() -> SessionOptions,
) -> Session {
    let path = session.path().to_path_buf();
    session.shutdown().await;
    drop(session);
    axo.open_session(&path, options()).await.unwrap()
}

/// [`options`] with the real Nix-provided bash on `PATH`, keeping the isolated fixture
/// environment otherwise.
pub fn bash_options(dir: &Path) -> SessionOptions {
    let mut options = options(dir);
    options.exec_env = Some(Arc::new(StaticEnv(Arc::new(
        [(
            "PATH".into(),
            std::env::var_os("PATH").expect("test process needs PATH"),
        )]
        .into_iter()
        .collect(),
    ))));
    options
}

/// The text of the successful tool result for `call_id`.
pub fn tool_text(entries: &[SeqEntry], call_id: &str) -> String {
    let result = entries
        .iter()
        .find_map(|seq| match &*seq.entry {
            Entry::Message {
                message: AgentMessage::Llm(Message::ToolResult(result)),
                ..
            } if result.tool_call_id == call_id => Some(result),
            _ => None,
        })
        .unwrap_or_else(|| panic!("missing result for {call_id}"));
    assert!(!result.is_error, "{call_id}: {:?}", result.content);
    result
        .content
        .iter()
        .filter_map(UserBlock::as_text)
        .collect::<Vec<_>>()
        .join("\n")
}

/// Gone or a zombie awaiting its reaper.
pub fn dead(pid: u32) -> bool {
    match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        Err(_) => true,
        // The state follows the parenthesized command name, which may itself hold ")".
        Ok(stat) => stat
            .rsplit_once(')')
            .is_some_and(|(_, rest)| rest.trim_start().starts_with('Z')),
    }
}

/// Awaits `future`, failing the test after `TIMEOUT`.
pub async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(TIMEOUT, future)
        .await
        .expect("timed out")
}

/// Polls `ready` until it holds.
pub async fn until(mut ready: impl FnMut() -> bool) {
    within(async {
        while !ready() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
}

/// Drives `prompt` until `ready` (e.g. the hanging request arrived), then drops the
/// caller; the run continues. A fixed timeout races the prompt's progress under load.
pub async fn start_hanging<T>(prompt: impl Future<Output = T>, ready: impl FnMut() -> bool) {
    tokio::select! {
        _ = prompt => panic!("the run settled; it should hang until cancelled"),
        () = until(ready) => {}
    }
}

/// Waits for an entry matching `matches`, already written or yet to come.
pub async fn entry(session: &Session, matches: impl Fn(&Entry) -> bool) {
    let mut attached = session.attach(None).await;
    if attached.missed.iter().any(|seq| matches(&seq.entry)) {
        return;
    }
    within(async {
        loop {
            match attached.events.recv().await.as_deref() {
                Ok(SessionEvent::Entry(seq)) if matches(&seq.entry) => break,
                Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                Err(broadcast::error::RecvError::Closed) => panic!("session closed"),
            }
        }
    })
    .await;
}

/// Waits until a message delivers `job`'s result.
pub async fn delivered(session: &Session, job: &str) {
    entry(session, |entry| {
        matches!(entry, Entry::Message { delivered_jobs, .. } if delivered_jobs.iter().any(|id| id == job))
    })
    .await;
}

/// A spawn of `task` on the `test/child` model.
pub fn request(task: &str) -> SpawnRequest {
    SpawnRequest {
        task: task.into(),
        model: Some("test/child".into()),
        ..Default::default()
    }
}

/// The first text block of a raw `message` entry.
pub fn message_text(line: &Value) -> &str {
    line["message"]["content"][0]["text"].as_str().unwrap()
}

/// The number of `run_end` entries in the session's journal.
pub fn run_ends(session: &Session) -> usize {
    journal(session)
        .iter()
        .filter(|line| line["type"] == "run_end")
        .count()
}

/// Waits until `count` runs have ended and the session is idle again. A run writes its
/// `run_end` entry before it releases the session, so the entry alone does not mean the
/// next submission or maintenance call is admitted.
pub async fn runs_ended(session: &Session, count: usize) {
    until(|| run_ends(session) >= count && !session.is_running()).await;
}

/// Runs until its call is cancelled.
pub struct Hang;

#[async_trait]
impl Tool for Hang {
    fn name(&self) -> &str {
        "hang"
    }

    fn description(&self) -> &str {
        "Waits until cancelled."
    }

    fn parameters(&self) -> &Value {
        static PARAMETERS: LazyLock<Value> =
            LazyLock::new(|| json!({"type": "object", "properties": {}}));
        &PARAMETERS
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        cx.cancel.cancelled().await;
        Err(ToolError("Operation aborted".into()))
    }
}

/// Blocks until released; notifies `started` when it begins.
struct Gate {
    name: &'static str,
    sequential: bool,
    started: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait]
impl Tool for Gate {
    fn name(&self) -> &str {
        self.name
    }
    fn description(&self) -> &str {
        "Blocks until released."
    }
    fn parameters(&self) -> &Value {
        static SCHEMA: LazyLock<Value> = LazyLock::new(|| json!({"type": "object"}));
        &SCHEMA
    }
    fn execution_mode(&self) -> axo_agent::ExecutionMode {
        if self.sequential {
            axo_agent::ExecutionMode::Sequential
        } else {
            axo_agent::ExecutionMode::Parallel
        }
    }
    async fn execute(&self, _cx: ToolContext) -> Result<ToolOutput, ToolError> {
        self.started.notify_one();
        self.release.notified().await;
        Ok(ToolOutput::default())
    }
}

/// A `gate` tool that blocks each call until `release` is notified; `started` is
/// notified as a call begins.
pub struct Gated {
    pub started: Arc<Notify>,
    pub release: Arc<Notify>,
}

impl Gated {
    pub fn new() -> Self {
        Self {
            started: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
        }
    }

    pub fn tool(&self) -> axo::HostTool {
        self.make_tool("gate", false)
    }

    pub fn sequential(&self, name: &'static str) -> axo::HostTool {
        self.make_tool(name, true)
    }

    fn make_tool(&self, name: &'static str, sequential: bool) -> axo::HostTool {
        let (started, release) = (self.started.clone(), self.release.clone());
        axo::HostTool::direct(Arc::new(move |_: &Arc<axo::SessionTools>| {
            Arc::new(Gate {
                name,
                sequential,
                started: started.clone(),
                release: release.clone(),
            }) as Arc<dyn Tool>
        }))
    }
}

pub fn team_options(dir: &Path) -> SessionOptions {
    SessionOptions {
        host: axo::Registrations {
            definitions: axo::Definitions {
                agents: vec![
                    axo::AgentSpec {
                        name: "alpha".into(),
                        description: "Alpha does A".into(),
                        model: Some("test/a".into()),
                        ..Default::default()
                    },
                    axo::AgentSpec {
                        name: "beta".into(),
                        description: "Beta does B".into(),
                        model: Some("test/b".into()),
                        ..Default::default()
                    },
                    axo::AgentSpec {
                        name: "gamma".into(),
                        description: "Gamma does C".into(),
                        model: Some("test/c".into()),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
            ..Default::default()
        },
        ..options(dir)
    }
}

pub async fn spawn_team(parent: &Session, members: &[(&str, &str, &str)]) -> axo::TeamHandle {
    let mut member_reqs = Vec::with_capacity(members.len());
    let mut tasks = indexmap::IndexMap::with_capacity(members.len());
    for &(name, agent, task) in members {
        member_reqs.push(axo::TeamMemberRequest {
            name: name.into(),
            agent: Some(agent.into()),
            ..Default::default()
        });
        tasks.insert(name.into(), task.into());
    }
    parent
        .spawn_team(axo::TeamRequest {
            members: member_reqs,
            tasks,
            ..Default::default()
        })
        .await
        .unwrap()
}

pub fn transcript_text(req: &axo_ai::testing::RecordedRequest) -> String {
    req.transcript
        .iter()
        .filter_map(|msg| match msg {
            axo_ai::Message::User(user) => Some(
                user.content
                    .iter()
                    .filter_map(axo_ai::UserBlock::as_text)
                    .collect::<Vec<_>>()
                    .join("\n"),
            ),
            axo_ai::Message::ToolResult(result) => Some(
                result
                    .content
                    .iter()
                    .filter_map(axo_ai::UserBlock::as_text)
                    .collect::<Vec<_>>()
                    .join("\n"),
            ),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n---\n")
}

pub fn tool_result<'a>(lines: &'a [Value], call_id: &str) -> &'a Value {
    let idx = only(lines, call_id, |v| {
        v["type"] == "message" && v["message"]["toolCallId"] == call_id
    });
    &lines[idx]
}

pub async fn wait_job_end(parent: &Session, job_id: &str) {
    entry(
        parent,
        |e| matches!(e, Entry::JobEnd { job_id: id, .. } if id == job_id),
    )
    .await;
}

pub async fn wait_child_waiting(parent: &Session, job_id: &str) {
    until(|| {
        parent
            .jobs()
            .into_iter()
            .find(|j| j.id == job_id)
            .is_some_and(|j| {
                matches!(
                    j.kind,
                    axo::JobKind::Child {
                        progress: Some(ref p),
                        ..
                    } if p.waiting
                )
            })
    })
    .await;
}
