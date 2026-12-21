//! Running a command on the host: each command runs in its own container, a process
//! group or a cgroup v2 job directory depending on the host-chosen [`Supervision`]
//! ([`ProcessSupervisor`]), with kill escalation and output capture.

use std::collections::VecDeque;
use std::ffi::{OsStr, OsString};
use std::fmt::Display;
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Output, Stdio};
use std::sync::Arc;
use std::time::Duration;

use axo_macros::expose;
use rustix::io::Errno;
use rustix::process::{
    Pid, PidfdFlags, Signal, WaitOptions, kill_process_group, pidfd_open, pidfd_send_signal,
    test_kill_process_group, waitpgid,
};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command};
use tokio::sync::{OnceCell, mpsc};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep};
use uuid::Uuid;

use crate::exec::EnvMap;
use crate::exec::sandbox::spawn_restricted;
use crate::exec::supervisor::{self, CGROUP_MOUNT, RELEASE};

/// How long a job's processes get between SIGTERM and SIGKILL.
pub const KILL_GRACE: Duration = Duration::from_secs(1);

/// The first executable file named `name` on the `PATH` of `env`; relative entries
/// resolve against `cwd`.
pub fn find_on_path(name: &str, env: &EnvMap, cwd: &Path) -> Option<PathBuf> {
    let path = env.get(OsStr::new("PATH"))?;
    std::env::split_paths(path)
        .map(|dir| cwd.join(dir).join(name))
        .find(|candidate| {
            candidate
                .metadata()
                .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
        })
}

/// Origin of replayed bytes; logs without a stream index are `Merged`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub enum OutputStream {
    Stdout,
    Stderr,
    Merged,
}

/// Labeled bytes read back from a command log.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct OutputChunk {
    pub stream: OutputStream,
    #[serde(with = "crate::input::base64_bytes")]
    #[specta(type = String)]
    pub bytes: Vec<u8>,
}

/// The pipe captured bytes came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pipe {
    Stdout,
    Stderr,
}

/// Raw bytes from one pipe read; cross-pipe ordering is capture order, not process time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipeChunk {
    pub pipe: Pipe,
    pub bytes: Vec<u8>,
}

async fn pump(
    mut reader: impl AsyncRead + Unpin + Send + 'static,
    pipe: Pipe,
    tx: mpsc::Sender<io::Result<PipeChunk>>,
) {
    let mut buf = vec![0; 64 * 1024];
    loop {
        match reader.read(&mut buf).await {
            Ok(0) => return,
            Err(err) => {
                let _ = tx.send(Err(err)).await;
                return;
            }
            Ok(n) => {
                if tx
                    .send(Ok(PipeChunk {
                        pipe,
                        bytes: buf[..n].to_vec(),
                    }))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        }
    }
}

/// How axo runs local commands (`bash`, dev-shell capture, host tools using
/// `SessionTools::supervisor`). Chosen by the embedding host; not a settings key.
#[derive(Debug, Clone, Default)]
pub enum Supervision {
    /// Each command leads its own process group; stopping or dropping it signals the
    /// group. A best-effort `sh` guard kills the group if the host dies. Descendants
    /// that leave the group (`setsid`, double fork) are not tracked.
    #[default]
    ProcessGroup,
    /// Each command gets its own cgroup v2 job directory, watched by a supervisor
    /// process the host provides: axo runs `program args… guard <dir>` and
    /// `program args… enter <dir> <command…>`, and the host must route those to
    /// [`crate::exec::supervisor::run`]. Fails closed when unavailable.
    Cgroup {
        /// The executable; a bare name is resolved on axo's own PATH at spawn.
        program: PathBuf,
        /// Arguments before axo's (`guard …` / `enter …`), e.g. the host's route word.
        args: Vec<OsString>,
        /// Delegated cgroup v2 directory for job cgroups; `None` uses axo's own cgroup.
        cgroup_root: Option<PathBuf>,
    },
}

/// One command: `program` runs with exactly `env` in `cwd`.
#[derive(Debug, Clone)]
pub struct ExecSpec {
    pub program: PathBuf,
    pub args: Vec<OsString>,
    pub cwd: PathBuf,
    pub env: EnvMap,
    /// Kernel-enforced write restriction for the command and its descendants;
    /// `None` runs unrestricted.
    pub sandbox: Option<Sandbox>,
}

/// The command may read and execute anywhere but write only beneath `writable`
/// (missing paths are skipped). Enforced with Linux Landlock ABI 3 (Linux 6.2+);
/// without it, spawning fails.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Sandbox {
    pub writable: Vec<PathBuf>,
}

impl Sandbox {
    /// Whether a sandboxed command could write somewhere under `dir`: `dir` lies in a
    /// writable root, or a writable root lies in `dir`.
    pub(crate) fn allows_writes_under(&self, dir: &Path) -> bool {
        self.writable
            .iter()
            .any(|root| dir.starts_with(root) || root.starts_with(dir))
    }
}

/// Spawns `command`, under `sandbox` when one is set.
fn start(mut command: Command, sandbox: Option<&Sandbox>) -> Result<Child, String> {
    match sandbox {
        None => command.spawn().map_err(|err| err.to_string()),
        Some(sandbox) => spawn_restricted(sandbox, move || command.spawn()),
    }
}

/// Runs every local command in its own container, as selected by [`Supervision`]:
/// a process group, or a cgroup v2 job directory watched by a host-provided
/// `guard` process, where whichever of axo and the guardian survives the other kills
/// the job. Cgroup mode has no fallback: without a usable cgroup root, commands fail.
pub struct ProcessSupervisor {
    supervision: Supervision,
    /// The cgroup root, checked on the first cgroup-mode command and then cached;
    /// failures are deterministic too.
    ready: OnceCell<Result<PathBuf, String>>,
}

#[expose]
impl ProcessSupervisor {
    /// Checks nothing yet: hosts that never run commands keep working without a
    /// delegated cgroup.
    #[ext(skip = "live process handles; commands go through tools.runBash")]
    pub fn new(supervision: Supervision) -> Arc<Self> {
        Arc::new(Self {
            supervision,
            ready: OnceCell::new(),
        })
    }

    /// Starts `spec` in a fresh container with stdin closed (`/dev/null`). Cancelling the
    /// returned future at any point leaves nothing behind.
    #[ext(skip = "live process handles; commands go through tools.runBash")]
    pub async fn spawn(&self, spec: ExecSpec) -> Result<Process, String> {
        self.spawn_inner(spec, false).await
    }

    /// Starts `spec` in a fresh container with stdin, stdout, and stderr all piped
    /// (`Process::stdin` is `Some`). Used for interactive stdio protocol subprocesses such as
    /// ACP or MCP servers so they inherit process-group / cgroup containment and drop safety.
    #[ext(skip = "live process handles; commands go through tools.runBash")]
    pub async fn spawn_piped(&self, spec: ExecSpec) -> Result<Process, String> {
        self.spawn_inner(spec, true).await
    }

    /// Runs to completion like `Command::output`, then kills anything left in the
    /// container and closes it. Reaching `deadline` kills the job and returns
    /// [`OutputError::TimedOut`].
    #[ext(skip = "live process handles; commands go through tools.runBash")]
    pub async fn output(
        &self,
        spec: ExecSpec,
        deadline: Option<Instant>,
    ) -> Result<Output, OutputError> {
        let output = self.capture(spec, deadline, None, None).await?;
        Ok(output.expect("uncapped stdout is never over its cap"))
    }

    /// Runs like [`Self::output`], draining stdout without retaining it and keeping
    /// only the last `limit` bytes of stderr.
    #[ext(skip = "live process handles; commands go through tools.runBash")]
    pub async fn output_stderr_tail(
        &self,
        spec: ExecSpec,
        deadline: Option<Instant>,
        limit: usize,
    ) -> Result<Output, OutputError> {
        let output = self.capture(spec, deadline, Some(limit), None).await?;
        Ok(output.expect("uncapped stdout is never over its cap"))
    }
}

impl ProcessSupervisor {
    async fn spawn_inner(&self, spec: ExecSpec, piped: bool) -> Result<Process, String> {
        match &self.supervision {
            Supervision::ProcessGroup => spawn_group(spec, piped),
            Supervision::Cgroup {
                program,
                args,
                cgroup_root,
            } => {
                let root = self
                    .ready
                    .get_or_init(|| async { probe(cgroup_root.as_deref()) })
                    .await
                    .as_ref()
                    .map_err(Clone::clone)?;
                spawn_cgroup(program, args, root, spec, piped).await
            }
        }
    }

    /// Runs like [`Self::output`], draining stderr and capping stdout at `max_stdout` bytes.
    /// Kills the container and returns `Ok(None)` as soon as stdout exceeds `max_stdout`.
    pub(crate) async fn output_capped(
        &self,
        spec: ExecSpec,
        deadline: Option<Instant>,
        max_stdout: usize,
    ) -> Result<Option<Output>, OutputError> {
        self.capture(spec, deadline, Some(0), Some(max_stdout))
            .await
    }

    /// With `stdout_cap`, stdout is read up to one byte past the cap; crossing it kills the
    /// container and yields `None` while stderr keeps draining. Without it, stdout is kept
    /// whole unless `stderr_tail` is set, which drains it.
    async fn capture(
        &self,
        spec: ExecSpec,
        deadline: Option<Instant>,
        stderr_tail: Option<usize>,
        stdout_cap: Option<usize>,
    ) -> Result<Option<Output>, OutputError> {
        let program = spec.program.clone();
        let mut process = self.spawn(spec).await.map_err(OutputError::Failed)?;
        let (stdout, stderr) = (process.stdout.take(), process.stderr.take());
        let container = process.container();
        let read_stdout = async {
            let Some(cap) = stdout_cap else {
                return Some(read_pipe(stdout, stderr_tail.map(|_| 0)).await);
            };
            let mut buf = Vec::new();
            if let Some(reader) = stdout {
                let _ = reader.take(cap as u64 + 1).read_to_end(&mut buf).await;
            }
            if buf.len() > cap {
                container.kill();
                return None;
            }
            Some(buf)
        };
        let run = async {
            let (status, stdout, stderr) =
                tokio::join!(process.wait(), read_stdout, read_pipe(stderr, stderr_tail));
            match stdout {
                None => Ok(None),
                Some(stdout) => status.map(|status| {
                    Some(Output {
                        status,
                        stdout,
                        stderr,
                    })
                }),
            }
        };
        let result = match deadline {
            Some(deadline) => tokio::time::timeout_at(deadline, run).await.ok(),
            None => Some(run.await),
        };
        process.container().kill();
        process.close().await;
        match result {
            None => Err(OutputError::TimedOut),
            Some(Ok(output)) => Ok(output),
            Some(Err(err)) => Err(OutputError::Failed(format!(
                "Failed to wait for {}: {err}",
                program.display()
            ))),
        }
    }
}

/// Why [`ProcessSupervisor::output`] returned no output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutputError {
    /// `deadline` passed; the job was killed.
    TimedOut,
    /// Spawning or waiting failed; the message says why.
    Failed(String),
}

impl Display for OutputError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OutputError::TimedOut => f.write_str("timed out"),
            OutputError::Failed(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for OutputError {}

/// Resolves the cgroup root and checks that job cgroups can be created under it.
fn probe(cgroup_root: Option<&Path>) -> Result<PathBuf, String> {
    let root = match cgroup_root {
        Some(root) => root.to_owned(),
        None => std::fs::read_to_string("/proc/self/cgroup")
            .ok()
            .and_then(|contents| supervisor::cgroup_dir(&contents))
            .ok_or_else(|| {
                unavailable(
                    Path::new(CGROUP_MOUNT),
                    "/proc/self/cgroup names no cgroup v2 path",
                )
            })?,
    };
    let root = std::fs::canonicalize(&root).map_err(|err| unavailable(&root, err))?;
    if !root.starts_with(CGROUP_MOUNT) {
        return Err(unavailable(
            &root,
            "it is not inside the cgroup v2 hierarchy at /sys/fs/cgroup",
        ));
    }
    let probe = root.join(format!("axo-probe-{}", Uuid::now_v7()));
    std::fs::create_dir(&probe).map_err(|err| unavailable(&root, err))?;
    let has_kill = probe.join("cgroup.kill").try_exists();
    let removed = std::fs::remove_dir(&probe);
    match has_kill {
        Ok(true) => {}
        Ok(false) => {
            return Err(unavailable(
                &root,
                "it has no cgroup.kill (cgroup v2 on Linux 5.14+ required)",
            ));
        }
        Err(err) => return Err(unavailable(&root, err)),
    }
    removed.map_err(|err| unavailable(&root, err))?;
    Ok(root)
}

/// Starts `spec` as the leader of a new process group. Nothing is awaited before the
/// `Process` owns the group, so cancellation cannot leak anything.
fn spawn_group(spec: ExecSpec, piped: bool) -> Result<Process, String> {
    let failed = |err: String| format!("Failed to start {}: {err}", spec.program.display());
    let mut root = Command::new(&spec.program);
    root.args(&spec.args)
        .current_dir(&spec.cwd)
        .env_clear()
        .envs(&spec.env)
        .stdin(if piped { Stdio::piped() } else { Stdio::null() })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);
    // Only the command is sandboxed; the guard below is axo's own and stays unrestricted.
    let mut root = start(root, spec.sandbox.as_ref()).map_err(failed)?;
    let Some(pgid) = root
        .id()
        .and_then(|id| i32::try_from(id).ok())
        .and_then(Pid::from_raw)
    else {
        let _ = root.start_kill();
        return Err(failed("spawned process has no pid".to_owned()));
    };
    // `sh -c 'read _; kill -KILL -- -<pgid>'` with its stdin piped from axo. If axo dies
    // (even `kill -9`) the kernel closes the pipe, `read` hits EOF and the guard kills
    // the group. PDEATHSIG cannot do this: bash forks every non-final command of a
    // script and the death signal is cleared across fork.
    // ponytail: a pgid freed and reused between the group emptying and close() disarming the guard could be killed if the host dies in that window; cgroup mode has no such window
    let guard = Command::new("sh")
        .args(["-c", r#"read _; kill -KILL -- -"$0""#])
        .arg(pgid.to_string())
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0)
        .spawn()
        .inspect_err(|err| tracing::warn!(%err, "cannot spawn the process-group guard"))
        .ok()
        .and_then(|mut child| {
            let stdin = child.stdin.take()?;
            Some((child, stdin))
        });
    Ok(Process {
        stdin: if piped { root.stdin.take() } else { None },
        stdout: root.stdout.take(),
        stderr: root.stderr.take(),
        root,
        watch: Watch::Group(guard),
        container: Container(Arc::new(Scope::Group(pgid))),
        closed: false,
    })
}

/// Starts `spec` inside a fresh job cgroup under `root`, watched by a guard process
/// run through the host's `program args…`.
async fn spawn_cgroup(
    program: &Path,
    args: &[OsString],
    root: &Path,
    spec: ExecSpec,
    piped: bool,
) -> Result<Process, String> {
    let records = env_records(&spec.env);
    if piped && records.len() > super::supervisor::MAX_PIPED_ENV_BYTES {
        return Err("environment exceeds maximum size".to_owned());
    }
    let dir = root.join(format!("axo-job-{}", Uuid::now_v7()));
    std::fs::create_dir(&dir).map_err(|err| unavailable(root, err))?;
    // Until `Process` owns the directory, failing or cancelled paths remove it here.
    let mut empty = EmptyDir(Some(&dir));

    // No `kill_on_drop`: dropping the guardian's stdin is what makes it clean up.
    let mut guardian = Command::new(program)
        .args(args)
        .arg("guard")
        .arg(&dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .process_group(0)
        .spawn()
        .map_err(|err| {
            format!(
                "Command supervisor {} failed to start: {err}",
                program.display()
            )
        })?;
    let control = guardian.stdin.take();
    let announce = guardian.stdout.take();
    let line = tokio::time::timeout(Duration::from_secs(5), async {
        let mut line = String::new();
        BufReader::new(announce?).read_line(&mut line).await.ok()?;
        Some(line)
    })
    .await;
    let Some(control) = control.filter(|_| matches!(&line, Ok(Some(line)) if line == "ready\n"))
    else {
        let _ = guardian.start_kill();
        let _ = guardian.wait().await;
        return Err(format!(
            "Command supervisor {} did not report ready; the host must route these arguments to axo::exec::supervisor::run",
            program.display()
        ));
    };

    // The supervisor inherits axo's own (trusted) environment, which a host
    // executable may need to start at all. The command environment travels over
    // stdin and is applied only after cgroup entry, at `exec`.
    let mut root = Command::new(program);
    root.args(args)
        .arg(if piped { "enter-piped" } else { "enter" })
        .arg(&dir)
        .arg(&spec.program)
        .args(&spec.args)
        .current_dir(&spec.cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        // Before it reads its environment to EOF the root is outside the cgroup, so
        // only a direct kill reaches it.
        .kill_on_drop(true);
    // `enter` itself runs sandboxed and must still write its job's `cgroup.procs`;
    // the guardian stays unrestricted.
    let sandbox = spec.sandbox.as_ref().map(|sandbox| {
        let mut writable = sandbox.writable.clone();
        writable.push(dir.clone());
        Sandbox { writable }
    });
    let root = start(root, sandbox.as_ref());
    let mut root = match root {
        Ok(root) => root,
        Err(err) => {
            drop(empty);
            let mut control = control;
            let _ = control.write_all(RELEASE).await;
            drop(control);
            let _ = guardian.wait().await;
            return Err(format!("Failed to start {}: {err}", spec.program.display()));
        }
    };

    // Declared before `process`: a cancelled write drops `process` first, SIGKILLing
    // the root while it still waits for its environment, so a partial environment never runs.
    let mut env_pipe = root.stdin.take();
    empty.0 = None;
    drop(empty);
    let mut process = Process {
        stdin: None,
        stdout: root.stdout.take(),
        stderr: root.stderr.take(),
        root,
        watch: Watch::Guardian {
            child: guardian,
            exited: false,
            control: Some(control),
        },
        container: Container(Arc::new(Scope::Cgroup(dir))),
        closed: false,
    };
    if let Some(pipe) = env_pipe.as_mut() {
        if piped {
            let len = u32::try_from(records.len())
                .map_err(|_| "environment exceeds maximum size".to_owned())?;
            let _ = pipe.write_all(&len.to_be_bytes()).await;
            let _ = pipe.write_all(&records).await;
        } else {
            // A failed write means the root already died; `wait` reports its status.
            let _ = pipe.write_all(&records).await;
        }
    }
    if piped {
        process.stdin = env_pipe;
    } else {
        drop(env_pipe);
    }
    Ok(process)
}

fn unavailable(root: &Path, err: impl Display) -> String {
    format!(
        "Command supervision unavailable: cannot create a job cgroup under {}: {err}. Run the host in a delegated cgroup (systemd: Delegate=yes), set cgroup_root in Supervision::Cgroup, or use Supervision::ProcessGroup.",
        root.display()
    )
}

/// `KEY=VALUE\0` records of raw `OsStr` bytes, as the supervisor's `enter` reads them.
fn env_records(env: &EnvMap) -> Vec<u8> {
    let mut records = Vec::new();
    for (key, value) in env {
        records.extend_from_slice(key.as_bytes());
        records.push(b'=');
        records.extend_from_slice(value.as_bytes());
        records.push(0);
    }
    records
}

async fn read_pipe(reader: Option<impl AsyncRead + Unpin>, tail: Option<usize>) -> Vec<u8> {
    let Some(mut reader) = reader else {
        return Vec::new();
    };
    match tail {
        None => {
            let mut buf = Vec::new();
            let _ = reader.read_to_end(&mut buf).await;
            buf
        }
        Some(0) => {
            let _ = tokio::io::copy(&mut reader, &mut tokio::io::sink()).await;
            Vec::new()
        }
        Some(limit) => {
            let mut ring = VecDeque::new();
            let mut reader = BufReader::new(reader);
            while let Ok(bytes) = reader.fill_buf().await {
                let n = bytes.len();
                if n == 0 {
                    break;
                }
                let suffix = &bytes[n.saturating_sub(limit)..];
                ring.drain(..ring.len().saturating_sub(limit - suffix.len()));
                ring.extend(suffix.iter().copied());
                reader.consume(n);
            }
            ring.into()
        }
    }
}

/// Removes a still-empty job directory on drop unless disarmed.
struct EmptyDir<'a>(Option<&'a Path>);

impl Drop for EmptyDir<'_> {
    fn drop(&mut self) {
        if let Some(dir) = self.0 {
            let _ = std::fs::remove_dir(dir);
        }
    }
}

/// A command running in its own container. Dropping it before [`Process::close`]
/// finishes kills everything in the container; in cgroup mode the guardian then
/// removes the directory.
pub struct Process {
    /// Piped stdin when spawned via [`ProcessSupervisor::spawn_piped`]; `None` for [`ProcessSupervisor::spawn`].
    pub stdin: Option<ChildStdin>,
    pub stdout: Option<ChildStdout>,
    pub stderr: Option<ChildStderr>,
    root: Child,
    watch: Watch,
    container: Container,
    closed: bool,
}

/// The process watching over a [`Process`] on the host's behalf.
enum Watch {
    /// The cgroup guardian (`guard <dir>`).
    Guardian {
        child: Child,
        exited: bool,
        /// The guardian's stdin: `release` after a clean close, EOF (drop) otherwise.
        control: Option<ChildStdin>,
    },
    /// The best-effort process-group guard with the stdin that, once closed, fires it;
    /// `None` when it could not be spawned.
    Group(Option<(Child, ChildStdin)>),
}

impl Watch {
    /// Stands the watcher down after a clean close: the guardian is told to release
    /// and reaped; the group guard is SIGKILLed and reaped while its stdin is still
    /// open, so it never reaches its `kill` (a SIGKILLed process runs no further user
    /// code) and leaves no zombie.
    async fn release(&mut self) {
        match self {
            Watch::Guardian { child, control, .. } => {
                if let Some(mut control) = control.take() {
                    let _ = control.write_all(RELEASE).await;
                }
                let _ = child.wait().await;
            }
            Watch::Group(guard) => {
                if let Some((mut child, stdin)) = guard.take() {
                    let _ = child.kill().await;
                    drop(stdin);
                }
            }
        }
    }
}

#[expose]
impl Process {
    /// Takes both pipes and forwards labeled raw chunks in capture order.
    /// Read errors are delivered explicitly; dropping the `JoinSet` stops the readers.
    #[ext(skip = "live process handles; commands go through tools.runBash")]
    pub fn capture_output(&mut self) -> (mpsc::Receiver<io::Result<PipeChunk>>, JoinSet<()>) {
        capture(self.stdout.take(), self.stderr.take())
    }

    /// Waits for the root process. In cgroup mode a guardian that dies first takes the
    /// job with it. Cancel-safe.
    #[ext(skip = "live process handles; commands go through tools.runBash")]
    pub async fn wait(&mut self) -> io::Result<ExitStatus> {
        tokio::select! {
            status = self.root.wait() => status,
            _ = guardian_lost(&mut self.watch, &self.container) => {
                self.root.wait().await
            }
        }
    }

    /// Resolves once the cgroup guardian has died, after killing the job: without its
    /// watcher the job must not keep running unsupervised. Never resolves while the
    /// guardian lives, nor again once its death was handled, and never in process-group
    /// mode, whose guard is best effort. Cancel-safe.
    #[ext(skip = "live process handles; commands go through tools.runBash")]
    pub async fn guardian_lost(&mut self) {
        guardian_lost(&mut self.watch, &self.container).await;
    }

    #[ext(skip = "live process handles; commands go through tools.runBash")]
    pub fn container(&self) -> Container {
        self.container.clone()
    }

    /// Whether processes besides the reaped root remain in the container; call only
    /// after `wait` returned.
    pub(crate) fn has_leftovers(&self) -> bool {
        if let Scope::Group(pgid) = &*self.container.0 {
            // Reaps the group's zombies that are our own children, which happens when
            // the host is PID 1 or a child subreaper; otherwise ECHILD ends this at once.
            while let Ok(Some(_)) = waitpgid(*pgid, WaitOptions::NOHANG) {}
        }
        self.container.populated()
    }

    /// Waits for the root, then for every leftover to exit. Cancel-safe.
    pub(crate) async fn wait_empty(&mut self) {
        let _ = self.wait().await;
        // ponytail: polling, cgroup.events inotify if many long-lived jobs
        while self.has_leftovers() {
            tokio::select! {
                _ = sleep(Duration::from_millis(250)) => {}
                _ = self.guardian_lost() => {}
            }
        }
    }

    /// Waits for the root and every leftover to exit, removes the job directory (cgroup
    /// mode) and stands the watcher down. Callers that want leftovers dead call
    /// `container().kill()` first. Cancelling it falls back to the drop path.
    #[ext(skip = "live process handles; commands go through tools.runBash")]
    pub async fn close(mut self) {
        self.wait_empty().await;
        if let Scope::Cgroup(dir) = &*self.container.0 {
            let deadline = Instant::now() + Duration::from_secs(1);
            loop {
                match std::fs::remove_dir(dir) {
                    Ok(()) => break,
                    Err(err) if err.kind() == io::ErrorKind::NotFound => break,
                    Err(err)
                        if err.kind() == io::ErrorKind::ResourceBusy
                            && Instant::now() < deadline =>
                    {
                        self.container.kill();
                        sleep(Duration::from_millis(20)).await;
                    }
                    // Still there: dropping `self` kills it and the guardian's EOF
                    // cleanup keeps retrying.
                    Err(_) => return,
                }
            }
        }
        self.watch.release().await;
        self.closed = true;
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        // Cgroup mode: dropping `control` (EOF) also makes the guardian kill and remove
        // the directory, and `kill_on_drop` covers a root that has not entered it yet.
        // Group mode: the guard's stdin EOF kills the same, already-dying group, which
        // is harmless; tokio's orphan reaper collects the guard.
        if !self.closed {
            self.container.kill();
        }
    }
}

fn capture(
    stdout: Option<ChildStdout>,
    stderr: Option<ChildStderr>,
) -> (mpsc::Receiver<io::Result<PipeChunk>>, JoinSet<()>) {
    let (tx, rx) = mpsc::channel(64);
    let mut readers = JoinSet::new();
    if let Some(stdout) = stdout {
        readers.spawn(pump(stdout, Pipe::Stdout, tx.clone()));
    }
    if let Some(stderr) = stderr {
        readers.spawn(pump(stderr, Pipe::Stderr, tx));
    }
    (rx, readers)
}

/// One command's container: its process group or its job cgroup directory.
#[derive(Debug, Clone)]
pub struct Container(Arc<Scope>);

#[derive(Debug)]
enum Scope {
    Cgroup(PathBuf),
    Group(Pid),
}

#[expose]
impl Container {
    /// SIGKILLs everything in the container (`cgroup.kill` or a group kill); errors are
    /// ignored.
    #[ext(skip = "live process handles; commands go through tools.runBash")]
    pub fn kill(&self) {
        match &*self.0 {
            Scope::Cgroup(dir) => {
                let _ = supervisor::kill(dir);
            }
            Scope::Group(pgid) => {
                let _ = kill_process_group(*pgid, Signal::KILL);
            }
        }
    }

    /// Whether any process is left in the container; false when unreadable. Group
    /// members that refuse a signal (EPERM) still count as present.
    #[ext(skip = "live process handles; commands go through tools.runBash")]
    pub fn populated(&self) -> bool {
        match &*self.0 {
            Scope::Cgroup(dir) => supervisor::populated(dir),
            Scope::Group(pgid) => !matches!(test_kill_process_group(*pgid), Err(Errno::SRCH)),
        }
    }

    /// SIGTERMs every member, gives them up to [`KILL_GRACE`] to exit, then kills the
    /// rest. In cgroup mode a pidfd pins each member's identity: a pid reused after
    /// `cgroup.procs` was read makes the send fail with ESRCH instead of hitting another
    /// process. In group mode the caller must keep reaping the leader meanwhile: an
    /// unreaped zombie still counts as a member.
    #[ext(skip = "live process handles; commands go through tools.runBash")]
    pub async fn terminate(&self) {
        match &*self.0 {
            Scope::Cgroup(dir) => {
                let procs = std::fs::read_to_string(dir.join("cgroup.procs")).unwrap_or_default();
                for pid in procs
                    .lines()
                    .filter_map(|line| Pid::from_raw(line.parse().ok()?))
                {
                    let Ok(pidfd) = pidfd_open(pid, PidfdFlags::empty()) else {
                        continue;
                    };
                    if self.contains(pid) {
                        // ESRCH and EPERM are covered by the `cgroup.kill` below.
                        let _ = pidfd_send_signal(&pidfd, Signal::TERM);
                    }
                }
            }
            Scope::Group(pgid) => {
                if kill_process_group(*pgid, Signal::TERM) == Err(Errno::SRCH) {
                    return;
                }
            }
        }
        let deadline = Instant::now() + KILL_GRACE;
        while self.populated() && Instant::now() < deadline {
            sleep(Duration::from_millis(20)).await;
        }
        self.kill();
    }

    /// PSS in bytes per container, in input order; `None` when no process was readable.
    /// Blocking; all requested process groups share one walk of `/proc`.
    #[ext(skip = "live process handles; commands go through tools.runBash")]
    pub fn memory_batch(containers: &[Self]) -> Vec<Option<u64>> {
        let mut groups = std::collections::HashMap::new();
        for container in containers {
            if let Scope::Group(pgid) = &*container.0 {
                groups.insert(pgid.as_raw_nonzero().get(), None);
            }
        }
        if !groups.is_empty()
            && let Ok(entries) = std::fs::read_dir("/proc")
        {
            for entry in entries.flatten() {
                let name = entry.file_name();
                let Some(pid) = name
                    .to_str()
                    .filter(|s| s.bytes().all(|b| b.is_ascii_digit()))
                else {
                    continue;
                };
                let Ok(stat) = std::fs::read_to_string(entry.path().join("stat")) else {
                    continue;
                };
                // After the command's closing `)`: `state ppid pgrp …`.
                let group = stat
                    .rsplit_once(')')
                    .and_then(|(_, rest)| rest.split_whitespace().nth(2))
                    .and_then(|s| s.parse::<i32>().ok());
                if let Some(total) = group.and_then(|g| groups.get_mut(&g))
                    && let Some(bytes) = pss(pid)
                {
                    *total.get_or_insert(0) += bytes;
                }
            }
        }
        containers
            .iter()
            .map(|container| match &*container.0 {
                Scope::Group(pgid) => groups[&pgid.as_raw_nonzero().get()],
                Scope::Cgroup(dir) => std::fs::read_to_string(dir.join("cgroup.procs"))
                    .ok()?
                    .lines()
                    .filter_map(pss)
                    .reduce(|a, b| a + b),
            })
            .collect()
    }

    /// Whether `pid` is in this job cgroup; cgroup mode only.
    fn contains(&self, pid: Pid) -> bool {
        let Scope::Cgroup(dir) = &*self.0 else {
            return false;
        };
        std::fs::read_to_string(format!("/proc/{}/cgroup", pid.as_raw_nonzero()))
            .ok()
            .and_then(|contents| supervisor::cgroup_dir(&contents))
            .is_some_and(|found| found == *dir)
    }
}

fn pss(pid: &str) -> Option<u64> {
    let rollup = std::fs::read_to_string(format!("/proc/{pid}/smaps_rollup")).ok()?;
    let line = rollup.lines().find(|line| line.starts_with("Pss:"))?;
    let kb: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kb * 1024)
}

/// Resolves once a cgroup guardian has died, after killing the job; pending forever in
/// process-group mode or once the death was handled.
async fn guardian_lost(watch: &mut Watch, container: &Container) {
    let Watch::Guardian { child, exited, .. } = watch else {
        return std::future::pending().await;
    };
    if *exited {
        return std::future::pending().await;
    }
    let _ = child.wait().await;
    *exited = true;
    container.kill();
}
