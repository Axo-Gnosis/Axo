//! Supervised local stdio MCP connections (`ProcessSupervisor::spawn_piped` + `AsyncRwTransport`).

use std::collections::VecDeque;
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use axo::EnvMap;
use axo::exec::host::{Container, ExecSpec, Process, ProcessSupervisor};
use indexmap::IndexMap;
use rmcp::model::ProtocolVersion;
use rmcp::service::{RoleClient, RunningService, serve_client_with_lifecycle_and_ct};
use rmcp::transport::async_rw::AsyncRwTransport;
use tokio::process::ChildStderr;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::Error;

use super::config::{DEFAULT_CONNECT_TIMEOUT_SECS, McpProtocolMode, expand_env_vars, scrub_env};
use super::pool::McpClientHandler;

/// Maximum bytes retained in a stdio server's bounded stderr ring buffer (64 KiB).
pub const MAX_STDERR_RING_BYTES: usize = 64 * 1024;
const MAX_STDERR_LINE_BYTES: usize = 4096;

/// Bounded FIFO line ring buffer for child stderr output.
#[derive(Debug, Default)]
pub struct StderrRing {
    lines: VecDeque<String>,
    bytes: usize,
}

impl StderrRing {
    pub fn push(&mut self, line: String) {
        let weight = line.len() + 1;
        self.lines.push_back(line);
        self.bytes += weight;
        while self.bytes > MAX_STDERR_RING_BYTES {
            if let Some(evicted) = self.lines.pop_front() {
                self.bytes = self.bytes.saturating_sub(evicted.len() + 1);
            } else {
                break;
            }
        }
    }

    pub fn snapshot(&self) -> Vec<String> {
        self.lines.iter().cloned().collect()
    }
}

/// A live supervised stdio MCP connection.
pub struct StdioConnection {
    service: Option<RunningService<RoleClient, McpClientHandler>>,
    process: Option<Process>,
    container: Container,
    stderr_buf: Arc<Mutex<StderrRing>>,
    stderr_task: Option<JoinHandle<()>>,
    pub protocol_version: ProtocolVersion,
}

impl StdioConnection {
    pub(crate) fn service(&self) -> Option<&RunningService<RoleClient, McpClientHandler>> {
        self.service.as_ref()
    }

    pub fn container(&self) -> Container {
        self.container.clone()
    }

    pub fn stderr_lines(&self) -> Vec<String> {
        self.stderr_buf
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .snapshot()
    }

    pub fn is_closed(&self) -> bool {
        self.service.as_ref().is_none_or(|s| s.is_closed())
    }

    /// Cleanly terminates the MCP service and supervised process without hanging even if
    /// the child ignores stdin EOF or SIGTERM.
    pub async fn close(mut self) {
        if let Some(mut service) = self.service.take() {
            let _ = service.close_with_timeout(Duration::from_secs(1)).await;
        }
        if let Some(process) = self.process.take() {
            terminate_process(process, self.stderr_task.take()).await;
        } else if let Some(task) = self.stderr_task.take() {
            task.abort();
            let _ = task.await;
        }
    }
}

impl Drop for StdioConnection {
    fn drop(&mut self) {
        if let Some(task) = self.stderr_task.take() {
            task.abort();
        }
        // Dropping `self.process` kills its container automatically if `close()` wasn't called.
    }
}

/// Parameters for spawning a local stdio MCP server.
pub struct StdioSpawnParams<'a> {
    pub server_name: &'a str,
    pub command: &'a str,
    pub args: &'a [String],
    pub env: &'a IndexMap<String, String>,
    pub cwd: Option<&'a Path>,
    pub session_cwd: &'a Path,
    pub base_env: &'a EnvMap,
    pub protocol: McpProtocolMode,
    pub supervisor: &'a ProcessSupervisor,
    pub handler: McpClientHandler,
    pub connect_timeout: Duration,
}

fn build_stdio_env(
    base_env: &EnvMap,
    overrides: &IndexMap<String, String>,
    server_name: Option<&str>,
) -> Result<EnvMap, Error> {
    let mut child_env = scrub_env(base_env);
    for (k, v) in overrides {
        match expand_env_vars(v, base_env, false) {
            Ok(expanded) => {
                child_env.insert(OsString::from(k), OsString::from(expanded));
            }
            Err(msg) => {
                if let Some(name) = server_name {
                    return Err(Error::Config(format!("server '{name}' env.{k}: {msg}")));
                }
            }
        }
    }
    Ok(child_env)
}

fn resolve_stdio_cwd(
    cwd: Option<&Path>,
    session_cwd: &Path,
    base_env: &EnvMap,
    server_name: &str,
) -> Result<PathBuf, Error> {
    let Some(path) = cwd else {
        return Ok(session_cwd.to_path_buf());
    };
    let expanded_path = match path.to_str() {
        Some(raw) => PathBuf::from(
            expand_env_vars(raw, base_env, false)
                .map_err(|msg| Error::Config(format!("server '{server_name}' cwd: {msg}")))?,
        ),
        None => path.to_path_buf(),
    };
    if expanded_path.is_absolute() {
        Ok(expanded_path)
    } else {
        Ok(session_cwd.join(expanded_path))
    }
}

/// Spawns and handshakes a supervised local stdio MCP server.
pub async fn connect_stdio(params: StdioSpawnParams<'_>) -> Result<StdioConnection, Error> {
    let expanded_cmd = expand_env_vars(params.command, params.base_env, false)
        .map_err(|msg| Error::Config(format!("server '{}' command: {msg}", params.server_name)))?;
    let mut expanded_args = Vec::with_capacity(params.args.len());
    for arg in params.args {
        let expanded = expand_env_vars(arg, params.base_env, false)
            .map_err(|msg| Error::Config(format!("server '{}' arg: {msg}", params.server_name)))?;
        expanded_args.push(OsString::from(expanded));
    }

    let child_env = build_stdio_env(params.base_env, params.env, Some(params.server_name))?;
    let cwd = resolve_stdio_cwd(
        params.cwd,
        params.session_cwd,
        params.base_env,
        params.server_name,
    )?;

    let program = {
        let path = Path::new(&expanded_cmd);
        if path.is_absolute() {
            path.to_path_buf()
        } else if expanded_cmd.contains(std::path::MAIN_SEPARATOR) || expanded_cmd.contains('/') {
            cwd.join(path)
        } else {
            let cmd = expanded_cmd.clone();
            let mut path_env = EnvMap::new();
            if let Some(p) = child_env.get(OsStr::new("PATH")) {
                path_env.insert(OsString::from("PATH"), p.clone());
            }
            let cwd_for_lookup = cwd.clone();
            tokio::task::spawn_blocking(move || {
                axo::exec::host::find_on_path(&cmd, &path_env, &cwd_for_lookup)
                    .unwrap_or_else(|| PathBuf::from(cmd))
            })
            .await
            .unwrap_or_else(|_| PathBuf::from(&expanded_cmd))
        }
    };

    let spec = ExecSpec {
        program,
        args: expanded_args,
        cwd,
        env: child_env,
        sandbox: None,
    };

    let mut process = params
        .supervisor
        .spawn_piped(spec)
        .await
        .map_err(Error::Transport)?;

    let container = process.container();
    let stderr_buf = Arc::new(Mutex::new(StderrRing::default()));
    let stderr_task = process
        .stderr
        .take()
        .map(|stderr| spawn_stderr_drain(stderr, Arc::clone(&stderr_buf)));

    let Some(stdout) = process.stdout.take() else {
        terminate_process(process, stderr_task).await;
        return Err(Error::Transport(
            "spawned stdio server missing stdout".into(),
        ));
    };
    let Some(stdin) = process.stdin.take() else {
        terminate_process(process, stderr_task).await;
        return Err(Error::Transport(
            "spawned stdio server missing stdin".into(),
        ));
    };

    let transport = AsyncRwTransport::<RoleClient, _, _>::new(stdout, stdin);
    let lifecycle = super::lifecycle_for_mode(params.protocol);
    let ct = CancellationToken::new();
    let timeout = if params.connect_timeout.is_zero() {
        Duration::from_secs(DEFAULT_CONNECT_TIMEOUT_SECS)
    } else {
        params.connect_timeout
    };

    let handshake = tokio::time::timeout(
        timeout,
        serve_client_with_lifecycle_and_ct(params.handler, transport, lifecycle, ct.clone()),
    )
    .await;

    let service = match handshake {
        Ok(Ok(service)) => service,
        other => {
            ct.cancel();
            terminate_process(process, stderr_task).await;
            let tail = stderr_tail(&stderr_buf);
            let suffix = if tail.is_empty() {
                String::new()
            } else {
                format!(" (stderr: {tail})")
            };
            let msg = match other {
                Ok(Err(err)) => format!("{err}{suffix}"),
                Err(_) => format!(
                    "timed out after {}s waiting for MCP stdio handshake{suffix}",
                    timeout.as_secs()
                ),
                Ok(Ok(_)) => unreachable!(),
            };
            return Err(Error::ClientInit(msg));
        }
    };

    let protocol_version = service
        .peer_info()
        .map(|info| info.protocol_version.clone())
        .unwrap_or(ProtocolVersion::V_2025_11_25);

    Ok(StdioConnection {
        service: Some(service),
        process: Some(process),
        container,
        stderr_buf,
        stderr_task,
        protocol_version,
    })
}

/// Drains `stderr` in fixed-size chunks with bounded line buffering (never allocating unbounded
/// memory even if a misbehaving server writes continuous bytes with no newlines).
fn spawn_stderr_drain(mut stderr: ChildStderr, buf: Arc<Mutex<StderrRing>>) -> JoinHandle<()> {
    tokio::spawn(async move {
        use tokio::io::AsyncReadExt as _;
        let mut chunk = [0u8; 4096];
        let mut line = Vec::with_capacity(256);
        let mut discarding = false;

        let push_line = |line: &mut Vec<u8>| {
            while matches!(line.last(), Some(b'\r')) {
                line.pop();
            }
            let text = String::from_utf8_lossy(line).into_owned();
            line.clear();
            buf.lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(text);
        };

        loop {
            match stderr.read(&mut chunk).await {
                Ok(0) => {
                    if !line.is_empty() {
                        push_line(&mut line);
                    }
                    break;
                }
                Ok(n) => {
                    for &b in &chunk[..n] {
                        if b == b'\n' {
                            push_line(&mut line);
                            discarding = false;
                        } else if !discarding {
                            if line.len() < MAX_STDERR_LINE_BYTES {
                                line.push(b);
                            } else {
                                discarding = true;
                            }
                        }
                    }
                }
                Err(_) => break,
            }
        }
    })
}

async fn terminate_process(mut process: Process, stderr_task: Option<JoinHandle<()>>) {
    let container = process.container();
    // Concurrently reap the root while terminate() sends SIGTERM → KILL_GRACE → SIGKILL,
    // so a group-mode zombie leader is reaped immediately instead of keeping populated() true.
    let ((), _) = tokio::join!(container.terminate(), async {
        let _ = process.wait().await;
    });
    process.close().await;
    if let Some(task) = stderr_task {
        task.abort();
        let _ = task.await;
    }
}

fn stderr_tail(buf: &Arc<Mutex<StderrRing>>) -> String {
    let lines = buf
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .snapshot();
    let tail: Vec<&str> = lines
        .iter()
        .rev()
        .take(4)
        .rev()
        .map(String::as_str)
        .collect();
    tail.join(" | ")
}

/// Builds a deterministic digest of the effective stdio environment (for opt-in `shared: true` pooling).
pub fn stdio_env_digest(base_env: &EnvMap, overrides: &IndexMap<String, String>) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    let merged = build_stdio_env(base_env, overrides, None).unwrap_or_default();
    for (k, v) in &merged {
        hasher.update(k.as_encoded_bytes());
        hasher.update(b"=");
        hasher.update(v.as_encoded_bytes());
        hasher.update(b"\0");
    }
    super::config::hex_prefix(&hasher.finalize(), 16)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stderr_ring_bounds_empty_lines() {
        let mut ring = StderrRing::default();
        for _ in 0..100_000 {
            ring.push(String::new());
        }
        assert!(ring.bytes <= MAX_STDERR_RING_BYTES);
        assert!(ring.snapshot().len() <= MAX_STDERR_RING_BYTES);
    }

    #[test]
    fn resolve_stdio_cwd_expands_env_vars() {
        let mut env = EnvMap::new();
        env.insert(OsString::from("ROOT"), OsString::from("/opt/mcp"));
        env.insert(OsString::from("SUB"), OsString::from("servers/demo"));

        let session = Path::new("/work");
        assert_eq!(
            resolve_stdio_cwd(Some(Path::new("${ROOT}/bin")), session, &env, "srv").unwrap(),
            PathBuf::from("/opt/mcp/bin")
        );
        assert_eq!(
            resolve_stdio_cwd(Some(Path::new("${SUB}")), session, &env, "srv").unwrap(),
            PathBuf::from("/work/servers/demo")
        );
        assert_eq!(
            resolve_stdio_cwd(None, session, &env, "srv").unwrap(),
            PathBuf::from("/work")
        );
        assert!(
            resolve_stdio_cwd(Some(Path::new("${MISSING}/bin")), session, &env, "srv").is_err()
        );
    }
}
