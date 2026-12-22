//! One runner for short `agy` CLI commands (`login --status`, `logout`, `usage --json`,
//! `--version`) and the shared failure formatter.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Output};
use std::time::Duration;

use axo::exec::host::{ExecSpec, OutputError};
use axo::{EnvMap, ProcessSupervisor};
use tokio::time::Instant;

use crate::error::Error;

const ERROR_TAIL_BYTES: usize = 4 * 1024;

/// What [`run`] keeps from the command's output.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Capture {
    /// Both pipes in full.
    All,
    /// Drains stdout; keeps the last few KiB of stderr.
    StderrTail,
}

/// The command spec every `agy` CLI call uses: stdin closed, a neutral cwd, `env` exactly.
pub(crate) fn spec(binary: &Path, args: &[&str], env: &EnvMap) -> ExecSpec {
    ExecSpec {
        program: binary.to_path_buf(),
        args: args.iter().copied().map(OsString::from).collect(),
        cwd: neutral_cwd(),
        env: env.clone(),
        sandbox: None,
    }
}

/// Runs `binary args` to completion under `supervisor`, killing it at `timeout`.
pub(crate) async fn run(
    binary: &Path,
    args: &[&str],
    supervisor: &ProcessSupervisor,
    env: &EnvMap,
    timeout: Duration,
    capture: Capture,
) -> Result<Output, Error> {
    let spec = spec(binary, args, env);
    let deadline = Some(Instant::now() + timeout);
    let output = match capture {
        Capture::All => supervisor.output(spec, deadline).await,
        Capture::StderrTail => {
            supervisor
                .output_stderr_tail(spec, deadline, ERROR_TAIL_BYTES)
                .await
        }
    };
    output.map_err(|err| match err {
        OutputError::TimedOut => Error::CommandFailed(format!(
            "{} {} timed out after {}s",
            binary.display(),
            args.join(" "),
            timeout.as_secs()
        )),
        OutputError::Failed(message) => Error::CommandFailed(message),
    })
}

/// `"<binary> <args> exited with <status>[: <stderr tail, else stdout tail>]"`.
pub(crate) fn failure(
    binary: &Path,
    args: &[&str],
    status: ExitStatus,
    stdout: &[u8],
    stderr: &[u8],
) -> Error {
    let stderr = tail_trimmed(&String::from_utf8_lossy(stderr));
    let detail = if stderr.is_empty() {
        tail_trimmed(&String::from_utf8_lossy(stdout))
    } else {
        stderr
    };
    let head = format!(
        "{} {} exited with {status}",
        binary.display(),
        args.join(" ")
    );
    Error::CommandFailed(if detail.is_empty() {
        head
    } else {
        format!("{head}: {detail}")
    })
}

fn tail_trimmed(text: &str) -> String {
    let trimmed = text.trim();
    if trimmed.len() <= ERROR_TAIL_BYTES {
        return trimmed.to_owned();
    }
    let mut start = trimmed.len() - ERROR_TAIL_BYTES;
    while !trimmed.is_char_boundary(start) {
        start += 1;
    }
    trimmed[start..].trim_start().to_owned()
}

fn neutral_cwd() -> PathBuf {
    let temp = std::env::temp_dir();
    if temp.is_dir() {
        temp
    } else {
        PathBuf::from("/")
    }
}
