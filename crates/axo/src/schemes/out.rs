//! Session outputs: stable numeric URLs for full command and shaken output.

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use axo_agent::ToolError;
use axo_macros::expose;
use tokio::fs::File;

use super::{Scheme, SchemeContext, SchemeUrl, Target};

/// Allocates and resolves numbered files in one session's output directory.
pub struct Outputs {
    dir: PathBuf,
    next: Mutex<Option<u64>>,
    live: Arc<Mutex<HashSet<PathBuf>>>,
}

/// Keeps a writable output live until its owner has closed its file and process.
pub struct LiveOutput {
    path: PathBuf,
    live: Arc<Mutex<HashSet<PathBuf>>>,
    file: Option<File>,
}

impl LiveOutput {
    pub(crate) fn take_file(&mut self) -> File {
        self.file.take().expect("new output owns its file")
    }
}

impl Drop for LiveOutput {
    fn drop(&mut self) {
        drop(self.file.take());
        self.live
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.path);
    }
}

#[expose]
impl Outputs {
    /// Uses `dir` without creating it; numbering is discovered on first allocation.
    #[ext(skip = "construction or internal state rebuilding with no meaning across the wire")]
    pub fn new(dir: PathBuf) -> Self {
        Self {
            dir,
            next: Mutex::new(None),
            live: Arc::default(),
        }
    }

    /// The directory containing this session's outputs.
    #[ext(skip = "served by tools.outDir")]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Reserves the next numeric ID and its path without creating either directory or file.
    #[ext(skip = "served by tools.allocateOutput")]
    pub fn allocate(&self, tail: &str) -> io::Result<(u64, PathBuf)> {
        if tail == "streams" || tail.ends_with(".streams") {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "output suffix .streams is reserved for command output indexes",
            ));
        }
        let mut next = self.next.lock().unwrap_or_else(PoisonError::into_inner);
        let next = next.get_or_insert_with(|| {
            // ponytail: an unreadable dir seeds 0; only collides if the dir is write-only
            self.ids()
                .last()
                .map_or(0, |n| n.checked_add(1).expect("output IDs exhausted"))
        });
        let n = *next;
        *next = n.checked_add(1).expect("output IDs exhausted");
        Ok((n, self.dir.join(format!("{n}.{tail}"))))
    }

    /// Creates a numbered file, registering it as live before any filesystem mutation.
    #[ext(skip = "live handle; tools.allocateOutput")]
    pub async fn create(&self, tail: &str) -> io::Result<(u64, PathBuf, LiveOutput)> {
        let (id, path) = self.allocate(tail)?;
        self.live
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(path.clone());
        let mut guard = LiveOutput {
            path: path.clone(),
            live: self.live.clone(),
            file: None,
        };
        tokio::fs::create_dir_all(&self.dir).await.map_err(|err| {
            io::Error::new(
                err.kind(),
                format!("Failed to create {}: {err}", self.dir.display()),
            )
        })?;
        guard.file = Some(File::create(&path).await.map_err(|err| {
            io::Error::new(
                err.kind(),
                format!("Failed to create {}: {err}", path.display()),
            )
        })?);
        Ok((id, path, guard))
    }

    /// Paths still owned by writers, which forks must copy instead of hard-linking.
    #[ext(skip = "served by tools.liveOutputs")]
    pub fn live(&self) -> HashSet<PathBuf> {
        let live = self.live.lock().unwrap_or_else(PoisonError::into_inner);
        live.iter()
            .flat_map(|path| [path.clone(), stream_index_path(path)])
            .collect()
    }

    /// Finds the first output with exactly this numeric prefix.
    #[ext(skip = "served by tools.findOutput")]
    pub fn find(&self, n: u64) -> Option<PathBuf> {
        let prefix = format!("{n}.");
        std::fs::read_dir(&self.dir)
            .ok()?
            .filter_map(Result::ok)
            .find(|entry| {
                entry
                    .file_name()
                    .to_str()
                    .is_some_and(|name| name.starts_with(&prefix) && !name.ends_with(".streams"))
            })
            .map(|entry| entry.path())
    }

    fn ids(&self) -> Vec<u64> {
        let mut ids: Vec<_> = std::fs::read_dir(&self.dir)
            .into_iter()
            .flatten()
            .filter_map(Result::ok)
            .filter_map(|entry| entry.file_name().to_str().and_then(numeric_prefix))
            .collect();
        ids.sort_unstable();
        ids.dedup();
        ids
    }
}

fn parse_id(digits: &str) -> Option<u64> {
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

fn numeric_prefix(name: &str) -> Option<u64> {
    parse_id(name.split_once('.')?.0)
}

/// Sidecar span index; bytes themselves remain only in the original output.
pub(crate) fn stream_index_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(".streams");
    PathBuf::from(name)
}

/// A command output's suffix: unsafe call-ID bytes become uppercase `%XX` escapes.
/// The escaped ID is cut to 200 bytes before adding the tool name and `.log` framing.
pub(crate) fn command_log_tail(tool: &str, call_id: &str) -> String {
    let mut name = String::with_capacity(tool.len() + call_id.len() + 5);
    name.push_str(tool);
    name.push('.');
    for byte in call_id.bytes() {
        if byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-' {
            name.push(char::from(byte));
        } else {
            let _ = write!(name, "%{byte:02X}");
        }
    }
    name.truncate(tool.len() + 201);
    name.push_str(".log");
    name
}

/// Each command output tail mapped to its newest output ID, from one scan.
/// Newest wins because IDs only grow: a reused or empty call ID points at its latest command.
// ponytail: a crash before the interrupted call created its file falls back to an older same-ID log; recording the output ID at call start would close that
pub(crate) fn command_logs(dir: &Path) -> HashMap<String, u64> {
    let mut map = HashMap::new();
    for entry in std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
    {
        let file_name = entry.file_name();
        let Some((digits, tail)) = file_name.to_str().and_then(|name| name.split_once('.')) else {
            continue;
        };
        if let Some(n) = parse_id(digits)
            && tail.ends_with(".log")
        {
            map.entry(tail.to_owned())
                .and_modify(|id: &mut u64| *id = (*id).max(n))
                .or_insert(n);
        }
    }
    map
}

#[async_trait]
impl Scheme for Outputs {
    fn name(&self) -> &str {
        "out"
    }

    fn prompt_doc(&self) -> &str {
        "`out://<n>`: full text of truncated or shaken output; read-only."
    }

    async fn resolve(&self, url: &SchemeUrl, _cx: &SchemeContext) -> Result<Target, ToolError> {
        if url.path.is_empty() {
            return Err(ToolError(
                "out:// URL requires a numeric ID: out://0".into(),
            ));
        }
        let invalid = || ToolError(format!("out:// ID must be numeric, got: {}", url.path));
        let n = parse_id(&url.path).ok_or_else(invalid)?;
        let path = self.find(n).ok_or_else(|| {
            ToolError(format!(
                "Output {n} not found. Available: {}",
                super::available(self.ids().iter().map(u64::to_string).collect())
            ))
        })?;
        Ok(Target::File {
            path,
            writable: false,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reserved_stream_suffix_does_not_consume_output_id() {
        let dir = tempfile::tempdir().unwrap();
        let outputs = Outputs::new(dir.path().join("out"));
        for tail in ["streams", "report.streams", "bash.call.log.streams"] {
            let error = outputs.allocate(tail).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
            assert_eq!(
                error.to_string(),
                "output suffix .streams is reserved for command output indexes"
            );
        }
        assert!(outputs.create("streams").await.is_err());
        assert!(outputs.live().is_empty());
        assert!(!outputs.dir().exists());
        let (id, path, _guard) = outputs.create("streams.log").await.unwrap();
        assert_eq!(id, 0);
        std::fs::write(stream_index_path(&path), []).unwrap();
        assert_eq!(outputs.find(id), Some(path));
    }

    #[test]
    fn command_logs_maps_each_call_to_its_newest_log() {
        let dir = tempfile::tempdir().unwrap();
        for name in [
            "3.bash.call.log",
            "7.bash.call.log",
            "5.bash.other.log",
            "8.custom.call.log",
            "6.shake.md",
            "notes.txt",
        ] {
            std::fs::write(dir.path().join(name), "").unwrap();
        }
        assert_eq!(
            command_logs(dir.path()),
            HashMap::from([
                ("bash.call.log".to_owned(), 7),
                ("bash.other.log".to_owned(), 5),
                ("custom.call.log".to_owned(), 8),
            ])
        );
        assert!(command_logs(Path::new("/nonexistent")).is_empty());
    }

    #[test]
    fn command_output_tails_escape_unsafe_call_ids() {
        assert_eq!(command_log_tail("bash", "a|b"), "bash.a%7Cb.log");
        assert_eq!(
            command_log_tail("bash", "toolu_01Ab"),
            "bash.toolu_01Ab.log"
        );
        for id in ["../../etc/passwd", "/tmp/x"] {
            assert!(!command_log_tail("bash", id).contains('/'), "{id}");
        }
    }
}
