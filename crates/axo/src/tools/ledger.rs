//! File access records, stale-file protection, and process-wide mutation locks.

use std::collections::HashMap;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, PoisonError, Weak};

use axo_agent::{AgentMessage, ToolError};
use axo_ai::{Message, ToolResultMessage};
use axo_macros::expose;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::sync::OwnedMutexGuard;

use super::{FileChange, folded};

/// Symlink hops `file_key` follows by hand, as many as Linux follows itself.
const SYMLINK_HOPS: usize = 40;

/// The key two paths to the same file share: the deepest ancestor that resolves is
/// canonicalized and the missing tail re-appended, so a file not created yet keys the
/// same through a symlinked parent. A symlink that does not resolve (its target is
/// missing) is followed by hand, so the key is where a write through it would land.
/// If no ancestor resolves, or the symlink hop limit is reached, returns the last path examined.
pub(crate) fn file_key(path: &Path) -> PathBuf {
    let mut path = path.to_path_buf();
    for _ in 0..SYMLINK_HOPS {
        let step = path.ancestors().find_map(|ancestor| {
            let tail = path.strip_prefix(ancestor).ok()?;
            if let Ok(canonical) = std::fs::canonicalize(ancestor) {
                // Folded: a link target may put `..` in the missing tail.
                return Some(Ok(folded(&canonical.join(tail))));
            }
            let target = std::fs::read_link(ancestor).ok()?;
            // Rebuilt from components, not `join(tail)`: an empty tail would leave a
            // trailing separator, and `read_link` follows a link spelled `link/`.
            let next = ancestor.parent()?.join(target);
            Some(Err(next.components().chain(tail.components()).collect()))
        });
        match step {
            Some(Ok(key)) => return key,
            Some(Err(next)) => path = next,
            None => return path,
        }
    }
    path
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "lowercase")]
pub enum FileAccess {
    Read,
    Modify,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
pub struct LedgerRecord {
    pub path: String,
    pub sha256: String,
    pub access: FileAccess,
}

/// A file access and the mutation it caused, if any.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct FileRecord {
    /// Absent for observed command mutations, which never advance the session's freshness ledger.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ledger: Option<LedgerRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change: Option<FileChange>,
}

/// Lightweight filesystem metadata used to detect disk changes without re-hashing unchanged files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FileStat {
    pub len: u64,
    pub mtime_sec: i64,
    pub mtime_nsec: i64,
    pub dev: u64,
    pub ino: u64,
}

impl FileStat {
    pub(crate) fn from_metadata(meta: &std::fs::Metadata) -> Self {
        Self {
            len: meta.len(),
            mtime_sec: meta.mtime(),
            mtime_nsec: meta.mtime_nsec(),
            dev: meta.dev(),
            ino: meta.ino(),
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct LedgerEntry {
    pub sha256: String,
    pub stat: Option<FileStat>,
}

/// Builds the `details.files` list for a file tool result.
pub fn file_details(records: &[FileRecord]) -> Value {
    serde_json::json!({ "files": records })
}

/// Every file a result read or wrote; absent or invalid records yield an empty list.
pub fn file_records(result: &ToolResultMessage) -> Vec<FileRecord> {
    file_records_in(result.details.as_ref())
}

/// Reads a message's `details.files`, or returns an empty list if absent or invalid.
pub fn file_records_in(details: Option<&Value>) -> Vec<FileRecord> {
    details
        .and_then(|details| details.get("files"))
        .and_then(|files| Vec::deserialize(files).ok())
        .unwrap_or_default()
}

/// The file records a message reports: a tool result's, or a custom message's such as a
/// job delivery.
pub(crate) fn message_file_records(message: &AgentMessage) -> Vec<FileRecord> {
    match message {
        AgentMessage::Llm(Message::ToolResult(result)) => file_records(result),
        AgentMessage::Custom(message) => file_records_in(message.details.as_ref()),
        _ => Vec::new(),
    }
}

pub(crate) fn ledger_records(result: &ToolResultMessage) -> Vec<LedgerRecord> {
    file_records(result)
        .into_iter()
        .filter_map(|record| record.ledger)
        .collect()
}

/// Full-file content hashes per canonical path, recorded only by guarded file operations
/// (`read`, `write`, `edit` and host `write_file`); command output never advances it.
#[derive(Debug, Default, Clone)]
pub struct FileLedger(Arc<Mutex<HashMap<PathBuf, LedgerEntry>>>);

#[expose]
impl FileLedger {
    /// Copies the session's recorded hashes without touching disk or changing freshness.
    #[ext(skip = "served by tools.ledger")]
    pub fn snapshot(&self) -> HashMap<PathBuf, String> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|(path, entry)| (path.clone(), entry.sha256.clone()))
            .collect()
    }

    pub(crate) fn entries(&self) -> HashMap<PathBuf, LedgerEntry> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The SHA-256 of `content`, base64url without padding.
    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn hash(content: &[u8]) -> String {
        URL_SAFE_NO_PAD.encode(&Sha256::digest(content)[..])
    }

    /// Records `content` as this session's view of `path`, returning the record for the
    /// tool result's list of file accesses (see `restore`).
    #[ext(
        skip = "recording or checking outside the file lock is unsafe; tools.readFile and tools.writeFile do both"
    )]
    pub fn record(&self, path: &Path, content: &[u8], access: FileAccess) -> LedgerRecord {
        self.record_hash_with_stat(path, Self::hash(content), access, None)
    }

    pub(crate) fn record_with_stat(
        &self,
        path: &Path,
        content: &[u8],
        access: FileAccess,
        stat: Option<FileStat>,
    ) -> LedgerRecord {
        self.record_hash_with_stat(path, Self::hash(content), access, stat)
    }

    /// `record` for content whose hash and optional stat the caller already has.
    pub(crate) fn record_hash_with_stat(
        &self,
        path: &Path,
        sha256: String,
        access: FileAccess,
        stat: Option<FileStat>,
    ) -> LedgerRecord {
        let record = LedgerRecord {
            path: path.to_string_lossy().into_owned(),
            sha256: sha256.clone(),
            access,
        };
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(file_key(path), LedgerEntry { sha256, stat });
        record
    }

    /// The hash recorded for `path`, if this session has read or written it.
    #[ext(skip = "served by tools.recorded")]
    pub fn recorded(&self, path: &Path) -> Option<String> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&file_key(path))
            .map(|entry| entry.sha256.clone())
    }

    /// Checks that an existing file still holds the bytes this session last read or wrote;
    /// `write` needs this, `edit` proves freshness by its match.
    #[ext(
        skip = "recording or checking outside the file lock is unsafe; tools.readFile and tools.writeFile do both"
    )]
    pub fn check_fresh(
        &self,
        absolute: &Path,
        shown_path: &str,
        current: &[u8],
    ) -> Result<String, ToolError> {
        match self.recorded(absolute) {
            None => Err(ToolError(format!(
                "File has not been read in this session: {shown_path}. Read it before replacing it with write, or change it with edit."
            ))),
            Some(hash) if hash != Self::hash(current) => Err(ToolError(format!(
                "File changed since it was last read: {shown_path}. Read it again before replacing it with write, or change it with edit."
            ))),
            Some(hash) => Ok(hash),
        }
    }

    /// Updates `stat` for an existing entry whose recorded hash still matches `expected_sha256`
    /// (used to backfill restored entries and refresh mtime-only no-ops like `touch`).
    pub(crate) fn refresh_stat(&self, key: &Path, expected_sha256: &str, stat: FileStat) {
        let mut ledger = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(entry) = ledger.get_mut(key)
            && entry.sha256 == expected_sha256
        {
            entry.stat = Some(stat);
        }
    }

    /// Replaces the record with what `messages` show this session saw: the
    /// `details.files[].ledger` entries of tool results and custom messages, later accesses
    /// winning. Observed command mutations (`ledger: None`) are skipped so the overwrite guard
    /// stays strict. Run on open and after navigation.
    #[ext(skip = "construction or internal state rebuilding with no meaning across the wire")]
    pub fn restore(&self, messages: &[AgentMessage]) {
        let mut ledger = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        ledger.clear();
        for message in messages {
            for record in message_file_records(message) {
                let Some(LedgerRecord { path, sha256, .. }) = record.ledger else {
                    continue;
                };
                ledger.insert(
                    file_key(Path::new(&path)),
                    LedgerEntry { sha256, stat: None },
                );
            }
        }
    }

    /// Replaces the record with what the projected branch shows this session saw, covering
    /// both projected `AgentMessage`s (respecting compaction/edits) and non-omitted
    /// `Entry::HostToolCall` entries. Observed command mutations (`ledger: None`) are skipped.
    pub(crate) fn restore_from_projection(
        &self,
        entries: &[crate::store::SeqEntry],
        projection: &crate::store::Projection,
    ) {
        let mut ledger = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        ledger.clear();
        let mut insert_records = |records: Vec<crate::tools::FileRecord>| {
            for record in records {
                let Some(LedgerRecord { path, sha256, .. }) = record.ledger else {
                    continue;
                };
                ledger.insert(
                    file_key(Path::new(&path)),
                    LedgerEntry { sha256, stat: None },
                );
            }
        };
        for source in &projection.sources {
            if !source.messages.is_empty() {
                for message in &projection.messages[source.messages.clone()] {
                    insert_records(message_file_records(message));
                }
            } else if let Some(entry) = entries.get(source.entry_index)
                && entry.entry.id().is_none_or(|id| !projection.is_omitted(id))
                && matches!(*entry.entry, crate::store::Entry::HostToolCall { .. })
            {
                insert_records(entry.entry.file_records());
            }
        }
    }
}

/// Wire key for `FileChange::key`: base64url (no padding) of the canonical path bytes.
pub(crate) fn file_change_key(canonical: &Path) -> String {
    URL_SAFE_NO_PAD.encode(canonical.as_os_str().as_encoded_bytes())
}

/// Process-wide monotonic write order counter; starts at 1 so 0 means unstamped.
static WRITE_SEQ: AtomicU64 = AtomicU64::new(1);

pub(crate) fn current_write_seq() -> u64 {
    WRITE_SEQ.load(Ordering::Acquire)
}

/// Returns `(epoch_ms, write_seq)` while holding `lock_file` (or observing a command).
pub(crate) fn next_write_stamp() -> (i64, u64) {
    (axo_ai::now_ms(), WRITE_SEQ.fetch_add(1, Ordering::AcqRel))
}

const MAX_RECENT_PROCESS_WRITES: usize = 1024;
type ProcessWrites = std::collections::VecDeque<(u64, PathBuf, Option<String>)>;

/// Bounded ring of recent tool/restore writes in this process, so an overlapping `bash`
/// watcher does not double-report concurrent `write`/`edit`/`restore` mutations. Entries are
/// pushed after their stamp is taken, so they are not in sequence order.
static RECENT_TOOL_WRITES: LazyLock<Mutex<ProcessWrites>> = LazyLock::new(Default::default);

pub(crate) fn record_process_write(key: PathBuf, seq: u64, sha256: Option<String>) {
    let mut writes = RECENT_TOOL_WRITES
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    if writes.len() >= MAX_RECENT_PROCESS_WRITES {
        writes.pop_front();
    }
    writes.push_back((seq, key, sha256));
}

pub(crate) fn was_written_since(key: &Path, since_seq: u64, sha256: Option<&str>) -> bool {
    let writes = RECENT_TOOL_WRITES
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    writes.iter().any(|(seq, recorded_key, recorded_sha)| {
        *seq >= since_seq && recorded_key == key && recorded_sha.as_deref() == sha256
    })
}

/// Process-wide per-file mutation locks (pi `file-mutation-queue.ts`); entries die with
/// their last guard.
static FILE_LOCKS: LazyLock<Mutex<HashMap<PathBuf, Weak<tokio::sync::Mutex<()>>>>> =
    LazyLock::new(Default::default);

/// Serializes read-modify-write cycles on one canonical key across every session in the process.
pub(crate) async fn lock_file_key(key: PathBuf) -> OwnedMutexGuard<()> {
    let lock = {
        let mut locks = FILE_LOCKS.lock().unwrap_or_else(PoisonError::into_inner);
        match locks.get(&key).and_then(Weak::upgrade) {
            Some(lock) => lock,
            None => {
                locks.retain(|_, lock| lock.strong_count() > 0);
                let lock = Arc::new(tokio::sync::Mutex::new(()));
                locks.insert(key, Arc::downgrade(&lock));
                lock
            }
        }
    };
    lock.lock_owned().await
}

/// Serializes read-modify-write cycles on one file across every session in the process.
/// Different files proceed in parallel; waiters acquire in FIFO order.
pub async fn lock_file(path: &Path) -> OwnedMutexGuard<()> {
    lock_file_key(file_key(path)).await
}
