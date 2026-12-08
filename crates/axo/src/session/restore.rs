//! Lock-safe, drift-checked file restoration from session snapshots: preflight, apply, journal.

use std::io::ErrorKind;
use std::path::PathBuf;

use axo_macros::expose;
use futures::{StreamExt, stream};
use serde::{Deserialize, Serialize};

use super::changes::SquashedTreeChange;
use super::delivery::Claim;
use super::{Session, detached, journal};
use crate::error::Error;
use crate::store::Entry;
use crate::tools::files::{DiskBlob, read_disk_blob};
use crate::tools::{
    ChangeSource, FileChange, SnapshotStore, file_change_key, file_key, lock_file_key,
    next_write_stamp, put_blob, record_process_write, transition_diff,
};

const RESTORE_FINALIZE_CONCURRENCY: usize = 8;

/// Desired state on disk for one restored file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum RestoreTarget {
    /// Write the digest-verified bytes of `sha256` from `session_path`'s snapshot store.
    Snapshot {
        session_path: PathBuf,
        sha256: String,
    },
    /// Remove the file from disk (for example, reverting a file a turn created).
    Delete,
}

/// Expected current disk state before restoring, for drift detection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum ExpectedDisk {
    /// File must exist with this exact SHA-256 hash.
    Hash { sha256: String },
    /// File must currently be absent on disk (for example, reverting a deletion).
    Absent,
}

/// One file operation requested in [`RestoreRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct RestoreFile {
    /// Absolute path of the file to restore (such as [`SquashedTreeChange::path`]).
    pub path: String,
    pub target: RestoreTarget,
    /// The disk state this operation was planned against; a mismatch is a conflict unless
    /// [`RestoreRequest::force`] is set.
    pub expected: ExpectedDisk,
}

#[expose]
impl RestoreFile {
    /// Builds the operation that reverts `change` back to its `before` state (or deletes it
    /// if it was created). Returns `None` when either end's bytes were not captured.
    #[ext(skip = "derivable from SquashedTreeChange in TypeScript")]
    pub fn revert(change: &SquashedTreeChange) -> Option<Self> {
        let expected = if change.deleted {
            ExpectedDisk::Absent
        } else {
            ExpectedDisk::Hash {
                sha256: change.after.as_ref()?.blob.sha256.clone(),
            }
        };
        let target = if change.created {
            RestoreTarget::Delete
        } else {
            let before = change.before.as_ref()?;
            if before.blob.omitted.is_some() {
                return None;
            }
            RestoreTarget::Snapshot {
                session_path: before.session_path.clone(),
                sha256: before.blob.sha256.clone(),
            }
        };
        Some(Self {
            path: change.path.clone(),
            target,
            expected,
        })
    }
}

/// Request for [`Session::restore_files`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct RestoreRequest {
    pub files: Vec<RestoreFile>,
    /// Overwrite or delete even if a file on disk drifted from `expected`.
    #[serde(default)]
    pub force: bool,
}

/// A file whose disk state drifted from `expected` before restoring.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct RestoreConflict {
    pub path: String,
    pub expected: ExpectedDisk,
    /// Current SHA-256 on disk, or `None` if the file does not exist.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actual_sha256: Option<String>,
}

/// The restore target whose mutation failed, and why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct RestoreError {
    /// The requested path, also when the failing call was on a parent directory.
    pub path: String,
    /// The underlying I/O error.
    pub message: String,
}

/// Outcome of [`Session::restore_files`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum RestoreResult {
    /// Every target holds its desired state; `changes` lists the files that had to change.
    Applied { changes: Vec<FileChange> },
    /// `force` was false and files drifted from `expected`; nothing was touched.
    Conflicts { conflicts: Vec<RestoreConflict> },
    /// The batch did not complete; at least one error is set. `changes` are the mutations
    /// confirmed complete, journaled unless `journal_error` is set. The failing target itself
    /// may be partially written.
    Failed {
        changes: Vec<FileChange>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        apply_error: Option<RestoreError>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        journal_error: Option<String>,
    },
}

/// One restore target through preflight, apply and finalize.
struct WorkItem {
    key: PathBuf,
    path: PathBuf,
    path_str: String,
    expected: ExpectedDisk,
    /// `(sha256, bytes)` to write, or `None` to delete.
    desired: Option<(String, Vec<u8>)>,
    /// What preflight found on disk.
    before: Option<DiskBlob>,
    /// `(written_at, write_seq)`, set once the mutation completed.
    applied: Option<(i64, u64)>,
}

impl WorkItem {
    /// Whether the target already holds its desired state.
    fn is_noop(&self) -> bool {
        let before = self.before.as_ref().map(|disk| disk.sha256.as_str());
        before == self.desired.as_ref().map(|(sha256, _)| sha256.as_str())
    }

    async fn apply(&self) -> std::io::Result<()> {
        let Some((_, bytes)) = &self.desired else {
            return tokio::fs::remove_file(&self.path).await;
        };
        if let Some(parent) = self.path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        tokio::fs::write(&self.path, bytes).await
    }
}

#[expose(block = SESSION_RESTORE, object = "session")]
impl Session {
    /// Restores files on disk from stored snapshots (or removes created files). A privileged
    /// host/UI action that the model cannot reach: it ignores the session write scope and
    /// requires the session to be live and idle (`Error::Busy` while a run or maintenance is
    /// active; `Error::MaintenanceAborted` after shutdown). Per-file locks, taken in canonical
    /// order, serialize axo's own writers only: an external process can still swap a path
    /// between the type check and the write. Drift is checked for the whole batch before
    /// anything is written; the first I/O failure stops the batch and keeps the applied prefix.
    /// Applied changes are snapshotted and journaled as a non-context `Entry::FileRestore`
    /// without advancing `FileLedger`. `Err` means nothing was touched.
    #[ext]
    pub async fn restore_files(&self, request: RestoreRequest) -> Result<RestoreResult, Error> {
        let hooks = self.hooks.clone();
        detached(async move {
            hooks.claim_idle_live()?;
            let _claim = Claim(&hooks);

            // 1. Validate paths, canonicalize keys off the async executor, and verify target snapshots.
            let mut raw_paths = Vec::with_capacity(request.files.len());
            for file in &request.files {
                let path = PathBuf::from(&file.path);
                if !path.is_absolute() {
                    return Err(Error::InvalidInput(format!(
                        "restore path must be absolute: {}",
                        file.path
                    )));
                }
                raw_paths.push(path);
            }
            let keys = tokio::task::spawn_blocking(move || {
                raw_paths
                    .into_iter()
                    .map(|path| {
                        let key = file_key(&path);
                        (path, key)
                    })
                    .collect::<Vec<_>>()
            })
            .await
            .map_err(|err| Error::Io {
                path: hooks.path.clone(),
                source: std::io::Error::other(err),
            })?;

            let mut items = Vec::with_capacity(request.files.len());
            for (file, (path, key)) in request.files.into_iter().zip(keys) {
                let desired = match file.target {
                    RestoreTarget::Snapshot {
                        session_path,
                        sha256,
                    } => {
                        let bytes = SnapshotStore::for_session(&session_path)
                            .read(&sha256)
                            .await?;
                        Some((sha256, bytes))
                    }
                    RestoreTarget::Delete => None,
                };
                items.push(WorkItem {
                    key,
                    path,
                    path_str: file.path,
                    expected: file.expected,
                    desired,
                    before: None,
                    applied: None,
                });
            }

            // 2. Sort by canonical key and reject duplicates before locking (a repeated key
            //    would wait on its own lock), then lock in that order.
            items.sort_by(|a, b| a.key.cmp(&b.key));
            if let Some(pair) = items.windows(2).find(|pair| pair[0].key == pair[1].key) {
                return Err(Error::InvalidInput(format!(
                    "duplicate restore target: {}",
                    pair[1].path_str
                )));
            }
            let mut guards = Vec::with_capacity(items.len());
            for item in &items {
                guards.push(lock_file_key(item.key.clone()).await);
            }

            // 3. Preflight: refuse non-regular targets, read each file once, and check drift for
            //    the whole batch unless `force`.
            let mut conflicts = Vec::new();
            for item in &mut items {
                item.before = match tokio::fs::symlink_metadata(&item.path).await {
                    Ok(meta) if meta.file_type().is_file() => Some(
                        read_disk_blob(&item.path)
                            .await
                            .map_err(|source| Error::Io {
                                path: item.path.clone(),
                                source,
                            })?,
                    ),
                    Ok(_) => {
                        return Err(Error::InvalidInput(format!(
                            "restore target is not a regular file: {}",
                            item.path_str
                        )));
                    }
                    Err(err) if err.kind() == ErrorKind::NotFound => None,
                    Err(source) => {
                        return Err(Error::Io {
                            path: item.path.clone(),
                            source,
                        });
                    }
                };
                let actual_sha256 = item.before.as_ref().map(|disk| disk.sha256.clone());
                let matches = match (&item.expected, actual_sha256.as_deref()) {
                    (ExpectedDisk::Absent, None) => true,
                    (ExpectedDisk::Hash { sha256 }, Some(actual)) => actual == sha256,
                    _ => false,
                };
                if !request.force && !matches {
                    conflicts.push(RestoreConflict {
                        path: item.path_str.clone(),
                        expected: item.expected.clone(),
                        actual_sha256,
                    });
                }
            }
            if !conflicts.is_empty() {
                return Ok(RestoreResult::Conflicts { conflicts });
            }

            // 4. Apply under the locks; stop at the first failure and keep what was applied.
            let mut apply_error = None;
            for item in items.iter_mut().filter(|item| !item.is_noop()) {
                if let Err(err) = item.apply().await {
                    apply_error = Some(RestoreError {
                        path: item.path_str.clone(),
                        message: err.to_string(),
                    });
                    break;
                }
                let (written_at, write_seq) = next_write_stamp();
                let after_sha = item.desired.as_ref().map(|(sha256, _)| sha256.clone());
                record_process_write(item.key.clone(), write_seq, after_sha);
                item.applied = Some((written_at, write_seq));
            }
            drop(guards);

            // 5. Snapshot, diff and journal what was applied.
            let changes = finalize_changes(&hooks.tools.snapshots, items).await;
            let journal_error = if changes.is_empty() {
                None
            } else {
                hooks
                    .append(vec![Entry::FileRestore {
                        base: journal::base(),
                        changes: changes.clone(),
                    }])
                    .await
                    .err()
                    .map(|err| err.to_string())
            };
            Ok(if apply_error.is_none() && journal_error.is_none() {
                RestoreResult::Applied { changes }
            } else {
                RestoreResult::Failed {
                    changes,
                    apply_error,
                    journal_error,
                }
            })
        })
        .await
    }
}

/// The `FileChange` of every applied item, in item order.
async fn finalize_changes(snapshots: &SnapshotStore, items: Vec<WorkItem>) -> Vec<FileChange> {
    stream::iter(items)
        .filter_map(|item| async move { item.applied.map(|stamp| (item, stamp)) })
        .map(|(item, (written_at, write_seq))| async move {
            let created = item.before.is_none();
            let deleted = item.desired.is_none();
            let (before, before_bytes) = match item.before {
                Some(disk) => {
                    let (blob, bytes) = disk.into_blob(snapshots).await;
                    (Some(blob), bytes)
                }
                None => (None, None),
            };
            let (after, after_bytes) = match item.desired {
                Some((sha256, bytes)) => {
                    (Some(put_blob(snapshots, sha256, &bytes).await), Some(bytes))
                }
                None => (None, None),
            };
            let diff = transition_diff(
                created,
                deleted,
                before_bytes,
                after_bytes,
                item.path_str.clone(),
            )
            .await;
            FileChange {
                path: item.path_str,
                key: file_change_key(&item.key),
                url: None,
                created,
                deleted,
                before,
                after,
                diff,
                written_at,
                write_seq,
                source: ChangeSource::Restore,
            }
        })
        .buffered(RESTORE_FINALIZE_CONCURRENCY)
        .collect()
        .await
}
