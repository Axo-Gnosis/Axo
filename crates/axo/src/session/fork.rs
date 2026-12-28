use std::collections::{HashMap, HashSet};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use axo_agent::{AgentMessage, Replay};
use axo_ai::{Message, StopReason, UserBlock};
use axo_macros::expose;
use serde_json::Value;

use super::driver::{ActiveModel, SessionBackend, SessionDriver, SessionDriverFactory};
use super::seed::{self, SeedCheckpoint, SeedOutcome};
use super::{ARTIFACTS_DIR, DriverLaunch, Engine, LOCAL_DIR, Selection, Session, SessionSetup};
use crate::error::Error;
use crate::input::PromptPart;
use crate::recovery::{RecoveryPlan, open_run, plan_recovery};
use crate::store::{self, CompactionReason, Entry, EntryBase, EntryId, Header, SeqEntry, project};
use crate::tools::snapshots::SNAPSHOTS_DIR;
use crate::tools::{self, SnapshotStore};

/// How a forked session's execution backend was initialized.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub enum ForkOutcome {
    /// Native `axo` fork, provider-native `session/fork` (full history & prompt cache intact),
    /// or a fresh empty session forked before the first assistant reply.
    Native,
    /// Fresh external session seeded with verbatim recent history up to the fork point.
    SeededExcerpt,
    /// Fresh external session seeded with a summary + recent tail + `local://fork-history.md`.
    SeededSummarized,
}

/// A new session copied from a point of another.
pub struct Fork {
    pub session: Session,
    /// The parts of the user message forked at, for the client to edit and resubmit.
    pub editable: Option<Vec<PromptPart>>,
    /// Whether the fork preserved provider-native state or seeded a fresh external session.
    pub outcome: ForkOutcome,
}

#[expose(block = SESSION_FORK, object = "session")]
impl Session {
    /// Copies the root→`entry_id` path into a new session file that records this one as
    /// its parent. The fork runs with this session's resolved configuration. Forking at a
    /// user message copies the path to its parent and returns the message's parts to edit
    /// and resubmit. A live fork shares this session's child-run slots; a fork of a child
    /// also keeps its inherited host sections (with `ask` disabled). Reopening the fork with
    /// `Axo::open_session` resolves it as an independent root.
    #[ext(skip = "lifecycle belongs to the host")]
    pub async fn fork(&self, entry_id: &EntryId) -> Result<Fork, Error> {
        let (mut current_engine, mut current_backend, mut caps) = self
            .hooks
            .engine_backend_and_capabilities()
            .ok_or(Error::SessionClosed)?;
        let _idle = if !caps.can_fork_while_running {
            let guard = self.hooks.claim_idle_guard()?;
            (current_engine, current_backend, caps) = self
                .hooks
                .engine_backend_and_capabilities()
                .ok_or(Error::SessionClosed)?;
            Some(guard)
        } else {
            None
        };
        let Selection {
            model,
            thinking,
            tier,
        } = self.hooks.selection();

        // Re-read the path AFTER claiming idle so the copied path reflects the settled journal.
        let (path, editable, is_leaf, target_ts_ms) = {
            let log = self.hooks.journal.view();
            let index: HashMap<&str, &SeqEntry> = log
                .entries
                .iter()
                .filter_map(|seq| seq.entry.id().map(|id| (id, seq)))
                .collect();
            let target = index
                .get(entry_id.as_str())
                .ok_or_else(|| Error::EntryNotFound(entry_id.to_string()))?;
            let target_ts_ms = target.entry.base().and_then(EntryBase::timestamp_ms);
            let (next, editable) = match &*target.entry {
                Entry::Message {
                    message: AgentMessage::Llm(Message::User(user)),
                    base,
                    submission_id,
                    ..
                } => {
                    let submitted = submission_id.as_deref().and_then(|wanted| {
                        log.entries.iter().find_map(|seq| match &*seq.entry {
                            Entry::Submission {
                                submission_id,
                                parts,
                                ..
                            } if submission_id == wanted => Some(parts.clone()),
                            _ => None,
                        })
                    });
                    // Messages without a submission (older sessions) offer their text.
                    let parts = submitted.unwrap_or_else(|| {
                        vec![PromptPart::Text {
                            text: user.content.iter().filter_map(UserBlock::as_text).collect(),
                        }]
                    });
                    (base.parent_id.as_ref().map(EntryId::as_str), Some(parts))
                }
                entry => (entry.id(), None),
            };
            let (path, is_leaf) = match (editable.is_none(), next) {
                (true, Some(target_id)) => {
                    let branch = log.projection.path();
                    let semantic_leaf = branch
                        .iter()
                        .rposition(|&idx| log.entries[idx].entry.id() == Some(target_id))
                        .is_some_and(|pos| {
                            !branch[pos + 1..]
                                .iter()
                                .any(|&idx| advances_conversation(&log.entries[idx].entry))
                        });
                    if semantic_leaf {
                        (
                            branch
                                .iter()
                                .map(|&idx| log.entries[idx].entry.clone())
                                .collect(),
                            true,
                        )
                    } else {
                        (
                            store::path_to(&log.entries, target_id)
                                .into_iter()
                                .map(|index| log.entries[index].entry.clone())
                                .collect(),
                            false,
                        )
                    }
                }
                (_, Some(target_id)) => (
                    store::path_to(&log.entries, target_id)
                        .into_iter()
                        .map(|index| log.entries[index].entry.clone())
                        .collect(),
                    false,
                ),
                (_, None) => (Vec::new(), false),
            };
            (path, editable, is_leaf, target_ts_ms)
        };

        if is_leaf {
            if !caps.can_fork_leaf {
                return Err(Error::UnsupportedByBackend {
                    capability: "fork_leaf".into(),
                    backend: current_backend.label(),
                });
            }
        } else if !caps.can_fork_at_entry {
            return Err(Error::UnsupportedByBackend {
                capability: "fork_at_entry".into(),
                backend: current_backend.label(),
            });
        }

        let mut header = Header::new(
            self.hooks.inherited.cwd.clone(),
            Some(self.hooks.path.clone()),
            Some(entry_id.clone()),
        );
        header.backend = current_backend.clone();
        let session_id = header.id.clone();

        // Strip all parent DriverState entries on every backend so forks of mixed-backend
        // sessions never resume or delete the parent's remote conversation.
        let mut relinked_entries =
            seed::relinked(&path, |entry| !matches!(entry, Entry::DriverState { .. }));
        // A run open at the fork point continues nowhere: close it so opening the fork
        // does not try to recover it.
        if let Some(close) = close_open_run(&relinked_entries, model.as_ref(), "fork") {
            relinked_entries.push(seed::next(&relinked_entries, close));
        }

        // Resolve external driver fork or seed checkpoint BEFORE store.create so a failed
        // driver RPC or seeding attempt leaves no orphaned fork file on disk.
        let (driver_factory, forked_state, seed_cp, outcome) = match current_engine {
            Engine::External(driver) => {
                self.prepare_external_fork(
                    driver,
                    &current_backend,
                    &relinked_entries,
                    model.as_ref(),
                    is_leaf,
                )
                .await?
            }
            Engine::Native(_) | Engine::Driven => (None, None, None, ForkOutcome::Native),
        };

        let mut writer = self.inherited.store.create(header).await?;
        let side_dir = writer.path().with_extension("");
        self.copy_side_files(&side_dir, relinked_entries.iter().map(|seq| &*seq.entry))
            .await;
        if self.spawn_link().is_none() {
            let cutoff_ms = if is_leaf {
                None
            } else {
                relinked_entries
                    .last()
                    .and_then(|seq| seq.entry.base())
                    .and_then(EntryBase::timestamp_ms)
                    .or(target_ts_ms)
            };
            if let Err(error) =
                super::coordination_log::copy_for_fork(&self.hooks.path, writer.path(), cutoff_ms)
            {
                tracing::warn!(%error, "fork could not copy coordination log");
            }
        }
        let mut entries = Vec::with_capacity(relinked_entries.len() + 3);
        for seq in &relinked_entries {
            entries.push(writer.append((*seq.entry).clone()).await?);
        }
        let seeded = seed_cp.is_some();
        if let Some(cp) = seed_cp {
            seed::write_history(&side_dir, &relinked_entries, seed::FORK_HISTORY_FILE).await?;
            let cp_entry = cp.into_entry(writer.path());
            entries.push(writer.append(cp_entry).await?);
        }
        let projected = project(&relinked_entries, None);
        if let Some(prev) = projected.backend
            && prev != current_backend
        {
            let parent = entries
                .last()
                .and_then(|last| last.entry.id())
                .map(|id| EntryId(id.to_owned()));
            let id = EntryId::generate(|id| entries.iter().any(|seq| seq.entry.id() == Some(id)));
            entries.push(
                writer
                    .append(Entry::BackendChange {
                        base: EntryBase::new(id, parent),
                        from: prev,
                        to: current_backend.clone(),
                        seeded,
                    })
                    .await?,
            );
        }
        let driver_launch = if let Some(state) = forked_state {
            let driver_id = current_backend
                .driver_id()
                .ok_or_else(|| Error::DriverNotFound("unknown".into()))?;
            let parent = entries
                .last()
                .and_then(|last| last.entry.id())
                .map(|id| EntryId(id.to_owned()));
            let id = EntryId::generate(|id| entries.iter().any(|seq| seq.entry.id() == Some(id)));
            entries.push(
                writer
                    .append(Entry::DriverState {
                        base: EntryBase::new(id, parent),
                        driver: driver_id.to_owned(),
                        state: state.clone(),
                        last_dispatched_submission_id: None,
                    })
                    .await?,
            );
            DriverLaunch::Resume(Some(state))
        } else {
            DriverLaunch::Create
        };

        let projection = project(&entries, None);
        let mut inherited = (*self.inherited).clone();
        inherited.agent = self.agent();
        inherited.local_dir = None;
        let layers = self.hooks.registrations().clone();
        let session = Session::start(SessionSetup {
            inherited: Arc::new(inherited),
            layers,
            merged: None,
            backend: current_backend,
            driver_factory,
            driver_launch,
            model,
            thinking,
            tier,
            session_id,
            writer,
            entries,
            projection,
            recovery: None,
            link: None,
        })
        .await?;
        Ok(Fork {
            session,
            editable,
            outcome,
        })
    }

    async fn prepare_external_fork(
        &self,
        driver: Arc<dyn SessionDriver>,
        backend: &SessionBackend,
        relinked_entries: &[SeqEntry],
        model: Option<&ActiveModel>,
        is_leaf: bool,
    ) -> Result<PreparedFork, Error> {
        let driver_id = backend
            .driver_id()
            .ok_or_else(|| Error::DriverNotFound("unknown".into()))?;
        let factory = self.inherited.drivers.require(driver_id)?;

        let (forked_state, seed_cp, outcome) = if !seed::has_conversation_messages(relinked_entries)
        {
            // Case A: empty conversation (e.g. forking Turn 1's user message).
            (None, None, ForkOutcome::Native)
        } else {
            let native_state = if is_leaf {
                // Case B: leaf fork.
                driver.fork_leaf(&self.hooks.inherited.cwd).await?
            } else if let Some(checkpoint) = native_checkpoint_for_path(relinked_entries) {
                // Case C: mid-transcript fork with a valid driver checkpoint.
                driver
                    .fork_at(checkpoint, &self.hooks.inherited.cwd)
                    .await?
            } else {
                None
            };

            if let Some(state) = native_state {
                (Some(state), None, ForkOutcome::Native)
            } else {
                // Case D: seeded fallback into a fresh external conversation.
                let context_window = model.and_then(ActiveModel::context_window);
                match self
                    .hooks
                    .seed_checkpoint(
                        relinked_entries,
                        context_window,
                        CompactionReason::Fork,
                        seed::FORK_HISTORY_POINTER,
                        &tokio_util::sync::CancellationToken::new(),
                    )
                    .await?
                {
                    Some((cp, SeedOutcome::Summarized)) => {
                        (None, Some(cp), ForkOutcome::SeededSummarized)
                    }
                    Some((cp, SeedOutcome::Excerpt)) => {
                        (None, Some(cp), ForkOutcome::SeededExcerpt)
                    }
                    None => (None, None, ForkOutcome::Native),
                }
            }
        };

        Ok((Some(factory), forked_state, seed_cp, outcome))
    }

    /// Copies this session's side files into `child_dir`, the new session holding a copy of
    /// `entries`: artifacts, scratch files, and the blobs those entries reference, so their
    /// file changes and read snapshots stay reviewable.
    pub(super) async fn copy_side_files(
        &self,
        child_dir: &Path,
        entries: impl Iterator<Item = &Entry>,
    ) {
        copy_for_fork(
            &self.hooks.path.with_extension(""),
            child_dir,
            self.hooks.tools.schemes.artifacts().live(),
            collect_snapshot_hashes(entries),
        )
        .await;
    }
}

type PreparedFork = (
    Option<Arc<dyn SessionDriverFactory>>,
    Option<Value>,
    Option<SeedCheckpoint>,
    ForkOutcome,
);

/// Whether `entry` advances the conversation state after an entry on the active path.
fn advances_conversation(entry: &Entry) -> bool {
    matches!(
        entry,
        Entry::Message { message, .. } if !matches!(message, AgentMessage::Llm(Message::System(_)))
    ) || matches!(
        entry,
        Entry::CustomMessage { .. }
            | Entry::Compaction { .. }
            | Entry::BranchSummary { .. }
            | Entry::HostToolCall { .. }
            | Entry::FileRestore { .. }
            | Entry::ContextEdit { .. }
            | Entry::BackendChange { .. }
            | Entry::Leaf { .. }
    )
}

/// Returns the `driver_checkpoint` of the last completed assistant message on `entries`,
/// provided no user message, custom message, context edit, backend switch, compaction, or
/// branch summary appears after it.
fn native_checkpoint_for_path(entries: &[SeqEntry]) -> Option<&Value> {
    let (pos, assistant, checkpoint) =
        entries
            .iter()
            .enumerate()
            .rev()
            .find_map(|(pos, seq)| match &*seq.entry {
                Entry::Message {
                    message: AgentMessage::Llm(Message::Assistant(assistant)),
                    driver_checkpoint,
                    ..
                } => Some((pos, assistant, driver_checkpoint.as_ref())),
                _ => None,
            })?;
    if matches!(
        assistant.stop_reason,
        StopReason::ToolUse | StopReason::Error | StopReason::Aborted
    ) {
        return None;
    }
    for seq in &entries[pos + 1..] {
        match &*seq.entry {
            Entry::Message {
                message: AgentMessage::Llm(Message::User(_)) | AgentMessage::Custom(_),
                ..
            }
            | Entry::CustomMessage { .. }
            | Entry::ContextEdit { .. }
            | Entry::BackendChange { .. }
            | Entry::Compaction { .. }
            | Entry::BranchSummary { .. } => return None,
            _ => {}
        }
    }
    checkpoint
}

/// Collects the snapshot blob hashes referenced by `entries`.
fn collect_snapshot_hashes<'a>(entries: impl Iterator<Item = &'a Entry>) -> HashSet<String> {
    let mut snapshots = HashSet::new();
    let add_change = |snapshots: &mut HashSet<String>, change: &tools::FileChange| {
        for blob in change.before.iter().chain(&change.after) {
            if blob.omitted.is_none() {
                snapshots.insert(blob.sha256.clone());
            }
        }
    };
    let add_records = |snapshots: &mut HashSet<String>, records: &[tools::FileRecord]| {
        for record in records {
            if let Some(ledger) = &record.ledger {
                snapshots.insert(ledger.sha256.clone());
            }
            if let Some(change) = &record.change {
                add_change(snapshots, change);
            }
        }
    };
    for entry in entries {
        let records = entry.file_records();
        if !records.is_empty() {
            add_records(&mut snapshots, &records);
        }
        if let Entry::FileRestore { changes, .. } = entry {
            for change in changes {
                add_change(&mut snapshots, change);
            }
        }
    }
    snapshots
}

/// Returns a closing `Entry::RunEnd` if `entries` ends with an open run.
pub(super) fn close_open_run(
    entries: &[SeqEntry],
    model: Option<&ActiveModel>,
    interrupted_reason: &str,
) -> Option<Entry> {
    let projection = project(entries, None);
    let (run_id, outcome, reason) = match model.and_then(ActiveModel::as_registry) {
        Some(native_model) => {
            match plan_recovery(entries, &projection, native_model, &|_| Replay::Never) {
                RecoveryPlan::None | RecoveryPlan::Requeue { .. } => None,
                RecoveryPlan::Finish {
                    run_id,
                    outcome,
                    reason,
                    ..
                } => Some((run_id, outcome, reason)),
                RecoveryPlan::Park { run_id, .. }
                | RecoveryPlan::Resume { run_id, .. }
                | RecoveryPlan::RecoverResponse { run_id, .. } => Some((
                    run_id,
                    store::RunOutcome::Interrupted,
                    Some(interrupted_reason.to_owned()),
                )),
            }
        }
        None => open_run(entries, &projection).map(|(_, run_id)| {
            (
                run_id.clone(),
                store::RunOutcome::Interrupted,
                Some(interrupted_reason.to_owned()),
            )
        }),
    }?;
    let parent = entries
        .last()
        .and_then(|last| last.entry.id())
        .map(|id| EntryId(id.to_owned()));
    let id = EntryId::generate(|id| entries.iter().any(|seq| seq.entry.id() == Some(id)));
    Some(Entry::RunEnd {
        base: EntryBase::new(id, parent),
        usage: Some(store::run_usage(entries, &run_id)),
        run_id,
        outcome,
        reason,
        queued: Vec::new(),
    })
}

/// Copies a session's side files into its fork. Finished artifacts are made read-only and
/// hard-linked (copy fallback); `live` spools, still being written by running jobs, are
/// copied as a snapshot and only the copy is made read-only. Only the `snapshots` blobs the
/// fork's path references are linked (copy fallback). Scratch files are copied under
/// the per-file lock `write`/`edit` hold, so a concurrent tool write is never copied half-done.
/// Best effort: an entry that cannot be carried over is logged and skipped, so one bad file
/// never costs the fork the rest.
async fn copy_for_fork(
    parent_dir: &Path,
    child_dir: &Path,
    live: HashSet<PathBuf>,
    snapshots: HashSet<String>,
) {
    let parent = parent_dir.to_path_buf();
    let child = child_dir.to_path_buf();
    let files = tokio::task::spawn_blocking(move || {
        link_artifacts(
            &parent.join(ARTIFACTS_DIR),
            &child.join(ARTIFACTS_DIR),
            &live,
        );
        link_snapshots(
            &parent.join(SNAPSHOTS_DIR),
            &child.join(SNAPSHOTS_DIR),
            &snapshots,
        );
        let mut files = Vec::new();
        list_local(
            &parent.join(LOCAL_DIR),
            &child.join(LOCAL_DIR),
            Path::new(""),
            &mut files,
        );
        files
    })
    .await;
    let files = match files {
        Ok(files) => files,
        Err(error) => {
            tracing::warn!(%error, "fork could not copy session files");
            return;
        }
    };

    for relative in files {
        let source = parent_dir.join(LOCAL_DIR).join(&relative);
        let _guard = crate::tools::lock_file(&source).await;
        // ponytail: bash writes to local:// are unlocked and can still be copied mid-write
        if let Err(error) =
            tokio::fs::copy(&source, child_dir.join(LOCAL_DIR).join(&relative)).await
        {
            skip(&source, &error);
        }
    }
}

/// Logs a side file a fork could not carry over; entries that vanished mid-copy stay silent.
fn skip(path: &Path, error: &io::Error) {
    if error.kind() != io::ErrorKind::NotFound {
        tracing::warn!(path = %path.display(), %error, "fork could not copy session file");
    }
}

fn link_artifacts(source: &Path, destination: &Path, live: &HashSet<PathBuf>) {
    let entries = match fs::read_dir(source) {
        Ok(entries) => entries,
        Err(error) => return skip(source, &error),
    };
    if let Err(error) = fs::create_dir_all(destination) {
        return skip(destination, &error);
    }
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                skip(source, &error);
                continue;
            }
        };
        let path = entry.path();
        let metadata = match fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) => {
                skip(&path, &error);
                continue;
            }
        };
        if !metadata.is_file() {
            continue;
        }
        let target = destination.join(entry.file_name());
        if live.contains(&path) {
            // A running job still writes here: snapshot it, and never chmod the job's spool.
            match fs::copy(&path, &target) {
                Ok(_) => {
                    let mut permissions = metadata.permissions();
                    permissions.set_readonly(true);
                    if let Err(error) = fs::set_permissions(&target, permissions) {
                        skip(&target, &error);
                    }
                }
                Err(error) => skip(&path, &error),
            }
            continue;
        }
        let mut permissions = metadata.permissions();
        permissions.set_readonly(true);
        // A file we could not make read-only is copied, never linked: a writable shared inode
        // would let the fork modify the parent's artifact.
        let shareable = match fs::set_permissions(&path, permissions) {
            Ok(()) => true,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(_) => false,
        };
        // ponytail: root ignores 0o444; bash_urls still refuses output redirects onto artifacts
        if !(shareable && fs::hard_link(&path, &target).is_ok())
            && let Err(error) = fs::copy(&path, &target)
        {
            skip(&path, &error);
        }
    }
}

/// Blobs are read-only from the moment they are stored, so linking needs no chmod. Named
/// blobs only, never a directory scan: blobs off the fork path and temp files stay behind.
fn link_snapshots(source: &Path, destination: &Path, hashes: &HashSet<String>) {
    if hashes.is_empty() {
        return;
    }
    if let Err(error) = fs::create_dir_all(destination) {
        return skip(destination, &error);
    }
    let (source, destination) = (
        SnapshotStore::new(source.to_path_buf()),
        SnapshotStore::new(destination.to_path_buf()),
    );
    for hash in hashes {
        let (Some(blob), Some(target)) = (source.blob_path(hash), destination.blob_path(hash))
        else {
            continue;
        };
        if fs::hard_link(&blob, &target).is_err()
            && let Err(error) = fs::copy(&blob, &target)
        {
            skip(&blob, &error);
        }
    }
}

fn list_local(source: &Path, destination: &Path, relative: &Path, files: &mut Vec<PathBuf>) {
    let metadata = match fs::symlink_metadata(source) {
        Ok(metadata) => metadata,
        Err(error) => return skip(source, &error),
    };
    if metadata.is_dir() {
        if let Err(error) = fs::create_dir_all(destination) {
            return skip(destination, &error);
        }
        let entries = match fs::read_dir(source) {
            Ok(entries) => entries,
            Err(error) => return skip(source, &error),
        };
        for entry in entries {
            match entry {
                Ok(entry) => list_local(
                    &entry.path(),
                    &destination.join(entry.file_name()),
                    &relative.join(entry.file_name()),
                    files,
                ),
                Err(error) => skip(source, &error),
            }
        }
    } else if metadata.is_file() {
        files.push(relative.to_path_buf());
    } else {
        // ponytail: symlinks in local/ are not carried into forks
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::FileLedger;
    #[cfg(unix)]
    #[tokio::test]
    async fn fork_copy_skips_unreadable_files_snapshots_live_spools_and_keeps_the_rest() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        let parent = tempfile::tempdir().unwrap();
        let child = tempfile::tempdir().unwrap();
        fs::create_dir_all(parent.path().join("artifacts")).unwrap();
        fs::create_dir_all(parent.path().join("local")).unwrap();
        let finished = parent.path().join("artifacts/0.bash.x.log");
        fs::write(&finished, "out").unwrap();
        let live = parent.path().join("artifacts/1.bash.y.log");
        fs::write(&live, "partial").unwrap();
        let unreadable = parent.path().join("local/a.md");
        fs::write(&unreadable, "a").unwrap();
        fs::write(parent.path().join("local/b.md"), "b").unwrap();
        fs::set_permissions(&unreadable, fs::Permissions::from_mode(0o000)).unwrap();
        // Root reads mode 0o000 files, so the skip assertion only holds unprivileged.
        let enforced = fs::read(&unreadable).is_err();
        let blobs = SnapshotStore::new(parent.path().join("snapshots"));
        let (kept, dropped) = (FileLedger::hash(b"kept"), FileLedger::hash(b"dropped"));
        assert_eq!(blobs.put(&kept, b"kept").await, None);
        assert_eq!(blobs.put(&dropped, b"dropped").await, None);
        copy_for_fork(
            parent.path(),
            child.path(),
            HashSet::from([live.clone()]),
            HashSet::from([kept.clone()]),
        )
        .await;

        let ino = |path: &Path| fs::metadata(path).unwrap().ino();
        assert_eq!(
            ino(&finished),
            ino(&child.path().join("artifacts/0.bash.x.log"))
        );
        let snapshot = child.path().join("artifacts/1.bash.y.log");
        assert_ne!(ino(&live), ino(&snapshot));
        assert_eq!(fs::read_to_string(&snapshot).unwrap(), "partial");
        assert!(fs::metadata(&snapshot).unwrap().permissions().readonly());
        assert!(!fs::metadata(&live).unwrap().permissions().readonly());
        assert!(child.path().join("local/b.md").exists());
        assert_eq!(
            ino(&parent.path().join("snapshots").join(&kept)),
            ino(&child.path().join("snapshots").join(&kept))
        );
        assert!(!child.path().join("snapshots").join(&dropped).exists());
        if enforced {
            assert!(!child.path().join("local/a.md").exists());
        }
        fs::set_permissions(&unreadable, fs::Permissions::from_mode(0o644)).unwrap();
    }
}
