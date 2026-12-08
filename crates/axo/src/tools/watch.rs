//! Bounded workspace observation around `bash` / `run_command` executions: detects created,
//! modified, and deleted files via a stat-only walk (plus `FileLedger` paths), recovering
//! `before` bytes from `SnapshotStore` or clean `git HEAD` with graceful degradation outside git.
//! Only transitions with evidence are reported: a path that was not seen, or not probed, on
//! either side produces nothing.

use std::collections::{HashMap, HashSet};
use std::io::{ErrorKind, Read};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::{StreamExt, stream};

use super::changes::{self, ChangeSource, FileChange, SnapshotBlob, put_blob, transition_diff};
use super::files::read_disk_blob;
use super::ledger::{
    FileLedger, FileRecord, FileStat, LedgerEntry, current_write_seq, file_change_key,
    next_write_stamp, was_written_since,
};
use super::snapshots::{MAX_SNAPSHOT_BYTES, SnapshotStore};
use super::watch_walker;
use crate::context;
use crate::exec::EnvMap;
use crate::exec::host::{ExecSpec, ProcessSupervisor, find_on_path};

// ponytail: hardcoded walk/git/file caps; promote to BashSettings if a giant repo or slow filesystem hits them
const MAX_WATCH_ENTRIES: usize = 50_000;
const MAX_WATCH_DURATION: Duration = Duration::from_millis(75);
const MAX_GIT_TIMEOUT: Duration = Duration::from_millis(200);
const MAX_OBSERVED_FILES: usize = 200;
const WATCH_CONCURRENCY: usize = 8;
/// Inline patches of one command share this budget, in path order; later ones are dropped.
const BULK_PATCH_BYTE_BUDGET: usize = 256 * 1024;

struct GitBaseline {
    root: PathBuf,
    git: PathBuf,
    env: EnvMap,
    supervisor: Arc<ProcessSupervisor>,
    head_oid: String,
    /// Canonical paths that were already dirty relative to `HEAD` before the command started.
    dirty_before: HashSet<PathBuf>,
}

/// What the pre-command scan saw.
#[derive(Default)]
struct BeforeScan {
    /// Regular files seen by the walk or a ledger probe.
    files: HashMap<PathBuf, FileStat>,
    /// The walk ran to the end without hitting a cap, the deadline, or an error.
    complete: bool,
    /// Ledger paths probed as absent.
    absent: HashSet<PathBuf>,
    /// Ledger paths whose state is unknown (not probed in time, not regular, or unreadable).
    unknown: HashSet<PathBuf>,
}

/// What the post-command scan saw.
#[derive(Default)]
struct AfterScan {
    /// Regular files seen by the walk or an explicit probe.
    files: HashMap<PathBuf, FileStat>,
    /// Paths an explicit probe found absent (`NotFound` / `NotADirectory`).
    gone: HashSet<PathBuf>,
}

/// One file transition with evidence; a missing side means created or deleted.
#[derive(Debug, PartialEq)]
struct Candidate {
    path: PathBuf,
    before: Option<FileStat>,
    after: Option<FileStat>,
}

enum Probe {
    Regular(FileStat),
    Absent,
    Unknown,
}

/// `symlink_metadata` of `path`, classified.
fn probe(path: &Path) -> Probe {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => Probe::Regular(FileStat::from_metadata(&meta)),
        Ok(_) => Probe::Unknown,
        Err(err) if matches!(err.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            Probe::Absent
        }
        Err(_) => Probe::Unknown,
    }
}

/// Pre-command workspace state captured right before spawning a supervised command.
pub(crate) struct CommandWatch {
    cwd: PathBuf,
    read_only: bool,
    start_seq: u64,
    before: BeforeScan,
    ledger: FileLedger,
    ledger_entries: HashMap<PathBuf, LedgerEntry>,
    git: Option<GitBaseline>,
}

impl CommandWatch {
    /// Captures pre-command file stats (stat-only, bounded) and best-effort git `HEAD` baseline.
    /// `read_only` (the command cannot write under `cwd`) skips the walk and git, probing only
    /// ledger paths.
    pub(crate) async fn before(
        cwd: PathBuf,
        env: EnvMap,
        ledger: FileLedger,
        supervisor: Arc<ProcessSupervisor>,
        read_only: bool,
    ) -> Self {
        let start_seq = current_write_seq();
        let mut ledger_entries = ledger.entries();
        let walk_cwd = cwd.clone();
        let git_cwd = cwd.clone();

        let ledger_snapshot = ledger_entries.clone();
        let walk_fut = tokio::task::spawn_blocking(move || {
            let deadline = Instant::now() + MAX_WATCH_DURATION;
            let canon_cwd = std::fs::canonicalize(&walk_cwd).unwrap_or(walk_cwd);
            let mut scan = BeforeScan::default();
            let mut backfills = Vec::new();
            // Ledger paths first, so a slow walk cannot starve them.
            for (path, entry) in ledger_snapshot {
                if Instant::now() >= deadline {
                    scan.unknown.insert(path);
                    continue;
                }
                match probe(&path) {
                    Probe::Regular(stat) => {
                        if entry.stat.is_none()
                            && stat.len <= MAX_SNAPSHOT_BYTES
                            && verify_hash_matches(&path, &entry.sha256)
                        {
                            backfills.push((path.clone(), entry.sha256, stat));
                        }
                        scan.files.insert(path, stat);
                    }
                    Probe::Absent => {
                        scan.absent.insert(path);
                    }
                    Probe::Unknown => {
                        scan.unknown.insert(path);
                    }
                }
            }
            if !read_only {
                let (files, complete) = walk_stats(&canon_cwd, deadline);
                scan.files.extend(files);
                scan.complete = complete;
            }
            (canon_cwd, scan, backfills)
        });

        let git_fut = async {
            if read_only {
                None
            } else {
                git_baseline(git_cwd, env, supervisor).await
            }
        };

        let (walk_res, git) = tokio::join!(walk_fut, git_fut);
        let (canon_cwd, before, backfills) =
            walk_res.unwrap_or_else(|_| (cwd, BeforeScan::default(), Vec::new()));

        for (path, sha256, stat) in backfills {
            ledger.refresh_stat(&path, &sha256, stat);
            if let Some(entry) = ledger_entries.get_mut(&path)
                && entry.stat.is_none()
                && entry.sha256 == sha256
            {
                entry.stat = Some(stat);
            }
        }

        Self {
            cwd: canon_cwd,
            read_only,
            start_seq,
            before,
            ledger,
            ledger_entries,
            git,
        }
    }

    /// Compares post-command disk state against `self`, storing snapshots and returning
    /// observed `FileRecord`s (all with `ledger: None` and `source: ChangeSource::Observed`).
    pub(crate) async fn after(self, snapshots: &SnapshotStore) -> Vec<FileRecord> {
        let Self {
            cwd,
            read_only,
            start_seq,
            before,
            ledger,
            ledger_entries,
            git,
        } = self;

        let candidates = tokio::task::spawn_blocking(move || {
            let deadline = Instant::now() + MAX_WATCH_DURATION;
            let mut after = AfterScan::default();
            if !read_only {
                after.files = walk_stats(&cwd, deadline).0;
            }
            // Every path known regular before, or ledger-absent, that the walk did not list is
            // probed explicitly: ignore rules can hide a file from a complete walk.
            let missing: Vec<&PathBuf> = before
                .files
                .keys()
                .chain(&before.absent)
                .filter(|path| !after.files.contains_key(*path))
                .collect();
            for path in missing {
                if Instant::now() >= deadline {
                    break;
                }
                match probe(path) {
                    Probe::Regular(stat) => {
                        after.files.insert(path.clone(), stat);
                    }
                    Probe::Absent => {
                        after.gone.insert(path.clone());
                    }
                    Probe::Unknown => {}
                }
            }
            compare(&before, &after)
        })
        .await
        .unwrap_or_default();

        let ctx = WatchCtx {
            start_seq,
            live_ledger: &ledger,
            ledger_entries: &ledger_entries,
            git: git.as_ref(),
            snapshots,
        };
        let changes: Vec<FileChange> =
            stream::iter(candidates.into_iter().take(MAX_OBSERVED_FILES))
                .map(|candidate| ctx.build_change(candidate))
                .buffered(WATCH_CONCURRENCY)
                .filter_map(|change| async move { change })
                .collect()
                .await;

        let mut patch_bytes = 0usize;
        changes
            .into_iter()
            .map(|mut change| {
                // Stamped here, in path order, rather than in completion order.
                (change.written_at, change.write_seq) = next_write_stamp();
                if let Some(diff) = &mut change.diff
                    && let Some(patch) = &diff.patch
                {
                    if patch_bytes.saturating_add(patch.len()) > BULK_PATCH_BYTE_BUDGET {
                        diff.patch = None;
                        diff.patch_truncated = true;
                    } else {
                        patch_bytes += patch.len();
                    }
                }
                FileRecord {
                    ledger: None,
                    change: Some(change),
                }
            })
            .collect()
    }
}

fn verify_hash_matches(path: &Path, expected_sha256: &str) -> bool {
    let Ok(mut file) = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(rustix::fs::OFlags::NONBLOCK.bits() as i32)
        .open(path)
    else {
        return false;
    };
    let Ok(meta) = file.metadata() else {
        return false;
    };
    if !meta.is_file() || meta.len() > MAX_SNAPSHOT_BYTES {
        return false;
    }
    let mut bytes = Vec::with_capacity(meta.len() as usize);
    if (&mut file)
        .take(MAX_SNAPSHOT_BYTES + 1)
        .read_to_end(&mut bytes)
        .is_err()
        || bytes.len() as u64 > MAX_SNAPSHOT_BYTES
    {
        return false;
    }
    FileLedger::hash(&bytes) == expected_sha256
}

/// Regular files under `root`, and whether the walk is complete: it hit neither the entry cap
/// nor the deadline, and no walker or metadata error occurred.
fn walk_stats(root: &Path, deadline: Instant) -> (HashMap<PathBuf, FileStat>, bool) {
    let mut files = HashMap::new();
    let mut complete = true;
    for entry in watch_walker(root).build() {
        if files.len() >= MAX_WATCH_ENTRIES || Instant::now() >= deadline {
            return (files, false);
        }
        let Ok(entry) = entry else {
            complete = false;
            continue;
        };
        if !entry.file_type().is_some_and(|ft| ft.is_file()) {
            continue;
        }
        match entry.metadata() {
            Ok(meta) if meta.is_file() => {
                files.insert(entry.into_path(), FileStat::from_metadata(&meta));
            }
            Ok(_) => {}
            Err(_) => complete = false,
        }
    }
    (files, complete)
}

/// The transitions both scans have evidence for, in path order:
/// - modified: regular on both sides with a different stat;
/// - deleted: regular before and explicitly probed absent after;
/// - created: regular after, and either a complete pre-walk did not list it or a ledger probe
///   found it absent, unless its pre-command state is explicitly unknown.
fn compare(before: &BeforeScan, after: &AfterScan) -> Vec<Candidate> {
    let mut out = Vec::new();
    for (path, &before_stat) in &before.files {
        let after_stat = match after.files.get(path) {
            Some(&stat) if stat != before_stat => Some(stat),
            None if after.gone.contains(path) => None,
            _ => continue,
        };
        out.push(Candidate {
            path: path.clone(),
            before: Some(before_stat),
            after: after_stat,
        });
    }
    for (path, &after_stat) in &after.files {
        if !before.files.contains_key(path)
            && !before.unknown.contains(path)
            && (before.complete || before.absent.contains(path))
        {
            out.push(Candidate {
                path: path.clone(),
                before: None,
                after: Some(after_stat),
            });
        }
    }
    out.sort_by(|a, b| a.path.cmp(&b.path));
    out
}

async fn git_baseline(
    cwd: PathBuf,
    mut env: EnvMap,
    supervisor: Arc<ProcessSupervisor>,
) -> Option<GitBaseline> {
    let env_for_find = env.clone();
    let (root, git) = tokio::task::spawn_blocking(move || {
        let canon_cwd = std::fs::canonicalize(&cwd).unwrap_or(cwd);
        let git_root = context::git_root(&canon_cwd)?;
        let root = std::fs::canonicalize(&git_root).unwrap_or(git_root);
        let git = find_on_path("git", &env_for_find, &canon_cwd)?;
        Some((root, git))
    })
    .await
    .ok()??;

    env.insert("GIT_OPTIONAL_LOCKS".into(), "0".into());
    let deadline = Some(tokio::time::Instant::now() + MAX_GIT_TIMEOUT);

    let head_spec = ExecSpec {
        program: git.clone(),
        args: vec!["rev-parse".into(), "--verify".into(), "HEAD".into()],
        cwd: root.clone(),
        env: env.clone(),
        sandbox: None,
    };
    let status_spec = ExecSpec {
        program: git.clone(),
        args: vec![
            "status".into(),
            "--porcelain=v1".into(),
            "-z".into(),
            "--untracked-files=no".into(),
        ],
        cwd: root.clone(),
        env: env.clone(),
        sandbox: None,
    };

    // Over-cap output means no baseline.
    let cap = MAX_SNAPSHOT_BYTES as usize;
    let (head_res, status_res) = tokio::join!(
        supervisor.output_capped(head_spec, deadline, cap),
        supervisor.output_capped(status_spec, deadline, cap),
    );
    let head_out = head_res.ok()??;
    let status_out = status_res.ok()??;
    if !head_out.status.success() || !status_out.status.success() {
        return None;
    }
    let head_oid = String::from_utf8(head_out.stdout).ok()?.trim().to_owned();
    if head_oid.is_empty() {
        return None;
    }

    let dirty_before = parse_porcelain_z(&root, &status_out.stdout);
    Some(GitBaseline {
        root,
        git,
        env,
        supervisor,
        head_oid,
        dirty_before,
    })
}

/// Parses `git status --porcelain=v1 -z` into canonical absolute dirty paths.
fn parse_porcelain_z(root: &Path, bytes: &[u8]) -> HashSet<PathBuf> {
    let mut dirty = HashSet::new();
    let mut parts = bytes.split(|&b| b == 0);
    while let Some(record) = parts.next() {
        if record.len() < 4 {
            continue;
        }
        let x = record[0];
        let y = record[1];
        if let Ok(rel) = std::str::from_utf8(&record[3..]) {
            dirty.insert(root.join(rel));
        }
        // Renames and copies emit a second NUL-terminated original path.
        if (matches!(x, b'R' | b'C') || matches!(y, b'R' | b'C'))
            && let Some(orig) = parts.next()
            && let Ok(rel) = std::str::from_utf8(orig)
        {
            dirty.insert(root.join(rel));
        }
    }
    dirty
}

async fn read_git_head(git: &GitBaseline, path: &Path) -> Option<Vec<u8>> {
    let rel = path.strip_prefix(&git.root).ok()?;
    if git.dirty_before.contains(path) {
        return None;
    }
    let rel_str = rel.to_str()?;
    let spec = ExecSpec {
        program: git.git.clone(),
        args: vec!["show".into(), format!("{}:{rel_str}", git.head_oid).into()],
        cwd: git.root.clone(),
        env: git.env.clone(),
        sandbox: None,
    };
    let deadline = Some(tokio::time::Instant::now() + MAX_GIT_TIMEOUT);
    let out = git
        .supervisor
        .output_capped(spec, deadline, MAX_SNAPSHOT_BYTES as usize)
        .await
        .ok()??;
    out.status.success().then_some(out.stdout)
}

struct WatchCtx<'a> {
    start_seq: u64,
    live_ledger: &'a FileLedger,
    ledger_entries: &'a HashMap<PathBuf, LedgerEntry>,
    git: Option<&'a GitBaseline>,
    snapshots: &'a SnapshotStore,
}

impl WatchCtx<'_> {
    async fn build_change(&self, candidate: Candidate) -> Option<FileChange> {
        let Candidate {
            path,
            before: before_stat,
            after: after_stat,
        } = candidate;
        let (created, deleted) = (before_stat.is_none(), after_stat.is_none());

        // Read and hash disk bytes first without writing to SnapshotStore, so no-op mtime touches
        // and concurrent tool writes never pay snapshot fsync I/O.
        let after_disk = if deleted {
            None
        } else {
            Some(read_disk_blob(&path).await.ok()?)
        };
        let after_sha = after_disk.as_ref().map(|d| d.sha256.as_str());

        // Skip changes already recorded by a concurrent `write`/`edit`/`restore` in this process.
        // ponytail: if an unsynchronized bash edit and a concurrent tool edit race on the exact same
        // file, post-command stat observation sees only the final bytes and drops the bash half.
        if was_written_since(&path, self.start_seq, after_sha) {
            return None;
        }

        let (before_blob, before_bytes) = if created {
            (None, None)
        } else {
            self.resolve_before(&path, before_stat, after_stat, after_sha)
                .await?
        };

        let (after_blob, after_bytes) = match after_disk {
            None => (None, None),
            Some(disk) => {
                let (blob, bytes) = disk.into_blob(self.snapshots).await;
                (Some(blob), bytes)
            }
        };

        let path_str = path.to_string_lossy().into_owned();
        let key = file_change_key(&path);
        let diff = transition_diff(
            created,
            deleted,
            before_bytes,
            after_bytes,
            path_str.clone(),
        )
        .await;
        Some(FileChange {
            path: path_str,
            key,
            url: None,
            created,
            deleted,
            before: before_blob,
            after: after_blob,
            diff,
            // Set by `CommandWatch::after` once the batch is ordered.
            written_at: 0,
            write_seq: 0,
            source: ChangeSource::Observed,
        })
    }

    /// Returns `None` if the file's content did not actually change (e.g. mtime-only `touch`);
    /// returns `Some((before_blob, before_bytes))` otherwise (both `None` when prior bytes were uncaptured).
    async fn resolve_before(
        &self,
        path: &Path,
        before_stat: Option<FileStat>,
        after_stat: Option<FileStat>,
        after_sha: Option<&str>,
    ) -> Option<(Option<SnapshotBlob>, Option<Vec<u8>>)> {
        // 1. Exact ledger match before the command started (verifying stat so pre-command external
        //    edits are not mistaken for the ledger's older bytes).
        if let Some(entry) = self.ledger_entries.get(path)
            && before_stat.is_some()
            && entry.stat == before_stat
        {
            if after_sha == Some(entry.sha256.as_str()) {
                // Content is unchanged (mtime-only touch); advance cached FileStat so later commands still match.
                if let Some(stat) = after_stat {
                    self.live_ledger.refresh_stat(path, &entry.sha256, stat);
                }
                return None;
            }
            if let Ok(bytes) = self.snapshots.read(&entry.sha256).await {
                let blob = SnapshotBlob {
                    sha256: entry.sha256.clone(),
                    bytes: bytes.len() as u64,
                    binary: changes::is_binary(&bytes),
                    omitted: None,
                };
                return Some((Some(blob), Some(bytes)));
            }
        }

        // 2. Clean git-tracked file: recover pre-command bytes from the captured HEAD commit.
        if let Some(git) = self.git
            && let Some(bytes) = read_git_head(git, path).await
        {
            let (bytes, sha256) = tokio::task::spawn_blocking(move || {
                let sha256 = FileLedger::hash(&bytes);
                (bytes, sha256)
            })
            .await
            .ok()?;
            if after_sha == Some(sha256.as_str()) {
                return None;
            }
            let blob = put_blob(self.snapshots, sha256, &bytes).await;
            let keep = blob.omitted.is_none().then_some(bytes);
            return Some((Some(blob), keep));
        }

        // 3. Prior bytes were not captured (non-git or already-dirty unread file).
        Some((None, None))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stat(len: u64) -> FileStat {
        FileStat {
            len,
            mtime_sec: 0,
            mtime_nsec: 0,
            dev: 1,
            ino: len,
        }
    }

    #[test]
    fn compare_reports_only_transitions_with_evidence() {
        let path = |name: &str| PathBuf::from(format!("/w/{name}"));
        // A truncated pre-walk saw `kept` and `vanished`; `ledger_new` was probed absent and
        // `ledger_unknown` could not be probed.
        let before = BeforeScan {
            files: HashMap::from([(path("kept"), stat(1)), (path("vanished"), stat(2))]),
            complete: false,
            absent: HashSet::from([path("ledger_new")]),
            unknown: HashSet::from([path("ledger_unknown")]),
        };
        // The post scan saw `kept` changed and three paths missing from the pre-walk;
        // `vanished` was never probed, so it is not reported as deleted.
        let after = AfterScan {
            files: HashMap::from([
                (path("kept"), stat(3)),
                (path("unlisted"), stat(4)),
                (path("ledger_new"), stat(5)),
                (path("ledger_unknown"), stat(6)),
            ]),
            gone: HashSet::new(),
        };
        let candidate = |name: &str, before, after| Candidate {
            path: path(name),
            before,
            after,
        };
        assert_eq!(
            compare(&before, &after),
            [
                candidate("kept", Some(stat(1)), Some(stat(3))),
                candidate("ledger_new", None, Some(stat(5))),
            ]
        );

        // A complete pre-walk makes unlisted files created, an explicit probe makes deletions,
        // and an explicit unknown still defeats creation.
        let before = BeforeScan {
            complete: true,
            ..before
        };
        let after = AfterScan {
            gone: HashSet::from([path("vanished")]),
            ..after
        };
        assert_eq!(
            compare(&before, &after),
            [
                candidate("kept", Some(stat(1)), Some(stat(3))),
                candidate("ledger_new", None, Some(stat(5))),
                candidate("unlisted", None, Some(stat(4))),
                candidate("vanished", Some(stat(2)), None),
            ]
        );
    }
}
