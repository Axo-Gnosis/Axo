//! The typed record of a file mutation, its line diff, and squashing a
//! range of changes into the net change per file.

use std::collections::HashMap;
use std::fmt::{self, Write};
use std::time::Duration;

use axo_ai::ToolResultMessage;
use axo_macros::expose;
use futures::{StreamExt, stream};
use serde::{Deserialize, Serialize};
use similar::{ChangeTag, TextDiff};

use crate::tools::files::{normalize_to_lf, split_bom};
use crate::tools::snapshots::{MAX_SNAPSHOT_BYTES, SnapshotStore};

/// Lines of context around changes in a patch.
const CONTEXT_LINES: usize = 4;
/// Patches larger than this are dropped (`LineDiff::patch_truncated`).
const MAX_INLINE_PATCH_BYTES: usize = 64 * 1024;
/// Bounds diffing pathological inputs; past it the diff is coarser, never wrong.
const DIFF_TIMEOUT: Duration = Duration::from_secs(1);
const SQUASH_CONCURRENCY: usize = 8;

/// How a file change was recorded.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub enum ChangeSource {
    /// Recorded directly by `write`, `edit`, or `SessionTools::write_file`.
    #[default]
    Tool,
    /// Observed on disk around a command (`bash` or `SessionTools::run_command`).
    Observed,
    /// Written by `Session::restore_files`.
    Restore,
}

impl ChangeSource {
    fn is_tool(&self) -> bool {
        *self == Self::Tool
    }
}

/// One file mutation in a tool result's `details.files` list or a `file_restore` entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct FileChange {
    /// The absolute target path (matching the accompanying ledger record's path when present).
    pub path: String,
    /// The canonical file identity; group changes by this.
    pub key: String,
    /// The scheme URL the call went through, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// The target did not exist before.
    pub created: bool,
    /// The target existed before and no longer exists.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub deleted: bool,
    /// Absent when `created` or when prior bytes were not captured before an observed change.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<SnapshotBlob>,
    /// Absent iff `deleted`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<SnapshotBlob>,
    /// Absent when either side is binary, over `MAX_SNAPSHOT_BYTES`, or uncaptured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff: Option<LineDiff>,
    /// Unix epoch milliseconds taken under `lock_file` (or observation time for commands).
    /// Order across sessions, restarts and clock steps is approximate.
    #[serde(default)]
    pub written_at: i64,
    /// Process-wide monotonic write order taken alongside `written_at`; breaks same-ms ties.
    /// It restarts with the process, so it orders only writes of one process.
    #[serde(default)]
    pub write_seq: u64,
    /// How this change was recorded (`Tool` when omitted).
    #[serde(default, skip_serializing_if = "ChangeSource::is_tool")]
    pub source: ChangeSource,
}

/// One side of a change, stored under `sha256` in the session's `SnapshotStore` unless
/// `omitted`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotBlob {
    /// `FileLedger::hash` of the bytes; present even when omitted.
    pub sha256: String,
    pub bytes: u64,
    /// Contains a NUL byte or is not valid UTF-8.
    pub binary: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub omitted: Option<Omitted>,
}

/// Why a blob was not stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub enum Omitted {
    /// Larger than `MAX_SNAPSHOT_BYTES`.
    TooLarge,
    /// Writing the blob failed.
    IoError,
}

/// Line counts and patch over BOM-stripped, LF-normalized text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct LineDiff {
    pub additions: usize,
    pub deletions: usize,
    /// 1-based line in the new text; absent when no line changed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_changed_line: Option<usize>,
    /// Unified, 4 context lines; absent for created files, when no line changed, or when
    /// over 64 KiB.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub patch: Option<String>,
    /// A patch existed but exceeded 64 KiB.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub patch_truncated: bool,
}

/// The net change to one file over a range of `FileChange`s.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct SquashedChange {
    /// From the last mutation.
    pub path: String,
    pub key: String,
    /// From the last mutation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// The first mutation created the file.
    pub created: bool,
    /// The last mutation deleted the file.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub deleted: bool,
    /// The first mutation's `before`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub before: Option<SnapshotBlob>,
    /// The last mutation's `after`; absent iff `deleted`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub after: Option<SnapshotBlob>,
    pub mutations: usize,
    /// Some mutation's `before` is not the previous one's `after`: the file changed outside
    /// tracked tools in between, so `before` to `after` is not only this agent's work.
    pub discontinuous: bool,
    /// The stored diff for one mutation; for several, filled only by `SnapshotStore::squash`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub diff: Option<LineDiff>,
}

/// All mutations recorded by a tool result, in order, including mutations from a call that subsequently failed.
pub fn file_changes(result: &ToolResultMessage) -> Vec<FileChange> {
    crate::tools::file_records(result)
        .into_iter()
        .filter_map(|record| record.change)
        .collect()
}

pub(crate) fn is_binary(bytes: &[u8]) -> bool {
    bytes.contains(&0) || std::str::from_utf8(bytes).is_err()
}

/// Stores `bytes` under `sha256` and returns its [`SnapshotBlob`] descriptor.
pub(crate) async fn put_blob(
    snapshots: &SnapshotStore,
    sha256: String,
    bytes: &[u8],
) -> SnapshotBlob {
    SnapshotBlob {
        omitted: snapshots.put(&sha256, bytes).await,
        sha256,
        bytes: bytes.len() as u64,
        binary: is_binary(bytes),
    }
}

/// `None` when either side is binary or longer than `MAX_SNAPSHOT_BYTES`.
/// `label: None` suppresses the patch (used for created files).
pub(crate) async fn line_diff(
    before: Vec<u8>,
    after: Vec<u8>,
    label: Option<String>,
) -> Option<LineDiff> {
    match tokio::task::spawn_blocking(move || diff_text(&before, &after, label.as_deref())).await {
        Ok(diff) => diff,
        Err(error) => {
            tracing::warn!(%error, "file change diff failed");
            None
        }
    }
}

/// The diff of an observed or restored transition. Empty bytes stand in only for a known-absent
/// side (`created` before, `deleted` after); a missing side otherwise gives `None`. Created
/// files carry no patch, as for `write`.
pub(crate) async fn transition_diff(
    created: bool,
    deleted: bool,
    before: Option<Vec<u8>>,
    after: Option<Vec<u8>>,
    label: String,
) -> Option<LineDiff> {
    let before = if created { Some(Vec::new()) } else { before };
    let after = if deleted { Some(Vec::new()) } else { after };
    line_diff(before?, after?, (!created).then_some(label)).await
}

fn diff_text(before: &[u8], after: &[u8], label: Option<&str>) -> Option<LineDiff> {
    let text = |bytes: &[u8]| {
        if bytes.len() as u64 > MAX_SNAPSHOT_BYTES || bytes.contains(&0) {
            return None;
        }
        Some(normalize_to_lf(
            split_bom(std::str::from_utf8(bytes).ok()?).1,
        ))
    };
    let (old, new) = (text(before)?, text(after)?);
    let diff = TextDiff::configure()
        .timeout(DIFF_TIMEOUT)
        .diff_lines(old.as_str(), new.as_str());
    let mut line_diff = LineDiff {
        additions: 0,
        deletions: 0,
        first_changed_line: None,
        patch: None,
        patch_truncated: false,
    };
    let mut new_line = 1;
    for change in diff.iter_all_changes() {
        let tag = change.tag();
        if tag != ChangeTag::Equal && line_diff.first_changed_line.is_none() {
            line_diff.first_changed_line = Some(new_line);
        }
        match tag {
            ChangeTag::Equal => new_line += 1,
            ChangeTag::Insert => {
                new_line += 1;
                line_diff.additions += 1;
            }
            ChangeTag::Delete => line_diff.deletions += 1,
        }
    }
    if let Some(label) = label
        && line_diff.first_changed_line.is_some()
    {
        struct Patch(String);
        impl Write for Patch {
            fn write_str(&mut self, s: &str) -> fmt::Result {
                if s.len() > MAX_INLINE_PATCH_BYTES - self.0.len() {
                    return Err(fmt::Error);
                }
                self.0.push_str(s);
                Ok(())
            }
        }
        let mut patch = Patch(String::new());
        if write!(
            &mut patch,
            "{}",
            diff.unified_diff()
                .context_radius(CONTEXT_LINES)
                .header(label, label)
        )
        .is_ok()
        {
            line_diff.patch = Some(patch.0);
        } else {
            line_diff.patch_truncated = true;
        }
    }
    Some(line_diff)
}

/// True when a blob holds non-binary text stored on disk.
pub(crate) fn is_stored_text(blob: &SnapshotBlob) -> bool {
    !blob.binary && blob.omitted.is_none()
}

/// One file's mutations folded in input order: the first and last input items, how many
/// mutations there were, and whether the chain had a gap.
pub(crate) struct Folded<'a, T> {
    pub first: &'a T,
    pub last: &'a T,
    pub mutations: usize,
    pub discontinuous: bool,
}

/// Folds `items` per file key, files in first-appearance order and each file's mutations in
/// input order (never sorted). A file that ends where it began (including created then
/// deleted) is dropped unless its history is discontinuous.
pub(crate) fn fold_changes<'a, T>(
    items: impl IntoIterator<Item = &'a T>,
    change: impl Fn(&T) -> &FileChange,
) -> Vec<Folded<'a, T>> {
    let sha = |blob: Option<&SnapshotBlob>| blob.map(|blob| blob.sha256.clone());
    let mut folded: Vec<Folded<'a, T>> = Vec::new();
    let mut index: HashMap<String, usize> = HashMap::new();
    for item in items {
        let next = change(item);
        let Some(&at) = index.get(&next.key) else {
            index.insert(next.key.clone(), folded.len());
            folded.push(Folded {
                first: item,
                last: item,
                mutations: 1,
                discontinuous: false,
            });
            continue;
        };
        let file = &mut folded[at];
        let prev = change(file.last);
        file.discontinuous |=
            prev.deleted != next.created || sha(prev.after.as_ref()) != sha(next.before.as_ref());
        file.last = item;
        file.mutations += 1;
    }
    folded.retain(|file| {
        let (first, last) = (change(file.first), change(file.last));
        file.discontinuous
            || first.created != last.deleted
            || sha(first.before.as_ref()) != sha(last.after.as_ref())
    });
    folded
}

/// One deferred re-diff job for a multi-mutation squashed file across one or more snapshot stores.
pub(crate) struct RediffJob {
    pub index: usize,
    pub path: String,
    pub label: Option<String>,
    pub before: Option<(SnapshotStore, String)>,
    pub after: Option<(SnapshotStore, String)>,
}

impl RediffJob {
    /// A re-diff for squashed file `index` when it has more than one mutation and both ends are
    /// known: stored text, or empty because the file was created / deleted. `first.before` is
    /// read from `before_store`, `last.after` from `after_store`.
    pub(crate) fn for_squashed(
        index: usize,
        mutations: usize,
        (first, before_store): (&FileChange, &SnapshotStore),
        (last, after_store): (&FileChange, &SnapshotStore),
    ) -> Option<Self> {
        let has_before = first.created || first.before.as_ref().is_some_and(is_stored_text);
        let has_after = last.deleted || last.after.as_ref().is_some_and(is_stored_text);
        (mutations >= 2 && has_before && has_after).then(|| Self {
            index,
            path: last.path.clone(),
            label: (!first.created).then(|| last.url.as_ref().unwrap_or(&last.path).clone()),
            before: (first.before.as_ref()).map(|blob| (before_store.clone(), blob.sha256.clone())),
            after: (last.after.as_ref()).map(|blob| (after_store.clone(), blob.sha256.clone())),
        })
    }
}

/// Reads before/after snapshots and re-diffs multi-mutation squashed files with bounded concurrency.
pub(crate) async fn rediff_jobs(jobs: Vec<RediffJob>) -> Vec<(usize, Option<LineDiff>)> {
    let futs: Vec<_> = jobs
        .into_iter()
        .map(|job| async move {
            let before = match &job.before {
                Some((store, sha)) => store.read(sha).await,
                None => Ok(Vec::new()),
            };
            let after = match &job.after {
                Some((store, sha)) => store.read(sha).await,
                None => Ok(Vec::new()),
            };
            let (before, after) = match (before, after) {
                (Ok(before), Ok(after)) => (before, after),
                (Err(error), _) | (_, Err(error)) => {
                    tracing::warn!(path = %job.path, %error, "could not read file snapshots");
                    return (job.index, None);
                }
            };
            (job.index, line_diff(before, after, job.label).await)
        })
        .collect();
    stream::iter(futs)
        .buffer_unordered(SQUASH_CONCURRENCY)
        .collect()
        .await
}

/// Net change per file over `changes` in order, ordered by each file's first appearance;
/// a file that ends where it began (including created then deleted) is dropped unless its
/// history is discontinuous. Pure, no I/O.
pub fn squash<'a>(changes: impl IntoIterator<Item = &'a FileChange>) -> Vec<SquashedChange> {
    fold_changes(changes, |change| change)
        .iter()
        .map(squashed_change)
        .collect()
}

fn squashed_change(file: &Folded<'_, FileChange>) -> SquashedChange {
    let (first, last) = (file.first, file.last);
    SquashedChange {
        path: last.path.clone(),
        key: last.key.clone(),
        url: last.url.clone(),
        created: first.created,
        deleted: last.deleted,
        before: first.before.clone(),
        after: last.after.clone(),
        mutations: file.mutations,
        discontinuous: file.discontinuous,
        diff: (file.mutations == 1).then(|| first.diff.clone()).flatten(),
    }
}

#[expose]
impl SnapshotStore {
    /// `squash`, then for files mutated more than once whose first-before (empty when
    /// created) and last-after (empty when deleted) are stored text, reads both blobs and fills `diff`.
    #[ext(skip = "served by session.squashChanges and host.squashChanges")]
    pub async fn squash(&self, changes: &[FileChange]) -> Vec<SquashedChange> {
        let folded = fold_changes(changes, |change| change);
        let mut squashed: Vec<SquashedChange> = folded.iter().map(squashed_change).collect();
        let jobs: Vec<RediffJob> = folded
            .iter()
            .enumerate()
            .filter_map(|(index, file)| {
                RediffJob::for_squashed(
                    index,
                    file.mutations,
                    (file.first, self),
                    (file.last, self),
                )
            })
            .collect();
        for (index, diff) in rediff_jobs(jobs).await {
            squashed[index].diff = diff;
        }
        squashed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::FileLedger;

    fn blob(content: &str) -> SnapshotBlob {
        SnapshotBlob {
            sha256: FileLedger::hash(content.as_bytes()),
            bytes: content.len() as u64,
            binary: false,
            omitted: None,
        }
    }

    fn change(key: &str, before: Option<&str>, after: Option<&str>) -> FileChange {
        FileChange {
            path: format!("/w/{key}"),
            key: key.into(),
            url: None,
            created: before.is_none(),
            deleted: after.is_none(),
            before: before.map(blob),
            after: after.map(blob),
            diff: Some(LineDiff {
                additions: usize::from(after.is_some()),
                deletions: usize::from(after.is_none()),
                first_changed_line: Some(1),
                patch: None,
                patch_truncated: false,
            }),
            written_at: 1000,
            write_seq: 1,
            source: ChangeSource::Tool,
        }
    }

    #[test]
    fn inline_patch_byte_boundary() {
        let diff = |after: &[u8]| diff_text(b"a\n", after, Some("f")).unwrap();
        let small = diff(b"b\n").patch.unwrap().len();
        for extra in [0, 1] {
            let mut after = vec![b'b'; 1 + MAX_INLINE_PATCH_BYTES - small + extra];
            after.push(b'\n');
            let diff = diff(&after);
            assert_eq!((diff.additions, diff.deletions), (1, 1));
            assert_eq!(diff.first_changed_line, Some(1));
            assert_eq!(diff.patch_truncated, extra != 0);
            assert_eq!(
                diff.patch.map(|s| s.len()),
                (extra == 0).then_some(MAX_INLINE_PATCH_BYTES)
            );
        }
    }

    #[test]
    fn squash_nets_out_reverts_deletions_and_flags_gaps() {
        let reverted = [
            change("a", Some("x"), Some("y")),
            change("a", Some("y"), Some("x")),
        ];
        assert!(squash(&reverted).is_empty());

        let created_then_deleted = [
            change("tmp", None, Some("hi")),
            change("tmp", Some("hi"), None),
        ];
        assert!(squash(&created_then_deleted).is_empty());

        let deleted_then_recreated_same = [
            change("same", Some("x"), None),
            change("same", None, Some("x")),
        ];
        assert!(squash(&deleted_then_recreated_same).is_empty());

        let deleted_then_recreated_diff =
            [change("re", Some("x"), None), change("re", None, Some("y"))];
        let [file] = squash(&deleted_then_recreated_diff).try_into().unwrap();
        assert!(!file.created && !file.deleted && !file.discontinuous);
        assert_eq!(file.before, Some(blob("x")));
        assert_eq!(file.after, Some(blob("y")));

        let run = [
            change("a", Some("x"), Some("y")),
            change("a", Some("y"), Some("z")),
        ];
        let [file] = squash(&run).try_into().unwrap();
        assert_eq!(file.mutations, 2);
        assert_eq!(file.before, Some(blob("x")));
        assert_eq!(file.after, Some(blob("z")));
        assert!(!file.discontinuous);
        assert_eq!(file.diff, None);

        // Input order wins over write stamps: the fold never sorts.
        let reversed = [
            FileChange {
                written_at: 2000,
                ..change("a", Some("x"), Some("y"))
            },
            change("a", Some("y"), Some("z")),
        ];
        let [file] = squash(&reversed).try_into().unwrap();
        assert!(!file.discontinuous);
        assert_eq!(file.before, Some(blob("x")));
        assert_eq!(file.after, Some(blob("z")));

        let gap = [
            change("a", Some("x"), Some("y")),
            change("a", Some("q"), Some("x")),
        ];
        let [file] = squash(&gap).try_into().unwrap();
        assert!(file.discontinuous);

        let uncaptured = FileChange {
            created: false,
            before: None,
            ..change("u", None, Some("b"))
        };
        let follow = change("u", Some("b"), Some("c"));
        let [file] = squash(&[uncaptured, follow]).try_into().unwrap();
        assert!(!file.created && !file.deleted && !file.discontinuous);
        assert_eq!(file.before, None);
        assert_eq!(file.after, Some(blob("c")));

        let created = [
            change("b", None, Some("y")),
            change("a", Some("x"), Some("y")),
        ];
        let squashed = squash(&created);
        assert_eq!(squashed.len(), 2);
        assert!(squashed[0].created);
        assert_eq!(squashed[0].diff, created[0].diff);
    }

    #[tokio::test]
    async fn store_squash_rediffs_runs_and_deletions_from_blobs() {
        let dir = tempfile::tempdir().unwrap();
        let store = SnapshotStore::new(dir.path().to_path_buf());
        for content in ["a\nb\nc\n", "a\nB\nc\n", "a\nB\nc\nd\ne\n"] {
            let sha = FileLedger::hash(content.as_bytes());
            assert_eq!(store.put(&sha, content.as_bytes()).await, None);
        }
        let run = [
            change("f", Some("a\nb\nc\n"), Some("a\nB\nc\n")),
            change("single", None, Some("a\nb\nc\n")),
            change("created", None, Some("a\nB\nc\n")),
            change("f", Some("a\nB\nc\n"), Some("a\nB\nc\nd\ne\n")),
            change("created", Some("a\nB\nc\n"), Some("a\nb\nc\n")),
            change("gone", Some("a\nb\nc\n"), Some("a\nB\nc\n")),
            change("gone", Some("a\nB\nc\n"), None),
        ];
        let [file, single, created, gone] = store.squash(&run).await.try_into().unwrap();
        assert_eq!(
            [&file.key, &single.key, &created.key, &gone.key],
            ["f", "single", "created", "gone"]
        );
        assert_eq!(single.diff, run[1].diff);
        let created_diff = created.diff.unwrap();
        assert_eq!((created_diff.additions, created_diff.deletions), (3, 0));
        assert_eq!(created_diff.patch, None);
        let diff = file.diff.unwrap();
        assert_eq!((diff.additions, diff.deletions), (3, 1));
        assert_eq!(diff.first_changed_line, Some(2));
        assert!(diff.patch.unwrap().contains("+d\n"));
        assert!(gone.deleted);
        let gone_diff = gone.diff.unwrap();
        assert_eq!((gone_diff.additions, gone_diff.deletions), (0, 3));
        assert!(gone_diff.patch.unwrap().contains("-a\n"));
    }
}
