//! Tree-aware file change collection: a point-in-time history query over a session and the
//! descendants its projected branch references, selected by scope and by cause.

use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use axo_agent::AgentMessage;
use axo_ai::Message;
use axo_macros::expose;
use futures::future::join_all;
use serde::{Deserialize, Serialize};
use tracing::warn;

use super::{Session, SessionHooks, journal};
use crate::coordination::SubmissionProvenance;
use crate::error::Error;
use crate::jobs::JOB_RESULT;
use crate::session::children::SessionTable;
use crate::store::{Entry, EntryId, SeqEntry, SessionStore, SpawnLink, project};
use crate::tools::{
    FileChange, LineDiff, RediffJob, SnapshotBlob, SnapshotStore, file_records, file_records_in,
    fold_changes, rediff_jobs,
};

/// Which part of a session tree to collect file changes from.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum ChangeScope {
    /// The whole projected branch of the session, plus the work of the children it references
    /// that this branch caused or the host drove.
    #[default]
    Session,
    /// One run (`RunStart.run_id`) and all subagent/teammate work its tool calls caused, recursively.
    Run { run_id: String },
    /// Projected entries after `from` (exclusive if `Some`) through `to` (inclusive, or leaf if `None`),
    /// plus all subagent/teammate work caused by tool calls in that range.
    Range {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        from: Option<EntryId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        to: Option<EntryId>,
    },
}

/// One file mutation with where in the session tree it happened.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct AttributedChange {
    pub change: FileChange,
    /// Session that recorded this mutation (and whose `SnapshotStore` holds its blobs).
    pub session_id: String,
    pub session_path: PathBuf,
    /// Job path from the queried root: `[]` for root, `["agent_1"]` for a direct child,
    /// `["agent_1", "agent_2"]` for a grandchild.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub job_path: Vec<String>,
    /// The run inside `session_id` during which this mutation occurred, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// The tool call id in `session_id` that produced this mutation (`None` for `FileRestore` and custom messages).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call_id: Option<String>,
}

/// A snapshot blob together with the session file whose `SnapshotStore` holds it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct StoredBlob {
    pub blob: SnapshotBlob,
    /// Pass to `Axo::read_snapshot(session_path, &blob.sha256)` to read the raw bytes.
    pub session_path: PathBuf,
}

/// Net change per file across a session tree, re-diffed across each session's snapshot store.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct SquashedTreeChange {
    pub path: String,
    pub key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    pub created: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub deleted: bool,
    /// First mutation's `before` blob and the session store that holds it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<StoredBlob>,
    /// Last mutation's `after` blob and the session store that holds it; absent iff `deleted`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<StoredBlob>,
    pub mutations: usize,
    pub discontinuous: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff: Option<LineDiff>,
}

/// Result of collecting file changes across a session tree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct CollectedChanges {
    /// All attributed changes in write order.
    pub changes: Vec<AttributedChange>,
    /// Net change per file across `changes`, re-diffed across stores.
    pub squashed: Vec<SquashedTreeChange>,
}

#[expose(block = SESSION_CHANGES, object = "session")]
impl Session {
    /// Collects and squashes file changes across this session and its descendants for `scope`.
    #[ext]
    pub async fn collect_changes(&self, scope: ChangeScope) -> Result<CollectedChanges, Error> {
        collect_changes(
            self.inherited.store.as_ref(),
            &self.inherited.sessions,
            &self.hooks.path,
            Some(&self.hooks),
            scope,
        )
        .await
    }
}

enum SessionEntries {
    Live(Arc<journal::View>),
    Stored(Vec<SeqEntry>),
}

impl SessionEntries {
    fn entries(&self) -> &[SeqEntry] {
        match self {
            Self::Live(view) => &view.entries,
            Self::Stored(entries) => entries,
        }
    }

    fn projected_path(&self, leaf: Option<&EntryId>) -> Vec<usize> {
        match (self, leaf) {
            (Self::Live(view), None) => view.projection.path().to_vec(),
            _ => project(self.entries(), leaf).path().to_vec(),
        }
    }
}

struct LoadedSession {
    session_id: String,
    path: PathBuf,
    job_path: Vec<String>,
    spawn: Option<SpawnLink>,
    entries: SessionEntries,
    inherited_from_fork: bool,
}

impl LoadedSession {
    fn from_hooks(hooks: &SessionHooks, job_path: Vec<String>, inherited_from_fork: bool) -> Self {
        Self {
            session_id: hooks.session_id.clone(),
            path: hooks.path.clone(),
            job_path,
            spawn: hooks.child.as_ref().map(|child| child.link.clone()),
            entries: SessionEntries::Live(hooks.journal.view()),
            inherited_from_fork,
        }
    }

    /// Loads a session; with `expected_id`, a path that holds a different session is an error.
    async fn load(
        store: &dyn SessionStore,
        sessions: &SessionTable,
        path: &Path,
        expected_id: Option<&str>,
        job_path: Vec<String>,
        inherited_from_fork: bool,
    ) -> Result<Self, Error> {
        if let Some(id) = expected_id
            && let Some(live) = sessions.live(id)
        {
            return Ok(Self::from_hooks(&live.hooks, job_path, inherited_from_fork));
        }
        let loaded = match sessions.open_session(path).await {
            Some(hooks) => Self::from_hooks(&hooks, job_path, inherited_from_fork),
            None => {
                let (header, entries) = store.open_read(path).await?;
                Self {
                    session_id: header.id,
                    path: path.to_path_buf(),
                    job_path,
                    spawn: header.spawn,
                    entries: SessionEntries::Stored(entries),
                    inherited_from_fork,
                }
            }
        };
        match expected_id {
            Some(id) if id != loaded.session_id => Err(Error::InvalidInput(format!(
                "{} holds session {}, not {id}",
                path.display(),
                loaded.session_id
            ))),
            _ => Ok(loaded),
        }
    }
}

/// A `ChildStart` on a session's projected path.
struct ChildRefInfo {
    /// The session that owns the row (an ancestor's id for fork-inherited rows).
    owner_session_id: String,
    job_id: String,
    child_session_id: String,
    child_path: PathBuf,
    /// Raw index of the `ChildStart` entry.
    entry: usize,
    /// The exact (possibly nested) spawning call; `None` for host spawns.
    call_id: Option<String>,
}

/// A cause: a tool call in a session, `(session_id, call_id)`.
type Cause = (String, String);

/// Projected positions from one delivered submission to the next.
struct Segment {
    cause: Option<Cause>,
    positions: Range<usize>,
    /// Exact ids of the calls made in the segment: assistant tool calls cover their nested
    /// `root/n` ids, `ChildStart` / `JobStart` ids cover only themselves.
    calls: Vec<SeedCall>,
}

#[derive(Clone)]
struct SeedCall {
    id: String,
    covers_nested: bool,
}

struct SessionIndex {
    session: LoadedSession,
    projected_path: Vec<usize>,
    /// This session's own id plus any ancestor session ids from fork-inherited `ChildStart`s.
    owner_session_ids: HashSet<String>,
    /// Assistant tool call id -> the run it was made in.
    call_run: HashMap<String, Option<String>>,
    /// Root call ids of scripts, whose rolled-up results repeat their nested calls' records.
    script_calls: HashSet<String>,
    /// Non-script background job id (`bg_N`) -> originating `call_id` (may be nested `"{root}/{n}"`).
    command_jobs: HashMap<String, String>,
    children: Vec<ChildRefInfo>,
    segments: Vec<Segment>,
}

/// Normalizes a nested `codemode` call id (`"{root}/{n}"`) back to its top-level assistant call id.
fn root_call_id(call_id: &str) -> &str {
    call_id.split('/').next().unwrap_or(call_id)
}

/// The calls a selected entry makes, for cause seeding.
fn seed_calls(entry: &Entry) -> Vec<SeedCall> {
    match entry {
        Entry::Message {
            message: AgentMessage::Llm(Message::Assistant(assistant)),
            ..
        } => assistant
            .tool_calls()
            .map(|call| SeedCall {
                id: call.id.clone(),
                covers_nested: true,
            })
            .collect(),
        Entry::JobStart { call_id, .. }
        | Entry::ChildStart {
            call_id: Some(call_id),
            ..
        } => vec![SeedCall {
            id: call_id.clone(),
            covers_nested: false,
        }],
        _ => Vec::new(),
    }
}

fn index_session(session: LoadedSession, leaf: Option<&EntryId>) -> SessionIndex {
    let projected_path = session.entries.projected_path(leaf);
    let entries = session.entries.entries();

    // Submissions come from the raw journal: a spawned child's task is written before the
    // parent's `ChildStart`, and only the first submission inherits the spawn cause.
    let mut submissions: HashMap<&str, Option<&SubmissionProvenance>> = HashMap::new();
    let mut first_submission = None;
    for seq in entries {
        if let Entry::Submission {
            submission_id,
            provenance,
            ..
        } = &seq.entry
        {
            first_submission.get_or_insert(submission_id.as_str());
            submissions.insert(submission_id, provenance.as_ref());
        }
    }
    let spawn_cause = session.spawn.as_ref().and_then(|link| {
        link.call_id
            .as_ref()
            .map(|call| (link.parent_session_id.clone(), call.clone()))
    });
    let cause_of = |submission_id: &str| match submissions.get(submission_id).copied().flatten() {
        Some(SubmissionProvenance::Agent {
            session_id,
            call_id: Some(call_id),
            ..
        }) => Some((session_id.clone(), call_id.clone())),
        _ if first_submission == Some(submission_id) => spawn_cause.clone(),
        _ => None,
    };

    let mut owner_session_ids = HashSet::from([session.session_id.clone()]);
    let mut call_run = HashMap::new();
    let mut script_calls = HashSet::new();
    let mut command_jobs = HashMap::new();
    let mut children = Vec::new();
    // The prefix before the first delivered submission has no cause.
    let mut segments = vec![Segment {
        cause: None,
        positions: 0..0,
        calls: Vec::new(),
    }];
    let mut current_run: Option<&str> = None;

    for (pos, &idx) in projected_path.iter().enumerate() {
        let entry = &entries[idx].entry;
        match entry {
            Entry::RunStart { run_id, .. } => current_run = Some(run_id),
            Entry::RunEnd { run_id, .. } if current_run == Some(run_id.as_str()) => {
                current_run = None;
            }
            Entry::Message {
                message,
                submission_id,
                ..
            } => {
                if let Some(submission_id) = submission_id {
                    segments.push(Segment {
                        cause: cause_of(submission_id),
                        positions: pos..pos,
                        calls: Vec::new(),
                    });
                }
                if let AgentMessage::Llm(Message::Assistant(assistant)) = message {
                    for call in assistant.tool_calls() {
                        call_run.insert(call.id.clone(), current_run.map(str::to_owned));
                    }
                }
            }
            Entry::JobStart {
                job_id,
                call_id,
                script,
                ..
            } => {
                if *script {
                    script_calls.insert(call_id.clone());
                } else {
                    command_jobs.insert(job_id.clone(), call_id.clone());
                }
            }
            Entry::NestedToolCall { root_call_id, .. } => {
                script_calls.insert(root_call_id.clone());
            }
            Entry::ChildStart {
                session_id,
                job_id,
                call_id,
                child_session_id,
                child_path,
                ..
            } => {
                owner_session_ids.insert(session_id.clone());
                children.push(ChildRefInfo {
                    owner_session_id: session_id.clone(),
                    job_id: job_id.clone(),
                    child_session_id: child_session_id.clone(),
                    child_path: child_path.clone(),
                    entry: idx,
                    call_id: call_id.clone(),
                });
            }
            _ => {}
        }
        let segment = segments.last_mut().expect("the prefix segment");
        segment.positions.end = pos + 1;
        segment.calls.extend(seed_calls(entry));
    }

    SessionIndex {
        session,
        projected_path,
        owner_session_ids,
        call_run,
        script_calls,
        command_jobs,
        children,
        segments,
    }
}

/// Causes that select descendant work: assistant calls cover their nested ids, spawn and job
/// rows only their exact id.
#[derive(Default)]
struct ActiveCauses {
    exact: HashSet<Cause>,
    covering: HashSet<Cause>,
}

impl ActiveCauses {
    /// Adds `calls` made by a session known by `owners`; true if anything was new.
    fn add(&mut self, owners: &HashSet<String>, calls: &[SeedCall]) -> bool {
        let mut grew = false;
        for owner in owners {
            for call in calls {
                let set = if call.covers_nested {
                    &mut self.covering
                } else {
                    &mut self.exact
                };
                grew |= set.insert((owner.clone(), call.id.clone()));
            }
        }
        grew
    }

    fn contains(&self, (session, call): &Cause) -> bool {
        self.exact.contains(&(session.clone(), call.clone()))
            || self
                .covering
                .contains(&(session.clone(), root_call_id(call).to_owned()))
    }
}

/// A loaded descendant and how it hangs off the tree.
struct Descendant {
    index: SessionIndex,
    /// Index into the descendant list of the session whose `ChildStart` referenced it;
    /// `None` for the root.
    parent: Option<usize>,
    /// Raw index of that `ChildStart` in the parent, and its spawning call.
    child_start: usize,
    spawn_call: Option<Cause>,
}

/// Core tree-change collector shared by `Axo::collect_changes` and `Session::collect_changes`.
pub(crate) async fn collect_changes(
    store: &dyn SessionStore,
    sessions: &SessionTable,
    root_path: &Path,
    live_root: Option<&SessionHooks>,
    scope: ChangeScope,
) -> Result<CollectedChanges, Error> {
    let root_loaded = match live_root {
        Some(hooks) => LoadedSession::from_hooks(hooks, Vec::new(), false),
        None => LoadedSession::load(store, sessions, root_path, None, Vec::new(), false).await?,
    };

    let leaf = match &scope {
        ChangeScope::Range { to: Some(to), .. } => {
            if !root_loaded
                .entries
                .entries()
                .iter()
                .any(|seq| seq.entry.id() == Some(to.as_str()))
            {
                return Err(Error::EntryNotFound(to.0.clone()));
            }
            Some(to)
        }
        _ => None,
    };
    let root = index_session(root_loaded, leaf);
    let root_entries = root.session.entries.entries();

    // The root's selected positions, as raw entry indices.
    let root_selected: HashSet<usize> = match &scope {
        ChangeScope::Session => root.projected_path.iter().copied().collect(),
        ChangeScope::Run { run_id } => {
            run_entry_indices(root_entries, &root.projected_path, run_id).unwrap_or_default()
        }
        ChangeScope::Range { from, .. } => {
            let start = match from {
                Some(from) => {
                    root.projected_path
                        .iter()
                        .position(|&idx| root_entries[idx].entry.id() == Some(from.as_str()))
                        .ok_or_else(|| Error::EntryNotFound(from.0.clone()))?
                        + 1
                }
                None => 0,
            };
            root.projected_path[start..].iter().copied().collect()
        }
    };
    let whole_session = matches!(scope, ChangeScope::Session);

    let mut active = ActiveCauses::default();
    let root_seeds: Vec<SeedCall> = root
        .projected_path
        .iter()
        .filter(|idx| root_selected.contains(idx))
        .flat_map(|&idx| seed_calls(&root_entries[idx].entry))
        .collect();
    active.add(&root.owner_session_ids, &root_seeds);
    let root_owned = owned_calls(&root_seeds);

    let descendants = load_descendants(store, sessions, &root).await;

    // Fixed point over descendant segments: a segment is included when its cause is active,
    // or (whole-session scope only) when it has no cause and its session hangs off included
    // work of a non-fork-inherited parent.
    let mut included: Vec<Vec<bool>> = descendants
        .iter()
        .map(|desc| vec![false; desc.index.segments.len()])
        .collect();
    loop {
        let mut grew = false;
        for (at, desc) in descendants.iter().enumerate() {
            for (seg_at, segment) in desc.index.segments.iter().enumerate() {
                if included[at][seg_at] {
                    continue;
                }
                let include = match &segment.cause {
                    Some(cause) => active.contains(cause),
                    None => {
                        whole_session
                            && !desc.index.session.inherited_from_fork
                            && attached(desc, &descendants, &included, &active)
                    }
                };
                if include {
                    included[at][seg_at] = true;
                    active.add(&desc.index.owner_session_ids, &segment.calls);
                    grew = true;
                }
            }
        }
        if !grew {
            break;
        }
    }

    let mut changes = Vec::new();
    extract_session_changes(
        &root,
        &root_selected,
        &root_owned,
        matches!(scope, ChangeScope::Range { .. }),
        &mut changes,
    );
    for (desc, included) in descendants.iter().zip(&included) {
        let mut selected = HashSet::new();
        let mut calls = Vec::new();
        for (segment, _) in desc
            .index
            .segments
            .iter()
            .zip(included)
            .filter(|(_, on)| **on)
        {
            selected.extend(
                desc.index.projected_path[segment.positions.clone()]
                    .iter()
                    .copied(),
            );
            calls.extend(segment.calls.iter().cloned());
        }
        if !selected.is_empty() {
            extract_session_changes(
                &desc.index,
                &selected,
                &owned_calls(&calls),
                false,
                &mut changes,
            );
        }
    }

    // Order changes globally by write stamp (stable preserves discovery order on equal stamps).
    changes.sort_by_key(|item| (item.change.written_at, item.change.write_seq));
    let squashed = squash_tree_changes(&changes).await;
    Ok(CollectedChanges { changes, squashed })
}

/// Whether a descendant's uncaused work belongs to a whole-session query: its `ChildStart`
/// carries an active spawning call, or has none and sits in included work of its parent.
fn attached(
    desc: &Descendant,
    descendants: &[Descendant],
    included: &[Vec<bool>],
    active: &ActiveCauses,
) -> bool {
    if let Some(cause) = &desc.spawn_call {
        return active.contains(cause);
    }
    let Some(parent) = desc.parent else {
        return true;
    };
    let parent_index = &descendants[parent].index;
    parent_index
        .segments
        .iter()
        .zip(&included[parent])
        .any(|(segment, on)| {
            *on && parent_index.projected_path[segment.positions.clone()]
                .contains(&desc.child_start)
        })
}

/// Normalized root ids of `calls`, for output ownership.
fn owned_calls(calls: &[SeedCall]) -> HashSet<String> {
    calls
        .iter()
        .map(|call| root_call_id(&call.id).to_owned())
        .collect()
}

/// Loads every session referenced by a `ChildStart` on a loaded session's projected path,
/// level by level; `visited` stops cycles.
async fn load_descendants(
    store: &dyn SessionStore,
    sessions: &SessionTable,
    root: &SessionIndex,
) -> Vec<Descendant> {
    let mut visited: HashSet<String> = HashSet::from([root.session.session_id.clone()]);
    let mut descendants: Vec<Descendant> = Vec::new();
    let mut frontier = child_refs(root, None, &mut visited);
    while !frontier.is_empty() {
        let level = join_all(std::mem::take(&mut frontier).into_iter().map(
            |(child, parent, job_path, inherited)| async move {
                let loaded = LoadedSession::load(
                    store,
                    sessions,
                    &child.child_path,
                    Some(&child.child_session_id),
                    job_path,
                    inherited,
                )
                .await;
                (child, parent, loaded)
            },
        ))
        .await;
        for (child, parent, loaded) in level {
            let loaded = match loaded {
                Ok(loaded) => loaded,
                Err(err) => {
                    warn!(
                        %err,
                        path = %child.child_path.display(),
                        "child session unreadable; skipping its file changes"
                    );
                    continue;
                }
            };
            let index = index_session(loaded, None);
            frontier.extend(child_refs(&index, Some(descendants.len()), &mut visited));
            descendants.push(Descendant {
                index,
                parent,
                child_start: child.entry,
                spawn_call: child.call_id.map(|call| (child.owner_session_id, call)),
            });
        }
    }
    descendants
}

type Frontier = Vec<(ChildRefInfo, Option<usize>, Vec<String>, bool)>;

fn child_refs(parent: &SessionIndex, at: Option<usize>, visited: &mut HashSet<String>) -> Frontier {
    let mut frontier = Vec::new();
    for child in &parent.children {
        if !visited.insert(child.child_session_id.clone()) {
            continue;
        }
        let mut job_path = parent.session.job_path.clone();
        job_path.push(child.job_id.clone());
        let inherited = parent.session.inherited_from_fork
            || child.owner_session_id != parent.session.session_id;
        frontier.push((
            ChildRefInfo {
                owner_session_id: child.owner_session_id.clone(),
                job_id: child.job_id.clone(),
                child_session_id: child.child_session_id.clone(),
                child_path: child.child_path.clone(),
                entry: child.entry,
                call_id: child.call_id.clone(),
            },
            at,
            job_path,
            inherited,
        ));
    }
    frontier
}

fn run_entry_indices(
    entries: &[SeqEntry],
    projected_path: &[usize],
    run_id: &str,
) -> Option<HashSet<usize>> {
    let start_pos = projected_path.iter().position(
        |&idx| matches!(&entries[idx].entry, Entry::RunStart { run_id: id, .. } if id == run_id),
    )?;
    let mut set = HashSet::new();
    for &idx in &projected_path[start_pos + 1..] {
        match &entries[idx].entry {
            Entry::RunStart { .. } => break,
            Entry::RunEnd { run_id: id, .. } if id == run_id => break,
            _ => {
                set.insert(idx);
            }
        }
    }
    Some(set)
}

/// Extracts single-source file changes strictly along `indexed.projected_path`:
/// - non-script, non-`wait` `ToolResult`s and non-`wait` `NestedToolCall`s, by owning call
///   (or by position when `by_position`)
/// - `JobEnd.files` for non-script `JobStart`s whose root call id is in `owned_calls`
/// - non-`job_result` custom messages and `FileRestore` entries inside `selected`
fn extract_session_changes(
    indexed: &SessionIndex,
    selected: &HashSet<usize>,
    owned_calls: &HashSet<String>,
    by_position: bool,
    out: &mut Vec<AttributedChange>,
) {
    let session = &indexed.session;
    let entries = session.entries.entries();
    let included = |idx: usize, call: &str| {
        if by_position {
            selected.contains(&idx)
        } else {
            owned_calls.contains(root_call_id(call))
        }
    };
    let mut current_run: Option<&str> = None;
    for &idx in &indexed.projected_path {
        let rolling = current_run.map(str::to_owned);
        let call_run = |call: &str| {
            indexed
                .call_run
                .get(root_call_id(call))
                .cloned()
                .flatten()
                .or_else(|| rolling.clone())
        };
        let mut push = |changes: Vec<FileChange>, run_id: Option<String>, call_id: Option<&str>| {
            out.extend(changes.into_iter().map(|change| AttributedChange {
                change,
                session_id: session.session_id.clone(),
                session_path: session.path.clone(),
                job_path: session.job_path.clone(),
                run_id: run_id.clone(),
                call_id: call_id.map(str::to_owned),
            }));
        };
        let changes_in = |records: Vec<crate::tools::FileRecord>| -> Vec<FileChange> {
            records
                .into_iter()
                .filter_map(|record| record.change)
                .collect()
        };
        match &entries[idx].entry {
            Entry::RunStart { run_id, .. } => current_run = Some(run_id),
            Entry::RunEnd { run_id, .. } if current_run == Some(run_id.as_str()) => {
                current_run = None;
            }
            Entry::Message {
                message: AgentMessage::Llm(Message::ToolResult(result)),
                ..
            } => {
                let call = result.tool_call_id.as_str();
                if result.tool_name != "wait"
                    && !indexed.script_calls.contains(call)
                    && included(idx, call)
                {
                    push(changes_in(file_records(result)), call_run(call), Some(call));
                }
            }
            Entry::Message {
                message: AgentMessage::Custom(custom),
                ..
            } if custom.custom_type != JOB_RESULT && selected.contains(&idx) => {
                push(
                    changes_in(file_records_in(custom.details.as_ref())),
                    rolling,
                    None,
                );
            }
            Entry::CustomMessage {
                custom_type,
                details,
                ..
            } if custom_type != JOB_RESULT && selected.contains(&idx) => {
                push(changes_in(file_records_in(details.as_ref())), rolling, None);
            }
            Entry::NestedToolCall {
                root_call_id: root,
                call_id,
                name,
                details,
                ..
            } if name != "wait" && included(idx, root) => {
                push(
                    changes_in(file_records_in(details.as_ref())),
                    call_run(root),
                    Some(call_id),
                );
            }
            Entry::JobEnd { job_id, files, .. } if !files.is_empty() => {
                let row = job_id.split('/').next().unwrap_or(job_id.as_str());
                if let Some(call) = indexed.command_jobs.get(row)
                    && owned_calls.contains(root_call_id(call))
                {
                    push(changes_in(files.clone()), call_run(call), Some(call));
                }
            }
            Entry::FileRestore { changes, .. } if selected.contains(&idx) => {
                push(changes.clone(), rolling, None);
            }
            _ => {}
        }
    }
}

/// Net change per file over `changes` (already in write order), with each end read from the
/// store of the session that recorded it.
async fn squash_tree_changes(changes: &[AttributedChange]) -> Vec<SquashedTreeChange> {
    let folded = fold_changes(changes, |item| &item.change);
    let stored = |blob: &Option<SnapshotBlob>, item: &AttributedChange| {
        blob.clone().map(|blob| StoredBlob {
            blob,
            session_path: item.session_path.clone(),
        })
    };
    let mut squashed: Vec<SquashedTreeChange> = folded
        .iter()
        .map(|file| {
            let (first, last) = (file.first, file.last);
            SquashedTreeChange {
                path: last.change.path.clone(),
                key: last.change.key.clone(),
                url: last.change.url.clone(),
                created: first.change.created,
                deleted: last.change.deleted,
                before: stored(&first.change.before, first),
                after: stored(&last.change.after, last),
                mutations: file.mutations,
                discontinuous: file.discontinuous,
                diff: (file.mutations == 1)
                    .then(|| first.change.diff.clone())
                    .flatten(),
            }
        })
        .collect();
    let jobs: Vec<RediffJob> = folded
        .iter()
        .enumerate()
        .filter_map(|(index, file)| {
            RediffJob::for_squashed(
                index,
                file.mutations,
                (
                    &file.first.change,
                    &SnapshotStore::for_session(&file.first.session_path),
                ),
                (
                    &file.last.change,
                    &SnapshotStore::for_session(&file.last.session_path),
                ),
            )
        })
        .collect();
    for (index, diff) in rediff_jobs(jobs).await {
        squashed[index].diff = diff;
    }
    squashed
}
