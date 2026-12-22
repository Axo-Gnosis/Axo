//! Session handoff across backends and models: an unused session is replaced, any other is
//! copied, and an external driver is seeded from a checkpoint appended to the copy.

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

use axo_agent::AgentMessage;
use axo_ai::{Message, ThinkingLevel};
use axo_macros::expose;
use indexmap::IndexMap;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use super::driver::ActiveModel;
use super::fork::close_open_run;
use super::modes::ModeModel;
use super::{LOCAL_DIR, Selection, Session, SessionHooks, SessionSetup, journal};
use crate::compaction::{Checkpoint, Limits, TokenScale, plan_compaction};
use crate::config::SummaryRequest;
use crate::context::conversation::{lowered, serialize};
use crate::error::Error;
use crate::store::{CompactionReason, Entry, EntryId, Header, Projection, SeqEntry, project};

/// Verbatim tail a driver is seeded with when there is no summary.
const EXCERPT_TOKENS: u64 = 48_000;
const HISTORY_FILE: &str = "handoff-history.md";
const HISTORY_POINTER: &str = "This conversation was handed off from another model. Its full earlier transcript (tool output is truncated) is saved at local://handoff-history.md; read or grep it when an earlier detail is missing here.";

/// Options for [`Session::handoff`].
#[derive(Debug, Clone)]
pub struct HandoffRequest {
    /// Target model selector (`provider/model`, `driver/model`, `@role`, or suffixes).
    pub model: String,
    /// Optional explicit thinking level overriding any selector suffix.
    pub thinking: Option<ThinkingLevel>,
    /// Optional mode the new session runs in. Leaving it restores the selection this session
    /// had before the mode, which [`super::ResultAccepted`] or
    /// [`super::SessionEvent::SelectionKept`] reports when it is on another backend.
    pub mode: Option<String>,
}

/// Result of [`Session::handoff`].
pub struct HandoffResult {
    pub session: Session,
    pub outcome: HandoffOutcome,
}

/// What the new session's model starts with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub enum HandoffOutcome {
    /// The source was never used: nothing was copied and its file is removed.
    EmptySwap,
    /// The conversation as it stood in the source.
    FullHistory,
    /// A model-written summary and the recent messages.
    Summarized,
    /// The recent messages only: the conversation is short, or summarizing it failed.
    Excerpt,
}

#[expose(block = SESSION_HANDOFF, object = "session")]
impl Session {
    /// Continues this conversation in a new session on `request.model`, on any backend.
    ///
    /// - **Unused source** (nothing but setup entries anywhere in its journal, abandoned
    ///   branches included): the new session starts empty, the source's external
    ///   conversations are deleted best-effort, and its file is removed.
    /// - **Native target:** the active branch is copied losslessly with its side files.
    /// - **Driver target:** the same copy plus a `handoff` checkpoint, written by the source's
    ///   backend, which seeds the driver through `DriverInitContext::compacted_context`. The
    ///   copied branch is also rendered to `local://handoff-history.md`.
    ///
    /// The source session is left open for the host to close; nothing is removed before the
    /// new session has started.
    #[ext(skip = "lifecycle belongs to the host")]
    pub async fn handoff(&self, request: HandoffRequest) -> Result<HandoffResult, Error> {
        if let Some(name) = &request.mode
            && self.hooks.catalog_mode(name).is_none()
        {
            return Err(Error::ModeNotFound(name.clone()));
        }
        let choice = self.hooks.resolve_target(&request.model)?;
        let model = choice.target.ok_or_else(|| {
            Error::InvalidInput(format!(
                "Handoff target \"{}\" must name a model",
                request.model
            ))
        })?;
        // The source's level belongs to its model; only a requested one carries over.
        let base = Selection {
            thinking: None,
            ..self.hooks.selection()
        };
        let tier = choice.tier.filter(|_| model.as_registry().is_some());
        let thinking = request.thinking.or(choice.thinking);
        let target = self
            .hooks
            .target_selection(&base, model.clone(), thinking, tier);

        if self.hooks.is_unused() {
            let session = self
                .start_handoff(&request, target, None, Vec::new(), None)
                .await?;
            self.remove_unused().await;
            return Ok(HandoffResult {
                session,
                outcome: HandoffOutcome::EmptySwap,
            });
        }

        let path: Vec<Arc<Entry>> = {
            let view = self.hooks.journal.view();
            let path = view.projection.path();
            path.iter()
                .map(|&at| view.entries[at].entry.clone())
                .collect()
        };
        let leaf = path.last().and_then(|entry| entry.id()).map(entry_id);
        let mut entries = relinked(&path, |entry| !matches!(entry, Entry::DriverState { .. }));
        if let Some(entry) = close_open_run(&entries, Some(&model), "handoff") {
            entries.push(next(&entries, entry));
        }
        let checkpoint = match &model {
            ActiveModel::Registry(_) => None,
            ActiveModel::Driver(_) => self.hooks.handoff_checkpoint(&entries, &model).await?,
        };
        let outcome = checkpoint
            .as_ref()
            .map_or(HandoffOutcome::FullHistory, |(_, outcome)| *outcome);
        let session = self
            .start_handoff(
                &request,
                target,
                leaf,
                entries,
                checkpoint.map(|(checkpoint, _)| checkpoint),
            )
            .await?;
        Ok(HandoffResult { session, outcome })
    }

    /// Creates the new session's journal from `entries` and `checkpoint`, starts it on
    /// `target` and enters the requested mode.
    async fn start_handoff(
        &self,
        request: &HandoffRequest,
        target: Selection,
        leaf: Option<EntryId>,
        entries: Vec<SeqEntry>,
        checkpoint: Option<HandoffCheckpoint>,
    ) -> Result<Session, Error> {
        let backend = target
            .model
            .as_ref()
            .map(ActiveModel::backend)
            .unwrap_or_default();
        let driver_factory = backend
            .driver_id()
            .map(|driver| self.inherited.drivers.require(driver))
            .transpose()?;
        let parent = (!entries.is_empty()).then(|| self.hooks.path.clone());
        let mut header = Header::new(self.hooks.inherited.cwd.clone(), parent, leaf);
        header.backend = backend.clone();
        let session_id = header.id.clone();
        let mut writer = self.inherited.store.create(header).await?;
        let side_dir = writer.path().with_extension("");
        if !entries.is_empty() {
            self.copy_side_files(&side_dir, entries.iter().map(|seq| &*seq.entry))
                .await;
            if backend.driver_id().is_some() {
                write_history(&side_dir, &entries).await?;
            }
        }
        let mut written = Vec::with_capacity(entries.len() + 1);
        for seq in entries {
            written.push(writer.append(Arc::unwrap_or_clone(seq.entry)).await?);
        }
        if let Some(checkpoint) = checkpoint {
            let entry = checkpoint.into_entry(writer.path());
            written.push(writer.append(entry).await?);
        }
        let projection = if written.is_empty() {
            Projection::default()
        } else {
            project(&written, None)
        };
        let mut inherited = (*self.inherited).clone();
        inherited.agent = self.agent();
        let layers = self.hooks.registrations().clone();
        let session = Session::start(SessionSetup {
            inherited: Arc::new(inherited),
            layers,
            merged: None,
            backend,
            driver_factory,
            driver_resume: None,
            model: target.model,
            thinking: target.thinking,
            tier: target.tier,
            session_id,
            writer,
            entries: written,
            projection,
            recovery: None,
            link: None,
        })
        .await?;
        if let Some(name) = &request.mode {
            let spec = session
                .hooks
                .catalog_mode(name)
                .ok_or_else(|| Error::ModeNotFound(name.clone()))?;
            let restore = self.hooks.handoff_restore(name);
            session
                .hooks
                .select_mode(Some(spec), None, ModeModel::HandedOff(restore))
                .await?;
        }
        Ok(session)
    }

    /// Deletes a replaced session's external conversations and its files, best-effort. A
    /// session used since it was checked is kept.
    async fn remove_unused(&self) {
        if !self.hooks.is_unused() {
            tracing::warn!(path = %self.hooks.path.display(), "session was used during its handoff; keeping it");
            return;
        }
        let states: IndexMap<String, Value> = self
            .hooks
            .journal
            .view()
            .entries
            .iter()
            .filter_map(|seq| match &*seq.entry {
                Entry::DriverState { driver, state, .. } => Some((driver.clone(), state.clone())),
                _ => None,
            })
            .collect();
        for (driver, state) in states {
            let deleted = match self.inherited.drivers.require(&driver) {
                Ok(factory) => factory.delete_session(state).await,
                Err(error) => Err(error),
            };
            if let Err(error) = deleted {
                tracing::warn!(driver, %error, "handoff could not delete the external session");
            }
        }
        let path = &self.hooks.path;
        if let Err(error) = tokio::fs::remove_file(path).await
            && error.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(path = %path.display(), %error, "handoff could not remove the unused session");
        }
        let dir = path.with_extension("");
        if let Err(error) = tokio::fs::remove_dir(&dir).await
            && !matches!(
                error.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::DirectoryNotEmpty
            )
        {
            tracing::warn!(path = %dir.display(), %error, "handoff could not remove the unused session's files");
        }
    }
}

/// A checkpoint that still needs the path of the journal it goes into.
struct HandoffCheckpoint {
    compaction: crate::compaction::PreparedCompaction,
    checkpoint: Checkpoint,
}

impl HandoffCheckpoint {
    fn into_entry(self, session: &Path) -> Entry {
        self.compaction.into_entry(session, self.checkpoint)
    }
}

impl SessionHooks {
    /// Whether the whole journal, abandoned branches included, holds only the setup a new
    /// session writes on its own.
    fn is_unused(&self) -> bool {
        self.journal.view().entries.iter().all(|seq| {
            matches!(
                &*seq.entry,
                Entry::Message {
                    message: AgentMessage::Llm(Message::System(_)),
                    ..
                } | Entry::ModelChange { .. }
                    | Entry::ThinkingLevelChange { .. }
                    | Entry::ServiceTierChange { .. }
                    | Entry::AgentChange { .. }
                    | Entry::ModeChange { .. }
                    | Entry::DriverState { .. }
                    | Entry::Usage { .. }
                    | Entry::Leaf { .. }
            )
        })
    }

    /// The checkpoint that seeds `target` with the copied `entries`: a summary written by
    /// this session's backend plus the recent tail, or only the tail. `None` when the copy
    /// holds no message to seed from.
    async fn handoff_checkpoint(
        &self,
        entries: &[SeqEntry],
        target: &ActiveModel,
    ) -> Result<Option<(HandoffCheckpoint, HandoffOutcome)>, Error> {
        let projection = project(entries, None);
        let limits = self.driver_limits(target.context_window())?;
        let taken: HashSet<&str> = entries.iter().filter_map(|seq| seq.entry.id()).collect();
        let id = EntryId::generate(|id| taken.contains(id));
        let Some(compaction) = plan_compaction(&projection, entries, &limits, id.clone()) else {
            return Ok(None);
        };
        let generated = if compaction.summary.is_empty() {
            None
        } else {
            self.handoff_summary(&compaction.summary, limits, TokenScale::of(&projection))
                .await
        };
        let (compaction, text, usage, outcome) = match generated {
            Some(generated) => (
                compaction,
                generated.text,
                Some(generated.usage),
                HandoffOutcome::Summarized,
            ),
            None => {
                let tail = Limits {
                    keep_recent: EXCERPT_TOKENS.min(limits.trigger / 2),
                    ..limits
                };
                let Some(excerpt) = plan_compaction(&projection, entries, &tail, id.clone()) else {
                    return Ok(None);
                };
                let mut text = excerpt
                    .summary
                    .previous_summary
                    .as_ref()
                    .map(|summary| format!("{summary}\n\n"))
                    .unwrap_or_default();
                text.push_str(if excerpt.summary.is_empty() {
                    "The conversation continues verbatim below."
                } else {
                    "Earlier messages could not be summarized; only the most recent follow."
                });
                (excerpt, text, None, HandoffOutcome::Excerpt)
            }
        };
        let mut base = journal::base_with_id(id);
        base.parent_id = entries.last().and_then(|seq| seq.entry.id()).map(entry_id);
        let checkpoint = Checkpoint {
            base,
            text: format!("{text}\n\n{HISTORY_POINTER}"),
            usage,
            reason: CompactionReason::Handoff,
            focus: None,
            system: None,
        };
        Ok(Some((
            HandoffCheckpoint {
                compaction,
                checkpoint,
            },
            outcome,
        )))
    }

    async fn handoff_summary(
        &self,
        input: &crate::compaction::summary::SummaryInput,
        limits: Limits,
        scale: TokenScale,
    ) -> Option<crate::compaction::summary::GeneratedSummary> {
        let cancel = CancellationToken::new();
        let summarized = self
            .summarize(limits, scale, "handoff", false, async |context| {
                crate::compaction::summary::generate(
                    &context,
                    input,
                    SummaryRequest::Separate,
                    None,
                    &cancel,
                )
                .await
            })
            .await;
        match summarized {
            Ok(Ok((generated, _))) => Some(generated),
            Ok(Err((error, _))) | Err(error) => {
                tracing::warn!(%error, "handoff could not summarize the conversation");
                None
            }
        }
    }
}

fn entry_id(id: &str) -> EntryId {
    EntryId(id.to_owned())
}

/// `entry` positioned after `entries`.
fn next(entries: &[SeqEntry], entry: Entry) -> SeqEntry {
    SeqEntry {
        seq: entries.len() as u64,
        entry: Arc::new(entry),
    }
}

/// The entries of `path` that `keep` accepts, as an unbroken branch with their own ids.
fn relinked(path: &[Arc<Entry>], keep: impl Fn(&Entry) -> bool) -> Vec<SeqEntry> {
    let mut entries: Vec<SeqEntry> = Vec::with_capacity(path.len() + 2);
    let mut parent = None;
    for entry in path.iter().filter(|entry| keep(entry)) {
        let mut entry = (**entry).clone();
        if let Some(base) = entry.base_mut() {
            base.parent_id = parent;
        }
        parent = entry.id().map(entry_id);
        entries.push(next(&entries, entry));
    }
    entries
}

/// Renders the whole copied branch, checkpoints ignored, where the agent can read it.
async fn write_history(side_dir: &Path, entries: &[SeqEntry]) -> Result<(), Error> {
    let path: Vec<Arc<Entry>> = entries.iter().map(|seq| seq.entry.clone()).collect();
    let whole = relinked(&path, |entry| !matches!(entry, Entry::Compaction { .. }));
    let messages = project(&whole, None).messages;
    let text = format!(
        "# Previous Chat Transcript\n\n{}\n",
        serialize(&lowered(&messages))
    );
    let dir = side_dir.join(LOCAL_DIR);
    let file = dir.join(HISTORY_FILE);
    let io = |path: &Path| {
        let path = path.to_path_buf();
        |source| Error::Io { path, source }
    };
    tokio::fs::create_dir_all(&dir).await.map_err(io(&dir))?;
    tokio::fs::write(&file, text).await.map_err(io(&file))
}
