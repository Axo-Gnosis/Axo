//! Shared seeding and history helpers for in-place backend switches and fallback forks.

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

use axo_agent::AgentMessage;
use axo_ai::Message;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use super::{LOCAL_DIR, SessionHooks, journal};
use crate::compaction::{Checkpoint, Limits, PreparedCompaction, TokenScale, plan_compaction};
use crate::config::SummaryRequest;
use crate::context::conversation::{lowered, serialize};
use crate::error::Error;
use crate::store::{CompactionReason, Entry, EntryId, Projection, SeqEntry, project};

/// Verbatim tail a fresh external driver is seeded with when there is no summary.
const EXCERPT_TOKENS: u64 = 48_000;

pub(super) const SWITCH_HISTORY_FILE: &str = "switch-history.md";
pub(super) const SWITCH_HISTORY_POINTER: &str = "This conversation switched from another model backend. Its full earlier transcript (tool output is truncated) is saved at local://switch-history.md; read or grep it when an earlier detail is missing here.";

pub(super) const FORK_HISTORY_FILE: &str = "fork-history.md";
pub(super) const FORK_HISTORY_POINTER: &str = "This session was forked into a fresh external conversation from an earlier point in another chat. Its full transcript up to the fork point (tool output is truncated) is saved at local://fork-history.md; read or grep it when an earlier detail is missing here.";

/// What a fresh external driver conversation was seeded with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SeedOutcome {
    /// A model-written summary and the recent messages.
    Summarized,
    /// The recent messages only: the conversation is short, or summarizing it failed.
    Excerpt,
}

/// A prepared checkpoint that still needs the journal path it goes into.
pub(super) struct SeedCheckpoint {
    compaction: PreparedCompaction,
    checkpoint: Checkpoint,
}

impl SeedCheckpoint {
    pub(super) fn into_entry(self, session: &Path) -> Entry {
        self.compaction.into_entry(session, self.checkpoint)
    }
}

/// Formats the latest checkpoint summary and kept pre-compaction turns from `projection`
/// for `DriverInitContext::compacted_context`. Returns `None` when the branch does not
/// start with an `Entry::Compaction`.
pub(super) fn compacted_context(projection: &Projection, entries: &[SeqEntry]) -> Option<String> {
    let checkpoint = projection.sources.first()?;
    let Entry::Compaction { summary, .. } = &*entries[checkpoint.entry_index].entry else {
        return None;
    };
    let mut out = format!("<compaction-summary>\n{summary}\n</compaction-summary>");
    let kept = serialize(&lowered(&projection.messages[checkpoint.messages.end..]));
    if !kept.trim().is_empty() {
        out.push_str(&format!(
            "\n\n<recent-history-before-compaction>\n{kept}\n</recent-history-before-compaction>"
        ));
    }
    Some(out)
}

/// Formats the active branch's conversation history for seeding a fresh external conversation
/// when an external session could not be resumed. Uses [`compacted_context`] when the branch
/// starts with a compaction checkpoint, otherwise serializes the active branch's messages.
pub(super) fn history_seed(projection: &Projection, entries: &[SeqEntry]) -> Option<String> {
    if let Some(compacted) = compacted_context(projection, entries) {
        return Some(compacted);
    }
    let lowered_msgs = lowered(&projection.messages);
    let body = serialize(&lowered_msgs);
    if body.trim().is_empty() {
        return None;
    }
    Some(format!(
        "<conversation-history>\n{body}\n</conversation-history>\n\nThe previous external conversation could not be resumed, so this session was started fresh with the prior conversation history above. Continue naturally from the latest message."
    ))
}

/// Previews the exact text [`compacted_context`] will return once `checkpoint` is appended
/// after `entries`, without mutating the journal.
pub(super) fn preview_compacted_context(
    entries: &[SeqEntry],
    checkpoint: &Entry,
) -> Option<String> {
    let mut combined = Vec::with_capacity(entries.len() + 1);
    combined.extend_from_slice(entries);
    combined.push(next(entries, checkpoint.clone()));
    let projection = project(&combined, None);
    compacted_context(&projection, &combined)
}

fn entry_id(id: &str) -> EntryId {
    EntryId(id.to_owned())
}

/// `entry` positioned after `entries`.
pub(super) fn next(entries: &[SeqEntry], entry: Entry) -> SeqEntry {
    SeqEntry {
        seq: entries.len() as u64,
        entry: Arc::new(entry),
    }
}

/// The entries of `path` that `keep` accepts, as an unbroken branch with their own ids.
pub(super) fn relinked(path: &[Arc<Entry>], keep: impl Fn(&Entry) -> bool) -> Vec<SeqEntry> {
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

/// Whether `entries` contains any non-system conversation message or summary checkpoint.
pub(super) fn has_conversation_messages(entries: &[SeqEntry]) -> bool {
    entries.iter().any(|seq| {
        matches!(
            &*seq.entry,
            Entry::Message {
                message,
                ..
            } if !matches!(message, AgentMessage::Llm(Message::System(_)))
        ) || matches!(
            &*seq.entry,
            Entry::CustomMessage { .. } | Entry::Compaction { .. } | Entry::BranchSummary { .. }
        )
    })
}

/// Renders the whole branch, checkpoints ignored, to `local://<filename>`.
pub(super) async fn write_history(
    side_dir: &Path,
    entries: &[SeqEntry],
    filename: &str,
) -> Result<(), Error> {
    let path: Vec<Arc<Entry>> = entries.iter().map(|seq| seq.entry.clone()).collect();
    let whole = relinked(&path, |entry| !matches!(entry, Entry::Compaction { .. }));
    let messages = project(&whole, None).messages;
    let text = format!(
        "# Previous Chat Transcript\n\n{}\n",
        serialize(&lowered(&messages))
    );
    let dir = side_dir.join(LOCAL_DIR);
    let file = dir.join(filename);
    let io = |path: &Path| {
        let path = path.to_path_buf();
        |source| Error::Io { path, source }
    };
    tokio::fs::create_dir_all(&dir).await.map_err(io(&dir))?;
    tokio::fs::write(&file, text).await.map_err(io(&file))
}

/// Collects deduplicated `(driver, state)` entries matching `driver_filter`.
pub(super) fn collect_driver_states(
    entries: &[SeqEntry],
    driver_filter: Option<&str>,
) -> Vec<(String, Value)> {
    let mut seen = HashSet::new();
    let mut states = Vec::new();
    for seq in entries {
        if let Entry::DriverState { driver, state, .. } = &*seq.entry {
            if driver_filter.is_some_and(|filter| filter != driver.as_str()) {
                continue;
            }
            let key = (
                driver.clone(),
                serde_json::to_string(state).unwrap_or_default(),
            );
            if seen.insert(key) {
                states.push((driver.clone(), state.clone()));
            }
        }
    }
    states
}

impl SessionHooks {
    pub(super) fn history_seed_for_driver(&self) -> Option<String> {
        let view = self.journal.view();
        history_seed(&view.projection, &view.entries)
    }

    /// Builds a checkpoint that seeds a target backend with `context_window` from `entries`:
    /// a summary written by this session's current backend plus the recent tail, or only the tail.
    /// Returns `None` when `entries` holds no message to seed from.
    pub(super) async fn seed_checkpoint(
        &self,
        entries: &[SeqEntry],
        context_window: Option<u64>,
        reason: CompactionReason,
        history_pointer: &str,
        cancel: &CancellationToken,
    ) -> Result<Option<(SeedCheckpoint, SeedOutcome)>, Error> {
        self.check_live(cancel)?;
        let projection = project(entries, None);
        let limits = self.driver_limits(context_window)?;
        let taken: HashSet<&str> = entries.iter().filter_map(|seq| seq.entry.id()).collect();
        let id = EntryId::generate(|id| taken.contains(id));
        let Some(compaction) = plan_compaction(&projection, entries, &limits, id.clone()) else {
            return Ok(None);
        };
        let label = match reason {
            CompactionReason::Fork => "fork",
            _ => "backend_switch",
        };
        let generated = if compaction.summary.is_empty() {
            None
        } else {
            self.seed_summary(
                &compaction.summary,
                limits,
                TokenScale::of(&projection),
                label,
                cancel,
            )
            .await?
        };
        self.check_live(cancel)?;
        let (compaction, text, usage, outcome) = match generated {
            Some(generated) => (
                compaction,
                generated.text,
                Some(generated.usage),
                SeedOutcome::Summarized,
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
                (excerpt, text, None, SeedOutcome::Excerpt)
            }
        };
        let mut base = journal::base_with_id(id);
        base.parent_id = entries.last().and_then(|seq| seq.entry.id()).map(entry_id);
        let checkpoint = Checkpoint {
            base,
            text: format!("{text}\n\n{history_pointer}"),
            usage,
            reason,
            focus: None,
            system: None,
        };
        Ok(Some((
            SeedCheckpoint {
                compaction,
                checkpoint,
            },
            outcome,
        )))
    }

    async fn seed_summary(
        &self,
        input: &crate::compaction::summary::SummaryInput,
        limits: Limits,
        scale: TokenScale,
        label: &str,
        cancel: &CancellationToken,
    ) -> Result<Option<crate::compaction::summary::GeneratedSummary>, Error> {
        let summarized = self
            .summarize(limits, scale, label, false, async |context| {
                crate::compaction::summary::generate(
                    &context,
                    input,
                    SummaryRequest::Separate,
                    None,
                    cancel,
                )
                .await
            })
            .await;
        if cancel.is_cancelled() || self.shutdown.load(std::sync::atomic::Ordering::Acquire) {
            return Err(Error::MaintenanceAborted);
        }
        match summarized {
            Ok(Ok((generated, _))) => Ok(Some(generated)),
            Ok(Err((error, _))) | Err(error) => {
                tracing::warn!(%error, label, "could not summarize conversation for seeding");
                Ok(None)
            }
        }
    }

    /// Best-effort deletion of previously collected external driver states.
    pub(super) async fn retire_driver_states(&self, states: Vec<(String, Value)>) {
        for (driver, state) in states {
            let deleted = match self.inherited.drivers.require(&driver) {
                Ok(factory) => factory.delete_session(state).await,
                Err(error) => Err(error),
            };
            if let Err(error) = deleted {
                tracing::warn!(driver, %error, "could not delete superseded external session");
            }
        }
    }
}
