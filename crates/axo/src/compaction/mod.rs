//! Borrowed projection preparation; session owns reservations, I/O and durable commits.
pub(crate) mod elide;
pub(crate) mod summary;

use std::collections::{BTreeSet, HashSet};
use std::path::Path;

use axo_agent::AgentMessage;
use axo_ai::estimate::estimate_blocks_tokens;
use axo_ai::transcript::replay_system_message;
use axo_ai::{Message, Model, StopReason, SystemMessage, Usage};

use crate::session::{MODE_NOTICE, TOOL_CATALOG};
use crate::store::{CompactionReason, Entry, EntryBase, EntryId, Projection, SeqEntry};
use crate::tools::{FileAccess, message_file_records};
use crate::{CompactionSettings, Error};

/// What a clearing pass must achieve to commit.
#[derive(Debug, Clone, Copy)]
pub(crate) enum ClearGoal {
    /// The estimate after clearing is at most this.
    Below(u64),
    /// Clearing removes at least this many tokens.
    Remove(u64),
}
impl ClearGoal {
    pub(crate) fn met(self, before: u64, after: u64) -> bool {
        match self {
            Self::Below(target) => after <= target,
            Self::Remove(tokens) => before.saturating_sub(after) >= tokens,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    pub window: u64,
    pub reply: u64,
    pub reserve: u64,
    pub trigger: u64,
    /// Estimate above which clearing alone runs, below the summary trigger.
    pub clear_at: u64,
    pub keep_recent: u64,
}
impl Limits {
    /// Newest tool-result tokens clearing never touches.
    pub(crate) fn protect_window(&self) -> u64 {
        40_000.min(self.trigger / 4)
    }

    /// Margin clearing must reach below the summary trigger to stand in for a summary.
    pub(crate) fn headroom(&self) -> u64 {
        self.trigger / 5
    }

    /// Estimate a clearing pass must get under when the context is above the trigger (80% of trigger).
    pub(crate) fn clearing_target(&self) -> u64 {
        self.trigger - self.headroom()
    }

    /// Estimate a clearing pass must get under when the context is between `clear_at` and `trigger` (75% of `clear_at`).
    pub(crate) fn early_clearing_target(&self) -> u64 {
        self.clear_at - self.clear_at / 4
    }

    pub(crate) fn resolve(model: &Model, settings: &CompactionSettings) -> Result<Self, Error> {
        Self::resolve_for_window(model.context_window, model.max_tokens, settings)
    }

    pub(crate) fn resolve_for_window(
        context_window: u64,
        max_tokens: u64,
        settings: &CompactionSettings,
    ) -> Result<Self, Error> {
        let window = settings
            .max_context
            .map_or(context_window, |cap| cap.min(context_window));
        let reply = max_tokens.min(32768);
        if window == 0 || reply == 0 {
            return Err(Error::Compaction(
                "Context window, output limit and context cap must be positive".into(),
            ));
        }
        let reserve = settings
            .reserve_tokens
            .unwrap_or((reply + 4096).min(window / 4));
        if reserve >= window {
            return Err(Error::Compaction(
                "Compaction reserve must be smaller than the context window".into(),
            ));
        }
        let trigger = window - reserve;
        let clear_at = (window * 3 / 4).min(trigger);
        let keep_recent = settings
            .keep_recent_tokens
            .unwrap_or(20000.min(trigger / 4));
        if keep_recent >= trigger {
            return Err(Error::Compaction(
                "Compaction retained-tail budget must be smaller than the trigger".into(),
            ));
        }
        Ok(Self {
            window,
            reply,
            reserve,
            trigger,
            clear_at,
            keep_recent,
        })
    }
}

pub(crate) fn message_tokens(message: &AgentMessage) -> u64 {
    match message {
        AgentMessage::Llm(message) => axo_ai::estimate::estimate_message_tokens(message),
        AgentMessage::Custom(message) => estimate_blocks_tokens(&message.content),
    }
}
fn system(message: &AgentMessage) -> bool {
    matches!(message, AgentMessage::Llm(Message::System(_)))
}
fn real_user(message: &AgentMessage) -> bool {
    matches!(message, AgentMessage::Llm(Message::User(_)))
}
// Reconciled notices precede a reply inside a turn; every other custom message opens one.
fn notice(message: &AgentMessage) -> bool {
    matches!(message, AgentMessage::Custom(custom)
        if matches!(custom.custom_type.as_str(), MODE_NOTICE | TOOL_CATALOG))
}
fn turn_start(message: &AgentMessage) -> bool {
    real_user(message) || (matches!(message, AgentMessage::Custom(_)) && !notice(message))
}
fn cut_point(message: &AgentMessage) -> bool {
    turn_start(message)
        || notice(message)
        || matches!(message, AgentMessage::Llm(Message::Assistant(_)))
}
fn tokens(messages: &[AgentMessage]) -> u64 {
    messages.iter().map(message_tokens).sum()
}

/// Observed provider input-tokens-per-local-estimate ratio from the path's latest
/// calibrated reply, clamped to `[1.0, 2.0]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TokenScale {
    num: u64,
    den: u64,
}

impl TokenScale {
    pub(crate) const IDENTITY: Self = Self { num: 1, den: 1 };

    pub(crate) fn of(projection: &Projection) -> Self {
        let Some((num, den)) = projection.calibration() else {
            return Self::IDENTITY;
        };
        if den == 0 || num <= den {
            Self::IDENTITY
        } else if u128::from(num) > u128::from(den) * 2 {
            Self { num: 2, den: 1 }
        } else {
            Self { num, den }
        }
    }

    pub(crate) fn apply(self, tokens: u64) -> u64 {
        if self.num == self.den || tokens == 0 {
            return tokens;
        }
        let scaled = (u128::from(tokens) * u128::from(self.num)).div_ceil(u128::from(self.den));
        u64::try_from(scaled).unwrap_or(u64::MAX)
    }
}

fn last_measured(projection: &Projection) -> Option<(usize, u64)> {
    for (at, message) in projection.messages.iter().enumerate().rev() {
        if let AgentMessage::Llm(Message::Assistant(assistant)) = message {
            let usage = &assistant.usage;
            let measured = if usage.total_tokens > 0 {
                usage.total_tokens
            } else {
                usage
                    .input
                    .saturating_add(usage.output)
                    .saturating_add(usage.cache_read)
                    .saturating_add(usage.cache_write)
            };
            if measured > 0
                && !matches!(
                    assistant.stop_reason,
                    StopReason::Error | StopReason::Aborted
                )
            {
                return Some((at, measured));
            }
        }
    }
    None
}

/// Projection has already invalidated usage by source ordering. System patches
/// replay the current prompt without cloning the transcript or raw log.
pub(crate) fn estimate(projection: &Projection) -> u64 {
    let scale = TokenScale::of(projection);
    match last_measured(projection) {
        Some((at, measured)) => {
            measured.saturating_add(scale.apply(tokens(&projection.messages[at + 1..])))
        }
        None => scale.apply(estimate_messages(&projection.messages)),
    }
}

// Edits invalidate provider measurements, so clearing evaluates the actual
// candidate with the same replayed-system fallback used by projection estimates.
pub(crate) fn estimate_messages(messages: &[AgentMessage]) -> u64 {
    let prompt = replay_system_message(messages.iter().filter_map(|message| match message {
        AgentMessage::Llm(Message::System(value)) => Some(value),
        _ => None,
    }))
    .map_or(0, |value| {
        axo_ai::estimate::estimate_message_tokens(&Message::System(value))
    });
    prompt.saturating_add(
        messages
            .iter()
            .filter(|m| !system(m))
            .map(message_tokens)
            .sum(),
    )
}

pub(crate) fn validate_projection(
    projection: &Projection,
    before: u64,
    limits: &Limits,
    require_trigger: bool,
) -> Result<u64, Error> {
    let after = estimate(projection);
    if after >= before {
        return Err(Error::Compaction(
            "Compaction did not make the projected context smaller".into(),
        ));
    }
    if require_trigger
        && after
            .checked_add(limits.reserve)
            .is_none_or(|required| required > limits.window)
    {
        return Err(Error::Compaction(
            "Compaction remains above the context trigger".into(),
        ));
    }
    Ok(after)
}

const MAX_RENDERED_FILES: usize = 50;

#[derive(Debug, Default, Clone)]
pub(crate) struct FileLists {
    pub read: Vec<String>,
    pub modified: Vec<String>,
}
impl FileLists {
    pub(crate) fn render(&self) -> String {
        let mut out = String::new();
        for (tag, paths) in [
            ("read-files", &self.read),
            ("modified-files", &self.modified),
        ] {
            if !paths.is_empty() {
                out.push_str(&format!("\n\n<{tag}>\n"));
                let shown = paths.len().min(MAX_RENDERED_FILES);
                out.push_str(&paths[..shown].join("\n"));
                if paths.len() > shown {
                    out.push_str(&format!("\n... and {} more", paths.len() - shown));
                }
                out.push_str(&format!("\n</{tag}>"));
            }
        }
        out
    }
    pub(crate) fn details(&self) -> serde_json::Value {
        serde_json::json!({"readFiles": self.read, "modifiedFiles": self.modified})
    }
}

pub(crate) fn history_summary(text: &str, session: &Path, files: &FileLists) -> String {
    format!(
        "{text}\n\nSession history: {}\n{}",
        session.display(),
        files.render()
    )
}

pub(crate) fn file_lists<'a>(
    messages: impl Iterator<Item = &'a AgentMessage>,
    entries: impl Iterator<Item = &'a Entry>,
) -> FileLists {
    let mut read_direct = BTreeSet::new();
    let mut modified_direct = BTreeSet::new();
    let mut modified_observed = BTreeSet::new();
    for message in messages {
        for record in message_file_records(message) {
            if let Some(ledger) = record.ledger {
                match ledger.access {
                    FileAccess::Read => {
                        read_direct.insert(ledger.path);
                    }
                    FileAccess::Modify => {
                        modified_direct.insert(ledger.path);
                    }
                }
            }
            if let Some(change) = record.change {
                if change.source == crate::tools::ChangeSource::Observed {
                    modified_observed.insert(change.path);
                } else {
                    modified_direct.insert(change.path);
                }
            }
        }
    }
    let mut prior_read = Vec::new();
    let mut prior_modified = Vec::new();
    for entry in entries {
        let details = match entry {
            Entry::Compaction {
                details, from_hook, ..
            }
            | Entry::BranchSummary {
                details, from_hook, ..
            } if *from_hook != Some(true) => details.as_ref(),
            _ => None,
        };
        if let Some(details) = details {
            for (key, list) in [
                ("readFiles", &mut prior_read),
                ("modifiedFiles", &mut prior_modified),
            ] {
                if let Some(paths) = details.get(key).and_then(serde_json::Value::as_array) {
                    list.extend(
                        paths
                            .iter()
                            .filter_map(serde_json::Value::as_str)
                            .map(str::to_owned),
                    );
                }
            }
        }
    }

    // Order modified paths: direct tool edits first, then carried-over prior lists, then observed
    // bash mutations, so direct edits always win the top rendered slots across compactions.
    let mut modified_seen = BTreeSet::new();
    let mut modified = Vec::new();
    for path in modified_direct
        .into_iter()
        .chain(prior_modified)
        .chain(modified_observed)
    {
        if modified_seen.insert(path.clone()) {
            modified.push(path);
        }
    }

    let mut read_seen = BTreeSet::new();
    let mut read = Vec::new();
    for path in read_direct.into_iter().chain(prior_read) {
        if !modified_seen.contains(&path) && read_seen.insert(path.clone()) {
            read.push(path);
        }
    }
    FileLists { read, modified }
}

pub(crate) struct PreparedCompaction {
    pub summary: summary::SummaryInput,
    pub files: FileLists,
    pub first_kept_entry_id: EntryId,
    pub preserved_user_ids: Vec<EntryId>,
    pub tokens_before: u64,
}

impl PreparedCompaction {
    /// The checkpoint entry holding `text` as its summary. `session` is the file that keeps
    /// the full history.
    pub(crate) fn into_entry(self, session: &Path, checkpoint: Checkpoint) -> Entry {
        Entry::Compaction {
            base: checkpoint.base,
            summary: history_summary(&checkpoint.text, session, &self.files),
            first_kept_entry_id: self.first_kept_entry_id,
            preserved_user_ids: self.preserved_user_ids,
            tokens_before: self.tokens_before,
            details: Some(self.files.details()),
            usage: checkpoint.usage,
            from_hook: None,
            reason: Some(checkpoint.reason),
            focus: checkpoint.focus,
            system_message: checkpoint.system,
        }
    }
}

/// What a [`PreparedCompaction`] still needs to become an entry.
pub(crate) struct Checkpoint {
    pub base: EntryBase,
    pub text: String,
    pub usage: Option<Usage>,
    pub reason: CompactionReason,
    pub focus: Option<String>,
    pub system: Option<SystemMessage>,
}

/// Prepares a checkpoint that replaces some history, or fails with nothing to compact.
pub(crate) fn prepare_compaction(
    projection: &Projection,
    entries: &[SeqEntry],
    limits: &Limits,
    checkpoint_id: EntryId,
) -> Result<PreparedCompaction, Error> {
    plan_compaction(projection, entries, limits, checkpoint_id)
        .filter(|prepared| !prepared.summary.is_empty())
        .ok_or_else(|| Error::Compaction("Nothing to compact".into()))
}

/// Splits the context into what a checkpoint summarizes and the recent tail it keeps. The
/// summary input is empty when everything fits in the tail; `None` without a message to
/// cut at.
pub(crate) fn plan_compaction(
    projection: &Projection,
    entries: &[SeqEntry],
    limits: &Limits,
    checkpoint_id: EntryId,
) -> Option<PreparedCompaction> {
    let sources = &projection.sources;
    let messages = |at: usize| &projection.messages[sources[at].messages.clone()];
    let entry = |at: usize| &*entries[sources[at].entry_index].entry;
    let previous = (0..sources.len())
        .find(|&at| matches!(entry(at), Entry::Compaction { .. }) && !messages(at).is_empty());
    let start = previous.map_or(0, |at| at + 1);
    let previous_summary = previous.and_then(|at| match entry(at) {
        Entry::Compaction { summary, .. } => Some(summary.clone()),
        _ => None,
    });
    let carried: HashSet<&str> = previous
        .and_then(|at| match entry(at) {
            Entry::Compaction {
                preserved_user_ids, ..
            } => Some(preserved_user_ids.iter().map(EntryId::as_str).collect()),
            _ => None,
        })
        .unwrap_or_default();
    let is_carried = |at: usize| entry(at).id().is_some_and(|id| carried.contains(id));
    let cuts: Vec<usize> = (start..sources.len())
        .filter(|&at| {
            !is_carried(at)
                && !matches!(entry(at), Entry::Compaction { .. })
                && messages(at).iter().any(cut_point)
        })
        .collect();
    let &first = cuts.first()?;
    let scale = TokenScale::of(projection);
    let mut cut = first;
    let mut accumulated = 0u64;
    let mut exceeded = false;
    for at in (start..sources.len()).rev() {
        let count = scale.apply(tokens(messages(at)));
        if count == 0 || is_carried(at) {
            continue;
        }
        accumulated = accumulated.saturating_add(count);
        if accumulated >= limits.keep_recent {
            exceeded = true;
            cut = cuts
                .iter()
                .copied()
                .find(|candidate| *candidate >= at)
                .unwrap_or(*cuts.last().unwrap());
            break;
        }
    }
    // pi's closed recovery omission suffix, never arbitrary metadata after input.
    let intrinsic = |at: usize| {
        matches!(
            entry(at),
            Entry::Message { .. }
                | Entry::CustomMessage { .. }
                | Entry::BranchSummary { .. }
                | Entry::Compaction { .. }
        )
    };
    let omitted: HashSet<&str> = (cut + 1..sources.len())
        .filter(|&at| intrinsic(at) && messages(at).is_empty())
        .filter_map(|at| entry(at).id())
        .collect();
    let recovery_suffix = exceeded
        && (cut + 1..sources.len()).any(|at| matches!(entry(at), Entry::Message { message: AgentMessage::Llm(Message::Assistant(_)), .. }) && messages(at).is_empty())
        && (cut + 1..sources.len()).all(|at| !matches!(entry(at), Entry::Compaction { .. }) && (!intrinsic(at) || messages(at).is_empty()) && !matches!(entry(at), Entry::ContextEdit { target_id, replacement: Some(_), .. } if !omitted.contains(target_id.as_str())));
    if recovery_suffix {
        cut += 1;
    }
    // Rewinding pulls empty bookkeeping (run/submission records) into the kept
    // tail; whether the cut starts a turn is decided by the content cut itself.
    let content = cut;
    while cut > start
        && messages(cut - 1).is_empty()
        && !matches!(entry(cut - 1), Entry::Compaction { .. })
    {
        cut -= 1;
    }
    let turn = if content < sources.len() && messages(content).iter().any(turn_start) {
        None
    } else {
        (start..cut)
            .rev()
            .find(|&at| !is_carried(at) && messages(at).iter().any(turn_start))
    };
    let history_end = turn.unwrap_or(cut);
    let collect = |range: std::ops::Range<usize>| {
        range
            .flat_map(|at| messages(at).iter())
            .filter(|m| !system(m))
            .cloned()
            .collect::<Vec<_>>()
    };
    let history = collect(start..history_end);
    let turn_prefix = turn.map_or_else(Vec::new, |at| collect(at..cut));
    let mut remaining = limits.keep_recent.saturating_sub(
        (cut..sources.len())
            .flat_map(&messages)
            .filter(|m| real_user(m))
            .map(|m| scale.apply(message_tokens(m)))
            .sum(),
    );
    let mut preserved = Vec::new();
    for at in (start..cut).rev() {
        let Some(message) = messages(at).iter().find(|m| real_user(m)) else {
            continue;
        };
        let count = scale.apply(message_tokens(message));
        if count > remaining {
            break;
        }
        remaining -= count;
        if let Some(id) = entry(at).id() {
            preserved.push(EntryId(id.to_owned()));
        }
    }
    preserved.reverse();
    preserved.dedup();
    let previous_tokens = previous.map_or(0, |at| {
        messages(at)
            .iter()
            .filter(|m| !system(m))
            .map(message_tokens)
            .sum()
    });
    let history_tokens = tokens(&history).saturating_add(previous_tokens);
    let prefix_tokens = tokens(&turn_prefix);
    let boundary = sources
        .get(history_end)
        .map_or(projection.messages.len(), |source| source.messages.start);
    let live_prefix = projection.messages[..boundary].to_vec();
    let withheld_systems = projection.messages[boundary..]
        .iter()
        .filter_map(|m| match m {
            AgentMessage::Llm(Message::System(s)) => Some(s.clone()),
            _ => None,
        })
        .collect();
    let files = file_lists(history.iter().chain(&turn_prefix), (0..cut).map(entry));
    let first_kept_entry_id = sources
        .get(cut)
        .and_then(|_| entry(cut).id())
        .map_or(checkpoint_id, |id| EntryId(id.to_owned()));
    Some(PreparedCompaction {
        summary: summary::SummaryInput {
            history,
            live_prefix,
            withheld_systems,
            turn_prefix,
            previous_summary,
            replaced_tokens: history_tokens.saturating_add(prefix_tokens),
            history_tokens,
            prefix_tokens,
        },
        files,
        first_kept_entry_id,
        preserved_user_ids: preserved,
        tokens_before: estimate(projection),
    })
}

/// Select the abandoned effective branch after its deepest common ancestor.
pub(crate) fn prepare_branch(
    projection: &Projection,
    entries: &[SeqEntry],
    target: Option<&EntryId>,
) -> Option<(Vec<AgentMessage>, u64, FileLists)> {
    let target_path: HashSet<usize> = target.map_or_else(HashSet::new, |target| {
        crate::store::path_to(entries, target.as_str())
            .into_iter()
            .collect()
    });
    let common = projection
        .path()
        .iter()
        .rev()
        .copied()
        .find(|at| target_path.contains(at));
    let selected: Vec<_> = projection
        .sources
        .iter()
        .filter(|source| common.is_none_or(|at| source.entry_index > at))
        .collect();
    let history: Vec<_> = selected
        .iter()
        .flat_map(|source| &projection.messages[source.messages.clone()])
        .filter(|m| !system(m) && !matches!(m, AgentMessage::Llm(Message::ToolResult(_))))
        .cloned()
        .collect();
    if history.is_empty() {
        return None;
    }
    let history_tokens = tokens(&history);
    let files = file_lists(
        selected
            .iter()
            .flat_map(|source| &projection.messages[source.messages.clone()]),
        selected
            .iter()
            .map(|source| &*entries[source.entry_index].entry),
    );
    Some((history, history_tokens, files))
}
