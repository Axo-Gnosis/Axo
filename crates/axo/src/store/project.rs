//! Context projection: the messages, model and thinking level of the
//! root→leaf path (pi `buildSessionProjection`, `SM:439-583`).

use std::collections::{HashMap, HashSet};

use axo_agent::{AgentMessage, CustomMessage};
use axo_ai::{ApiKind, Message, ServiceTier, StopReason, ThinkingLevel, UserBlock};
use axo_macros::expose;
use serde_json::{Value, json};

use super::entry::{ChangeCause, ModeRestore};
use super::{ContextReplacement, Entry, EntryId, SeqEntry};
use crate::session::SessionBackend;

// pi `messages.ts:11-24`; baked into the summary message's content because
// custom messages lower to a user message with their content unchanged.
const COMPACTION_SUMMARY_PREFIX: &str = "The conversation history before this point was compacted into the following summary:\n\n<summary>\n";
const COMPACTION_SUMMARY_SUFFIX: &str = "\n</summary>";
const BRANCH_SUMMARY_PREFIX: &str =
    "The following is a summary of a branch that this conversation came back from:\n\n<summary>\n";
const BRANCH_SUMMARY_SUFFIX: &str = "</summary>";
pub(crate) const COMPACTION_SUMMARY_TYPE: &str = "compactionSummary";
pub(crate) const BRANCH_SUMMARY_TYPE: &str = "branchSummary";

/// Provenance of one selected context entry, including entries hidden by edits.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct ProjectedSource {
    pub entry_index: usize,
    pub messages: std::ops::Range<usize>,
}

/// Latest external-driver resume state projected on the active branch.
#[derive(Debug, Clone, PartialEq, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct ProjectedDriverState {
    pub driver: String,
    pub state: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_dispatched_submission_id: Option<String>,
    /// True while no non-driver message, compaction, context edit, or branch navigation has
    /// diverged this branch from the external conversation recorded in `state`.
    pub fresh: bool,
}

/// What a session's current position contributes to the next request.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct Projection {
    pub messages: Vec<AgentMessage>,
    pub sources: Vec<ProjectedSource>,
    /// `provider/model-id` of the latest `model_change` on the path.
    pub model: Option<String>,
    /// Display name of the latest `model_change`, if recorded (used by external drivers).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_name: Option<String>,
    /// Context window of the latest `model_change`, if recorded (used by external drivers).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u64>,
    /// The latest `thinking_level_change` on the path.
    pub thinking: Option<ThinkingLevel>,
    /// The latest `service_tier_change` on the path.
    pub tier: Option<ServiceTier>,
    /// The latest root persona selected by `agent_change` on the path.
    pub agent: Option<String>,
    /// The latest mode selected by `mode_change` on the path.
    pub mode: Option<String>,
    /// Selection saved by the latest mode change, cleared by model, thinking or tier changes.
    pub mode_restore: Option<ModeRestore>,
    /// Latest `backend_change.to` on the path, if the session switched backends in place.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend: Option<SessionBackend>,
    /// Latest `driver_state` on the path and whether it is still fresh for resumption.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub driver_state: Option<ProjectedDriverState>,
    /// Latest context tokens observed on a driver-backed (`ProviderEncoded`) reply on the path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub driver_context_used: Option<u64>,
    #[serde(skip)]
    #[specta(skip)]
    processed: usize,
    /// Latest `(input_side, prompt_estimate)` measurement on the path since the last model change.
    #[serde(skip)]
    #[specta(skip)]
    calibration: Option<(u64, u64)>,
    /// Id of the entry the path ends at.
    leaf: Option<String>,
    path: Vec<usize>,
    omitted: HashSet<String>,
}

#[expose]
impl Projection {
    /// Raw root-to-leaf entry indices, including entries hidden by edits.
    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn path(&self) -> &[usize] {
        &self.path
    }

    /// Whether the latest edit on the path omits `id`.
    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn is_omitted(&self, id: &str) -> bool {
        self.omitted.contains(id)
    }

    /// Resumable saved state for `driver_id`, only when driver matches and branch hasn't diverged.
    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn resumable_driver_state(&self, driver_id: &str) -> Option<&ProjectedDriverState> {
        self.driver_state
            .as_ref()
            .filter(|ds| ds.fresh && ds.driver == driver_id)
    }

    /// Updates the projection for the entries appended since it last ran. A chain of
    /// children of the current leaf with no context-rewriting entry among them
    /// extends it in place; anything else rebuilds it once.
    #[ext(skip = "construction or internal state rebuilding with no meaning across the wire")]
    pub fn apply(&mut self, entries: &[SeqEntry]) {
        if entries.is_empty() {
            *self = Self::default();
            return;
        }
        let new = match entries.get(self.processed..) {
            Some(new) if !new.is_empty() => new,
            _ => {
                *self = build(entries, None);
                return;
            }
        };
        let mut leaf = self.leaf.as_deref();
        for entry in new {
            if entry.entry.parent_id() != leaf || entry.entry.rewrites_context() {
                *self = build(entries, None);
                return;
            }
            leaf = entry.entry.id();
        }
        for (index, entry) in entries.iter().enumerate().skip(self.processed) {
            self.leaf = entry.entry.id().map(str::to_owned);
            self.path.push(index);
            self.track(&entry.entry);
            let start = self.messages.len();
            self.messages.extend(entry_messages(&entry.entry));
            self.sources.push(ProjectedSource {
                entry_index: index,
                messages: start..self.messages.len(),
            });
        }
        self.processed = entries.len();
    }

    /// Follows the settings a path entry changes (pi `getSessionContextSettings`).
    fn track(&mut self, entry: &Entry) {
        match entry {
            Entry::AgentChange { agent, .. } => self.agent.clone_from(agent),
            Entry::ModeChange { mode, restore, .. } => {
                self.mode.clone_from(mode);
                self.mode_restore.clone_from(restore);
            }
            Entry::ModelChange {
                provider,
                model_id,
                model_name,
                context_window,
                ..
            } => {
                let next = format!("{provider}/{model_id}");
                if self.model.as_deref() != Some(next.as_str()) {
                    self.calibration = None;
                }
                self.model = Some(next);
                self.model_name.clone_from(model_name);
                self.context_window = *context_window;
                self.mode_restore = None;
            }
            Entry::BackendChange { to, .. } => {
                self.backend = Some(to.clone());
                self.driver_context_used = None;
            }
            Entry::DriverState {
                driver,
                state,
                last_dispatched_submission_id,
                ..
            } => {
                self.driver_state = Some(ProjectedDriverState {
                    driver: driver.clone(),
                    state: state.clone(),
                    last_dispatched_submission_id: last_dispatched_submission_id.clone(),
                    fresh: true,
                });
            }
            Entry::Compaction { .. }
            | Entry::BranchSummary { .. }
            | Entry::Leaf { .. }
            | Entry::ContextEdit { .. } => {
                if let Some(ds) = &mut self.driver_state {
                    ds.fresh = false;
                }
            }
            Entry::HostToolCall { .. }
            | Entry::FileRestore { .. }
            | Entry::CustomMessage { .. } => {
                if let Some(ds) = &mut self.driver_state
                    && self
                        .backend
                        .as_ref()
                        .is_some_and(|b| b.driver_id() != Some(ds.driver.as_str()))
                {
                    ds.fresh = false;
                }
            }
            Entry::Message {
                message,
                prompt_estimate,
                ..
            } => {
                if !matches!(message, AgentMessage::Llm(Message::System(_)))
                    && let Some(ds) = &mut self.driver_state
                    && self
                        .backend
                        .as_ref()
                        .is_some_and(|b| b.driver_id() != Some(ds.driver.as_str()))
                {
                    ds.fresh = false;
                }
                if let AgentMessage::Llm(Message::Assistant(assistant)) = message
                    && !matches!(
                        assistant.stop_reason,
                        StopReason::Error | StopReason::Aborted
                    )
                {
                    let input = assistant
                        .usage
                        .input
                        .saturating_add(assistant.usage.cache_read)
                        .saturating_add(assistant.usage.cache_write);
                    if let Some(estimate) = prompt_estimate
                        && *estimate > 0
                        && input > 0
                    {
                        self.calibration = Some((input, *estimate));
                    }
                    if assistant.api == ApiKind::ProviderEncoded {
                        let used = if input > 0 {
                            input
                        } else {
                            assistant.usage.total_tokens
                        };
                        if used > 0 {
                            self.driver_context_used = Some(used);
                        }
                    }
                }
            }
            Entry::ThinkingLevelChange {
                thinking_level,
                service_tier,
                cause,
                ..
            } => {
                self.thinking = Some(*thinking_level);
                if let Some(tier) = service_tier {
                    self.tier = Some(*tier);
                }
                if !matches!(cause, Some(ChangeCause::Registry)) {
                    self.mode_restore = None;
                }
            }
            Entry::ServiceTierChange { service_tier, .. } => {
                self.tier = Some(*service_tier);
                self.mode_restore = None;
            }
            _ => {}
        }
    }
}

impl Projection {
    pub(crate) fn calibration(&self) -> Option<(u64, u64)> {
        self.calibration
    }
}

/// Projects the path ending at `leaf`; `None` = the current position recorded
/// in `entries` (the last entry, or the target of a trailing `leaf` entry).
/// An unknown `leaf` id falls back to the last entry, as pi does.
pub fn project(entries: &[SeqEntry], leaf: Option<&EntryId>) -> Projection {
    build(entries, leaf.map(EntryId::as_str))
}

/// Follows parents from `id`, with later duplicate ids winning.
pub(crate) fn path_to(entries: &[SeqEntry], id: &str) -> Vec<usize> {
    let index: HashMap<&str, usize> = entries
        .iter()
        .enumerate()
        .filter_map(|(at, entry)| entry.entry.id().map(|id| (id, at)))
        .collect();
    walk(entries, &index, index.get(id).copied())
}

fn walk(entries: &[SeqEntry], index: &HashMap<&str, usize>, start: Option<usize>) -> Vec<usize> {
    let mut path = Vec::new();
    let mut current = start;
    while let Some(at) = current {
        if path.len() == entries.len() {
            tracing::warn!("session entries form a parent cycle; path cut");
            break;
        }
        path.push(at);
        current = entries[at]
            .entry
            .parent_id()
            .and_then(|parent| index.get(parent).copied());
    }
    path.reverse();
    path
}

fn build(entries: &[SeqEntry], leaf: Option<&str>) -> Projection {
    let index: HashMap<&str, usize> = entries
        .iter()
        .enumerate()
        .filter_map(|(at, entry)| entry.entry.id().map(|id| (id, at)))
        .collect();
    let start = leaf
        .and_then(|id| index.get(id).copied())
        .or(entries.len().checked_sub(1));
    let path = walk(entries, &index, start);

    let mut projection = Projection {
        leaf: start.and_then(|at| entries[at].entry.id().map(str::to_owned)),
        processed: entries.len(),
        ..Projection::default()
    };
    for &at in &path {
        projection.track(&entries[at].entry);
    }

    // Resolve edits across the entire branch before cutting away old context.
    let edits: HashMap<&str, &Option<ContextReplacement>> = path
        .iter()
        .filter_map(|&at| match &*entries[at].entry {
            Entry::ContextEdit {
                target_id,
                replacement,
                ..
            } => Some((target_id.as_str(), replacement)),
            _ => None,
        })
        .collect();
    projection.omitted = edits
        .iter()
        .filter(|(_, replacement)| replacement.is_none())
        .map(|(&id, _)| id.to_owned())
        .collect();
    let invalid_before = path.iter().rposition(|&at| {
        matches!(
            *entries[at].entry,
            Entry::ContextEdit { .. } | Entry::Compaction { .. }
        )
    });
    let positions: HashMap<usize, usize> = path
        .iter()
        .enumerate()
        .map(|(pos, &at)| (at, pos))
        .collect();
    let compaction =
        path.iter()
            .enumerate()
            .rev()
            .find_map(|(pos, &at)| match &*entries[at].entry {
                Entry::Compaction {
                    first_kept_entry_id,
                    preserved_user_ids,
                    ..
                } => Some((pos, first_kept_entry_id, preserved_user_ids)),
                _ => None,
            });
    let context = match compaction {
        None => path.clone(),
        Some((pos, first_kept, preserved)) => {
            let tail_start = path[..pos]
                .iter()
                .position(|&at| entries[at].entry.id() == Some(first_kept.as_str()))
                .unwrap_or(pos);
            let mut selected = vec![path[pos]];
            let mut users = Vec::new();
            for id in preserved {
                let valid = index.get(id.as_str()).copied().filter(|at| {
                    positions.get(at).is_some_and(|&p| p < pos)
                        && matches!(
                            &*entries[*at].entry,
                            Entry::Message {
                                message: AgentMessage::Llm(Message::User(_)),
                                ..
                            }
                        )
                });
                match valid {
                    Some(at) if positions[&at] < tail_start => users.push(at),
                    Some(_) => {}
                    None => tracing::warn!(%id, "invalid preserved user reference ignored"),
                }
            }
            users.sort_unstable_by_key(|at| positions[at]);
            users.dedup();
            selected.extend(users);
            selected.extend(path[tail_start..pos].iter().copied().filter(|&at| {
                !matches!(
                    &*entries[at].entry,
                    Entry::Message {
                        message: AgentMessage::Llm(Message::System(_)),
                        ..
                    }
                )
            }));
            selected.extend_from_slice(&path[pos + 1..]);
            selected
        }
    };
    for at in context {
        let entry = &*entries[at].entry;
        let start = projection.messages.len();
        let older_checkpoint = matches!(entry, Entry::Compaction { .. })
            && compaction.is_some_and(|(pos, _, _)| at != path[pos]);
        let hidden = matches!(entry.id().and_then(|id| edits.get(id)), Some(None));
        if !older_checkpoint && !hidden {
            let mut messages = entry_messages(entry);
            if let Some(Some(replacement)) = entry.id().and_then(|id| edits.get(id))
                && matches!(entry, Entry::Message { .. } | Entry::CustomMessage { .. })
            {
                for message in &mut messages {
                    replace_content(message, replacement);
                }
            }
            if invalid_before.is_some_and(|boundary| positions[&at] < boundary) {
                for message in &mut messages {
                    if let AgentMessage::Llm(Message::Assistant(assistant)) = message {
                        assistant.usage = Default::default();
                    }
                }
            }
            projection.messages.extend(messages);
        }
        projection.sources.push(ProjectedSource {
            entry_index: at,
            messages: start..projection.messages.len(),
        });
    }
    projection.path = path;
    projection
}

/// pi `sessionEntryToContextMessages`.
fn entry_messages(entry: &Entry) -> Vec<AgentMessage> {
    match entry {
        Entry::Message { message, .. } => vec![message.clone()],
        Entry::CustomMessage {
            base,
            custom_type,
            content,
            details,
            display,
        } => vec![AgentMessage::Custom(CustomMessage {
            custom_type: custom_type.clone(),
            content: content.clone(),
            display: *display,
            details: details.clone(),
            timestamp: base
                .timestamp
                .parse::<jiff::Timestamp>()
                .map_or(0, |timestamp| timestamp.as_millisecond()),
        })],
        Entry::BranchSummary {
            base,
            from_id,
            summary,
            ..
        } if !summary.is_empty() => vec![summary_message(
            BRANCH_SUMMARY_TYPE,
            format!("{BRANCH_SUMMARY_PREFIX}{summary}{BRANCH_SUMMARY_SUFFIX}"),
            json!({ "summary": summary, "fromId": from_id }),
            &base.timestamp,
        )],
        Entry::Compaction {
            base,
            summary,
            tokens_before,
            system_message,
            ..
        } => {
            let summary = summary_message(
                COMPACTION_SUMMARY_TYPE,
                format!("{COMPACTION_SUMMARY_PREFIX}{summary}{COMPACTION_SUMMARY_SUFFIX}"),
                json!({ "summary": summary, "tokensBefore": tokens_before }),
                &base.timestamp,
            );
            match system_message {
                Some(system) => vec![AgentMessage::Llm(Message::System(system.clone())), summary],
                None => vec![summary],
            }
        }
        _ => Vec::new(),
    }
}

/// pi's `branchSummary`/`compactionSummary` roles as a custom message whose
/// content is the text pi's `convertToLlm` sends.
fn summary_message(
    custom_type: &str,
    text: String,
    details: Value,
    timestamp: &str,
) -> AgentMessage {
    AgentMessage::Custom(CustomMessage {
        custom_type: custom_type.to_owned(),
        content: vec![UserBlock::Text { text }],
        display: true,
        details: Some(details),
        timestamp: timestamp
            .parse::<jiff::Timestamp>()
            .map_or(0, |timestamp| timestamp.as_millisecond()),
    })
}

/// pi `projectContextEntry`: a string replacement becomes one text block.
fn replace_content(message: &mut AgentMessage, replacement: &ContextReplacement) {
    let content = match &replacement.content {
        Value::String(text) => json!([{ "type": "text", "text": text }]),
        other => other.clone(),
    };
    let replaced = match message {
        AgentMessage::Llm(Message::User(message)) => {
            serde_json::from_value(content).map(|content| message.content = content)
        }
        AgentMessage::Llm(Message::Assistant(message)) => {
            serde_json::from_value(content).map(|content| message.content = content)
        }
        AgentMessage::Llm(Message::ToolResult(message)) => {
            serde_json::from_value(content).map(|content| message.content = content)
        }
        AgentMessage::Custom(message) => {
            serde_json::from_value(content).map(|content| message.content = content)
        }
        AgentMessage::Llm(Message::System(_)) => Ok(()),
    };
    if let Err(err) = replaced {
        tracing::warn!(%err, "context_edit replacement does not fit its target; kept the original");
    }
}
