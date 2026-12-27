//! Child-session rows and their messages to the parent.

use std::borrow::Cow;
use std::path::PathBuf;

use axo_agent::AgentMessage;
use axo_ai::{AssistantMessage, Message, Usage, UserBlock};
use serde_json::Value;

use crate::store::{Entry, RunOutcome, SeqEntry, TeamRef, run_usage};
use crate::tools::call::{CALL, target};
use crate::tools::output::{YIELD, value_text, yielded_value};
use crate::tools::truncate::{Limits, format_size, truncate_head};

use super::{ChildProgress, JobId};

pub(crate) const TURN_BUDGET: &str = "turn_budget";

/// The notice a child gets once its run used `limit` turns; `has_output` when it must yield.
pub(crate) fn turn_budget_wrap_up(limit: u32, has_output: bool) -> String {
    if has_output {
        format!(
            "Turn budget exhausted: this run used its {limit} turns. Tool calls other than yield are no longer executed. Call yield now with your best final result."
        )
    } else {
        format!(
            "Turn budget exhausted: this run used its {limit} turns. Tool calls are no longer executed. Reply now with your final answer: what you completed, what remains, and what your parent needs to continue."
        )
    }
}

pub(crate) struct ChildRun {
    pub(crate) session_id: String,
    pub(crate) call_id: Option<String>,
    pub(crate) depth: u32,
    pub(crate) started_at: i64,
    pub(crate) path: PathBuf,
    pub(crate) agent: Option<String>,
    pub(crate) model: String,
    pub(crate) phase: ChildPhase,
    pub(crate) resident: bool,
    pub(crate) progress: Option<ChildProgress>,
    /// Mail queued in the child's own registry and not yet taken; 0 when rebuilt.
    pub(crate) unread_mail: u32,
    /// Whole-subtree usage of the child's own journal plus its descendants'.
    pub(crate) tree_usage: Usage,
    pub(crate) team: Option<TeamRef>,
    /// Outcome `(is_error, stopped)` of the latest run that settled without posting a parent
    /// `JobEnd` (peer-woken, Board-woken, or direct side-chat runs). Cleared when a parent-reported
    /// `JobEnd` lands.
    pub(crate) last_idle_outcome: Option<(bool, bool)>,
}

impl ChildRun {
    pub(crate) fn set_idle(&mut self, last_idle_outcome: Option<(bool, bool)>) {
        self.phase = ChildPhase::Idle;
        if let Some(progress) = &mut self.progress {
            progress.tools.clear();
            progress.waiting = false;
        }
        self.last_idle_outcome = last_idle_outcome;
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ChildPhase {
    Queued,
    Running,
    Idle,
}

pub(crate) struct ChildMessage {
    pub(crate) run_id: Option<String>,
    pub(crate) text: String,
    pub(crate) is_error: bool,
    pub(crate) stopped: bool,
    pub(crate) partial: bool,
    pub(crate) note: bool,
    pub(crate) usage: Option<Usage>,
    pub(crate) value: Option<Value>,
}

/// Child text capped like command output (2000 lines / 50 KB), pointing at the full result.
pub(crate) fn capped(text: &str, job: JobId) -> Cow<'_, str> {
    let t = truncate_head(text, Limits::default());
    if !t.truncated() {
        return Cow::Borrowed(text);
    }
    // ponytail: the pointer names the latest result; a capped older message of the same row points there too.
    Cow::Owned(if t.first_line_exceeds_limit {
        let path = format!("proc://{job}/result");
        let request = crate::tools::read::line_request(&path, 1, 0);
        let rest = if t.total_lines > 1 {
            format!(" Then read {path}:2-.")
        } else {
            String::new()
        };
        format!(
            "[First line exceeds the {} limit. Use {request}.{rest} For JSON, read {path}/<json-pointer> for a part.]",
            format_size(Limits::default().max_bytes)
        )
    } else {
        format!(
            "{}\n\n[Showing lines 1-{} of {}. Full result: proc://{job}/result]",
            t.content, t.output_lines, t.total_lines
        )
    })
}

fn assistant_text(message: &AssistantMessage) -> Option<String> {
    Some(message.text()).filter(|text| !text.is_empty())
}

fn latest_text(entries: &[SeqEntry]) -> Option<String> {
    entries.iter().rev().find_map(|seq| match &*seq.entry {
        Entry::Message {
            message: AgentMessage::Llm(Message::Assistant(message)),
            ..
        } => assistant_text(message),
        _ => None,
    })
}

/// The latest assistant text of the open run; `None` when no run is open or it has no text yet,
/// so an earlier run's answer never passes for live output.
pub(crate) fn current_run_text(entries: &[SeqEntry]) -> Option<String> {
    let boundary = entries
        .iter()
        .rposition(|seq| matches!(&*seq.entry, Entry::RunStart { .. } | Entry::RunEnd { .. }))?;
    match &*entries[boundary].entry {
        Entry::RunStart { .. } => latest_text(&entries[boundary + 1..]),
        _ => None,
    }
}

pub(crate) fn turns(entries: &[SeqEntry]) -> usize {
    entries
        .iter()
        .filter(|seq| {
            matches!(
                &*seq.entry,
                Entry::Message {
                    message: AgentMessage::Llm(Message::Assistant(_)),
                    ..
                }
            )
        })
        .count()
}

pub(crate) fn last_result(entries: &[SeqEntry], output: Option<&Value>) -> Option<ChildMessage> {
    let run_id = entries.iter().rev().find_map(|seq| match &*seq.entry {
        Entry::RunEnd { run_id, .. } => Some(run_id.as_str()),
        _ => None,
    })?;
    run_message(entries, run_id, output)
}

/// The parent message for child run `run_id`, from the child's raw entries; `None` until its `run_end` exists.
pub(crate) fn run_message(
    entries: &[SeqEntry],
    run_id: &str,
    output: Option<&Value>,
) -> Option<ChildMessage> {
    let start = entries.iter().position(
        |seq| matches!(&*seq.entry, Entry::RunStart { run_id: id, .. } if id == run_id),
    )?;
    let (end, outcome, reason) =
        entries[start + 1..]
            .iter()
            .enumerate()
            .find_map(|(index, seq)| match &*seq.entry {
                Entry::RunEnd {
                    run_id: id,
                    outcome,
                    reason,
                    ..
                } if id == run_id => Some((start + 1 + index, outcome, reason.as_deref())),
                _ => None,
            })?;
    let span = &entries[start..=end];
    let partial = span.iter().any(|seq| {
        matches!(&*seq.entry,
            Entry::Message { message: AgentMessage::Custom(message), .. }
                if message.custom_type == TURN_BUDGET)
    });
    let text_out = || latest_text(span).unwrap_or_else(|| "(no text output)".into());
    let yielded = output.and_then(|schema| {
        let result = span.iter().rev().find_map(|seq| match &*seq.entry {
            Entry::Message {
                message: AgentMessage::Llm(Message::ToolResult(result)),
                ..
            } if result.tool_name == YIELD && !result.is_error => Some(result),
            _ => None,
        })?;
        span.iter().find_map(|seq| {
            let Entry::Message {
                message: AgentMessage::Llm(Message::Assistant(message)),
                ..
            } = &*seq.entry
            else {
                return None;
            };
            message
                .tool_calls()
                .find(|call| call.id == result.tool_call_id)
                .and_then(|call| {
                    let arguments = match call.name.as_str() {
                        YIELD => Some(&call.arguments),
                        CALL => {
                            let (name, arguments) = target(call)?;
                            if name != YIELD {
                                return None;
                            }
                            arguments
                        }
                        _ => return None,
                    };
                    Some(yielded_value(
                        schema,
                        arguments.unwrap_or(&Default::default()),
                    ))
                })
        })
    });
    let failure = |reason: &str| {
        let last_attempt = span.iter().rev().find_map(|seq| match &*seq.entry {
            Entry::Message {
                message: AgentMessage::Llm(Message::ToolResult(result)),
                ..
            } if result.tool_name == YIELD && result.is_error => Some(
                result
                    .content
                    .iter()
                    .filter_map(UserBlock::as_text)
                    .collect::<Vec<_>>()
                    .join("\n"),
            ),
            _ => None,
        });
        match last_attempt {
            Some(text) => {
                format!("No valid result was yielded: {reason}.\nLast attempt:\n{text}")
            }
            None => format!(
                "No valid result was yielded: {reason}.\nLast answer:\n{}",
                text_out()
            ),
        }
    };
    let (text, is_error) = if let Some(value) = &yielded {
        (value_text(value), false)
    } else {
        match outcome {
            RunOutcome::Done if output.is_some() => {
                (failure("the agent answered without calling yield"), true)
            }
            RunOutcome::Done => (text_out(), false),
            RunOutcome::Failed if output.is_some() => {
                (failure(reason.unwrap_or("unknown error")), true)
            }
            RunOutcome::Failed => (
                format!("Run failed: {}", reason.unwrap_or("unknown error")),
                true,
            ),
            RunOutcome::Aborted => ("Run stopped before finishing.".into(), true),
            RunOutcome::Interrupted => (
                format!("Run interrupted: {}", reason.unwrap_or("unknown")),
                true,
            ),
        }
    };
    let stopped =
        yielded.is_none() && matches!(outcome, RunOutcome::Aborted | RunOutcome::Interrupted);
    Some(ChildMessage {
        run_id: Some(run_id.to_owned()),
        text,
        is_error,
        stopped,
        partial,
        note: false,
        usage: Some(run_usage(entries, run_id)),
        value: yielded,
    })
}

/// Run ids with a `run_end`, in file order.
pub(crate) fn ended_runs(entries: &[SeqEntry]) -> Vec<String> {
    entries
        .iter()
        .filter_map(|seq| match &*seq.entry {
            Entry::RunEnd { run_id, .. } => Some(run_id.clone()),
            _ => None,
        })
        .collect()
}
