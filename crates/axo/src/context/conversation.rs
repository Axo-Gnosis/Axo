//! A conversation as messages to send again or as text another request reads: summaries,
//! side-request excerpts and `proc://…/transcript`.
use axo_agent::AgentMessage;
use axo_ai::{Message, Transcript, UserBlock, UserMessage, now_ms};

use super::lower_messages;
use super::prompt::escape_wrappers;
use crate::tools::truncate::truncate_line;

pub(crate) fn user(text: String) -> Message {
    Message::User(UserMessage {
        content: vec![UserBlock::Text { text }],
        timestamp: now_ms(),
    })
}

pub(crate) fn lowered(messages: &[AgentMessage]) -> Vec<Message> {
    Transcript::new(lower_messages(messages.to_vec())).into_messages()
}

fn content_text(content: &[UserBlock]) -> String {
    content
        .iter()
        .filter_map(UserBlock::as_text)
        .collect::<Vec<_>>()
        .join("")
}

fn tool_text(text: &str) -> String {
    let units = text.encode_utf16().count();
    if units <= 2000 {
        return text.to_owned();
    }
    // Rust strings cannot end in half a surrogate pair. Keep the entire prefix below
    // pi's UTF-16 ceiling and report the exact omitted UTF-16 character count.
    let mut kept = 0;
    let end = text
        .char_indices()
        .find_map(|(offset, ch)| {
            if kept + ch.len_utf16() > 2000 {
                Some(offset)
            } else {
                kept += ch.len_utf16();
                None
            }
        })
        .unwrap_or(text.len());
    format!(
        "{}\n\n[... {} more characters truncated]",
        &text[..end],
        units - kept
    )
}

/// How a rendered conversation shows tool calls and results.
#[derive(Clone, Copy)]
pub(crate) enum ToolDetail {
    /// The full-detail text form used for summaries and side-request excerpts: each call's
    /// rendered `name(args)` and each result capped at 2000 UTF-16 units (`tool_text`).
    Capped,
    /// `proc://…/transcript`: each call and each result's first line keeps at most 200 source
    /// chars before a `... [truncated]` marker; a multiline result then adds `[+N lines]`.
    OneLine,
}

/// The conversation as full-detail text, with wrapper tags in it escaped.
pub(crate) fn serialize(messages: &[Message]) -> String {
    escape_wrappers(&render_conversation(messages, ToolDetail::Capped)).into_owned()
}

/// `[User]: …`, `[Assistant]: …`, `[Assistant tool calls]: a(k=v); b(…)`, `[Tool result]: …`,
/// joined by blank lines; system messages skipped.
pub(crate) fn render_conversation(messages: &[Message], detail: ToolDetail) -> String {
    let mut parts = Vec::new();
    for message in messages {
        match message {
            Message::User(message) => {
                let text = content_text(&message.content);
                if !text.is_empty() {
                    parts.push(format!("[User]: {text}"));
                }
            }
            Message::Assistant(message) => {
                let text = message.text();
                if !text.is_empty() {
                    parts.push(format!("[Assistant]: {text}"));
                }
                let calls: Vec<_> = message
                    .tool_calls()
                    .map(|call| {
                        let args = call
                            .arguments
                            .iter()
                            .map(|(key, value)| format!("{key}={value}"))
                            .collect::<Vec<_>>()
                            .join(", ");
                        let text = format!("{}({args})", call.name);
                        match detail {
                            ToolDetail::Capped => tool_text(&text),
                            ToolDetail::OneLine => truncate_line(&text, 200).0.into_owned(),
                        }
                    })
                    .collect();
                if !calls.is_empty() {
                    parts.push(format!("[Assistant tool calls]: {}", calls.join("; ")));
                }
            }
            Message::ToolResult(message) => {
                let text = content_text(&message.content);
                if !text.is_empty() {
                    let text = match detail {
                        ToolDetail::Capped => tool_text(&text),
                        ToolDetail::OneLine => {
                            let mut lines = text.lines();
                            let mut first = truncate_line(lines.next().unwrap_or_default(), 200)
                                .0
                                .into_owned();
                            let remaining = lines.count();
                            if remaining > 0 {
                                first.push_str(&format!(" [+{remaining} lines]"));
                            }
                            first
                        }
                    };
                    parts.push(format!("[Tool result]: {text}"));
                }
            }
            Message::System(_) => {}
        }
    }
    parts.join("\n\n")
}
