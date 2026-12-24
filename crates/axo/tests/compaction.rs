//! Persistence and safety boundaries for recoverable context maintenance.
use crate::common;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use axo::schemes::artifact::Artifacts;
use axo::{Axo, ConfigLayer, NavigateOptions, PromptOverride, Session, ShakeMode};
use axo::{CompactionReason, Entry, EntryBase, EntryId, JsonlStore, SeqEntry, SessionStore};
use axo_agent::{AgentMessage, RunOutcome};
use axo_ai::estimate::estimate_message_tokens;
use axo_ai::testing::{reply_text, reply_tool_calls};
use axo_ai::transcript::current_system_message;
use axo_ai::{
    AssistantBlock, CacheRetention, FileCredentialStore, Message, Models, ModelsConfig,
    ModelsOptions, ReasoningReplay, ScriptedApi, ScriptedTurn, ToolChoice, ToolResultMessage,
    UserBlock, UserMessage,
};
use common::{TestConfig, options, within};
use serde_json::json;

fn settings(tail: u64) -> serde_json::Value {
    json!({"compaction": {
        "enabled": false,
        "maxContext": null,
        "reserveTokens": 1024,
        "keepRecentTokens": tail,
        "summaryRequest": "live",
    }})
}

fn prompt(origin: &str, name: &str, text: &str) -> (String, PromptOverride) {
    let prompt = PromptOverride {
        origin: origin.to_owned(),
        text: text.to_owned(),
    };
    (name.to_owned(), prompt)
}

async fn harness(
    dir: &Path,
    settings: serde_json::Value,
    window: u64,
    turns: Vec<ScriptedTurn>,
) -> (Axo, Arc<ScriptedApi>) {
    let host = common::host_with(
        dir,
        json!([{"id":"m", "contextWindow":window, "maxTokens":4096}]),
        settings,
        turns,
    )
    .await;
    (host.axo, host.api)
}

fn user(text: impl Into<String>) -> Message {
    Message::User(UserMessage {
        content: vec![UserBlock::Text { text: text.into() }],
        timestamp: 0,
    })
}
fn assistant(text: impl Into<String>) -> Message {
    Message::Assistant(reply_text(&text.into()))
}
fn call(id: &str, name: &str, args: serde_json::Value) -> Message {
    Message::Assistant(reply_tool_calls(&[(id, name, args)]))
}
fn result(id: &str, name: &str, text: impl Into<String>) -> Message {
    Message::ToolResult(ToolResultMessage {
        tool_call_id: id.into(),
        tool_name: name.into(),
        content: vec![UserBlock::Text { text: text.into() }],
        details: None,
        is_error: false,
        timestamp: 0,
        duration_ms: None,
    })
}

fn ledger_result(
    id: &str,
    name: &str,
    text: impl Into<String>,
    path: &str,
    access: &str,
) -> Message {
    let Message::ToolResult(mut result) = result(id, name, text) else {
        unreachable!("result constructs a tool result");
    };
    result.details = Some(json!({
        "files": [{"ledger": {"path": path, "sha256": "x", "access": access}}]
    }));
    Message::ToolResult(result)
}

// Seed durable messages without fabricated run/recovery evidence. All maintenance
// still goes through the public Session APIs and its real JSONL writer.
async fn seed(axo: &Axo, dir: &Path, messages: Vec<Message>) -> (Session, Vec<EntryId>) {
    seed_with_options(axo, dir, messages, options(dir)).await
}

async fn seed_with_options(
    axo: &Axo,
    dir: &Path,
    messages: Vec<Message>,
    opts: axo::SessionOptions,
) -> (Session, Vec<EntryId>) {
    let sessions = JsonlStore::new(dir.join("sessions"));
    let mut writer = sessions
        .create(axo::Header::new(options(dir).cwd, None, None))
        .await
        .unwrap();
    let path = writer.path().to_path_buf();
    let model_entry = EntryId::generate(|_| false);
    writer
        .append(Entry::ModelChange {
            base: EntryBase::new(model_entry.clone(), None),
            provider: "test".into(),
            model_id: "m".into(),
            model_name: None,
            context_window: None,
            cause: None,
        })
        .await
        .unwrap();
    let mut parent = Some(model_entry);
    let mut ids = Vec::new();
    for (at, message) in messages.iter().enumerate() {
        let id = EntryId::generate(|_| false);
        let prompt_estimate =
            matches!(message, Message::Assistant(_)).then(|| estimated(&messages[..at]));
        writer
            .append(Entry::Message {
                base: EntryBase::new(id.clone(), parent),
                message: AgentMessage::Llm(message.clone()),
                submission_id: None,
                admitted_jobs: Vec::new(),
                delivered_jobs: Vec::new(),
                setup: None,
                prompt_estimate,
                driver_checkpoint: None,
            })
            .await
            .unwrap();
        parent = Some(id.clone());
        ids.push(id);
    }
    drop(writer);
    (axo.open_session(&path, opts).await.unwrap(), ids)
}
async fn entries(axo: &Axo, session: &Session) -> Vec<SeqEntry> {
    axo.open_session_read(session.path()).await.unwrap().1
}
fn llm(entries: &[SeqEntry]) -> Vec<Message> {
    axo::project(entries, None)
        .messages
        .into_iter()
        .filter_map(|m| match m {
            AgentMessage::Llm(m) => Some(m),
            _ => None,
        })
        .collect()
}
fn ordinary(entries: &[SeqEntry]) -> Vec<Message> {
    llm(entries)
        .into_iter()
        .filter(|m| !matches!(m, Message::System(_)))
        .collect()
}
fn text(message: &Message) -> String {
    match message {
        Message::User(m) => blocks_text(&m.content),
        Message::ToolResult(m) => blocks_text(&m.content),
        Message::Assistant(m) => m
            .content
            .iter()
            .filter_map(|b| match b {
                AssistantBlock::Text { text, .. } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n"),
        Message::System(_) => String::new(),
    }
}
fn blocks_text(blocks: &[UserBlock]) -> String {
    blocks
        .iter()
        .filter_map(UserBlock::as_text)
        .collect::<Vec<_>>()
        .join("\n")
}
fn artifacts(text: &str) -> Vec<u64> {
    text.split("; full ")
        .skip(1)
        .filter_map(|s| s.split_once(": "))
        .filter_map(|(_, s)| s.split_once(']'))
        .map(|(url, _)| url.strip_prefix("artifact://").unwrap().parse().unwrap())
        .collect()
}
fn artifact_path(session: &Session, n: u64) -> PathBuf {
    Artifacts::new(session.path().with_extension("").join("artifacts"))
        .find(n)
        .unwrap()
}
fn edits(entries: &[SeqEntry]) -> Vec<&EntryId> {
    entries
        .iter()
        .filter_map(|s| match &*s.entry {
            Entry::ContextEdit { target_id, .. } => Some(target_id),
            _ => None,
        })
        .collect()
}
fn checkpoints(entries: &[SeqEntry]) -> Vec<&Entry> {
    entries
        .iter()
        .filter_map(|s| matches!(*s.entry, Entry::Compaction { .. }).then_some(&*s.entry))
        .collect()
}

#[tokio::test]
async fn elide_preserves_skills_malformed_regions_and_the_complete_4k_boundary() {
    let dir = tempfile::tempdir().unwrap();
    let (axo, api) = harness(dir.path(), settings(1000), 200_000, vec![]).await;
    let fenced = format!(
        "before\n```rust\n{}\n```\nafter\n<log>\n{}\n</log>",
        "f".repeat(2100),
        "x".repeat(2100)
    );
    let skill = format!(
        "<skill name=\"safe\">\n```text\n{}\n```\n</skill>",
        "s".repeat(4000)
    );
    let malformed = format!(
        "<outer><inner>{}</outer>\n```rust\n{}",
        "m".repeat(2000),
        "u".repeat(2000)
    );
    let unterminated_skill = format!("<skill name=\"open\">\n```text\n{}\n```", "q".repeat(3000));
    let old = "old output\n".repeat(1000);
    let protected = "skill instructions\n".repeat(1000);
    // Last message is <4k; the preceding result crosses 4k and must stay whole.
    let boundary = "b".repeat(14_000);
    let messages = vec![
        user("original request"),
        assistant(fenced.clone()),
        user(skill.clone()),
        user(malformed.clone()),
        user(unterminated_skill.clone()),
        call("old", "read", json!({"path":"old.txt"})),
        result("old", "read", old.clone()),
        call("skill", "read", json!({"path":"skills/SKILL.md"})),
        ledger_result(
            "skill",
            "read",
            protected.clone(),
            "skills/SKILL.md",
            "read",
        ),
        call("boundary", "read", json!({"path":"recent.txt"})),
        result("boundary", "read", boundary.clone()),
        assistant("recent"),
    ];
    let (session, ids) = seed(&axo, dir.path(), messages).await;
    let before = ordinary(&entries(&axo, &session).await);
    session.shake(ShakeMode::Elide).await.unwrap();
    let raw = entries(&axo, &session).await;
    let changed = edits(&raw);
    assert_eq!(changed.len(), 2);
    assert!(changed.contains(&&ids[1]) && changed.contains(&&ids[6]));
    let projected = llm(&raw);
    for unchanged in [
        &skill,
        &malformed,
        &unterminated_skill,
        &protected,
        &boundary,
    ] {
        assert!(projected.iter().any(|m| text(m) == *unchanged));
    }
    let replacement = projected
        .iter()
        .find(|m| text(m).starts_with("before\n"))
        .unwrap();
    assert!(text(replacement).contains("after"));
    let recovered: Vec<String> = projected
        .iter()
        .flat_map(|m| artifacts(&text(m)))
        .map(|n| {
            let p = artifact_path(&session, n);
            assert!(
                p.file_name()
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .starts_with(&format!("{n}.shake."))
            );
            std::fs::read_to_string(p).unwrap()
        })
        .collect();
    assert_eq!(recovered.len(), 3);
    assert!(recovered.contains(&old));
    assert!(recovered.contains(&format!("```rust\n{}\n```", "f".repeat(2100))));
    assert!(recovered.contains(&format!("<log>\n{}\n</log>", "x".repeat(2100))));
    session.shake(ShakeMode::Elide).await.unwrap();
    assert_eq!(edits(&entries(&axo, &session).await).len(), 2);
    assert_eq!(entries(&axo, &session).await.len(), raw.len());
    session
        .navigate(ids.last().cloned(), NavigateOptions::default())
        .await
        .unwrap();
    assert_eq!(ordinary(&entries(&axo, &session).await), before);
    assert!(api.requests().is_empty());
}

#[tokio::test]
async fn image_and_thinking_shakes_are_recoverable_and_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let (axo, api) = harness(dir.path(), settings(100), 100_000, vec![]).await;
    let image = UserBlock::Image {
        data: "aGVsbG8=".into(),
        mime_type: "image/png".into(),
    };
    let thinking = AssistantBlock::Thinking {
        thinking: "private reasoning π".into(),
        replay: Some(ReasoningReplay::AnthropicSignature("signed-replay".into())),
        redacted: false,
    };
    let mut answer = reply_text("visible answer");
    answer.content.insert(0, thinking.clone());
    let messages = vec![
        Message::User(UserMessage {
            content: vec![image.clone(), image],
            timestamp: 0,
        }),
        Message::Assistant(answer),
    ];
    let (session, ids) = seed(&axo, dir.path(), messages).await;
    let before = ordinary(&entries(&axo, &session).await);
    for mode in [ShakeMode::Images, ShakeMode::Thinking] {
        session.shake(mode).await.unwrap();
    }
    let raw = entries(&axo, &session).await;
    assert_eq!(edits(&raw), vec![&ids[0], &ids[1]]);
    let after = llm(&raw);
    let artifacts_dir = session.path().with_extension("").join("artifacts");
    let files: Vec<_> = std::fs::read_dir(artifacts_dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    let png: Vec<_> = files
        .iter()
        .filter(|p| p.extension().is_some_and(|s| s == "png"))
        .collect();
    assert_eq!(png.len(), 2);
    for p in png {
        assert_eq!(std::fs::read(p).unwrap(), b"hello");
    }
    let saved = files
        .iter()
        .find(|p| p.extension().is_some_and(|s| s == "json"))
        .unwrap();
    let saved: serde_json::Value = serde_json::from_slice(&std::fs::read(saved).unwrap()).unwrap();
    assert_eq!(saved, serde_json::to_value(&thinking).unwrap());
    assert!(after.iter().any(|m| text(m).contains("visible answer")));
    assert!(!after.iter().any(|m| matches!(m, Message::Assistant(a) if a.content.iter().any(|b| matches!(b, AssistantBlock::Thinking { .. })))));
    for mode in [ShakeMode::Images, ShakeMode::Thinking] {
        session.shake(mode).await.unwrap();
    }
    assert_eq!(edits(&entries(&axo, &session).await).len(), 2);
    assert_eq!(entries(&axo, &session).await.len(), raw.len());
    session
        .navigate(ids.last().cloned(), NavigateOptions::default())
        .await
        .unwrap();
    assert_eq!(ordinary(&entries(&axo, &session).await), before);
    assert!(api.requests().is_empty());
}

#[tokio::test]
async fn oversized_separate_input_is_not_sent_or_truncated() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = settings(0);
    config["compaction"]["summaryRequest"] = json!("separate");
    let (axo, api) = harness(dir.path(), config, 8192, vec![]).await;
    let (session, _) = seed(
        &axo,
        dir.path(),
        vec![
            user("never discard this request".repeat(4000)),
            assistant("answer".repeat(1000)),
            user("retained"),
        ],
    )
    .await;
    let before = llm(&entries(&axo, &session).await);
    let error = session.compact(None).await.unwrap_err();
    assert!(matches!(&error, axo::Error::Compaction(_)), "{error}");
    let raw = entries(&axo, &session).await;
    assert_eq!(llm(&raw), before);
    assert!(checkpoints(&raw).is_empty() && edits(&raw).is_empty());
    assert!(api.requests().is_empty());
}

#[tokio::test]
async fn separate_provider_overflow_has_the_same_error_and_no_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = settings(0);
    config["compaction"]["summaryRequest"] = json!("separate");
    let (axo, api) = harness(
        dir.path(),
        config,
        100_000,
        vec![ScriptedTurn::Error(
            "maximum context length exceeded".into(),
        )],
    )
    .await;
    let (session, _) = seed(
        &axo,
        dir.path(),
        vec![
            user("request"),
            assistant("history".repeat(1000)),
            user("retained"),
        ],
    )
    .await;
    let before = llm(&entries(&axo, &session).await);
    let error = session.compact(None).await.unwrap_err();
    assert!(matches!(&error, axo::Error::Compaction(_)), "{error}");
    let raw = entries(&axo, &session).await;
    assert_eq!(llm(&raw), before);
    assert!(checkpoints(&raw).is_empty() && edits(&raw).is_empty());
    assert_eq!(api.requests().len(), 1);
}

#[tokio::test]
async fn three_rejected_summary_actions_never_checkpoint_or_execute_calls() {
    let dir = tempfile::tempdir().unwrap();
    let forbidden = call(
        "forbidden",
        "write",
        json!({"path":"must-not-exist","content":"bad"}),
    );
    let Message::Assistant(forbidden) = forbidden else {
        unreachable!()
    };
    let (axo, api) = harness(
        dir.path(),
        settings(0),
        100_000,
        vec![
            ScriptedTurn::Reply(forbidden),
            ScriptedTurn::Reply(reply_text("   ")),
            ScriptedTurn::Reply(reply_text(&"too long ".repeat(30_000))),
        ],
    )
    .await;
    let (session, _) = seed(
        &axo,
        dir.path(),
        vec![
            user("request"),
            assistant("history".repeat(1000)),
            user("retained"),
        ],
    )
    .await;
    let before = llm(&entries(&axo, &session).await);
    assert!(session.compact(None).await.is_err());
    let raw = entries(&axo, &session).await;
    assert!(checkpoints(&raw).is_empty());
    assert_eq!(llm(&raw), before);
    assert!(!options(dir.path()).cwd.join("must-not-exist").exists());
    let requests = api.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].options.tool_choice, Some(ToolChoice::None));
    for request in &requests[1..] {
        assert_eq!(request.options.tool_choice, None);
        assert!(
            current_system_message(request.transcript.messages())
                .unwrap()
                .tools_added
                .is_empty()
        );
    }
}

#[tokio::test]
async fn live_tool_rejection_falls_back_to_separate_without_side_effects() {
    let dir = tempfile::tempdir().unwrap();
    let (axo, api) = harness(
        dir.path(),
        settings(0),
        100_000,
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "bad",
                "write",
                json!({"path":"forbidden","content":"bad"}),
            )])),
            ScriptedTurn::Reply(reply_text("Remember cedar.")),
        ],
    )
    .await;
    let (session, _) = seed(
        &axo,
        dir.path(),
        vec![
            user("Remember cedar"),
            assistant("old history ".repeat(1000)),
            user("retained"),
        ],
    )
    .await;
    session.compact(None).await.unwrap();
    let requests = api.requests();
    assert_eq!(requests.len(), 2);
    let live = &requests[0];
    let separate = &requests[1];
    assert_eq!(live.options.tool_choice, Some(ToolChoice::None));
    assert!(
        !current_system_message(live.transcript.messages())
            .unwrap()
            .tools_added
            .is_empty()
    );
    assert!(live.transcript.iter().any(|m| text(m) == "Remember cedar"));
    assert_eq!(separate.options.tool_choice, None);
    assert!(
        current_system_message(separate.transcript.messages())
            .unwrap()
            .tools_added
            .is_empty()
    );
    assert_ne!(live.options.session_id, separate.options.session_id);
    assert_eq!(live.options.cache_retention, CacheRetention::Short);
    assert_eq!(separate.options.cache_retention, CacheRetention::None);
    assert!(live.options.max_tokens.is_some_and(|n| n > 0 && n <= 4096));
    assert!(
        separate
            .options
            .max_tokens
            .is_some_and(|n| n > 0 && n <= 4096)
    );
    assert!(!options(dir.path()).cwd.join("forbidden").exists());
    let raw = entries(&axo, &session).await;
    assert_eq!(checkpoints(&raw).len(), 1);
    assert!(!raw.iter().any(|s| matches!(&*s.entry, Entry::Message { message: AgentMessage::Llm(Message::ToolResult(r)), .. } if r.tool_call_id == "bad")));
}

#[tokio::test]
async fn summary_prompt_overrides_apply_to_live_and_separate_requests() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = options(dir.path());
    opts.project_access = Some(axo::ProjectAccess::Read);
    let rules = include_str!("../prompts/SUMMARY.md")
        .trim()
        .replace("{name}", "axo");
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m", "contextWindow":100_000, "maxTokens":4096}]),
        settings(0),
        vec![
            // Rejected live attempt, so the same compaction also sends a separate request.
            ScriptedTurn::Reply(reply_tool_calls(&[("bad", "read", json!({"path":"x"}))])),
            ScriptedTurn::Reply(reply_text("Remember cedar.")),
        ],
    )
    .await;
    // Project beats user; an empty override keeps the bundled rules.
    host.config.user.lock().unwrap().layer.prompts = [
        prompt("user COMPACTION", "COMPACTION", "User task."),
        prompt("user SUMMARY", "SUMMARY", " \n"),
    ]
    .into_iter()
    .collect();
    host.config.set_project(
        &opts.cwd,
        ConfigLayer {
            origin: "project".into(),
            prompts: [prompt(
                "project COMPACTION",
                "COMPACTION",
                "Project task.\n",
            )]
            .into_iter()
            .collect(),
            ..ConfigLayer::default()
        },
    );
    let (axo, api) = (host.axo, host.api);
    let messages = vec![
        user("Remember cedar"),
        assistant("old history ".repeat(1000)),
        user("retained"),
    ];
    let (session, _) = seed_with_options(&axo, dir.path(), messages, opts).await;
    session.compact(None).await.unwrap();
    let requests = api.requests();
    assert_eq!(requests.len(), 2);
    let last_user = |request: &axo_ai::RecordedRequest| {
        text(
            request
                .transcript
                .iter()
                .rev()
                .find(|m| matches!(m, Message::User(_)))
                .unwrap(),
        )
    };
    assert_eq!(last_user(&requests[0]), format!("{rules}\n\nProject task."));
    let separate = requests[1].transcript.messages();
    assert_eq!(axo_ai::transcript::current_system_prompt(separate), rules);
    assert!(last_user(&requests[1]).ends_with("</conversation>\n\nProject task."));
}

#[tokio::test]
async fn manual_focus_reaches_every_summary_request_and_is_recorded() {
    let dir = tempfile::tempdir().unwrap();
    let (axo, api) = harness(
        dir.path(),
        settings(0),
        100_000,
        vec![
            // Rejected live attempt, so the same compaction also sends a separate request.
            ScriptedTurn::Reply(reply_tool_calls(&[("bad", "read", json!({"path":"x"}))])),
            ScriptedTurn::Reply(reply_text("Remember cedar.")),
        ],
    )
    .await;
    let (session, _) = seed(
        &axo,
        dir.path(),
        vec![
            user("Remember cedar"),
            assistant("old history ".repeat(1000)),
            user("retained"),
        ],
    )
    .await;
    let focus = "keep the cedar codeword; drop the logs";
    session.compact(Some(format!("  {focus}\n"))).await.unwrap();
    let requests = api.requests();
    assert_eq!(requests.len(), 2);
    for request in &requests {
        let last_user = request
            .transcript
            .iter()
            .rev()
            .find(|m| matches!(m, Message::User(_)))
            .unwrap();
        assert!(
            text(last_user).ends_with(&format!(
                "\n\nFocus from the user: {focus}\nGive it priority, but keep every section of the format."
            )),
            "{}",
            text(last_user)
        );
    }
    let raw = entries(&axo, &session).await;
    assert!(raw.iter().any(|s| matches!(
        &*s.entry,
        Entry::Compaction { reason: Some(CompactionReason::Manual), focus: Some(f), .. } if f == focus
    )));
}

#[tokio::test]
async fn large_tool_history_crosses_threshold_then_continues_with_a_real_tool() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = settings(0);
    config["compaction"]["enabled"] = json!(true);
    config["compaction"]["maxContext"] = json!(10_000);
    // Pin the tool-free serializer so its truncation of the large result is observable.
    config["compaction"]["summaryRequest"] = json!("separate");
    let (axo, api) = harness(
        dir.path(),
        config,
        100_000,
        vec![
            ScriptedTurn::Reply(reply_text(
                "The old file was read; cedar remains the codeword.",
            )),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "new",
                "read",
                json!({"path":"next.txt"}),
            )])),
            ScriptedTurn::Reply(reply_text("cedar: next file verified")),
        ],
    )
    .await;
    std::fs::write(
        options(dir.path()).cwd.join("next.txt"),
        "NEXT-FILE-CONTENT",
    )
    .unwrap();
    let large = "actual old tool output\n".repeat(3000);
    let (session, _) = seed(
        &axo,
        dir.path(),
        vec![
            user("Remember cedar"),
            call("old", "read", json!({"path":"old.txt"})),
            result("old", "read", large.clone()),
            assistant("finished reading"),
        ],
    )
    .await;
    assert_eq!(
        within(session.prompt("Read next.txt and report cedar"))
            .await
            .unwrap(),
        RunOutcome::Done
    );
    let requests = api.requests();
    assert_eq!(requests.len(), 3);
    // The cut lands at the new prompt, so the completed seeded turn is plain
    // history: one tool-free separate request, no split-turn prefix.
    let summary_request = &requests[0];
    assert_eq!(summary_request.options.tool_choice, None);
    assert!(
        current_system_message(summary_request.transcript.messages())
            .unwrap()
            .tools_added
            .is_empty()
    );
    assert!(
        summary_request
            .transcript
            .iter()
            .all(|m| matches!(m, Message::System(_) | Message::User(_)))
    );
    let serialized = summary_request
        .transcript
        .iter()
        .map(text)
        .collect::<String>();
    assert!(!serialized.contains(&large));
    assert_ne!(
        summary_request.options.session_id,
        requests[1].options.session_id
    );
    assert!(
        !current_system_message(requests[1].transcript.messages())
            .unwrap()
            .tools_added
            .is_empty()
    );
    assert!(
        requests[1]
            .transcript
            .iter()
            .any(|m| text(m) == "Read next.txt and report cedar")
    );
    assert!(requests[2].transcript.iter().any(|m| matches!(m, Message::ToolResult(r) if r.tool_call_id == "new" && !r.is_error && text(m).contains("NEXT-FILE-CONTENT"))));
    let raw = entries(&axo, &session).await;
    assert_eq!(checkpoints(&raw).len(), 1);
    assert!(
        edits(&raw).is_empty(),
        "the newest tool output is always protected"
    );
    assert!(
        llm(&raw)
            .iter()
            .any(|m| text(m) == "cedar: next file verified")
    );
    assert!(raw.iter().any(|s| matches!(&*s.entry, Entry::Message { message: AgentMessage::Llm(Message::ToolResult(r)), .. } if r.tool_call_id == "old" && blocks_text(&r.content) == large)));
}

#[tokio::test]
async fn split_turn_is_combined_sequentially_and_carries_whole_users_and_file_lists() {
    let dir = tempfile::tempdir().unwrap();
    let (axo, api) = harness(
        dir.path(),
        settings(1000),
        200_000,
        vec![
            ScriptedTurn::Reply(reply_text("Historical cedar work.")),
            ScriptedTurn::Reply(reply_text("Current turn has inspected the source.")),
            ScriptedTurn::Reply(reply_text(&"newly completed work ".repeat(1000))),
            ScriptedTurn::Reply(reply_text("Updated cedar history.")),
            ScriptedTurn::Reply(reply_text("New task.")),
        ],
    )
    .await;
    let old_user = "Keep cedar unchanged.";
    let turn_user = "Inspect source then continue.";
    let mut opts = options(dir.path());
    opts.host.sections.push((
        "test-section".into(),
        Some("effective current instruction".into()),
    ));
    let (session, ids) = seed_with_options(&axo, dir.path(), vec![
        user(old_user),
        call("r", "read", json!({"path":"a.rs"})),
        ledger_result("r", "read", "source ".repeat(1500), "a.rs", "read"),
        call("w", "write", json!({"path":"b.rs","content":"changed"})),
        ledger_result("w", "write", "written", "b.rs", "modify"),
        assistant("history ".repeat(1500)), user(turn_user),
        call("e", "edit", json!({"path":"a.rs","edits":[{"oldText":"a","newText":"b"}]})),
        ledger_result("e", "edit", "edited", "a.rs", "modify"),
        assistant("retained tail ".repeat(400)),
        Message::System(serde_json::from_value(json!({
            "content":[], "sections":{"test-section":"superseded","removed-section":"obsolete"},
            "toolsAdded":[{"name":"retired-tool","description":"retired","parameters":{"type":"object"}}],
            "timestamp":0
        })).unwrap()),
        Message::System(serde_json::from_value(json!({
            "content":[], "sections":{"test-section":"effective current instruction","removed-section":null},
            "toolsRemoved":["retired-tool"], "timestamp":0
        })).unwrap()),
    ], opts).await;
    let before = llm(&entries(&axo, &session).await);
    let current = current_system_message(&before).unwrap();
    assert_eq!(
        current.sections.as_ref().unwrap()["test-section"].as_deref(),
        Some("<test-section>\neffective current instruction\n</test-section>")
    );
    assert!(!current.tools_added.iter().any(|t| t.name == "retired-tool"));
    session.compact(None).await.unwrap();
    let raw = entries(&axo, &session).await;
    let cps = checkpoints(&raw);
    assert_eq!(cps.len(), 1);
    let Entry::Compaction {
        summary,
        first_kept_entry_id,
        preserved_user_ids,
        system_message,
        details,
        ..
    } = cps[0]
    else {
        unreachable!()
    };
    assert!(
        summary.contains("Historical cedar work.")
            && summary.contains("Current turn has inspected the source.")
    );
    assert_eq!(first_kept_entry_id, &ids[9]);
    assert_eq!(preserved_user_ids, &vec![ids[0].clone(), ids[6].clone()]);
    assert_eq!(system_message.as_ref(), Some(&current));
    assert_eq!(
        details.as_ref().unwrap(),
        &json!({"readFiles":[],"modifiedFiles":["a.rs","b.rs"]})
    );
    let after = llm(&raw);
    for original in [old_user, turn_user] {
        assert_eq!(
            after
                .iter()
                .filter(|m| matches!(m, Message::User(_)) && text(m) == original)
                .count(),
            1
        );
    }
    let requests = api.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].options.tool_choice, Some(ToolChoice::None));
    assert_eq!(requests[1].options.tool_choice, None);
    let live_system = current_system_message(requests[0].transcript.messages()).unwrap();
    assert_eq!(live_system.sections, current.sections);
    assert_eq!(live_system.tools_added, current.tools_added);
    assert!(
        requests[0]
            .transcript
            .iter()
            .any(|m| matches!(m, Message::ToolResult(r) if r.tool_call_id == "r"))
    );
    assert!(!requests[0].transcript.iter().any(|m| text(m) == turn_user));
    assert!(
        requests[1]
            .transcript
            .iter()
            .any(|m| text(m).contains(turn_user))
    );
    assert!(
        !requests[1]
            .transcript
            .iter()
            .any(|m| text(m).contains(&"retained tail ".repeat(400)))
    );
    // Summarize again: prior file lists are internal checkpoint data, not lost
    // when their original call/result sources are no longer in projection.
    assert_eq!(
        within(session.prompt("Complete the next substantial task while preserving cedar"))
            .await
            .unwrap(),
        RunOutcome::Done
    );
    session.compact(None).await.unwrap();
    let raw = entries(&axo, &session).await;
    let cps = checkpoints(&raw);
    assert_eq!(cps.len(), 2);
    let Entry::Compaction { details, .. } = cps[1] else {
        unreachable!()
    };
    assert_eq!(
        details.as_ref().unwrap(),
        &json!({"readFiles":[],"modifiedFiles":["a.rs","b.rs"]})
    );
    let requests = api.requests();
    assert_eq!(requests.len(), 5);
    assert!(requests[3..].iter().any(|r| {
        r.transcript
            .iter()
            .any(|m| text(m).contains("Historical cedar work."))
    }));
}

fn estimated(messages: &[Message]) -> u64 {
    current_system_message(messages)
        .map(Message::System)
        .as_ref()
        .map_or(0, estimate_message_tokens)
        + messages
            .iter()
            .filter(|m| !matches!(m, Message::System(_)))
            .map(estimate_message_tokens)
            .sum::<u64>()
}

#[tokio::test]
async fn clearing_counts_marker_overhead_and_uses_the_exact_headroom_boundary() {
    for above in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (offline, _) = harness(dir.path(), settings(0), 500_000, vec![]).await;
        let old = "o".repeat(210_000);
        let protected = "p".repeat(140_000); // newest result; protected because it is counted first
        let original_user = "user prose must stay byte-for-byte";
        let original_answer = "assistant prose must stay byte-for-byte";
        let (session, ids) = seed(
            &offline,
            dir.path(),
            vec![
                user(original_user),
                call("old", "read", json!({"path":"old.txt"})),
                result("old", "read", old),
                call("newest", "read", json!({"path":"newest.txt"})),
                result("newest", "read", protected.clone()),
                assistant(original_answer),
            ],
        )
        .await;
        // Measure the real marker; this shake and the next clearing allocate
        // single-digit IDs, so their artifact URLs have identical token cost.
        session.shake(ShakeMode::Elide).await.unwrap();
        let shaken = llm(&entries(&offline, &session).await);
        assert!(shaken.iter().any(|m| text(m) == protected));
        let candidate = estimated(&shaken) + estimate_message_tokens(&user("continue"));
        session
            .navigate(ids.last().cloned(), NavigateOptions::default())
            .await
            .unwrap();
        let path = session.path().to_path_buf();
        session.shutdown().await;
        drop(session);
        let mut config = settings(0);
        config["compaction"]["enabled"] = json!(true);
        // The smallest trigger whose derived 20% headroom still leaves `candidate`.
        let trigger = (candidate..).find(|t| t - t / 5 >= candidate).unwrap();
        config["compaction"]["maxContext"] = json!(trigger + 1024 - u64::from(above));
        // Pin the tool-free serializer so its truncation of both results is observable.
        config["compaction"]["summaryRequest"] = json!("separate");
        let turns = if above {
            vec![
                ScriptedTurn::Reply(reply_text("summarized old work")),
                ScriptedTurn::Reply(reply_text("done")),
            ]
        } else {
            vec![ScriptedTurn::Reply(reply_text("done"))]
        };
        let (axo, api) = harness(dir.path(), config, 500_000, turns).await;
        let session = axo.open_session(&path, options(dir.path())).await.unwrap();
        let baseline = entries(&axo, &session).await.len();
        assert_eq!(
            within(session.prompt("continue")).await.unwrap(),
            RunOutcome::Done
        );
        let raw = entries(&axo, &session).await;
        let added = &raw[baseline..];
        let requests = api.requests();
        if above {
            assert!(
                edits(added).is_empty(),
                "a rejected clearing candidate must not leak edits"
            );
            assert_eq!(checkpoints(added).len(), 1);
            assert_eq!(requests.len(), 2);
            let summary_request = &requests[0];
            assert_eq!(summary_request.options.tool_choice, None);
            assert!(
                current_system_message(summary_request.transcript.messages())
                    .unwrap()
                    .tools_added
                    .is_empty()
            );
            assert!(
                summary_request
                    .transcript
                    .iter()
                    .all(|m| matches!(m, Message::System(_) | Message::User(_)))
            );
            let serialized = summary_request
                .transcript
                .iter()
                .map(text)
                .collect::<String>();
            assert!(serialized.contains(original_user));
            for (path, prefix, omitted) in [
                ("old.txt", "o".repeat(2000), 208_000),
                ("newest.txt", "p".repeat(2000), 138_000),
            ] {
                assert!(serialized.contains(&format!("read(path=\"{path}\")")));
                assert!(serialized.contains(&format!(
                    "[Tool result]: {prefix}\n\n[... {omitted} more characters truncated]"
                )));
            }
            assert!(!serialized.contains(&protected));
            assert_ne!(
                summary_request.options.session_id,
                requests[1].options.session_id
            );
            assert!(requests[1].transcript.iter().any(|m| text(m) == "continue"));
            assert!(
                requests[1]
                    .transcript
                    .iter()
                    .any(|m| text(m).contains("summarized old work"))
            );
            // Summarization may replace prose in the projection, but must
            // preserve the original messages in durable history.
            for (id, original) in [(&ids[0], original_user), (&ids[5], original_answer)] {
                assert!(raw.iter().any(|entry| matches!(
                    &*entry.entry,
                    Entry::Message { base, message: AgentMessage::Llm(message), .. }
                        if &base.id == id && text(message) == original
                )));
            }
        } else {
            assert_eq!(edits(added), vec![&ids[2]]);
            assert!(checkpoints(added).is_empty());
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].options.tool_choice, None);
            assert_eq!(estimated(requests[0].transcript.messages()), candidate);
            for original in [original_user, original_answer, protected.as_str()] {
                assert!(requests[0].transcript.iter().any(|m| text(m) == original));
            }
        }
    }
}

#[tokio::test]
async fn clearing_stubs_aged_edit_arguments_and_replays_them() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = settings(0);
    config["compaction"]["enabled"] = json!(true);
    // Trigger 100k: protects the newest 25k result tokens and must reach 80k.
    config["compaction"]["maxContext"] = json!(101_024);
    let (axo, api) = harness(
        dir.path(),
        config,
        500_000,
        vec![ScriptedTurn::Reply(reply_text("done"))],
    )
    .await;
    let old_text = "x".repeat(280_000);
    let (session, ids) = seed(
        &axo,
        dir.path(),
        vec![
            user("change a.rs"),
            call(
                "e",
                "edit",
                json!({"path":"a.rs","edits":[{"oldText":old_text,"newText":"y"}]}),
            ),
            result("e", "edit", "Successfully replaced 1 block(s) in a.rs."),
            call("newest", "read", json!({"path":"newest.txt"})),
            result("newest", "read", "p".repeat(140_000)),
            assistant("edited"),
        ],
    )
    .await;
    let baseline = entries(&axo, &session).await.len();
    assert_eq!(
        within(session.prompt("continue")).await.unwrap(),
        RunOutcome::Done
    );
    let raw = entries(&axo, &session).await;
    let added = &raw[baseline..];
    assert_eq!(edits(added), vec![&ids[1]]);
    assert!(checkpoints(added).is_empty());
    let requests = api.requests();
    assert_eq!(requests.len(), 1);
    // The request saw the stub, and replaying the journal rebuilds it from the ContextEdit.
    for messages in [requests[0].transcript.messages().to_vec(), llm(&raw)] {
        let args = messages
            .iter()
            .find_map(|m| match m {
                Message::Assistant(a) => a
                    .tool_calls()
                    .find(|c| c.id == "e")
                    .map(|c| c.arguments.clone()),
                _ => None,
            })
            .unwrap();
        assert_eq!(args["path"], "a.rs");
        assert_eq!(args["edits"][0]["newText"], "y");
        let stub = args["edits"][0]["oldText"].as_str().unwrap();
        assert!(stub.starts_with("[shaken ~"), "{stub}");
        let n = artifacts(stub)[0];
        assert_eq!(
            std::fs::read_to_string(artifact_path(&session, n)).unwrap(),
            old_text
        );
    }
}

#[tokio::test]
async fn cold_cache_clears_aged_results_below_the_threshold() {
    for minutes in [10, 1] {
        let dir = tempfile::tempdir().unwrap();
        let mut config = settings(0);
        config["compaction"]["enabled"] = json!(true);
        // 1M window: clear_at is 750k, so only the cold cache can clear a ~220k prompt.
        let host = common::host_with(
            dir.path(),
            json!([{"id":"m", "api":"anthropic-messages", "contextWindow":1_000_000, "maxTokens":4096}]),
            config,
            vec![ScriptedTurn::Reply(reply_text("done"))],
        )
        .await;
        // No request yet, so the cache clock falls back to the last assistant message.
        let mut answer = reply_text("read both");
        answer.timestamp = axo_ai::now_ms() - minutes * 60_000;
        let (session, ids) = seed(
            &host.axo,
            dir.path(),
            vec![
                user("read the logs"),
                call("old", "read", json!({"path":"old.txt"})),
                result("old", "read", "o".repeat(630_000)),
                call("newest", "read", json!({"path":"newest.txt"})),
                result("newest", "read", "p".repeat(140_000)),
                Message::Assistant(answer),
            ],
        )
        .await;
        let baseline = entries(&host.axo, &session).await.len();
        assert_eq!(
            within(session.prompt("continue")).await.unwrap(),
            RunOutcome::Done
        );
        let raw = entries(&host.axo, &session).await;
        let added = &raw[baseline..];
        assert!(checkpoints(added).is_empty());
        let requests = host.api.requests();
        assert_eq!(requests.len(), 1);
        let sent = estimated(requests[0].transcript.messages());
        if minutes == 10 {
            assert_eq!(edits(added), vec![&ids[2]]);
            assert!(sent < 100_000, "{sent}");
        } else {
            assert!(edits(added).is_empty());
            assert!(sent > 200_000, "{sent}");
        }
    }
}

#[tokio::test]
async fn clearing_alone_runs_between_its_threshold_and_the_trigger() {
    // 400k window: clear_at is 300k, the trigger 398,976 and the early clearing goal 225k.
    for (old, clears) in [(700_000, true), (210_000, false)] {
        let dir = tempfile::tempdir().unwrap();
        let mut config = settings(0);
        config["compaction"]["enabled"] = json!(true);
        let host = common::host_with(
            dir.path(),
            json!([{"id":"m", "contextWindow":400_000, "maxTokens":4096}]),
            config,
            vec![ScriptedTurn::Reply(reply_text("done"))],
        )
        .await;
        let (session, ids) = seed(
            &host.axo,
            dir.path(),
            vec![
                user("read the logs"),
                call("old", "read", json!({"path":"old.txt"})),
                result("old", "read", "o".repeat(old)),
                call("newest", "read", json!({"path":"newest.txt"})),
                // Protected as the newest result; together they estimate ~320k tokens.
                result("newest", "read", "p".repeat(1_120_000 - old)),
                assistant("read both"),
            ],
        )
        .await;
        let baseline = entries(&host.axo, &session).await.len();
        assert_eq!(
            within(session.prompt("continue")).await.unwrap(),
            RunOutcome::Done
        );
        let raw = entries(&host.axo, &session).await;
        let added = &raw[baseline..];
        // A pass that misses its goal commits nothing and never escalates to a summary.
        assert!(checkpoints(added).is_empty());
        let requests = host.api.requests();
        assert_eq!(requests.len(), 1);
        let sent = estimated(requests[0].transcript.messages());
        if clears {
            assert_eq!(edits(added), vec![&ids[2]]);
            assert!(sent <= 225_000, "{sent}");
        } else {
            assert!(edits(added).is_empty());
            assert!(sent > 300_000, "{sent}");
        }
    }
}

#[tokio::test]
async fn http_provider_ignoring_none_cannot_execute_summary_tools() {
    use std::io::Write;
    use std::net::TcpListener;
    use std::sync::Mutex;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let bodies = Arc::new(Mutex::new(Vec::new()));
    let captured = bodies.clone();
    let server = std::thread::spawn(move || {
        for index in 0..2 {
            let (mut socket, _) = listener.accept().unwrap();
            captured
                .lock()
                .unwrap()
                .push(axo_ai::testing::read_http_request(&mut socket));
            let chunk = if index == 0 {
                json!({"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"forbidden","type":"function","function":{"name":"write","arguments":"{\"path\":\"http-forbidden\",\"content\":\"bad\"}"}}]},"finish_reason":"tool_calls"}]})
            } else {
                json!({"choices":[{"index":0,"delta":{"content":"Cedar work completed."},"finish_reason":"stop"}]})
            };
            let body = format!("data: {chunk}\n\ndata: [DONE]\n\n");
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        }
    });
    let dir = tempfile::tempdir().unwrap();
    let models = Models::load(ModelsOptions {
        http_client: None,
        websocket_client: None,
        cache_dir: None, extended_context: false,
        credentials: Arc::new(FileCredentialStore::new(dir.path().join("auth.json"))),
        config: ModelsConfig::parse_jsonc(&json!({"providers":{"test":{
            "api":"openai-completions","apiKey":"local-test","baseUrl":format!("http://{address}/v1"),
            "models":[{"id":"m","contextWindow":100000,"maxTokens":4096}]
        }}}).to_string()).unwrap(),
    }).await.unwrap();
    let axo = Axo::builder(
        Arc::new(models),
        Arc::new(JsonlStore::new(dir.path().join("sessions"))),
    )
    .config(Arc::new(TestConfig::for_dir(dir.path(), settings(0))))
    .cache_dir(dir.path().join("cache"))
    .build();
    let (session, _) = seed(
        &axo,
        dir.path(),
        vec![
            user("Remember cedar"),
            assistant("history ".repeat(2000)),
            user("retained"),
        ],
    )
    .await;
    within(session.compact(None)).await.unwrap();
    server.join().unwrap();
    {
        let requests = bodies.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0]["tool_choice"], "none");
        assert!(!requests[0]["tools"].as_array().unwrap().is_empty());
        assert!(requests[1].get("tool_choice").is_none());
        assert!(
            requests[1]
                .get("tools")
                .is_none_or(|v| v.as_array().is_some_and(Vec::is_empty))
        );
    }
    assert!(!options(dir.path()).cwd.join("http-forbidden").exists());
    let raw = entries(&axo, &session).await;
    assert_eq!(checkpoints(&raw).len(), 1);
    assert!(!raw.iter().any(|s| matches!(&*s.entry, Entry::Message { message: AgentMessage::Llm(Message::ToolResult(r)), .. } if r.tool_call_id == "forbidden")));
}

#[tokio::test]
async fn three_valid_but_insufficient_summaries_cannot_commit_over_budget() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = settings(0);
    config["compaction"]["enabled"] = json!(true);
    config["compaction"]["maxContext"] = json!(8000);
    let (axo, api) = harness(
        dir.path(),
        config,
        200_000,
        (0..3)
            .map(|_| ScriptedTurn::Reply(reply_text("Completed old work.")))
            .collect(),
    )
    .await;
    let (session, _) = seed(
        &axo,
        dir.path(),
        vec![user("old request"), assistant("old history ".repeat(3000))],
    )
    .await;
    let oversized_user = "whole new request ".repeat(2500);
    assert!(matches!(
        within(session.prompt(oversized_user.as_str()))
            .await
            .unwrap(),
        RunOutcome::Failed(_)
    ));
    let raw = entries(&axo, &session).await;
    assert!(checkpoints(&raw).is_empty() && edits(&raw).is_empty());
    assert_eq!(api.requests().len(), 3);
    assert!(llm(&raw).iter().any(|m| text(m) == oversized_user));
}

#[tokio::test]
async fn compaction_retains_an_oversized_call_result_group_as_a_unit() {
    let dir = tempfile::tempdir().unwrap();
    let (axo, api) = harness(
        dir.path(),
        settings(1000),
        200_000,
        vec![
            ScriptedTurn::Reply(reply_text("Old history completed.")),
            ScriptedTurn::Reply(reply_text("Current request is pending.")),
        ],
    )
    .await;
    let output = "large newest output ".repeat(3000);
    let sessions = JsonlStore::new(dir.path().join("sessions"));
    let mut writer = sessions
        .create(axo::Header::new(options(dir.path()).cwd, None, None))
        .await
        .unwrap();
    let path = writer.path().to_path_buf();
    let mut parent = None;
    let metadata_id = EntryId::generate(|_| false);
    for (index, message) in [
        user("old"),
        assistant("old answer ".repeat(2000)),
        user("current request ".repeat(100)),
        call("keep", "read", json!({"path":"newest.txt"})),
        result("keep", "read", output.clone()),
    ]
    .into_iter()
    .enumerate()
    {
        if index == 3 {
            // The cut rewinds over metadata with an id but no typed EntryBase.
            writer
                .append(Entry::Unknown(json!({
                    "type": "future_host_metadata",
                    "id": metadata_id,
                    "parentId": parent,
                    "data": {"keep": true},
                })))
                .await
                .unwrap();
            parent = Some(metadata_id.clone());
        }
        let id = EntryId::generate(|_| false);
        writer
            .append(Entry::Message {
                base: EntryBase::new(id.clone(), parent),
                message: AgentMessage::Llm(message),
                submission_id: None,
                admitted_jobs: Vec::new(),
                delivered_jobs: Vec::new(),
                setup: None,
                prompt_estimate: None,
                driver_checkpoint: None,
            })
            .await
            .unwrap();
        parent = Some(id);
    }
    drop(writer);
    let session = axo.open_session(&path, options(dir.path())).await.unwrap();
    session.compact(None).await.unwrap();
    let raw = entries(&axo, &session).await;
    let cps = checkpoints(&raw);
    let Entry::Compaction {
        first_kept_entry_id,
        ..
    } = cps[0]
    else {
        unreachable!()
    };
    assert_eq!(first_kept_entry_id, &metadata_id);
    let projected = llm(&raw);
    let call_at = projected
        .iter()
        .position(|m| matches!(m, Message::Assistant(a) if a.tool_calls().any(|c| c.id == "keep")))
        .unwrap();
    assert!(
        matches!(&projected[call_at + 1], Message::ToolResult(r) if r.tool_call_id == "keep" && blocks_text(&r.content) == output)
    );
    assert!(!api.requests().iter().any(|r| {
        r.transcript
            .iter()
            .any(|m| matches!(m, Message::ToolResult(t) if t.tool_call_id == "keep"))
    }));
}

#[tokio::test]
async fn user_carryover_stops_at_the_first_whole_message_that_will_not_fit() {
    let dir = tempfile::tempdir().unwrap();
    let (axo, api) = harness(
        dir.path(),
        settings(100),
        100_000,
        vec![ScriptedTurn::Reply(reply_text("Earlier work completed."))],
    )
    .await;
    let too_large = "do not truncate me ".repeat(100);
    let newest = "keep this whole instruction";
    let (session, ids) = seed(
        &axo,
        dir.path(),
        vec![
            user("older small message must not leapfrog"),
            assistant("first ".repeat(1000)),
            user(too_large.clone()),
            assistant("second ".repeat(1000)),
            user(newest),
            assistant("latest ".repeat(1000)),
            user("pending ".repeat(30)),
        ],
    )
    .await;
    session.compact(None).await.unwrap();
    let raw = entries(&axo, &session).await;
    let cps = checkpoints(&raw);
    let Entry::Compaction {
        preserved_user_ids, ..
    } = cps[0]
    else {
        unreachable!()
    };
    // The retained user consumes most of the budget. Keep the next whole user,
    // then stop at the oversized one rather than leapfrogging to an older user.
    assert_eq!(preserved_user_ids, &vec![ids[4].clone()]);
    let projected = llm(&raw);
    assert!(projected.iter().any(|m| text(m) == "pending ".repeat(30)));
    assert_eq!(projected.iter().filter(|m| text(m) == newest).count(), 1);
    assert!(
        !projected
            .iter()
            .any(|m| matches!(m, Message::User(_)) && text(m) == too_large)
    );
    assert!(!preserved_user_ids.contains(&ids[0]));
    // The cut is at the pending user, not inside a turn: only history is summarized.
    assert_eq!(api.requests().len(), 1);
}

#[tokio::test]
async fn branch_tool_results_neither_require_a_summary_nor_inflate_its_budget() {
    for tool_only in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let turns = if tool_only {
            Vec::new()
        } else {
            (0..3)
                .map(|_| ScriptedTurn::Reply(reply_text(&"oversized summary ".repeat(50))))
                .collect()
        };
        let (axo, api) = harness(dir.path(), settings(0), 100_000, turns).await;
        let (session, ids) = seed(
            &axo,
            dir.path(),
            vec![
                user("Inspect source."),
                call("read", "read", json!({"path":"source.txt"})),
                result("read", "read", "large output ".repeat(3000)),
            ],
        )
        .await;
        let before = ordinary(&entries(&axo, &session).await);
        let result = session
            .navigate(
                tool_only.then(|| ids[1].clone()),
                NavigateOptions {
                    summarize: true,
                    focus: None,
                },
            )
            .await;
        if tool_only {
            result.unwrap();
            assert!(api.requests().is_empty());
            assert_eq!(ordinary(&entries(&axo, &session).await), before[..2]);
        } else {
            assert!(result.is_err());
            assert_eq!(api.requests().len(), 3);
            assert_eq!(ordinary(&entries(&axo, &session).await), before);
        }
        assert!(
            !entries(&axo, &session)
                .await
                .iter()
                .any(|entry| matches!(*entry.entry, Entry::BranchSummary { .. }))
        );
    }
}

#[tokio::test]
async fn eliding_a_real_read_reattaches_nested_instructions_on_the_next_touch() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = options(dir.path());
    opts.project_access = Some(axo::ProjectAccess::Read);
    std::fs::create_dir_all(opts.cwd.join(".git")).unwrap();
    std::fs::create_dir_all(opts.cwd.join("sub")).unwrap();
    let instructions = "NESTED-CONTRACT: preserve cedar.\n".repeat(100);
    std::fs::write(opts.cwd.join("sub/AGENTS.md"), &instructions).unwrap();
    std::fs::write(opts.cwd.join("sub/data.txt"), "payload\n".repeat(1200)).unwrap();
    let host = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "first-read",
                "read",
                json!({"path":"sub/data.txt"}),
            )])),
            ScriptedTurn::Reply(reply_text(&"recent response ".repeat(1200))),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "second-read",
                "read",
                json!({"path":"sub/data.txt"}),
            )])),
            ScriptedTurn::Reply(reply_text("read with restored instructions")),
        ],
    )
    .await;
    // Read access acquires the project; it contributes nothing.
    host.config.set_project(&opts.cwd, ConfigLayer::default());
    let axo = host.axo;
    let session = axo.create_session(opts).await.unwrap();
    assert_eq!(
        within(session.prompt("Read sub/data.txt")).await.unwrap(),
        RunOutcome::Done
    );
    let before = entries(&axo, &session).await;
    let first = llm(&before)
        .into_iter()
        .find_map(|m| match m {
            Message::ToolResult(r) if r.tool_call_id == "first-read" => Some(r),
            _ => None,
        })
        .unwrap();
    assert!(!first.is_error);
    assert!(blocks_text(&first.content).contains(&instructions));
    session.shake(ShakeMode::Elide).await.unwrap();
    let shaken = llm(&entries(&axo, &session).await);
    let replaced = shaken
        .iter()
        .find_map(|m| match m {
            Message::ToolResult(r) if r.tool_call_id == "first-read" => Some(r),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        replaced.details, first.details,
        "elision does not fabricate or erase the read ledger"
    );
    assert!(!blocks_text(&replaced.content).contains(&instructions));
    assert_eq!(
        within(session.prompt("Read sub/data.txt again"))
            .await
            .unwrap(),
        RunOutcome::Done
    );
    let projected = llm(&entries(&axo, &session).await);
    let second = projected
        .iter()
        .find_map(|m| match m {
            Message::ToolResult(r) if r.tool_call_id == "second-read" => Some(r),
            _ => None,
        })
        .unwrap();
    assert!(!second.is_error);
    assert_eq!(
        blocks_text(&second.content).matches(&instructions).count(),
        1
    );
    assert!(second.details.as_ref().unwrap()["files"][0]["ledger"].is_object());
}

// Real runs journal run_start/submission/run_end entries with no model
// messages right before each user. A tail that ends exactly at a user must
// still be a complete-turn boundary: one history summary, no split-turn prefix.
#[tokio::test]
async fn run_bookkeeping_before_a_user_cut_does_not_split_the_previous_turn() {
    let dir = tempfile::tempdir().unwrap();
    let (axo, api) = harness(
        dir.path(),
        settings(50),
        100_000,
        vec![
            ScriptedTurn::Reply(reply_text(&"first answer ".repeat(400))),
            ScriptedTurn::Reply(reply_text(&"second answer ".repeat(400))),
            ScriptedTurn::Reply(reply_text("ok")),
            ScriptedTurn::Reply(reply_text("Both earlier turns were answered.")),
        ],
    )
    .await;
    let session = axo.create_session(options(dir.path())).await.unwrap();
    let latest = "latest question ".repeat(25);
    for text in ["first question", "second question", latest.as_str()] {
        assert_eq!(
            within(session.prompt(text)).await.unwrap(),
            RunOutcome::Done
        );
    }
    session.compact(None).await.unwrap();
    let requests = api.requests();
    // The single summary request covers both completed turns and stops before
    // the kept user; a split turn would need a second turn-prefix request.
    assert_eq!(requests.len(), 4);
    let summarized: Vec<String> = requests[3].transcript.iter().map(text).collect();
    assert!(summarized.iter().any(|t| t == "first question"));
    assert!(summarized.iter().any(|t| t == "second question"));
    assert!(!summarized.contains(&latest));
    let raw = entries(&axo, &session).await;
    assert_eq!(checkpoints(&raw).len(), 1);
    let kept = ordinary(&raw);
    assert!(
        kept.iter()
            .all(|m| !text(m).contains("question") || text(m) == latest)
    );
    assert_eq!(kept.iter().filter(|m| text(m) == latest).count(), 1);
    assert!(kept.iter().any(|m| text(m) == "ok"));
}

#[tokio::test]
async fn calibrated_clearing_rejects_underestimated_pass_and_escalates_to_compaction() {
    // 400k window: clear_at = 300k (early target 225k), trigger = 398,976 (target 319,181).
    // Local chars/3.5 is ~210k (already below 225k!), while provider input is 1.5x-1.9x higher.
    for (measured, should_compact) in [(315_000u64, false), (405_000u64, true)] {
        let dir = tempfile::tempdir().unwrap();
        let mut config = settings(0);
        config["compaction"]["enabled"] = json!(true);
        config["compaction"]["summaryRequest"] = json!("separate");
        let turns = if should_compact {
            vec![
                ScriptedTurn::Reply(reply_text("compacted summary")),
                ScriptedTurn::Reply(reply_text("done")),
            ]
        } else {
            vec![ScriptedTurn::Reply(reply_text("done"))]
        };
        let host = common::host_with(
            dir.path(),
            json!([{"id":"m", "contextWindow":400_000, "maxTokens":4096}]),
            config,
            turns,
        )
        .await;
        let mut calibrated_reply = reply_text("ok");
        calibrated_reply.usage.input = measured;
        calibrated_reply.usage.total_tokens = measured;
        let (session, _) = seed(
            &host.axo,
            dir.path(),
            vec![
                user("inspect logs"),
                call("old", "read", json!({"path":"old.txt"})),
                result("old", "read", "o".repeat(70_000)),
                assistant("a".repeat(630_000)),
                call("newest", "read", json!({"path":"newest.txt"})),
                result("newest", "read", "p".repeat(35_000)),
                Message::Assistant(calibrated_reply),
            ],
        )
        .await;
        let mut events = session.subscribe();
        let baseline = entries(&host.axo, &session).await.len();
        assert_eq!(
            within(session.prompt("continue")).await.unwrap(),
            RunOutcome::Done
        );
        let mut saw_maintenance = false;
        while let Ok(event) = events.try_recv() {
            if matches!(
                *event,
                axo::SessionEvent::MaintenanceStart { .. }
                    | axo::SessionEvent::MaintenanceEnd { .. }
            ) {
                saw_maintenance = true;
            }
        }
        let raw = entries(&host.axo, &session).await;
        let added = &raw[baseline..];
        assert!(
            edits(added).is_empty(),
            "calibrated clearing must not commit when provider-scaled tokens remain above target"
        );
        if should_compact {
            assert_eq!(checkpoints(added).len(), 1);
            assert!(saw_maintenance);
        } else {
            assert!(checkpoints(added).is_empty());
            assert!(
                !saw_maintenance,
                "declined early clearing must not emit MaintenanceStart/End"
            );
        }
    }
}

#[tokio::test]
async fn overflow_retry_stays_calibrated_after_omitting_failed_response() {
    // 400k window: clear_at = 300k (early target 225k), trigger = 398,976 (target 319,181).
    // Local prompt is ~240k, provider input is 360k (~1.5x). After clearing `old` (~20k local),
    // uncalibrated ~220k would fit under 319,181, while calibrated ~330k does not.
    let dir = tempfile::tempdir().unwrap();
    let mut config = settings(0);
    config["compaction"]["enabled"] = json!(true);
    config["compaction"]["summaryRequest"] = json!("separate");
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m", "contextWindow":400_000, "maxTokens":4096}]),
        config,
        vec![
            ScriptedTurn::Error("maximum context length exceeded".into()),
            ScriptedTurn::Reply(reply_text("compacted summary")),
            ScriptedTurn::Reply(reply_text("continue")),
            ScriptedTurn::Reply(reply_text("done")),
        ],
    )
    .await;
    let mut calibrated_reply = reply_text("ok");
    calibrated_reply.usage.input = 360_000;
    calibrated_reply.usage.total_tokens = 360_000;
    let (session, _) = seed(
        &host.axo,
        dir.path(),
        vec![
            user("inspect logs"),
            call("old", "read", json!({"path":"old.txt"})),
            result("old", "read", "o".repeat(70_000)),
            assistant("a".repeat(665_000)),
            call("newest", "read", json!({"path":"newest.txt"})),
            result("newest", "read", "p".repeat(105_000)),
            Message::Assistant(calibrated_reply),
        ],
    )
    .await;
    let baseline = entries(&host.axo, &session).await.len();
    assert_eq!(
        within(session.prompt("continue investigating the remaining log entries"))
            .await
            .unwrap(),
        RunOutcome::Done
    );
    let raw = entries(&host.axo, &session).await;
    let added = &raw[baseline..];
    let clearing_edits: Vec<_> = added
        .iter()
        .filter(|s| {
            matches!(
                &*s.entry,
                Entry::ContextEdit {
                    replacement: Some(_),
                    ..
                }
            )
        })
        .collect();
    assert!(
        clearing_edits.is_empty(),
        "overflow clearing must stay calibrated after omit_response wipes prior usage"
    );
    assert_eq!(checkpoints(added).len(), 1);
    assert_eq!(host.api.requests().len(), 4);
}

#[tokio::test]
async fn context_event_stays_calibrated_after_clearing_commits() {
    // 400k window: clear_at = 300k (early target 225k). Local prompt is ~210k with provider
    // input 315k (~1.5x). Clearing `old` (~120k local) leaves ~90k local -> ~135k calibrated,
    // which commits; the emitted Context event must report the calibrated count, not ~90k.
    let dir = tempfile::tempdir().unwrap();
    let mut config = settings(0);
    config["compaction"]["enabled"] = json!(true);
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m", "contextWindow":400_000, "maxTokens":4096}]),
        config,
        vec![ScriptedTurn::Reply(reply_text("done"))],
    )
    .await;
    let mut calibrated_reply = reply_text("ok");
    calibrated_reply.usage.input = 315_000;
    calibrated_reply.usage.total_tokens = 315_000;
    let (session, ids) = seed(
        &host.axo,
        dir.path(),
        vec![
            user("inspect logs"),
            call("old", "read", json!({"path":"old.txt"})),
            result("old", "read", "o".repeat(420_000)),
            assistant("a".repeat(280_000)),
            call("newest", "read", json!({"path":"newest.txt"})),
            result("newest", "read", "p".repeat(35_000)),
            Message::Assistant(calibrated_reply),
        ],
    )
    .await;
    let mut events = session.subscribe();
    let baseline = entries(&host.axo, &session).await.len();
    assert_eq!(
        within(session.prompt("continue")).await.unwrap(),
        RunOutcome::Done
    );
    let mut saw_clear = false;
    let mut context_after_clear = None;
    while let Ok(event) = events.try_recv() {
        match &*event {
            axo::SessionEvent::Entry(seq)
                if matches!(
                    &*seq.entry,
                    Entry::ContextEdit {
                        replacement: Some(_),
                        ..
                    }
                ) =>
            {
                saw_clear = true;
            }
            axo::SessionEvent::Context(usage) if saw_clear && context_after_clear.is_none() => {
                context_after_clear = Some(usage.tokens);
            }
            _ => {}
        }
    }
    let raw = entries(&host.axo, &session).await;
    let added = &raw[baseline..];
    assert_eq!(edits(added), vec![&ids[2]]);
    let prompt_estimate = raw
        .iter()
        .find_map(|s| match &*s.entry {
            Entry::Message {
                base,
                prompt_estimate,
                ..
            } if base.id == *ids.last().unwrap() => *prompt_estimate,
            _ => None,
        })
        .expect("seeded reply carries prompt_estimate");
    let requests = host.api.requests();
    assert_eq!(requests.len(), 1);
    let raw_local = estimated(requests[0].transcript.messages());
    let expected =
        (u128::from(raw_local) * 315_000u128).div_ceil(u128::from(prompt_estimate)) as u64;
    let reported = context_after_clear.expect("clearing commit emits SessionEvent::Context");
    assert_eq!(reported, expected);
    assert!(reported > raw_local);
}

#[tokio::test]
async fn clearing_protect_window_does_not_overshoot_with_second_large_result() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = settings(0);
    config["compaction"]["enabled"] = json!(true);
    // 400k window: protect_window = 40k, clear_at = 300k, early target = 225k.
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m", "contextWindow":400_000, "maxTokens":4096}]),
        config,
        vec![ScriptedTurn::Reply(reply_text("done"))],
    )
    .await;
    let newest = "n".repeat(105_000); // ~30k tokens (protected as newest)
    let second = "s".repeat(105_000); // ~30k tokens (30k + 30k = 60k > 40k -> must be cleared!)
    let first = "f".repeat(700_000); // ~200k tokens (must be cleared)
    let (session, ids) = seed(
        &host.axo,
        dir.path(),
        vec![
            user("check outputs"),
            call("first", "read", json!({"path":"first.txt"})),
            result("first", "read", first),
            call("second", "read", json!({"path":"second.txt"})),
            result("second", "read", second),
            call("newest", "read", json!({"path":"newest.txt"})),
            result("newest", "read", newest.clone()),
            assistant("a".repeat(175_000)),
        ],
    )
    .await;
    let baseline = entries(&host.axo, &session).await.len();
    assert_eq!(
        within(session.prompt("continue")).await.unwrap(),
        RunOutcome::Done
    );
    let raw = entries(&host.axo, &session).await;
    let added = &raw[baseline..];
    assert_eq!(edits(added), vec![&ids[2], &ids[4]]);
    let sent = host.api.requests()[0].transcript.messages().to_vec();
    assert!(sent.iter().any(|m| text(m) == newest));
}
