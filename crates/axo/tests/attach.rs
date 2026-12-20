//! A client attaching mid-run catches up exactly, and a resubmitted request id starts
//! nothing.

use crate::common;

use std::sync::Arc;

use axo::{
    Entry, PromptPart, PromptRequest, PromptResult, SeqEntry, Session, SessionEvent, SubmissionKind,
};
use axo_agent::{AgentEvent, AgentMessage, CancelReason, RunOutcome};
use axo_ai::testing::reply_text;
use axo_ai::{AssistantBlock, AssistantEvent, Message, ScriptedTurn};
use common::{options, within};
use serde_json::json;
use tokio::task::JoinHandle;

async fn start_hanging_prompt(
    session: &Arc<Session>,
) -> JoinHandle<Result<RunOutcome, axo::Error>> {
    let mut probe = session.attach(None).await.events;
    let run = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("go").await }
    });
    within(async {
        loop {
            if let SessionEvent::Agent(AgentEvent::MessageUpdate {
                event: AssistantEvent::TextDelta { .. },
            }) = &*probe.recv().await.unwrap()
            {
                break;
            }
        }
    })
    .await;
    run
}

#[tokio::test]
async fn attach_mid_run_returns_missed_entries_live_state_and_next_entry() {
    let dir = tempfile::tempdir().unwrap();
    let axo = common::host(dir.path(), vec![ScriptedTurn::HangUntilCancel])
        .await
        .axo;
    let session = Arc::new(axo.create_session(options(dir.path())).await.unwrap());
    let run = start_hanging_prompt(&session).await;

    let all = session.attach(None).await.missed;
    let seq = all[all.len() / 2].seq;
    let attach = session.attach(Some(seq)).await;
    let expected: Vec<SeqEntry> = all
        .iter()
        .filter(|entry| entry.seq > seq)
        .cloned()
        .collect();
    assert!(!expected.is_empty());
    assert_eq!(attach.missed, expected);
    // Snapshots share the journal's entries rather than copying the history.
    assert!(
        attach
            .missed
            .iter()
            .zip(&expected)
            .all(|(missed, earlier)| Arc::ptr_eq(&missed.entry, &earlier.entry))
    );

    assert!(attach.live.run_id.is_some());
    let streaming = attach.live.streaming.expect("a partial message");
    assert!(
        matches!(streaming.content.as_slice(), [AssistantBlock::Text { text, .. }] if text == "partial"),
        "{streaming:?}"
    );

    session.abort();
    let mut events = attach.events;
    within(async {
        loop {
            if let SessionEvent::Entry(entry) = &*events.recv().await.unwrap() {
                assert_eq!(entry.seq, all.last().unwrap().seq + 1);
                assert!(matches!(
                    *entry.entry,
                    Entry::Message {
                        message: AgentMessage::Llm(Message::Assistant(_)),
                        ..
                    }
                ));
                let later = session.attach(Some(entry.seq - 1)).await.missed;
                assert!(Arc::ptr_eq(&later[0].entry, &entry.entry));
                break;
            }
        }
    })
    .await;
    assert_eq!(
        within(run).await.unwrap().unwrap(),
        RunOutcome::Aborted(CancelReason::User)
    );
}

/// Attaching right after a follow-up's submission is written sees it queued, or receives the
/// `QueueChanged` that queues it; it is never lost in between.
#[tokio::test]
async fn attach_after_a_follow_up_submission_sees_it_queued_or_the_queue_change() {
    let dir = tempfile::tempdir().unwrap();
    let common::Host { axo, .. } =
        common::host(dir.path(), vec![ScriptedTurn::HangUntilCancel]).await;
    let session = Arc::new(axo.create_session(options(dir.path())).await.unwrap());
    let run = start_hanging_prompt(&session).await;
    let mut probe = session.attach(None).await.events;
    let follow_up = tokio::spawn({
        let session = session.clone();
        async move { session.follow_up("switch").await }
    });
    let (seq, id) = within(async {
        loop {
            if let SessionEvent::Entry(seq) = &*probe.recv().await.unwrap()
                && let Entry::Submission {
                    kind: SubmissionKind::FollowUp,
                    submission_id,
                    ..
                } = &*seq.entry
            {
                break (seq.seq, submission_id.clone());
            }
        }
    })
    .await;
    let mut attach = within(session.attach(Some(seq))).await;
    assert!(attach.missed.is_empty());
    if attach.live.queued.is_empty() {
        within(async {
            while !matches!(
                &*attach.events.recv().await.unwrap(),
                SessionEvent::QueueChanged
            ) {}
        })
        .await;
    }
    let snapshot = within(session.attach(Some(seq))).await;
    assert!(matches!(snapshot.live.queued.as_slice(), [item] if item.submission_id == id));
    within(follow_up).await.unwrap().unwrap();

    within(session.follow_up("later")).await.unwrap();
    within(session.steer("now")).await.unwrap();
    let snapshot = within(session.attach(Some(seq))).await;
    let texts: Vec<_> = snapshot
        .live
        .queued
        .iter()
        .map(|item| {
            let [PromptPart::Text { text }] = item.parts.as_slice() else {
                panic!("expected a text submission");
            };
            text.as_str()
        })
        .collect();
    assert_eq!(texts, ["now", "switch", "later"]);
    session.abort();
    assert_eq!(
        within(run).await.unwrap().unwrap(),
        RunOutcome::Aborted(CancelReason::User)
    );
}

#[tokio::test]
async fn prompt_with_a_repeated_request_id_submits_and_runs_once() {
    let dir = tempfile::tempdir().unwrap();
    let axo = common::host(dir.path(), vec![ScriptedTurn::Reply(reply_text("hi"))])
        .await
        .axo;
    let session = axo.create_session(options(dir.path())).await.unwrap();
    let request = PromptRequest {
        input: "hello".into(),
        request_id: Some("r1".into()),
    };

    let PromptResult::Settled {
        submission,
        outcome,
    } = within(session.prompt_with(request.clone())).await.unwrap()
    else {
        panic!("the first request runs");
    };
    assert_eq!(outcome, RunOutcome::Done);
    let PromptResult::Duplicate(existing) = within(session.prompt_with(request)).await.unwrap()
    else {
        panic!("the repeated request is a duplicate");
    };
    assert_eq!(existing, submission);

    let (_, entries) = axo.open_session_read(session.path()).await.unwrap();
    let count = |pick: fn(&Entry) -> bool| entries.iter().filter(|seq| pick(&seq.entry)).count();
    assert_eq!(count(|entry| matches!(entry, Entry::Submission { .. })), 1);
    assert_eq!(count(|entry| matches!(entry, Entry::RunStart { .. })), 1);
    assert_eq!(count(|entry| matches!(entry, Entry::RunEnd { .. })), 1);
    let Entry::Submission { submission_id, .. } = &*submission.entry else {
        panic!("a submission entry");
    };
    assert!(entries.iter().any(|seq| matches!(
        &*seq.entry,
        Entry::Message { message: AgentMessage::Llm(Message::User(_)), submission_id: Some(id), .. }
            if id == submission_id
    )));
}

#[tokio::test]
async fn attach_mid_tool_call_includes_raw_streaming_args() {
    use std::collections::BTreeMap;
    use tokio::sync::Notify;

    struct StreamingToolStreamer {
        release_end: Arc<Notify>,
        release_done: Arc<Notify>,
    }

    impl axo_ai::Streamer for StreamingToolStreamer {
        fn stream(
            &self,
            model: &axo_ai::Model,
            _transcript: axo_ai::Transcript,
            _opts: axo_ai::SimpleStreamOptions,
            _cancel: tokio_util::sync::CancellationToken,
        ) -> futures::stream::BoxStream<'static, AssistantEvent> {
            let release_end = self.release_end.clone();
            let release_done = self.release_done.clone();
            let model = model.clone();
            let (tx, rx) = futures::channel::mpsc::unbounded();
            tokio::spawn(async move {
                let mut msg = axo_ai::AssistantMessage::empty(&model);
                let _ = tx.unbounded_send(AssistantEvent::Start {
                    partial: msg.clone(),
                });
                let _ = tx.unbounded_send(AssistantEvent::ToolCallStart {
                    content_index: 0,
                    id: "c1".into(),
                    name: "read".into(),
                });
                let _ = tx.unbounded_send(AssistantEvent::ToolCallDelta {
                    content_index: 0,
                    delta: r#"{"path":"a"#.into(),
                });
                release_end.notified().await;
                let mut args = axo_ai::JsonMap::new();
                args.insert("path".into(), json!("a.txt"));
                let call = axo_ai::ToolCall {
                    id: "c1".into(),
                    name: "read".into(),
                    arguments: args,
                    arguments_error: None,
                    thought_signature: None,
                };
                let block = AssistantBlock::ToolCall(call);
                msg.content.push(block.clone());
                let _ = tx.unbounded_send(AssistantEvent::ToolCallEnd {
                    content_index: 0,
                    block,
                });
                release_done.notified().await;
                msg.stop_reason = axo_ai::StopReason::Stop;
                let _ = tx.unbounded_send(AssistantEvent::Done {
                    reason: axo_ai::StopReason::Stop,
                    message: msg,
                });
            });
            Box::pin(rx)
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let release_end = Arc::new(Notify::new());
    let release_done = Arc::new(Notify::new());
    let (axo, _, _) = common::axo_with(
        dir.path(),
        json!([{"id": "m"}]),
        json!({}),
        Arc::new(axo::JsonlStore::new(dir.path().join("sessions"))),
        Arc::new(StreamingToolStreamer {
            release_end: release_end.clone(),
            release_done: release_done.clone(),
        }),
    )
    .await;
    let session = Arc::new(axo.create_session(options(dir.path())).await.unwrap());
    let mut probe = session.attach(None).await.events;
    let run = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("go").await }
    });

    within(async {
        loop {
            if matches!(
                &*probe.recv().await.unwrap(),
                SessionEvent::Agent(AgentEvent::MessageUpdate {
                    event: AssistantEvent::ToolCallDelta { .. },
                    ..
                })
            ) {
                break;
            }
        }
    })
    .await;

    let mid = within(session.attach(None)).await;
    assert_eq!(
        mid.live.streaming_tool_args,
        BTreeMap::from([(0, r#"{"path":"a"#.to_owned())])
    );

    release_end.notify_one();
    within(async {
        loop {
            if matches!(
                &*probe.recv().await.unwrap(),
                SessionEvent::Agent(AgentEvent::MessageUpdate {
                    event: AssistantEvent::ToolCallEnd { .. },
                    ..
                })
            ) {
                break;
            }
        }
    })
    .await;

    let after = within(session.attach(None)).await;
    assert!(after.live.streaming_tool_args.is_empty());

    session.abort();
    release_done.notify_one();
    let _ = within(run).await.unwrap();
    session.shutdown().await;
}
