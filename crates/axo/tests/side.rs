//! Side requests replay the live request, stay out of context, and record what they cost.

use crate::common;

use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use axo::{Entry, EntryId, Error, JsonlStore, SessionEvent, SideRequest, SideUpdate};
use axo_ai::testing::{reply_text, reply_tool_calls};
use axo_ai::{
    AssistantEvent, CacheRetention, Message, Model, ScriptedTurn, SimpleStreamOptions, Streamer,
    Transcript, UserBlock,
};
use common::{journal, options, start_hanging, until, within};
use futures::FutureExt;
use futures::stream::BoxStream;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

fn user_text(message: &Message) -> Option<String> {
    match message {
        Message::User(user) => Some(
            user.content
                .iter()
                .filter_map(UserBlock::as_text)
                .collect::<String>(),
        ),
        _ => None,
    }
}

fn assistant_text(message: &Message) -> Option<String> {
    match message {
        Message::Assistant(assistant) => Some(assistant.text()),
        _ => None,
    }
}

fn side_id(entry: &Option<axo::SeqEntry>) -> EntryId {
    let seq = entry.as_ref().expect("a recorded side entry");
    assert!(matches!(*seq.entry, Entry::Side { .. }), "{seq:?}");
    EntryId(seq.entry.id().unwrap().to_owned())
}

fn ask(prompt: &str) -> SideRequest {
    SideRequest {
        prompt: prompt.into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn side_requests_reuse_the_live_request_thread_and_stay_out_of_context() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host(
        dir.path(),
        ["main", "first", "second", "after"]
            .map(|text| ScriptedTurn::Reply(reply_text(text)))
            .into(),
    )
    .await;
    let session = host.axo.create_session(options(dir.path())).await.unwrap();
    session.prompt("hello").await.unwrap();

    let first = session
        .side(SideRequest {
            max_tokens: Some(50),
            ..ask("what now?")
        })
        .await
        .unwrap();
    assert_eq!(first.text, "first");
    let first_id = side_id(&first.entry);

    let requests = host.api.requests();
    let (main, side) = (&requests[0], &requests[1]);
    let n = main.transcript.messages().len();
    let sent = side.transcript.messages();
    assert_eq!(&sent[..n], main.transcript.messages());
    assert_eq!(assistant_text(&sent[n]).as_deref(), Some("main"));
    let last = user_text(sent.last().unwrap()).unwrap();
    assert!(last.contains("<side-request>"), "{last}");
    assert!(last.ends_with("what now?"), "{last}");
    assert_eq!(side.options.session_id, main.options.session_id);
    assert_eq!(side.options.tool_choice, None);
    assert_eq!(side.options.cache_retention, main.options.cache_retention);
    assert_eq!(
        side.options.max_tokens, None,
        "a live request keeps its cache"
    );

    let second = session
        .side(SideRequest {
            reply_to: Some(first_id.clone()),
            ..ask("and then?")
        })
        .await
        .unwrap();
    assert_eq!(second.text, "second");
    let second_id = side_id(&second.entry);
    let requests = host.api.requests();
    let sent = requests[2].transcript.messages();
    let tail = &sent[sent.len() - 3..];
    assert!(user_text(&tail[0]).unwrap().ends_with("what now?"));
    assert_eq!(assistant_text(&tail[1]).as_deref(), Some("first"));
    assert_eq!(user_text(&tail[2]).as_deref(), Some("and then?"));

    let fork = session.fork(&second_id).await.unwrap();
    let copied = fork.session.attach(None).await.missed;
    assert_eq!(
        copied
            .iter()
            .filter(|seq| matches!(*seq.entry, Entry::Side { .. }))
            .count(),
        2,
        "forks copy side entries"
    );

    session.prompt("continue").await.unwrap();
    let requests = host.api.requests();
    assert!(
        requests[3]
            .transcript
            .messages()
            .iter()
            .all(|message| !user_text(message).is_some_and(|text| text.contains("what now?"))),
        "side exchanges never enter context"
    );
    let lines = journal(&session);
    let sides: Vec<&Value> = lines.iter().filter(|line| line["type"] == "side").collect();
    assert_eq!(sides.len(), 2);
    assert!(sides[0].get("replyTo").is_none());
    assert_eq!(sides[1]["replyTo"], first_id.as_str());
}

#[tokio::test]
async fn side_output_is_repaired_once_and_a_tool_call_fails_without_a_resend() {
    let dir = tempfile::tempdir().unwrap();
    let billed = |mut message: axo_ai::AssistantMessage| {
        message.usage.input = 10;
        ScriptedTurn::Reply(message)
    };
    let host = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_text("main")),
            billed(reply_text("not json")),
            billed(reply_text(r#"{"title":"Fix login"}"#)),
            billed(reply_tool_calls(&[("c1", "read", json!({"path":"x"}))])),
            billed(reply_text("still not json")),
            billed(reply_text(r#"{"name":1}"#)),
        ],
    )
    .await;
    let session = host.axo.create_session(options(dir.path())).await.unwrap();
    session.prompt("hello").await.unwrap();
    let schema = json!({
        "type": "object",
        "required": ["title"],
        "properties": {"title": {"type": "string"}}
    });

    let titled = session
        .side(SideRequest {
            output: Some(schema.clone()),
            record: false,
            ..ask("name it")
        })
        .await
        .unwrap();
    assert_eq!(titled.value, Some(json!({"title":"Fix login"})));
    assert_eq!(titled.usage.input, 20);
    assert!(titled.entry.is_none());
    let requests = host.api.requests();
    let repair = requests[2].transcript.messages();
    assert_eq!(
        assistant_text(&repair[repair.len() - 2]).as_deref(),
        Some("not json")
    );
    assert!(
        user_text(repair.last().unwrap())
            .unwrap()
            .contains("does not match the schema")
    );
    let lines = journal(&session);
    assert!(lines.iter().all(|line| line["type"] != "side"));
    let usage: Vec<&Value> = lines
        .iter()
        .filter(|line| line["type"] == "usage")
        .collect();
    assert_eq!(usage.len(), 1);
    assert_eq!(usage[0]["kind"], "side");

    let acted = session
        .side(SideRequest {
            label: Some("btw".into()),
            ..ask("what changed?")
        })
        .await;
    assert!(matches!(acted, Err(Error::Side(_))), "{acted:?}");
    let requests = host.api.requests();
    assert_eq!(requests.len(), 4, "a tool call is never re-sent");
    assert_eq!(requests[3].options.tool_choice, None);
    let lines = journal(&session);
    assert!(
        lines
            .iter()
            .all(|line| line["type"] != "message" || line["message"]["role"] != "toolResult"),
        "the tool call never ran"
    );
    assert!(
        lines
            .iter()
            .any(|line| line["type"] == "usage" && line["kind"] == "side:btw")
    );

    let failed = session
        .side(SideRequest {
            output: Some(schema),
            ..ask("name it again")
        })
        .await;
    assert!(matches!(failed, Err(Error::Side(_))), "{failed:?}");
    let lines = journal(&session);
    let last_usage = lines
        .iter()
        .rev()
        .find(|line| line["type"] == "usage")
        .unwrap();
    assert!(last_usage["note"].is_string(), "{last_usage}");
}

#[tokio::test]
async fn side_request_on_another_model_runs_beside_an_active_run() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"fast"}]),
        json!({}),
        vec![ScriptedTurn::HangUntilCancel],
    )
    .await;
    host.api
        .lane("fast", vec![ScriptedTurn::Reply(reply_text("Title"))]);
    let session = host.axo.create_session(options(dir.path())).await.unwrap();
    let mut events = session.attach(None).await.events;
    start_hanging(session.prompt("work"), || host.api.requests().len() == 1).await;

    let answer = within(session.side(SideRequest {
        model: Some("test/fast".into()),
        max_tokens: Some(64),
        ..ask("name it")
    }))
    .await
    .unwrap();
    assert_eq!(answer.text, "Title");
    assert!(session.is_running());

    let requests = host.api.requests();
    let side = &requests[1];
    assert_eq!(side.model.id, "fast");
    let sent = side.transcript.messages();
    let Message::System(system) = &sent[0] else {
        panic!("expected the side rules first: {sent:?}");
    };
    assert!(system.content[0].text.contains("side request"));
    let prompt = user_text(&sent[1]).unwrap();
    assert!(prompt.contains("<conversation>"), "{prompt}");
    assert!(prompt.contains("[User]: work"), "{prompt}");
    assert_eq!(side.options.cache_retention, CacheRetention::None);
    assert_ne!(side.options.session_id.as_deref(), Some(session.id()));
    assert_eq!(side.options.max_tokens, Some(64));

    let mut updates = Vec::new();
    within(async {
        loop {
            if let SessionEvent::Side { id, update } = events.recv().await.unwrap().as_ref()
                && *id == answer.id
            {
                let end = matches!(update, SideUpdate::End { .. });
                updates.push(update.clone());
                if end {
                    break;
                }
            }
        }
    })
    .await;
    assert!(
        matches!(updates[0], SideUpdate::Start { .. }),
        "{updates:?}"
    );
    let streamed: String = updates
        .iter()
        .filter_map(|update| match update {
            SideUpdate::Delta { text } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(streamed, "Title");
    assert!(
        matches!(
            updates.last(),
            Some(SideUpdate::End {
                entry_id: Some(_),
                error: None,
                aborted: false
            })
        ),
        "{updates:?}"
    );

    session.abort();
    common::runs_ended(&session, 1).await;
}

#[tokio::test]
async fn shutdown_cancels_a_side_request_and_records_its_usage() {
    let dir = tempfile::tempdir().unwrap();
    let mut partial = reply_text("partial");
    partial.usage.input = 10;
    let host = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_text("main")),
            ScriptedTurn::HangAfter(partial),
        ],
    )
    .await;
    let session = host.axo.create_session(options(dir.path())).await.unwrap();
    session.prompt("hello").await.unwrap();

    let (side, ()) = within(async {
        tokio::join!(session.side(ask("what now?")), async {
            until(|| host.api.requests().len() == 2).await;
            session.shutdown().await;
        })
    })
    .await;
    assert!(matches!(side, Err(Error::SideAborted)), "{side:?}");
    let lines = journal(&session);
    let usage = lines
        .iter()
        .find(|line| line["type"] == "usage")
        .expect("the cancelled request's usage");
    assert_eq!(usage["kind"], "side");
    assert_eq!(usage["usage"]["input"], 10);
}

/// Panics on every request.
struct Panics;

impl Streamer for Panics {
    fn stream(
        &self,
        _: &Model,
        _: Transcript,
        _: SimpleStreamOptions,
        _: CancellationToken,
    ) -> BoxStream<'static, AssistantEvent> {
        panic!("streamer panicked")
    }
}

#[tokio::test]
async fn a_panicking_side_request_still_ends_and_lets_shutdown_return() {
    let dir = tempfile::tempdir().unwrap();
    let (axo, _, _) = common::axo_with(
        dir.path(),
        json!([{"id":"m"}]),
        json!({}),
        Arc::new(JsonlStore::new(dir.path().join("sessions"))),
        Arc::new(Panics),
    )
    .await;
    let session = axo.create_session(options(dir.path())).await.unwrap();
    let mut events = session.attach(None).await.events;

    let side = AssertUnwindSafe(session.side(ask("what now?")))
        .catch_unwind()
        .await;
    assert!(side.is_err(), "the panic reaches the caller");
    let end = within(async {
        loop {
            if let SessionEvent::Side {
                update: update @ SideUpdate::End { .. },
                ..
            } = events.recv().await.unwrap().as_ref()
            {
                break update.clone();
            }
        }
    })
    .await;
    assert!(
        matches!(&end, SideUpdate::End { error: Some(error), aborted: false, .. } if error == "Side request panicked"),
        "{end:?}"
    );
    within(session.shutdown()).await;
}
