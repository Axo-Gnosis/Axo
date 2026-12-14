//! Chat Completions request shaping and stream decoding against a scripted server.

use axo_ai::testing::{fixture_model, serve_http};
use axo_ai::{
    Api, ApiKind, AssistantBlock, AssistantEvent, AssistantMessage, CacheRetention, CompletionsApi,
    Message, Model, ModelAuth, ReasoningReplay, SimpleStreamOptions, StopReason, StreamOptions,
    ToolCall, ToolResultMessage, Transcript, UserBlock, UserMessage, is_retryable_error,
};
use futures::StreamExt;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

fn sse(frames: &[Value]) -> String {
    axo_ai::testing::sse_response(frames, true)
}

fn stop(delta: Value) -> String {
    sse(&[json!({"choices": [{"delta": delta, "finish_reason": "stop"}]})])
}

fn model(provider: &str, url: &str) -> Model {
    fixture_model(
        provider,
        "m",
        "M",
        ApiKind::OpenAiCompletions,
        url.into(),
        200_000,
    )
}

fn user(text: &str) -> Message {
    Message::User(UserMessage {
        content: vec![UserBlock::Text { text: text.into() }],
        timestamp: 0,
    })
}

async fn run(
    model: &Model,
    messages: Vec<Message>,
    simple: SimpleStreamOptions,
) -> AssistantMessage {
    let events: Vec<_> = CompletionsApi::new(reqwest::Client::new())
        .stream(
            model,
            Transcript::new(messages),
            StreamOptions {
                simple,
                auth: ModelAuth {
                    api_key: Some("synthetic-key".into()),
                    ..Default::default()
                },
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .collect()
        .await;
    match events.into_iter().last().unwrap() {
        AssistantEvent::Error { message, .. } | AssistantEvent::Done { message, .. } => message,
        event => panic!("not terminal: {event:?}"),
    }
}

/// An assistant tool call without text, and its result.
fn tool_history(model: &Model) -> Vec<Message> {
    let mut assistant = AssistantMessage::empty(model);
    assistant.content.push(AssistantBlock::ToolCall(ToolCall {
        id: "c1".into(),
        name: "read".into(),
        arguments: Default::default(),
        arguments_error: None,
        thought_signature: None,
    }));
    assistant.stop_reason = StopReason::ToolUse;
    vec![
        user("go"),
        Message::Assistant(assistant),
        Message::ToolResult(ToolResultMessage {
            tool_call_id: "c1".into(),
            tool_name: "read".into(),
            content: vec![UserBlock::Text { text: "ok".into() }],
            details: None,
            is_error: false,
            timestamp: 0,
            duration_ms: None,
        }),
    ]
}

#[tokio::test]
async fn compat_flags_shape_tools_content_and_cache_key() {
    let reply = || stop(json!({"content": "ok"}));
    let (url, server) = serve_http([reply(), reply(), reply(), reply()].into_iter());
    let session = SimpleStreamOptions {
        session_id: Some("s".repeat(70)),
        ..Default::default()
    };

    // Defaults: no empty tool list, null content, no cache key off OpenAI's own host.
    let plain = model("lab", &url);
    run(&plain, tool_history(&plain), session.clone()).await;

    let mut flagged = model("lab", &url);
    flagged.compat.requires_tools_with_tool_history = Some(true);
    flagged.compat.requires_non_null_assistant_content = Some(true);
    flagged.compat.prompt_cache_key_mode = Some(axo_ai::model::PromptCacheKeyMode::Enabled);
    run(&flagged, tool_history(&flagged), session.clone()).await;
    // No tool history: the flag alone sends nothing.
    run(&flagged, vec![user("go")], session.clone()).await;
    // No cache, no key.
    run(
        &flagged,
        vec![user("go")],
        SimpleStreamOptions {
            cache_retention: CacheRetention::None,
            ..session
        },
    )
    .await;

    let bodies: Vec<Value> = server.join().unwrap().into_iter().map(|(_, b)| b).collect();
    assert!(bodies[0].get("tools").is_none());
    assert_eq!(bodies[0]["messages"][1]["content"], Value::Null);
    assert!(bodies[0].get("prompt_cache_key").is_none());
    assert_eq!(bodies[0]["messages"][0]["role"], "user");

    assert_eq!(bodies[1]["tools"], json!([]));
    assert_eq!(bodies[1]["messages"][1]["content"], "");
    assert_eq!(bodies[1]["prompt_cache_key"], "s".repeat(64));

    assert!(bodies[2].get("tools").is_none());
    assert!(bodies[3].get("prompt_cache_key").is_none());
}

#[tokio::test]
async fn open_router_native_finish_reason_is_recorded_and_flags_empty_stops() {
    let native = |finish: &str, native: &str, delta: Value| {
        sse(&[json!({"choices": [{
            "delta": delta, "finish_reason": finish, "native_finish_reason": native,
        }]})])
    };
    let (url, server) = serve_http(
        [
            native("stop", "MALFORMED_RESPONSE", json!({"reasoning": "hm"})),
            native("stop", "MALFORMED_RESPONSE", json!({"content": "hi"})),
            native("error", "SAFETY", json!({})),
            native("stop", "stop", json!({"content": "hi"})),
            native("stop", "MALFORMED_RESPONSE", json!({"reasoning": "hm"})),
        ]
        .into_iter(),
    );
    let open_router = model("openrouter", &url);

    let empty = run(&open_router, vec![user("go")], Default::default()).await;
    assert_eq!(empty.stop_reason, StopReason::Error);
    assert_eq!(
        empty.error_message.as_deref(),
        Some("OpenRouter returned an empty response (native_finish_reason: MALFORMED_RESPONSE)")
    );
    assert_eq!(
        empty.raw_stop_reason.as_deref(),
        Some("stop.MALFORMED_RESPONSE")
    );
    assert!(is_retryable_error(&empty));

    let visible = run(&open_router, vec![user("go")], Default::default()).await;
    assert_eq!(visible.stop_reason, StopReason::Stop);

    let failed = run(&open_router, vec![user("go")], Default::default()).await;
    assert_eq!(
        failed.error_message.as_deref(),
        Some("Provider finish_reason: error (native_finish_reason: SAFETY)")
    );
    assert_eq!(failed.raw_stop_reason.as_deref(), Some("error.SAFETY"));

    let same = run(&open_router, vec![user("go")], Default::default()).await;
    assert_eq!(same.raw_stop_reason.as_deref(), Some("stop"));

    // Other providers' extra fields are not interpreted.
    let other = run(&model("lab", &url), vec![user("go")], Default::default()).await;
    assert_eq!(other.stop_reason, StopReason::Stop);
    assert_eq!(other.raw_stop_reason.as_deref(), Some("stop"));
    assert_eq!(server.join().unwrap().len(), 5);
}

#[tokio::test]
async fn reasoning_replay_data_round_trips() {
    let opaque = sse(&[
        json!({"choices": [{"delta": {"reasoning_text": "think", "reasoning_opaque": "o1"}}]}),
        json!({"choices": [{"delta": {"reasoning_opaque": "o2", "content": "hi"}, "finish_reason": "stop"}]}),
    ]);
    let details = sse(&[json!({"choices": [{"delta": {"reasoning_details": [
            {"type": "reasoning.text", "text": "a", "index": 0},
            {"type": "reasoning.text", "text": "b", "index": 0},
            {"type": "reasoning.text", "signature": "sig", "index": 0},
            {"type": "reasoning.text", "text": "c", "index": 1},
            {"type": "reasoning.text", "index": 1},
        ], "content": "hi"}, "finish_reason": "stop"}]})]);
    let (url, server) = serve_http([opaque, stop(json!({"content": "ok"})), details].into_iter());
    let model = model("github-copilot", &url);

    let reply = run(&model, vec![user("go")], Default::default()).await;
    assert_eq!(
        reply.content[0],
        AssistantBlock::Thinking {
            thinking: "think".into(),
            replay: Some(ReasoningReplay::ReasoningOpaque {
                opaque: "o2".into(),
                field: Some("reasoning_text".into()),
            }),
            redacted: false,
        }
    );
    run(
        &model,
        vec![user("go"), Message::Assistant(reply), user("more")],
        Default::default(),
    )
    .await;

    let reply = run(&model, vec![user("go")], Default::default()).await;
    let AssistantBlock::Thinking { replay, .. } = &reply.content[0] else {
        panic!("{:?}", reply.content);
    };
    // Same-index text merges, the signature-only delta lands on its entry, another index
    // stays discrete, and a delta with neither text nor signature is dropped.
    assert_eq!(
        replay,
        &Some(ReasoningReplay::ReasoningDetails(json!([
            {"type": "reasoning.text", "text": "ab", "index": 0, "signature": "sig"},
            {"type": "reasoning.text", "text": "c", "index": 1},
        ])))
    );

    let requests = server.join().unwrap();
    let replayed = &requests[1].1["messages"][1];
    assert_eq!(replayed["reasoning_opaque"], "o2");
    assert_eq!(replayed["reasoning_text"], "think");
    assert_eq!(replayed["content"], "hi");
}
