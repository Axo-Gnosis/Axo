use std::collections::BTreeMap;

use axo_ai::testing::{fixture_model, http_header_values, serve_http};
use axo_ai::{
    Api, ApiKind, AssistantBlock, AssistantEvent, AssistantMessage, GoogleApi, Message, Model,
    ModelAuth, ReasoningReplay, SimpleStreamOptions, StopReason, StreamOptions, SystemMessage,
    TextBlock, ThinkingLevel, ToolCall, ToolChoice, ToolResultMessage, ToolSpec, Transcript,
    UserBlock, UserMessage,
};
use futures::StreamExt;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

fn sse(frames: &[Value]) -> String {
    axo_ai::testing::sse_response(frames, false)
}

fn gemini(url: &str, id: &str, mapped: bool) -> Model {
    let mut model = fixture_model(
        "google",
        id,
        id,
        ApiKind::GoogleGenerativeAi,
        url.into(),
        1_000_000,
    );
    model.reasoning = true;
    if mapped {
        model.thinking_level_map = Some(BTreeMap::from([
            (ThinkingLevel::Off, None),
            (ThinkingLevel::Medium, Some("medium".into())),
        ]));
    }
    model
}

async fn run(model: &Model, transcript: Transcript) -> Vec<AssistantEvent> {
    run_with_auth(
        model,
        transcript,
        ModelAuth {
            api_key: Some("synthetic-key".into()),
            ..Default::default()
        },
    )
    .await
}

async fn run_with_auth(
    model: &Model,
    transcript: Transcript,
    auth: ModelAuth,
) -> Vec<AssistantEvent> {
    run_with(model, transcript, auth, None).await
}

async fn run_with(
    model: &Model,
    transcript: Transcript,
    auth: ModelAuth,
    tool_choice: Option<ToolChoice>,
) -> Vec<AssistantEvent> {
    GoogleApi::new(reqwest::Client::new())
        .stream(
            model,
            transcript,
            StreamOptions {
                simple: SimpleStreamOptions {
                    thinking: ThinkingLevel::Medium,
                    tool_choice,
                    ..Default::default()
                },
                auth,
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .collect()
        .await
}

fn terminal(events: &[AssistantEvent]) -> &AssistantMessage {
    match events.last().unwrap() {
        AssistantEvent::Done { message, .. } | AssistantEvent::Error { message, .. } => message,
        event => panic!("not terminal: {event:?}"),
    }
}

fn call(id: &str, signature: Option<&str>) -> AssistantBlock {
    AssistantBlock::ToolCall(ToolCall {
        id: id.into(),
        name: "read".into(),
        arguments: json!({"path": id}).as_object().unwrap().clone(),
        arguments_error: None,
        thought_signature: signature.map(Into::into),
    })
}

fn result(id: &str, content: Vec<UserBlock>) -> Message {
    Message::ToolResult(ToolResultMessage {
        tool_call_id: id.into(),
        tool_name: "read".into(),
        content,
        details: None,
        is_error: false,
        timestamp: 0,
        duration_ms: None,
    })
}

#[tokio::test]
async fn google_round_trip() {
    let reply = sse(&[
        json!({"responseId": "r1", "modelVersion": "gemini-test-001", "candidates": [{"content": {"parts": [
            {"text": "plan", "thought": true, "thoughtSignature": "c2lnMQ=="}
        ]}}]}),
        json!({"candidates": [{"content": {"parts": [
            {"text": "Hello", "thoughtSignature": "c2lnMg=="},
            {"functionCall": {"name": "read", "args": {"path": "a"}, "id": "fc1"}, "thoughtSignature": "c2lnMw=="}
        ]}, "finishReason": "STOP"}],
         "usageMetadata": {"promptTokenCount": 10, "candidatesTokenCount": 5, "thoughtsTokenCount": 3,
                           "totalTokenCount": 18, "cachedContentTokenCount": 4}}),
    ]);
    let wrapped = sse(&[json!({"response": {"candidates": [{
        "content": {"parts": [{"text": "done"}]}, "finishReason": "STOP"
    }]}})]);
    let failing = sse(&[json!({"response": {
        "error": {"code": 429, "message": "quota", "status": "RESOURCE_EXHAUSTED"}
    }})]);
    let (url, server) = serve_http([reply, wrapped, failing].into_iter());
    let model = gemini(&url, "gemini-test", true);
    let system = Message::System(SystemMessage {
        content: vec![TextBlock {
            text: "Be brief.".into(),
        }],
        tools_added: vec![ToolSpec {
            name: "read".into(),
            description: "Read".into(),
            parameters: json!({"type": "object", "properties": {"mode": {"const": "fast", "enum": ["slow", "fast"]}}}),
            raw_input: None,
        }],
        ..Default::default()
    });
    let user = Message::User(UserMessage {
        content: vec![UserBlock::Text { text: "hi".into() }],
        timestamp: 0,
    });

    // 1. Thought, signed text and a signed call decode into blocks, usage and ToolUse.
    let events = run(&model, Transcript::new(vec![system.clone(), user.clone()])).await;
    let kinds: Vec<&str> = events
        .iter()
        .map(|event| match event {
            AssistantEvent::Start { .. } => "start",
            AssistantEvent::ThinkingStart { .. } => "thinking",
            AssistantEvent::ThinkingDelta { .. } => "thinking-delta",
            AssistantEvent::ThinkingEnd { .. } => "thinking-end",
            AssistantEvent::TextStart { .. } => "text",
            AssistantEvent::TextDelta { .. } => "text-delta",
            AssistantEvent::TextEnd { .. } => "text-end",
            AssistantEvent::ToolCallStart { .. } => "call",
            AssistantEvent::ToolCallDelta { .. } => "call-delta",
            AssistantEvent::ToolCallEnd { .. } => "call-end",
            AssistantEvent::Done { .. } => "done",
            AssistantEvent::Error { .. } => "error",
        })
        .collect();
    assert_eq!(
        kinds,
        [
            "start",
            "thinking",
            "thinking-delta",
            "thinking-end",
            "text",
            "text-delta",
            "text-end",
            "call",
            "call-delta",
            "call-end",
            "done"
        ]
    );
    let first = terminal(&events).clone();
    assert_eq!(first.stop_reason, StopReason::ToolUse);
    assert_eq!(first.response_id.as_deref(), Some("r1"));
    assert_eq!(first.response_model.as_deref(), Some("gemini-test-001"));
    assert_eq!(first.provider_thinking_level.as_deref(), Some("MEDIUM"));
    let usage = &first.usage;
    assert_eq!(
        (
            usage.input,
            usage.cache_read,
            usage.output,
            usage.reasoning,
            usage.total_tokens
        ),
        (6, 4, 8, Some(3), 18)
    );
    assert!(matches!(
        &first.content[0],
        AssistantBlock::Thinking { replay: Some(ReasoningReplay::GoogleThoughtSignature(s)), .. } if s == "c2lnMQ=="
    ));

    // 2. The replay carries every signature, the call id, merged results and the sentinel
    //    on another model's unsigned call; the reply arrives in the Cloud Code envelope.
    let mut foreign = AssistantMessage::empty(&gemini(&url, "other", false));
    foreign.content = vec![call("x", None), call("y", Some("not base64!"))];
    let transcript = Transcript::new(vec![
        system,
        user,
        Message::Assistant(foreign),
        result("x", vec![UserBlock::Text { text: "one".into() }]),
        result(
            "y",
            vec![UserBlock::Image {
                data: "aW1n".into(),
                mime_type: "image/png".into(),
            }],
        ),
        Message::Assistant(first),
        result("fc1", vec![UserBlock::Text { text: "a".into() }]),
    ]);
    let auth = ModelAuth {
        headers: BTreeMap::from([("X-Goog-API-Key".into(), "header-without-credential".into())]),
        ..Default::default()
    };
    let events = run_with_auth(&model, transcript.clone(), auth).await;
    let second = terminal(&events);
    assert_eq!(second.stop_reason, StopReason::Stop, "{second:?}");
    assert!(matches!(&second.content[..], [AssistantBlock::Text { text, .. }] if text == "done"));

    // 3. A budget model sends a budget; an in-band error fails the stream with its code.
    let budget = gemini(&url, "gemini-budget", false);
    let events = run(&budget, transcript).await;
    let third = terminal(&events);
    assert_eq!(third.stop_reason, StopReason::Error);
    assert_eq!(
        third.error_message.as_deref(),
        Some("Google API stream error (RESOURCE_EXHAUSTED)")
    );
    assert_eq!(third.failure.as_ref().unwrap().code.as_deref(), Some("429"));

    let requests = server.join().unwrap();
    let (head, body) = &requests[0];
    assert!(
        head.starts_with("POST /models/gemini-test:streamGenerateContent?alt=sse "),
        "{head}"
    );
    assert_eq!(
        http_header_values(head, "x-goog-api-key").collect::<Vec<_>>(),
        ["synthetic-key"]
    );
    assert_eq!(body["systemInstruction"]["parts"][0]["text"], "Be brief.");
    let declaration = &body["tools"][0]["functionDeclarations"][0];
    assert_eq!(
        declaration["parametersJsonSchema"]["properties"]["mode"],
        json!({"enum": ["fast"]})
    );
    assert_eq!(
        body["generationConfig"]["thinkingConfig"],
        json!({"includeThoughts": true, "thinkingLevel": "MEDIUM"})
    );

    assert_eq!(
        http_header_values(&requests[1].0, "x-goog-api-key").collect::<Vec<_>>(),
        ["header-without-credential"]
    );
    let contents = requests[1].1["contents"].as_array().unwrap().clone();
    let roles: Vec<&str> = contents
        .iter()
        .map(|turn| turn["role"].as_str().unwrap())
        .collect();
    assert_eq!(roles, ["user", "model", "user", "user", "model", "user"]);
    assert_eq!(
        contents[1]["parts"],
        json!([
            {"functionCall": {"name": "read", "args": {"path": "x"}, "id": "x"},
             "thoughtSignature": "skip_thought_signature_validator"},
            {"functionCall": {"name": "read", "args": {"path": "y"}, "id": "y"},
             "thoughtSignature": "skip_thought_signature_validator"},
        ])
    );
    assert_eq!(
        contents[2]["parts"],
        json!([
            {"functionResponse": {"name": "read", "id": "x", "response": {"output": "one"}}},
            {"functionResponse": {"name": "read", "id": "y", "response": {"output": "(see attached image)"}}},
        ])
    );
    assert_eq!(
        contents[3]["parts"],
        json!([
            {"text": "Tool result image:"},
            {"inlineData": {"mimeType": "image/png", "data": "aW1n"}},
        ])
    );
    assert_eq!(
        contents[4]["parts"],
        json!([
            {"thought": true, "text": "plan", "thoughtSignature": "c2lnMQ=="},
            {"text": "Hello", "thoughtSignature": "c2lnMg=="},
            {"functionCall": {"name": "read", "args": {"path": "a"}, "id": "fc1"},
             "thoughtSignature": "c2lnMw=="},
        ])
    );

    assert_eq!(
        requests[2].1["generationConfig"]["thinkingConfig"],
        json!({"includeThoughts": true, "thinkingBudget": 8192})
    );
}

#[tokio::test]
async fn google_stream_errors_keep_only_safe_classification_fields() {
    const SECRET: &str = "synthetic-credential-do-not-echo";
    let error = json!({"error": {
        "code": 403,
        "message": format!("Rejected bearer {SECRET}"),
        "status": SECRET,
        "details": [{"credential": SECRET}],
        "should_retry": true,
        "retry_after_ms": 1,
    }});
    let malformed = json!({"error": {"code": SECRET, "type": SECRET}});
    let (url, server) = serve_http(
        [
            sse(std::slice::from_ref(&error)),
            sse(&[json!({"response": error})]),
            sse(&[malformed]),
        ]
        .into_iter(),
    );
    let model = gemini(&url, "fixture", false);
    for code in [Some(403), Some(403), None] {
        let events = run(&model, Transcript::default()).await;
        let message = terminal(&events);
        assert_eq!(message.stop_reason, StopReason::Error);
        assert_eq!(
            message.error_message.as_deref(),
            Some("Google API stream error")
        );
        assert_eq!(
            message.failure,
            code.map(|status| axo_ai::ProviderFailure {
                status: Some(status),
                code: Some(status.to_string()),
                ..Default::default()
            })
        );
        assert!(!serde_json::to_string(&events).unwrap().contains(SECRET));
    }
    assert_eq!(server.join().unwrap().len(), 3);
}

#[tokio::test]
async fn google_replays_signed_parts_and_parallel_results_without_merging() {
    let signed = json!([
        {"text": "think 1", "thought": true, "thoughtSignature": "c2lnMQ=="},
        {"text": "think 2", "thought": true, "thoughtSignature": "c2lnMg=="},
        {"text": "answer 1", "thoughtSignature": "c2lnMw=="},
        {"text": "answer 2", "thoughtSignature": "c2lnNA=="},
        {"text": "unsigned"},
    ]);
    let reply = sse(&[
        json!({"response": {"candidates": [{"content": {"parts": signed}}]}}),
        json!({"response": {"candidates": [{"finishReason": "STOP", "content": {"parts": [
            {"functionCall": {"name": "read", "args": {"path": "a"}}, "thoughtSignature": "c2lnNQ=="},
            {"functionCall": {"name": "read", "args": {"path": "b"}}}
        ]}}]}}),
    ]);
    let follow_up = sse(&[json!({"response": {"candidates": [{
        "finishReason": "STOP", "content": {"parts": [{"text": "done"}]}
    }]}})]);
    let (url, server) = serve_http([reply, follow_up].into_iter());
    let model = gemini(&url, "fixture", false);
    let user = Message::User(UserMessage {
        content: vec![UserBlock::Text {
            text: "read two files".into(),
        }],
        timestamp: 0,
    });
    let first = terminal(&run(&model, Transcript::new(vec![user.clone()])).await).clone();
    assert_eq!(first.stop_reason, StopReason::ToolUse);
    assert_eq!(first.raw_stop_reason.as_deref(), Some("STOP"));
    let ids: Vec<String> = first.tool_calls().map(|call| call.id.clone()).collect();
    assert_eq!(ids.len(), 2);
    assert_ne!(ids[0], ids[1]);

    let tool_result =
        |idx: usize, body: &str| result(&ids[idx], vec![UserBlock::Text { text: body.into() }]);
    let transcript = Transcript::new(vec![
        user,
        Message::Assistant(first),
        tool_result(1, "B"),
        tool_result(0, "A"),
    ]);
    let events = run(&model, transcript).await;
    assert_eq!(terminal(&events).stop_reason, StopReason::Stop);

    let requests = server.join().unwrap();
    let replay = &requests[1].1["contents"];
    let parts = replay[1]["parts"].as_array().unwrap();
    let signed = signed.as_array().unwrap();
    assert_eq!(&parts[..signed.len()], signed);
    assert_eq!(parts[5]["thoughtSignature"], "c2lnNQ==");
    assert_eq!(parts[5]["functionCall"]["id"], ids[0]);
    assert_eq!(parts[6]["functionCall"]["id"], ids[1]);
    assert_eq!(
        replay[2]["parts"],
        json!([
            {"functionResponse": {"name": "read", "id": ids[0], "response": {"output": "A"}}},
            {"functionResponse": {"name": "read", "id": ids[1], "response": {"output": "B"}}},
        ])
    );
}

#[tokio::test]
async fn google_does_not_promote_blocked_or_continued_calls() {
    let reply = |reason| {
        sse(&[json!({"response": {"candidates": [{
            "finishReason": reason, "content": {"parts": [{"functionCall": {"name": "read"}}]}
        }]}})])
    };
    let (url, server) =
        serve_http([reply("SAFETY"), reply("CONTINUATION"), reply("MAX_TOKENS")].into_iter());
    let model = gemini(&url, "fixture", false);
    for (raw, expected) in [
        ("SAFETY", StopReason::Error),
        ("CONTINUATION", StopReason::Length),
        ("MAX_TOKENS", StopReason::Length),
    ] {
        let events = run(&model, Transcript::default()).await;
        let message = terminal(&events);
        assert_eq!(message.stop_reason, expected);
        assert_eq!(message.raw_stop_reason.as_deref(), Some(raw));
        assert_eq!(message.tool_calls().count(), 1);
    }
    assert_eq!(server.join().unwrap().len(), 3);
}

#[tokio::test]
async fn google_failed_finish_keeps_usage_and_prompt_blocks_wait_for_the_end() {
    let failed = sse(&[json!({
        "candidates": [{"finishReason": "MALFORMED_RESPONSE", "content": {"parts": [{"text": "x"}]}}],
        "usageMetadata": {"promptTokenCount": 7, "candidatesTokenCount": 2, "totalTokenCount": 9},
    })]);
    let blocked = sse(&[json!({
        "candidates": [{"content": {"parts": [{"text": "x"}]}}],
        "promptFeedback": {
            "blockReason": "SAFETY", "blockReasonMessage": "nope",
            "safetyRatings": [{"category": "HARM", "probability": "HIGH"}, {"category": "OTHER"}],
        },
    })]);
    let block_then_finish = sse(&[
        json!({"promptFeedback": {"blockReason": "OTHER"}}),
        json!({"candidates": [{"finishReason": "STOP", "content": {"parts": [{"text": "ok"}]}}]}),
    ]);
    let cut = sse(&[json!({"candidates": [{"content": {"parts": [{"text": "x"}]}}]})]);
    let (url, server) = serve_http([failed, blocked, block_then_finish, cut].into_iter());
    let model = gemini(&url, "fixture", false);

    let events = run(&model, Transcript::default()).await;
    let message = terminal(&events);
    assert_eq!(message.stop_reason, StopReason::Error);
    assert_eq!(
        message.error_message.as_deref(),
        Some("Provider stopped with: MALFORMED_RESPONSE")
    );
    assert_eq!((message.usage.input, message.usage.output), (7, 2));
    assert!(axo_ai::is_retryable_error(message));

    let events = run(&model, Transcript::default()).await;
    assert_eq!(
        terminal(&events).error_message.as_deref(),
        Some("Google prompt blocked: SAFETY. nope. Safety ratings: HARM (HIGH), OTHER")
    );

    let events = run(&model, Transcript::default()).await;
    assert_eq!(terminal(&events).stop_reason, StopReason::Stop);

    let events = run(&model, Transcript::default()).await;
    assert_eq!(
        terminal(&events).error_message.as_deref(),
        Some("Google stream ended without a finish reason after receiving 1 chunk")
    );
    assert_eq!(server.join().unwrap().len(), 4);
}

#[tokio::test]
async fn google_rejects_contradictory_const_and_enum_before_sending() {
    let model = gemini("http://127.0.0.1:9", "fixture", false);
    let transcript = Transcript::new(vec![Message::System(SystemMessage {
        tools_added: vec![ToolSpec {
            name: "read".into(),
            description: "Read".into(),
            parameters: json!({"type": "object", "properties": {"mode": {"const": "fast", "enum": ["slow"]}}}),
            raw_input: None,
        }],
        ..Default::default()
    })]);
    let events = run(&model, transcript).await;
    assert!(
        matches!(&events[..], [AssistantEvent::Error { message, .. }]
        if message.error_message.as_deref() == Some("Google cannot encode tool read: const is excluded by enum"))
    );
}

#[tokio::test]
async fn google_rejects_bad_tool_pairs_before_sending() {
    let model = gemini("http://127.0.0.1:9", "fixture", false);
    let mut assistant = AssistantMessage::empty(&model);
    assistant.content.push(call("expected", None));
    let expected = result("expected", vec![]);
    for results in [
        vec![],
        vec![result("wrong-id", vec![])],
        vec![expected.clone(), expected],
    ] {
        let transcript = Transcript::new(
            std::iter::once(Message::Assistant(assistant.clone()))
                .chain(results)
                .collect(),
        );
        let events = run(&model, transcript).await;
        assert!(
            matches!(&events[..], [AssistantEvent::Error { message, .. }]
            if message.error_message.as_deref().is_some_and(|s| s.starts_with("Cannot replay"))),
            "{events:?}"
        );
    }
}

#[tokio::test]
async fn google_pairs_routed_results_by_call_id() {
    let done = sse(&[json!({"candidates": [{
        "content": {"parts": [{"text": "done"}]}, "finishReason": "STOP"
    }]})]);
    let (url, server) = serve_http(std::iter::once(done));
    let model = gemini(&url, "fixture", false);
    let mut assistant = AssistantMessage::empty(&model);
    assistant.content.push(call("routed", None));
    let mut routed = result("routed", vec![UserBlock::Text { text: "ok".into() }]);
    if let Message::ToolResult(result) = &mut routed {
        result.tool_name = "inner-tool".into();
    }
    let events = run(
        &model,
        Transcript::new(vec![Message::Assistant(assistant), routed]),
    )
    .await;
    assert_eq!(
        terminal(&events).stop_reason,
        StopReason::Stop,
        "{events:?}"
    );
    let requests = server.join().unwrap();
    assert_eq!(
        requests[0].1["contents"][1]["parts"][0]["functionResponse"]["name"],
        "read"
    );
}

#[tokio::test]
async fn google_declares_tools_when_tool_choice_is_none() {
    let done = || {
        sse(&[json!({"candidates": [{
            "content": {"parts": [{"text": "done"}]}, "finishReason": "STOP"
        }]})])
    };
    let (url, server) = serve_http([done(), done()].into_iter());
    let model = gemini(&url, "fixture", false);
    let transcript = Transcript::new(vec![Message::System(SystemMessage {
        tools_added: vec![ToolSpec {
            name: "read".into(),
            description: "Read".into(),
            parameters: json!({"type": "object"}),
            raw_input: None,
        }],
        ..Default::default()
    })]);
    for choice in [None, Some(ToolChoice::None)] {
        run_with(&model, transcript.clone(), ModelAuth::default(), choice).await;
    }
    let requests = server.join().unwrap();
    let (auto, none) = (&requests[0].1, &requests[1].1);
    assert!(auto["tools"].is_array());
    assert_eq!(auto["tools"], none["tools"]);
    assert!(auto.get("toolConfig").is_none());
    assert_eq!(none["toolConfig"]["functionCallingConfig"]["mode"], "NONE");
}

#[tokio::test]
async fn google_stream_errors_keep_retry_classification() {
    let cases = [
        (
            json!({"code": 429, "status": "RESOURCE_EXHAUSTED", "message": "Quota exceeded for this project; check billing"}),
            false,
            true,
        ),
        (json!({"code": 14, "status": "UNAVAILABLE"}), true, false),
        (json!({"status": "INTERNAL"}), true, false),
        (
            json!({"code": 429, "status": "RESOURCE_EXHAUSTED", "message": "Rate limit"}),
            true,
            false,
        ),
    ];
    let (url, server) = serve_http(
        cases
            .iter()
            .map(|(error, ..)| sse(&[json!({ "error": error })]))
            .collect::<Vec<_>>()
            .into_iter(),
    );
    let model = gemini(&url, "fixture", false);
    for (error, retryable, fatal) in &cases {
        let events = run(&model, Transcript::default()).await;
        let message = terminal(&events);
        assert_eq!(axo_ai::is_retryable_error(message), *retryable, "{error}");
        assert_eq!(axo_ai::is_fatal_error(message), *fatal, "{error}");
        assert!(!serde_json::to_string(&events).unwrap().contains("billing"));
    }
    assert_eq!(server.join().unwrap().len(), cases.len());
}

#[tokio::test]
async fn google_non_object_args_are_an_arguments_error() {
    let reply = sse(&[
        json!({"candidates": [{"finishReason": "MAX_TOKENS", "content": {"parts": [
            {"functionCall": {"name": "read", "args": []}}
        ]}}]}),
    ]);
    let (url, server) = serve_http(std::iter::once(reply));
    let model = gemini(&url, "fixture", false);
    let events = run(&model, Transcript::default()).await;
    let message = terminal(&events);
    let call = message.tool_calls().next().unwrap();
    assert!(call.arguments.is_empty());
    assert!(call.arguments_error.is_some());
    server.join().unwrap();
}

#[tokio::test]
async fn google_signed_text_parts_read_as_one_text() {
    let reply = sse(&[
        json!({"candidates": [{"finishReason": "STOP", "content": {"parts": [
            {"text": "Hello"},
            {"text": " world", "thoughtSignature": "c2lnMQ=="}
        ]}}]}),
    ]);
    let (url, server) = serve_http(std::iter::once(reply));
    let model = gemini(&url, "fixture", false);
    let events = run(&model, Transcript::default()).await;
    let message = terminal(&events);
    assert_eq!(message.content.len(), 2);
    assert_eq!(message.text(), "Hello world");
    server.join().unwrap();
}

#[tokio::test]
async fn google_empty_unsigned_parts_open_no_block() {
    // Cloud Code closes a tool-call reply with an empty text part beside the finish reason.
    let reply = sse(&[
        json!({"response": {"candidates": [{"content": {"parts": [
            {"functionCall": {"name": "read", "args": {"path": "a"}}, "thoughtSignature": "c2lnMQ=="}
        ]}}]}}),
        json!({"response": {"candidates": [{"finishReason": "STOP", "content": {"parts": [
            {"text": ""}, {"text": "", "thought": true}
        ]}}]}}),
    ]);
    let (url, server) = serve_http(std::iter::once(reply));
    let model = gemini(&url, "fixture", false);
    let events = run(&model, Transcript::default()).await;
    let message = terminal(&events);
    assert_eq!(message.stop_reason, StopReason::ToolUse);
    assert_eq!(message.content.len(), 1);
    server.join().unwrap();
}

#[tokio::test]
async fn google_matches_numeric_const_and_enum_by_value() {
    let done = sse(&[json!({"candidates": [{
        "content": {"parts": [{"text": "done"}]}, "finishReason": "STOP"
    }]})]);
    let (url, server) = serve_http(std::iter::once(done));
    let model = gemini(&url, "fixture", false);
    let transcript = Transcript::new(vec![Message::System(SystemMessage {
        tools_added: vec![ToolSpec {
            name: "read".into(),
            description: "Read".into(),
            parameters: json!({"type": "object", "properties": {"n": {"const": 1, "enum": [1.0]}}}),
            raw_input: None,
        }],
        ..Default::default()
    })]);
    run(&model, transcript).await;
    let requests = server.join().unwrap();
    assert_eq!(
        requests[0].1["tools"][0]["functionDeclarations"][0]["parametersJsonSchema"]["properties"]
            ["n"],
        json!({"enum": [1]})
    );
}
