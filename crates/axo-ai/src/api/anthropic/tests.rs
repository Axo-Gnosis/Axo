use super::*;
use futures::StreamExt;

use crate::api::ToolChoice;
use crate::api::sse::SseDecoder;
use crate::model::Compat;
use crate::types::{SystemMessage, TextBlock};

fn model() -> Model {
    let mut model = crate::testing::fixture_model(
        "lab",
        "claude-sonnet-4-5",
        "Fixture",
        ApiKind::AnthropicMessages,
        "https://api.anthropic.com".into(),
        200_000,
    );
    model.cost = None;
    model.compat = Compat {
        supports_mid_convo_system_messages: Some(true),
        supports_mid_convo_tool_changes: Some(true),
        supports_eager_tool_input_streaming: Some(false),
        ..Default::default()
    };
    model
}

fn options() -> StreamOptions {
    let mut opts = StreamOptions::default();
    opts.auth.api_key = Some("synthetic-access".into());
    opts
}

fn tool(name: &str) -> ToolSpec {
    ToolSpec {
        name: name.into(),
        description: format!("Run {name}"),
        parameters: json!({
            "type": "object",
            "properties": {"name": {"type": "string", "enum": ["read"]}},
            "required": ["name"]
        }),
        raw_input: None,
    }
}

fn transcript(names: &[&str]) -> Transcript {
    Transcript::new(vec![Message::System(SystemMessage {
        content: vec![
            TextBlock {
                text: "Host instructions.".into(),
            },
            TextBlock {
                text: "Keep the trust boundary.".into(),
            },
        ],
        tools_added: names.iter().map(|name| tool(name)).collect(),
        ..Default::default()
    })])
}

fn prepare(model: &Model, transcript: &Transcript) -> PreparedRequest {
    prepare_request(model, transcript, &options(), ServiceTier::Standard).unwrap()
}

// Exercise the production parser and mapper within the same terminal-event owner as HTTP.
async fn decode(model: &Model, name: &str) -> Vec<AssistantEvent> {
    let frames = [
        json!({"type": "message_start", "message": {"id": "msg_fixture", "usage": {}}}),
        json!({"type": "content_block_start", "index": 0, "content_block": {
            "type": "tool_use", "id": "call_read", "name": name, "input": {}
        }}),
        json!({"type": "content_block_delta", "index": 0, "delta": {
            "type": "input_json_delta", "partial_json": "{\"name\":\"read\"}"
        }}),
        json!({"type": "content_block_stop", "index": 0}),
        json!({"type": "message_delta", "delta": {"stop_reason": "tool_use"}, "usage": {}}),
        json!({"type": "message_stop"}),
    ];
    let wire = frames
        .iter()
        .map(|frame| {
            format!(
                "event: {}\r\ndata: {frame}\r\n\r\n",
                frame["type"].as_str().unwrap()
            )
        })
        .collect::<String>();
    let owned_model = model.clone();
    respond(
        model,
        ServiceTier::Standard,
        CancellationToken::new(),
        move |mut reply, _| async move {
            reply.start();
            let mut blocks = BlockMapper::default();
            let mut decoder = SseDecoder::new();
            let result = (|| {
                for chunk in wire.as_bytes().chunks(7) {
                    for event in decoder.push(chunk) {
                        blocks.handle(&event, &owned_model, &mut reply)?;
                    }
                }
                if let Some(event) = decoder.finish() {
                    blocks.handle(&event, &owned_model, &mut reply)?;
                }
                assert!(blocks.saw_start && blocks.saw_stop);
                blocks
                    .stop
                    .ok_or_else(|| "Missing terminal reason".to_owned())
            })();
            (reply, result)
        },
    )
    .collect()
    .await
}

fn terminal_call(events: &[AssistantEvent], expected: &str) -> AssistantMessage {
    assert!(matches!(events.first(), Some(AssistantEvent::Start { .. })));
    let starts: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            AssistantEvent::ToolCallStart { id, name, .. } => Some((id.as_str(), name.as_str())),
            _ => None,
        })
        .collect();
    assert_eq!(starts, [("call_read", expected)]);
    let Some(AssistantEvent::Done { message, .. }) = events.last() else {
        panic!("Expected successful terminal event: {events:?}");
    };
    let calls: Vec<_> = message.tool_calls().collect();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].name, expected);
    assert_eq!(calls[0].id, "call_read");
    assert_eq!(
        calls[0].arguments,
        json!({"name": "read"}).as_object().unwrap().clone()
    );
    message.clone()
}

fn wire_blocks(body: &Value) -> impl Iterator<Item = &Value> {
    body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|message| message["content"].as_array().unwrap())
}

#[tokio::test]
async fn tool_names_round_trip_unchanged() {
    let model = model();
    let original = transcript(&["read", "bash"]);
    let prepared = prepare(&model, &original);
    let request = &prepared.request;
    assert_eq!(
        request.url,
        "https://api.anthropic.com/v1/messages?beta=true"
    );
    assert_eq!(request.headers["x-api-key"], "synthetic-access");
    let body = &request.body;
    assert_eq!(body["tools"][0]["name"], "read");
    assert_eq!(body["tools"][1]["name"], "bash");
    assert_eq!(body["tools"][0]["input_schema"], tool("read").parameters);
    assert_eq!(
        body["tools"][1]["cache_control"],
        json!({"type": "ephemeral"})
    );
    assert_eq!(anchor(body), PLACEHOLDER);
    let assistant = terminal_call(&decode(&model, "read").await, "read");
    let mut messages = original.clone().into_messages();
    messages.push(Message::Assistant(assistant));
    messages.push(Message::ToolResult(ToolResultMessage {
        tool_call_id: "call_read".into(),
        tool_name: "read".into(),
        content: vec![UserBlock::Text {
            text: "file contents".into(),
        }],
        details: None,
        is_error: false,
        timestamp: 0,
        duration_ms: None,
    }));
    let history = Transcript::new(messages.clone());
    let next = prepare(&model, &history);
    let blocks: Vec<_> = wire_blocks(&next.request.body).collect();
    assert_eq!(blocks[0]["type"], "tool_use");
    assert_eq!(blocks[0]["name"], "read");
    assert_eq!(blocks[0]["input"], json!({"name": "read"}));
    assert_eq!(blocks[1]["type"], "tool_result");
    assert_eq!(blocks[1]["tool_use_id"], blocks[0]["id"]);
    assert_eq!(blocks[1]["content"], "file contents");

    // Inline changes name tools as they are.
    messages.push(Message::System(SystemMessage {
        tools_removed: vec!["read".into()],
        tools_added: vec![tool("grep")],
        ..Default::default()
    }));
    let changed = prepare(&model, &Transcript::new(messages.clone()));
    let blocks: Vec<_> = wire_blocks(&changed.request.body).collect();
    assert!(
        blocks
            .iter()
            .any(|block| block["type"] == "tool_removal" && block["tool"]["name"] == "read")
    );
    assert!(
        blocks.iter().any(|block| block["type"] == "tool_addition"
            && block["tool"]["definition"]["name"] == "grep")
    );

    // A reply may name any tool, active or not: the agent loop decides what to run (a
    // deferred tool called directly still runs) and answers the rest with a "not found"
    // result the model can recover from. The adapter must never fail the reply over a name.
    for name in ["read", "unknown", PLACEHOLDER] {
        let events = decode(&model, name).await;
        terminal_call(&events, name);
    }

    for choice in [ToolChoice::Auto, ToolChoice::None] {
        let mut opts = options();
        opts.simple.tool_choice = Some(choice);
        let request = prepare_request(&model, &original, &opts, ServiceTier::Standard).unwrap();
        assert_eq!(request.request.body["tool_choice"]["type"], choice.as_str());
    }

    // A real tool named like the anchor keeps its name; the anchor takes the first free
    // suffix, considering declarations, removals and calls across the whole transcript.
    let first = format!("{PLACEHOLDER}1");
    let second = format!("{PLACEHOLDER}2");
    let mut messages = transcript(&["read", PLACEHOLDER]).into_messages();
    let body = prepare(&model, &Transcript::new(messages.clone()))
        .request
        .body;
    assert_eq!(body["tools"][1]["name"], PLACEHOLDER);
    assert_eq!(anchor(&body), first);
    messages.push(Message::Assistant(terminal_call(
        &decode(&model, &first).await,
        &first,
    )));
    let body = prepare(&model, &Transcript::new(messages.clone()))
        .request
        .body;
    assert_eq!(anchor(&body), second);
    messages.push(Message::System(SystemMessage {
        tools_removed: vec![second.clone()],
        ..Default::default()
    }));
    let body = prepare(&model, &Transcript::new(messages.clone()))
        .request
        .body;
    assert_eq!(anchor(&body), format!("{PLACEHOLDER}3"));
    messages.push(Message::System(SystemMessage {
        tools_added: vec![tool(&format!("{PLACEHOLDER}3"))],
        ..Default::default()
    }));
    let body = prepare(&model, &Transcript::new(messages)).request.body;
    assert_eq!(anchor(&body), format!("{PLACEHOLDER}4"));
    let calls: Vec<_> = wire_blocks(&body)
        .filter(|block| block["type"] == "tool_use")
        .collect();
    assert_eq!(calls[0]["name"], first);
    assert!(
        wire_blocks(&body).any(|block| block["type"] == "tool_addition"
            && block["tool"]["definition"]["name"] == format!("{PLACEHOLDER}3"))
    );
}

/// The deferred anchor's name, after checking it closes the tool list uncached while the
/// last real tool carries the cache breakpoint.
fn anchor(body: &Value) -> &str {
    let tools = body["tools"].as_array().unwrap();
    let [.., last_real, anchor] = &tools[..] else {
        panic!("Expected a real tool and the anchor: {tools:?}");
    };
    assert_eq!(last_real["cache_control"], json!({"type": "ephemeral"}));
    assert_eq!(anchor["defer_loading"], true);
    assert!(anchor.get("cache_control").is_none());
    assert!(
        tools
            .iter()
            .rev()
            .skip(1)
            .all(|tool| tool.get("defer_loading").is_none())
    );
    anchor["name"].as_str().unwrap()
}

/// A plain model with one system prompt, two tools and a user turn: three breakpoints.
fn breakpoint_fixture() -> (Model, Transcript) {
    let mut model = model();
    model.compat.supports_mid_convo_tool_changes = None;
    let mut messages = transcript(&["read", "bash"]).into_messages();
    messages.push(Message::User(crate::types::UserMessage {
        content: vec![UserBlock::Text {
            text: "hello".into(),
        }],
        timestamp: 0,
    }));
    (model, Transcript::new(messages))
}

#[test]
fn cache_retention_marks_every_breakpoint() {
    let (model, transcript) = breakpoint_fixture();
    let mut opts = options();
    opts.simple.cache_retention = CacheRetention::Long;
    let body = prepare_request(&model, &transcript, &opts, ServiceTier::Standard)
        .unwrap()
        .request
        .body;
    let long = json!({"type": "ephemeral", "ttl": "1h"});
    assert_eq!(body["system"][0]["cache_control"], long);
    let tools = body["tools"].as_array().unwrap();
    assert_eq!(tools.last().unwrap()["cache_control"], long);
    let last_user = body["messages"].as_array().unwrap().last().unwrap();
    assert_eq!(last_user["role"], "user");
    assert_eq!(
        last_user["content"].as_array().unwrap().last().unwrap()["cache_control"],
        long
    );

    opts.simple.cache_retention = CacheRetention::None;
    let body = prepare_request(&model, &transcript, &opts, ServiceTier::Standard)
        .unwrap()
        .request
        .body;
    assert!(!body.to_string().contains("cache_control"));
}

#[test]
fn warm_body_is_non_streaming_zero_tokens_without_thinking() {
    let (mut model, transcript) = breakpoint_fixture();
    model.reasoning = true;
    model.compat.force_adaptive_thinking = Some(true);
    let mut opts = options();
    opts.simple.thinking = ThinkingLevel::Medium;
    let normal = prepare_request(&model, &transcript, &opts, ServiceTier::Standard)
        .unwrap()
        .request
        .body;
    assert_eq!(normal["thinking"]["type"], "adaptive");
    opts.simple.warm = true;
    let body = prepare_request(&model, &transcript, &opts, ServiceTier::Standard)
        .unwrap()
        .request
        .body;
    assert_eq!(body["max_tokens"], 0);
    assert_eq!(body["stream"], false);
    assert!(body.get("thinking").is_none());
    assert!(body.get("output_config").is_none());
    assert_eq!(body["messages"], normal["messages"]);
    assert_eq!(body["system"], normal["system"]);
    assert_eq!(body["tools"], normal["tools"]);

    // Budget thinking changes the body in ways the cache does not survive: refused.
    model.compat.force_adaptive_thinking = None;
    assert!(prepare_request(&model, &transcript, &opts, ServiceTier::Standard).is_err());
}

#[test]
fn non_strict_tool_schema_keeps_dialect_definitions_and_extra_argument_rule() {
    let (model, transcript) = breakpoint_fixture();
    let mut messages = transcript.into_messages();
    let Message::System(system) = &mut messages[0] else {
        panic!("no system message");
    };
    system.tools_added[0].parameters = json!({
        "$schema": "http://json-schema.org/draft-07/schema#",
        "type": "object",
        "properties": {"item": {"$ref": "#/$defs/item"}},
        "additionalProperties": false,
        "$defs": {"item": {"type": "string"}},
        "definitions": {"old": {"type": "number"}},
        "anyOf": [{"required": ["item"]}],
    });
    let body = prepare(&model, &Transcript::new(messages)).request.body;
    assert_eq!(
        body["tools"][0]["input_schema"],
        json!({
            "type": "object",
            "properties": {"item": {"$ref": "#/$defs/item"}},
            "required": [],
            "additionalProperties": false,
            "$schema": "http://json-schema.org/draft-07/schema#",
            "$defs": {"item": {"type": "string"}},
            "definitions": {"old": {"type": "number"}},
        })
    );
}

#[test]
fn system_update_is_held_past_an_assistant_reply_with_nothing_to_send() {
    let (mut model, transcript) = breakpoint_fixture();
    model.reasoning = true;
    model.compat.supports_mid_convo_effort = Some(true);
    let mut messages = transcript.into_messages();
    messages.push(Message::System(SystemMessage {
        content: vec![TextBlock {
            text: "Update.".into(),
        }],
        ..Default::default()
    }));
    messages.push(Message::Assistant(AssistantMessage::empty(&model)));
    messages.push(Message::User(crate::types::UserMessage {
        content: vec![UserBlock::Text {
            text: "again".into(),
        }],
        timestamp: 0,
    }));
    let mut opts = options();
    opts.simple.thinking = ThinkingLevel::High;
    let body = prepare_request(
        &model,
        &Transcript::new(messages),
        &opts,
        ServiceTier::Standard,
    )
    .unwrap()
    .request
    .body;
    let roles: Vec<&str> = body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|message| message["role"].as_str().unwrap())
        .collect();
    // The update follows both user turns; the trailing system item is the effort marker.
    assert_eq!(roles, ["user", "user", "system", "system"]);
    // The cached top-level effort stays fixed and low; the marker carries the level.
    assert_eq!(body["output_config"]["effort"], "low");
    assert_eq!(body["messages"][3]["output_config"]["effort"], "high");
}
