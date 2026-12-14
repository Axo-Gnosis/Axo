use std::collections::BTreeMap;
use std::io::Write;
use std::net::TcpListener;
use std::thread::JoinHandle;

use axo_ai::testing::{fixture_model, http_header_values, read_http_request_parts, serve_http};
use axo_ai::{
    AnthropicApi, Api, ApiKind, AssistantEvent, AssistantMessage, CompletionsApi, GoogleApi,
    Message, Model, ModelAuth, ResponsesApi, ServiceTier, SimpleStreamOptions, StreamOptions,
    SystemMessage, TextBlock, ToolChoice, ToolSpec, Transcript,
};
use futures::StreamExt;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

// One finite request: connection-close avoids a server task surviving a failed assertion.
fn server(status: u16, headers: &str, body: &str) -> (String, JoinHandle<Vec<(String, Value)>>) {
    let response = format!(
        "HTTP/1.1 {status} Test\r\nContent-Length: {}\r\nConnection: close\r\n{headers}\r\n{body}",
        body.len()
    );
    serve_http(std::iter::once(response))
}

fn model(api: ApiKind, base_url: String) -> Model {
    fixture_model("test", "test", "Test", api, base_url, 200_000)
}

async fn request(api: ApiKind, url: String, choice: Option<ToolChoice>) -> AssistantMessage {
    request_with(
        model(api, url),
        SimpleStreamOptions {
            tool_choice: choice,
            ..Default::default()
        },
        BTreeMap::new(),
    )
    .await
}

async fn request_with(
    model: Model,
    simple: SimpleStreamOptions,
    headers: BTreeMap<String, String>,
) -> AssistantMessage {
    let client = reqwest::Client::new();
    let adapter: Box<dyn Api> = match model.api {
        ApiKind::AnthropicMessages => Box::new(AnthropicApi::new(client)),
        ApiKind::OpenAiCompletions => Box::new(CompletionsApi::new(client)),
        ApiKind::OpenAiResponses => Box::new(ResponsesApi::new(client)),
        ApiKind::GoogleGenerativeAi => Box::new(GoogleApi::new(client)),
        ApiKind::ProviderEncoded => unreachable!("no adapter"),
    };
    let events: Vec<_> = adapter
        .stream(
            &model,
            Transcript::new(vec![Message::System(SystemMessage {
                content: vec![TextBlock {
                    text: "test".into(),
                }],
                tools_added: vec![ToolSpec {
                    name: "read".into(),
                    description: "Read".into(),
                    parameters: json!({"type":"object","properties":{}}),
                    raw_input: None,
                }],
                ..Default::default()
            })]),
            StreamOptions {
                simple: SimpleStreamOptions {
                    max_tokens: Some(42),
                    ..simple
                },
                auth: ModelAuth {
                    api_key: Some("synthetic-key".into()),
                    headers,
                    ..Default::default()
                },
                rewrite: None,
                transport: None,
                observe: None,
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

#[tokio::test]
async fn tool_disabling_keeps_definitions_and_supported_wire_fields() {
    for api in [
        ApiKind::AnthropicMessages,
        ApiKind::OpenAiCompletions,
        ApiKind::OpenAiResponses,
    ] {
        for choice in [None, Some(ToolChoice::None), Some(ToolChoice::Auto)] {
            let (url, server) = server(
                400,
                "Content-Type: application/json\r\n",
                r#"{"error":{"message":"unsupported request"}}"#,
            );
            request(api, url, choice).await;
            let (_, body) = server.join().unwrap().pop().unwrap();
            assert!(!body["tools"].as_array().unwrap().is_empty());
            let expected = match choice {
                Some(ToolChoice::None) => Some("none"),
                Some(ToolChoice::Auto) => Some("auto"),
                None if api == ApiKind::OpenAiResponses => Some("auto"),
                None => None,
            };
            let actual = if api == ApiKind::AnthropicMessages {
                body["tool_choice"]["type"].as_str()
            } else {
                body["tool_choice"].as_str()
            };
            assert_eq!(actual, expected);
            if api == ApiKind::OpenAiResponses {
                assert_eq!(body["max_output_tokens"], 42);
                assert!(body.get("max_tokens").is_none());
                assert_eq!(body["parallel_tool_calls"], true);
            }
        }
    }
}

#[tokio::test]
async fn final_http_metadata_survives_body_consumption_and_friendly_errors() {
    for api in [
        ApiKind::AnthropicMessages,
        ApiKind::OpenAiCompletions,
        ApiKind::OpenAiResponses,
    ] {
        let (url, server) = server(
            429,
            "Content-Type: application/json\r\nx-should-retry: false\r\nretry-after-ms: 1234\r\nretry-after: 99\r\n",
            r#"{"error":{"code":"subscription_sharing_usage_limit_exceeded","message":"original provider diagnostic"}}"#,
        );
        let message = request(api, url, Some(ToolChoice::None)).await;
        server.join().unwrap();
        let failure = message.failure.as_ref().unwrap();
        assert_eq!(failure.status, Some(429));
        assert_eq!(
            failure.code.as_deref(),
            Some("subscription_sharing_usage_limit_exceeded")
        );
        assert_eq!(failure.retry_after_ms, Some(1234));
        assert_eq!(failure.should_retry, Some(false));
        assert!(
            message
                .error_message
                .as_ref()
                .unwrap()
                .contains("original provider diagnostic")
        );
        assert!(!axo_ai::is_retryable_error(&message));
    }
}

#[tokio::test]
async fn over_cap_retry_after_returns_the_original_http_failure() {
    let (url, server) = server(
        429,
        "Content-Type: application/json\r\nretry-after-ms: 60001\r\nretry-after: 0\r\n",
        r#"{"error":{"code":"limit","message":"wait"}}"#,
    );
    let message = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        request(ApiKind::OpenAiCompletions, url, None),
    )
    .await
    .unwrap();
    server.join().unwrap();
    let failure = message.failure.as_ref().unwrap();
    assert_eq!(failure.status, Some(429));
    assert_eq!(failure.retry_after_ms, Some(60001));
    assert_eq!(failure.code.as_deref(), Some("limit"));
}

#[tokio::test]
async fn sse_errors_preserve_codes() {
    for (api, event) in [
        (
            ApiKind::AnthropicMessages,
            "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"busy\"}}\n\n",
        ),
        (
            ApiKind::OpenAiCompletions,
            "data: {\"error\":{\"code\":\"upstream_stream_read_error\",\"message\":\"busy\"}}\n\n",
        ),
        (
            ApiKind::OpenAiResponses,
            "data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"code\":\"upstream_stream_read_error\",\"message\":\"busy\"}}}\n\n",
        ),
        (
            ApiKind::OpenAiResponses,
            "data: {\"type\":\"error\",\"code\":\"upstream_stream_read_error\",\"message\":\"busy\"}\n\n",
        ),
    ] {
        let (url, server) = server(200, "Content-Type: text/event-stream\r\n", event);
        let message = request(api, url, None).await;
        server.join().unwrap();
        assert!(message.failure.as_ref().unwrap().code.is_some());
        assert!(axo_ai::is_retryable_error(&message));
    }
}

#[tokio::test]
async fn responses_preserve_context_overflow_failure() {
    let (url, server) = server(
        200,
        "Content-Type: text/event-stream\r\n",
        "data: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\",\"error\":{\"code\":\"context_length_exceeded\",\"message\":\"too large\"}}}\n\n",
    );
    let output = request(ApiKind::OpenAiResponses, url, None).await;
    server.join().unwrap();
    assert_eq!(output.stop_reason, axo_ai::StopReason::Error);
    assert_eq!(
        output.failure.as_ref().unwrap().code.as_deref(),
        Some("context_length_exceeded")
    );
    assert!(axo_ai::is_context_overflow(&output, 200_000));
}

#[tokio::test]
async fn service_tiers_reach_the_wire_and_the_bill() {
    use ServiceTier::{Fast, Flex, Standard, Ultrafast};

    for api in [
        ApiKind::OpenAiResponses,
        ApiKind::OpenAiCompletions,
        ApiKind::AnthropicMessages,
    ] {
        let anthropic = api == ApiKind::AnthropicMessages;
        // Anthropic need not report a speed on standard requests. OpenAI explicitly
        // reports "default", even when asked for priority.
        let baseline_choice = if anthropic { Standard } else { Fast };
        for (chosen, supported, served, beta_override) in [
            (baseline_choice, true, Standard, None),
            (Fast, true, Fast, None),
            (Standard, true, Fast, None),
            (Fast, false, Standard, None),
            (Flex, true, if anthropic { Standard } else { Flex }, None),
            (
                Ultrafast,
                true,
                if anthropic { Standard } else { Ultrafast },
                None,
            ),
            (Fast, true, Fast, Some(Some("configured-beta"))),
            (Fast, true, Fast, Some(None)),
        ] {
            if beta_override.is_some() && !anthropic {
                continue;
            }
            let omitted = matches!(chosen, Flex | Ultrafast);
            let echo = if served == Fast {
                "priority"
            } else {
                "default"
            };
            let response = match api {
                ApiKind::OpenAiResponses => {
                    let mut event = json!({"type": "response.completed", "response": {
                        "status": "completed", "usage": {"input_tokens": 4}
                    }});
                    if !omitted {
                        event["response"]["service_tier"] = json!(echo);
                    }
                    format!("data: {event}\n\n")
                }
                ApiKind::OpenAiCompletions => {
                    let finish =
                        json!({"choices": [{"delta": {"content": "ok"}, "finish_reason": "stop"}]});
                    let usage = json!({"prompt_tokens": 4});
                    let billing = if omitted {
                        format!("data: {}\n\n", json!({"usage": usage}))
                    } else if supported && chosen != served {
                        let counts = if chosen == Fast {
                            json!({"usage": usage})
                        } else {
                            json!({"choices": [{"usage": usage}]})
                        };
                        let tier = json!({"service_tier": echo});
                        format!("data: {counts}\n\ndata: {tier}\n\n")
                    } else {
                        let chunk = json!({"service_tier": echo, "usage": usage});
                        format!("data: {chunk}\n\n")
                    };
                    format!("{billing}data: {finish}\n\ndata: [DONE]\n\n")
                }
                ApiKind::AnthropicMessages => {
                    let mut usage = json!({"input_tokens": 4});
                    if served == Fast {
                        usage["speed"] = json!("fast");
                    }
                    let start = json!({"type": "message_start", "message": {"usage": usage}});
                    let delta =
                        json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}});
                    format!(
                        "event: message_start\ndata: {start}\n\nevent: message_delta\ndata: {delta}\n\n\
                         event: message_stop\ndata: {{\"type\":\"message_stop\"}}\n\n"
                    )
                }
                ApiKind::GoogleGenerativeAi | ApiKind::ProviderEncoded => {
                    unreachable!("not in this loop")
                }
            };
            let (url, server) = server(200, "Content-Type: text/event-stream\r\n", &response);
            let mut model = model(api, url);
            model.cost.as_mut().unwrap().input = 1_000_000.0; // One dollar per input token.
            if supported {
                model.service_tiers.insert(Fast, 2.0);
            }
            model.service_tiers.extend([(Flex, 3.0), (Ultrafast, 4.0)]);
            let options = SimpleStreamOptions {
                service_tier: chosen,
                headers: beta_override
                    .map(|value| {
                        BTreeMap::from([("anthropic-beta".into(), value.map(str::to_owned))])
                    })
                    .unwrap_or_default(),
                ..Default::default()
            };
            let message = request_with(model, options, BTreeMap::new()).await;
            let (head, body) = server.join().unwrap().pop().unwrap();
            let fast = chosen == Fast && supported;
            let (field, value) = if anthropic {
                let mut beta = http_header_values(&head, "anthropic-beta");
                if let Some(configured) = beta_override {
                    assert_eq!(beta.next(), configured);
                    assert_eq!(beta.next(), None);
                } else {
                    assert_eq!(
                        beta.any(|values| values
                            .split(',')
                            .any(|v| v.trim() == "fast-mode-2026-02-01")),
                        fast
                    );
                }
                ("speed", fast.then_some("fast"))
            } else {
                (
                    "service_tier",
                    match chosen {
                        Fast if supported => Some("priority"),
                        Flex => Some("flex"),
                        Ultrafast => Some("ultrafast"),
                        _ => None,
                    },
                )
            };
            assert_eq!(
                body.get(field),
                value.map(|word| json!(word)).as_ref(),
                "{api:?}"
            );
            assert_eq!(message.stop_reason, axo_ai::StopReason::Stop, "{message:?}");
            assert_eq!(message.service_tier, served, "{api:?}");
            assert_eq!(message.usage.input, 4, "{api:?}");
            assert_eq!(
                message.usage.cost.unwrap().total,
                match served {
                    Standard => 4.0,
                    Fast => 8.0,
                    Flex => 12.0,
                    Ultrafast => 16.0,
                },
                "{api:?}"
            );
        }
    }
}

#[tokio::test]
async fn anthropic_partial_replies_keep_the_served_tier_and_cost() {
    use axo_ai::StopReason;
    use tokio::sync::oneshot;

    const START: &str = "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":4,\"speed\":\"fast\"}}}\n\n";
    const TEXT: &str = concat!(
        "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
        "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n"
    );

    for abort in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut model = model(
            ApiKind::AnthropicMessages,
            format!("http://{}", listener.local_addr().unwrap()),
        );
        model.service_tiers.insert(ServiceTier::Fast, 2.0);
        model.cost.as_mut().unwrap().input = 1_000_000.0;
        let (release, hold) = oneshot::channel::<()>();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            read_http_request_parts(&mut stream);
            let body = if abort {
                format!("{START}{TEXT}")
            } else {
                START.into()
            };
            let headers = if abort {
                String::new()
            } else {
                format!("Content-Length: {}\r\n", body.len())
            };
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n{headers}\r\n{body}"
            );
            stream.write_all(response.as_bytes()).unwrap();
            if abort {
                let _ = hold.blocking_recv();
            }
        });
        let cancel = CancellationToken::new();
        let mut stream = AnthropicApi::new(reqwest::Client::new()).stream(
            &model,
            Transcript::new(Vec::new()),
            StreamOptions {
                auth: ModelAuth {
                    api_key: Some("test".into()),
                    ..Default::default()
                },
                ..Default::default()
            },
            cancel.clone(),
        );
        let message = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while let Some(event) = stream.next().await {
                match event {
                    AssistantEvent::TextDelta { .. } if abort => cancel.cancel(),
                    AssistantEvent::Error { message, .. } => return message,
                    _ => {}
                }
            }
            panic!("stream ended without an error event");
        })
        .await
        .unwrap();
        assert_eq!(
            message.stop_reason,
            if abort {
                StopReason::Aborted
            } else {
                StopReason::Error
            }
        );
        assert_eq!(message.service_tier, ServiceTier::Fast, "{message:?}");
        assert_eq!(message.usage.total_tokens, 4);
        assert_eq!(message.usage.cost.unwrap().total, 8.0);
        drop(release);
        server.join().unwrap();
    }
}
