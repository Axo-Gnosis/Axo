//! The provider stream seam: a provider that performs its own exchange, the event contract
//! axo enforces on it, and provider-encoded models.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use axo_ai::testing::{fixture_model, fixture_provider};
use axo_ai::{
    ApiKind, AssistantBlock, AssistantEvent, AssistantMessage, FileCredentialStore, Message, Model,
    ModelPromptCache, Models, ModelsConfig, ModelsOptions, Provider, ProviderFailure,
    ProviderStream, ProviderStreamRequest, ReasoningReplay, ServiceTier, SimpleStreamOptions,
    StopReason, Streamer, ToolCall, ToolResultMessage, Transcript, TranscriptToolSupport,
    UserBlock, UserMessage, idle_events, is_retryable_error, now_ms, transform_messages,
};
use futures::StreamExt;
use futures::stream::{self, BoxStream};
use serde_json::json;
use tokio_util::sync::CancellationToken;

/// Replays fixed events, then ends or stays open, and records what it was asked.
#[derive(Default)]
struct Events {
    events: Vec<AssistantEvent>,
    stay_open: bool,
    seen: Mutex<Vec<(Model, Transcript, ProviderStreamRequest)>>,
}

impl ProviderStream for Events {
    fn stream(
        &self,
        model: &Model,
        transcript: Transcript,
        request: ProviderStreamRequest,
        _: CancellationToken,
    ) -> BoxStream<'static, AssistantEvent> {
        self.seen
            .lock()
            .unwrap()
            .push((model.clone(), transcript, request));
        // Stamp the reply as it is produced, so it counts as started by this request.
        let events = stream::iter(self.events.clone()).map(|mut event| {
            if let AssistantEvent::Done { message, .. } | AssistantEvent::Error { message, .. } =
                &mut event
            {
                message.timestamp = now_ms();
            }
            event
        });
        if self.stay_open {
            events.chain(stream::pending()).boxed()
        } else {
            events.boxed()
        }
    }
}

fn encoded(id: &str) -> Model {
    fixture_model(
        "lab",
        id,
        id,
        ApiKind::ProviderEncoded,
        String::new(),
        200_000,
    )
}

fn provider(models: Vec<Model>, stream: Option<Arc<dyn ProviderStream>>) -> Provider {
    Provider {
        stream,
        ..fixture_provider("lab", models)
    }
}

async fn models(config: ModelsConfig) -> Result<Models, axo_ai::Error> {
    let dir = tempfile::tempdir().unwrap();
    Models::load(ModelsOptions {
        cache_dir: None,
        extended_context: false,
        config,
        credentials: Arc::new(FileCredentialStore::new(dir.path().join("auth.json"))),
        http_client: None,
        websocket_client: None,
    })
    .await
}

/// A message some other model claims to have produced.
fn foreign(stop_reason: StopReason) -> AssistantMessage {
    let mut message = AssistantMessage::empty(&fixture_model(
        "elsewhere",
        "other",
        "Other",
        ApiKind::AnthropicMessages,
        String::new(),
        1,
    ));
    message.stop_reason = stop_reason;
    message
}

fn text(text: &str) -> AssistantBlock {
    AssistantBlock::Text {
        text: text.into(),
        text_signature: None,
    }
}

fn start() -> AssistantEvent {
    AssistantEvent::Start {
        partial: foreign(StopReason::Stop),
    }
}

fn done(content: Vec<AssistantBlock>) -> AssistantEvent {
    let mut message = foreign(StopReason::Stop);
    message.content = content;
    AssistantEvent::Done {
        reason: StopReason::Stop,
        message,
    }
}

async fn run(events: Vec<AssistantEvent>) -> Vec<AssistantEvent> {
    let models = models(ModelsConfig::default()).await.unwrap();
    let model = encoded("m");
    let stream = Arc::new(Events {
        events,
        ..Default::default()
    });
    models
        .register("host", provider(vec![model.clone()], Some(stream)))
        .unwrap();
    Streamer::stream(
        &models,
        &model,
        Transcript::default(),
        SimpleStreamOptions::default(),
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

#[tokio::test]
async fn provider_stream_serves_its_models_with_axo_stamping_the_identity() {
    let models = models(ModelsConfig::default()).await.unwrap();
    let mut model = encoded("m");
    model.service_tiers.insert(ServiceTier::Flex, 0.5);
    model.tool_changes = Some(TranscriptToolSupport::Additions);
    assert_eq!(model.tool_support(), TranscriptToolSupport::Additions);
    assert_eq!(model.effective_tier(ServiceTier::Flex), ServiceTier::Flex);
    assert_eq!(
        model.effective_tier(ServiceTier::Fast),
        ServiceTier::Standard
    );
    assert_eq!(model.cache_lifetimes().short, None);

    let stream = Arc::new(Events {
        events: vec![
            start(),
            AssistantEvent::TextStart { content_index: 0 },
            AssistantEvent::TextDelta {
                content_index: 0,
                delta: "hi".into(),
            },
            AssistantEvent::TextEnd {
                content_index: 0,
                block: text("hi"),
            },
            done(vec![text("hi")]),
        ],
        ..Default::default()
    });
    models
        .register("host", provider(vec![model.clone()], Some(stream.clone())))
        .unwrap();

    // Another model's call id reaches a provider-encoded model untouched.
    let mut earlier = foreign(StopReason::ToolUse);
    earlier.content = vec![AssistantBlock::ToolCall(ToolCall {
        id: "call|item with spaces".into(),
        name: "read".into(),
        arguments: Default::default(),
        arguments_error: None,
        thought_signature: None,
    })];
    let transcript = Transcript::new(vec![
        Message::Assistant(earlier),
        Message::ToolResult(ToolResultMessage {
            tool_call_id: "call|item with spaces".into(),
            tool_name: "read".into(),
            content: vec![UserBlock::Text { text: "ok".into() }],
            details: None,
            is_error: false,
            timestamp: 0,
            duration_ms: None,
        }),
    ]);
    let events: Vec<_> = Streamer::stream(
        &models,
        &model,
        transcript,
        SimpleStreamOptions {
            session_id: Some("s".into()),
            ..Default::default()
        },
        CancellationToken::new(),
    )
    .collect()
    .await;

    assert_eq!(events.len(), 5);
    for message in [
        match &events[0] {
            AssistantEvent::Start { partial } => partial,
            event => panic!("{event:?}"),
        },
        terminal(&events),
    ] {
        assert_eq!(
            (
                message.api,
                message.provider.as_str(),
                message.model.as_str()
            ),
            (ApiKind::ProviderEncoded, "lab", "m")
        );
    }
    assert_eq!(terminal(&events).text(), "hi");
    assert!(terminal(&events).duration_ms.is_some());

    let seen = stream.seen.lock().unwrap();
    let (seen_model, seen_transcript, request) = &seen[0];
    assert_eq!(seen_model.id, "m");
    assert_eq!(request.options.session_id.as_deref(), Some("s"));
    let Message::Assistant(replayed) = &seen_transcript.messages()[0] else {
        panic!("{seen_transcript:?}");
    };
    assert_eq!(
        replayed.tool_calls().next().unwrap().id,
        "call|item with spaces"
    );
}

#[tokio::test]
async fn provider_encoded_models_need_a_registered_stream() {
    let models_ = models(ModelsConfig::default()).await.unwrap();
    let error = models_
        .register("host", provider(vec![encoded("m")], None))
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "provider lab: model m is provider-encoded but the provider has no stream"
    );

    let mut plain = encoded("m");
    plain.api = ApiKind::OpenAiCompletions;
    plain.tool_changes = Some(TranscriptToolSupport::Changes);
    let stream: Arc<dyn ProviderStream> = Arc::new(Events::default());
    let error = models_
        .register("host", provider(vec![plain], Some(stream)))
        .unwrap_err();
    assert!(
        error
            .to_string()
            .ends_with("toolChanges is only for provider-encoded models"),
        "{error}"
    );

    // A warm request exists only on Anthropic Messages and behind a provider's own stream.
    let warm = Some(ModelPromptCache {
        short: Some(300),
        long: None,
        warm: true,
    });
    let mut plain = encoded("m");
    plain.api = ApiKind::OpenAiCompletions;
    plain.prompt_cache = warm;
    let stream: Arc<dyn ProviderStream> = Arc::new(Events::default());
    let error = models_
        .register("host", provider(vec![plain], Some(stream.clone())))
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "provider lab: model m: promptCache.warm needs an anthropic-messages or provider-encoded model"
    );
    let mut warmable = encoded("m");
    warmable.prompt_cache = warm;
    models_
        .register("host", provider(vec![warmable], Some(stream)))
        .unwrap();
    let row = |api: &str| {
        json!({"providers": {"x": {"baseUrl": "http://x", "apiKey": "k", "models": [
            {"id": "m", "api": api, "promptCache": {"short": 300, "warm": true}},
        ]}}})
    };
    let error = models(serde_json::from_value(row("openai-completions")).unwrap())
        .await
        .err()
        .unwrap();
    assert!(
        error.to_string().contains("promptCache.warm needs"),
        "{error}"
    );
    models(serde_json::from_value(row("anthropic-messages")).unwrap())
        .await
        .unwrap();

    for config in [
        json!({"providers": {"x": {"api": "provider-encoded", "baseUrl": "http://x", "models": []}}}),
        json!({"providers": {"x": {"baseUrl": "http://x", "models": [{"id": "m", "api": "provider-encoded"}]}}}),
        json!({"providers": {"x": {"modelOverrides": {"m": {"api": "provider-encoded"}}}}}),
    ] {
        let error = models(serde_json::from_value(config).unwrap())
            .await
            .err()
            .unwrap();
        assert!(
            error.to_string().contains("cannot be configured"),
            "{error}"
        );
    }
}

#[tokio::test]
async fn provider_stream_contract_violations_end_as_one_error() {
    let text_start = AssistantEvent::TextStart { content_index: 0 };
    let text_end = AssistantEvent::TextEnd {
        content_index: 0,
        block: text(""),
    };
    let cases: Vec<(Vec<AssistantEvent>, &str, bool)> = vec![
        (
            vec![start(), text_start.clone()],
            "Provider stream ended without a terminal event",
            true,
        ),
        (
            vec![],
            "Provider stream ended without a terminal event",
            true,
        ),
        (
            vec![text_start.clone()],
            "Provider stream protocol error: an event before start",
            false,
        ),
        (
            vec![start(), start()],
            "Provider stream protocol error: a second start event",
            false,
        ),
        (
            vec![start(), AssistantEvent::TextStart { content_index: 1 }],
            "Provider stream protocol error: block 1 opened where block 0 was expected",
            false,
        ),
        (
            vec![
                start(),
                text_start.clone(),
                AssistantEvent::ThinkingDelta {
                    content_index: 0,
                    delta: "x".into(),
                },
            ],
            "Provider stream protocol error: an event of another kind for block 0",
            false,
        ),
        (
            vec![
                start(),
                AssistantEvent::TextDelta {
                    content_index: 0,
                    delta: "x".into(),
                },
            ],
            "Provider stream protocol error: an event for block 0, which was never opened",
            false,
        ),
        (
            vec![
                start(),
                text_start.clone(),
                AssistantEvent::TextEnd {
                    content_index: 0,
                    block: AssistantBlock::Thinking {
                        thinking: String::new(),
                        replay: None,
                        redacted: false,
                    },
                },
            ],
            "Provider stream protocol error: block 0 ended as another kind",
            false,
        ),
        (
            vec![
                start(),
                text_start.clone(),
                text_end.clone(),
                AssistantEvent::TextDelta {
                    content_index: 0,
                    delta: "x".into(),
                },
            ],
            "Provider stream protocol error: an event for block 0, which already ended",
            false,
        ),
        (
            vec![start(), text_start.clone(), text_end.clone(), text_end],
            "Provider stream protocol error: an event for block 0, which already ended",
            false,
        ),
        (
            vec![
                start(),
                AssistantEvent::Done {
                    reason: StopReason::Error,
                    message: foreign(StopReason::Error),
                },
            ],
            "Provider stream protocol error: done with reason Error",
            false,
        ),
        (
            vec![
                start(),
                AssistantEvent::Done {
                    reason: StopReason::Stop,
                    message: foreign(StopReason::Length),
                },
            ],
            "Provider stream protocol error: terminal reason Stop does not match its message's Length",
            false,
        ),
    ];
    for (events, expected, retryable) in cases {
        let sent = events.len();
        let events = run(events).await;
        let message = terminal(&events);
        assert_eq!(message.error_message.as_deref(), Some(expected));
        assert_eq!(message.stop_reason, StopReason::Error);
        assert_eq!(is_retryable_error(message), retryable, "{expected}");
        assert_eq!(message.provider, "lab");
        assert!(events.len() <= sent + 1, "{expected}");
        assert_eq!(
            events.iter().filter(|event| event.is_terminal()).count(),
            1,
            "{expected}"
        );
    }

    // Nothing follows the terminal event, and a lone setup error is a valid stream.
    let events = run(vec![start(), done(vec![]), start(), done(vec![])]).await;
    assert_eq!(events.len(), 2);
    let mut failed = foreign(StopReason::Error);
    failed.error_message = Some("no route".into());
    let events = run(vec![AssistantEvent::Error {
        reason: StopReason::Error,
        message: failed,
    }])
    .await;
    assert_eq!(events.len(), 1);
    assert_eq!(terminal(&events).error_message.as_deref(), Some("no route"));
}

#[tokio::test]
async fn a_provider_error_keeps_the_content_streamed_before_it() {
    let failure = |content: Vec<AssistantBlock>| {
        let mut message = foreign(StopReason::Error);
        message.content = content;
        message.error_message = Some("boom".into());
        message.failure = Some(ProviderFailure {
            status: Some(503),
            ..Default::default()
        });
        AssistantEvent::Error {
            reason: StopReason::Error,
            message,
        }
    };
    let streamed = |last: AssistantEvent| {
        vec![
            start(),
            AssistantEvent::TextStart { content_index: 0 },
            AssistantEvent::TextDelta {
                content_index: 0,
                delta: "par".into(),
            },
            last,
        ]
    };

    // An error that carries nothing gets what streamed; the rest of it is the source's.
    let events = run(streamed(failure(vec![]))).await;
    let message = terminal(&events);
    assert_eq!(message.content, [text("par")]);
    assert_eq!(message.error_message.as_deref(), Some("boom"));
    assert_eq!(message.failure.as_ref().unwrap().status, Some(503));

    // An error with its own content is forwarded as sent.
    let events = run(streamed(failure(vec![text("mine")]))).await;
    assert_eq!(terminal(&events).content, [text("mine")]);
}

#[tokio::test]
async fn cancelling_a_provider_stream_aborts_with_the_partial_message() {
    let models = models(ModelsConfig::default()).await.unwrap();
    let model = encoded("m");
    let stream = Arc::new(Events {
        events: vec![
            start(),
            AssistantEvent::TextStart { content_index: 0 },
            AssistantEvent::TextDelta {
                content_index: 0,
                delta: "par".into(),
            },
        ],
        stay_open: true,
        ..Default::default()
    });
    models
        .register("host", provider(vec![model.clone()], Some(stream)))
        .unwrap();
    let cancel = CancellationToken::new();
    let mut events = Streamer::stream(
        &models,
        &model,
        Transcript::default(),
        SimpleStreamOptions::default(),
        cancel.clone(),
    );
    for _ in 0..3 {
        events.next().await.unwrap();
    }
    cancel.cancel();
    let Some(AssistantEvent::Error { reason, message }) = events.next().await else {
        panic!("no terminal event");
    };
    assert_eq!(reason, StopReason::Aborted);
    assert_eq!(message.stop_reason, StopReason::Aborted);
    assert_eq!(message.text(), "par");
    assert!(events.next().await.is_none());
}

#[tokio::test]
async fn provider_owned_replay_returns_only_to_the_model_that_produced_it() {
    let model = encoded("m");
    let mut reply = AssistantMessage::empty(&model);
    reply.content = vec![AssistantBlock::Thinking {
        thinking: String::new(),
        replay: Some(ReasoningReplay::ProviderOwned(json!({"blob": [1, 2]}))),
        redacted: false,
    }];
    let stored = serde_json::to_value(&reply).unwrap();
    assert_eq!(
        stored["content"][0]["replay"],
        json!({"type": "providerOwned", "value": {"blob": [1, 2]}})
    );
    let reply: AssistantMessage = serde_json::from_value(stored).unwrap();
    let transcript = || {
        Transcript::new(vec![
            Message::Assistant(reply.clone()),
            Message::User(UserMessage {
                content: vec![UserBlock::Text { text: "go".into() }],
                timestamp: 0,
            }),
        ])
    };
    let same = transform_messages(transcript(), &model);
    assert_eq!(same.messages()[0], Message::Assistant(reply.clone()));
    let other = transform_messages(transcript(), &encoded("other"));
    assert!(!matches!(
        other.messages().first(),
        Some(Message::Assistant(assistant)) if !assistant.content.is_empty()
    ));
}

#[tokio::test(start_paused = true)]
async fn idle_events_time_out_a_silent_provider_stream() {
    let model = encoded("m");
    let silent = stream::iter([start()]).chain(stream::pending()).boxed();
    let events: Vec<_> = idle_events(&model, silent, Some(Duration::from_secs(5)))
        .collect()
        .await;
    assert_eq!(events.len(), 2);
    let message = terminal(&events);
    assert_eq!(
        message.error_message.as_deref(),
        Some("Provider stream timed out after 5 s without an event")
    );
    assert!(is_retryable_error(message));

    // Behind the contract check, the timeout keeps what streamed before the silence.
    struct Idle(Events);
    impl ProviderStream for Idle {
        fn stream(
            &self,
            model: &Model,
            transcript: Transcript,
            request: ProviderStreamRequest,
            cancel: CancellationToken,
        ) -> BoxStream<'static, AssistantEvent> {
            let events = self.0.stream(model, transcript, request, cancel);
            idle_events(model, events, Some(Duration::from_secs(5)))
        }
    }
    let models = models(ModelsConfig::default()).await.unwrap();
    let stream = Arc::new(Idle(Events {
        events: vec![
            start(),
            AssistantEvent::TextStart { content_index: 0 },
            AssistantEvent::TextDelta {
                content_index: 0,
                delta: "par".into(),
            },
        ],
        stay_open: true,
        ..Default::default()
    }));
    models
        .register("host", provider(vec![model.clone()], Some(stream)))
        .unwrap();
    let events: Vec<_> = Streamer::stream(
        &models,
        &model,
        Transcript::default(),
        SimpleStreamOptions::default(),
        CancellationToken::new(),
    )
    .collect()
    .await;
    let message = terminal(&events);
    assert_eq!(message.content, [text("par")]);
    assert_eq!(
        message.error_message.as_deref(),
        Some("Provider stream timed out after 5 s without an event")
    );

    // Disabled, the stream passes through untouched.
    let open = stream::iter([start(), done(vec![])]).boxed();
    let events: Vec<_> = idle_events(&model, open, Some(Duration::ZERO))
        .collect()
        .await;
    assert_eq!(events.len(), 2);
}
