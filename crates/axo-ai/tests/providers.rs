//! The runtime provider seam: a host-registered provider logs in, refreshes and rewrites
//! requests on all three wire APIs; registration replaces and restores loaded providers;
//! `reload` keeps registrations; owned provider layers stack over runtime registrations and
//! reserve unavailable providers without running them.

use std::collections::BTreeMap;
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use async_trait::async_trait;
use axo_ai::testing::{fixture_model, fixture_provider, http_header_values, serve_http};
use axo_ai::{
    AccountUsage, Api, ApiKind, AssistantBlock, AssistantEvent, AssistantMessage, AuthActions,
    AuthMethod, AuthMethodInfo, AuthState, Credential, CredentialSource, CredentialStore,
    DeviceCode, Error, ExternalAuth, ExternalStatus, FileCredentialStore, KeyAuth,
    LoginInteraction, LoginPrompt, LoginSelect, Message, Model, ModelAuth, Models, ModelsConfig,
    ModelsOptions, ModelsRequest, Provider, ProviderInfo, ProviderLogin, ProviderModels,
    ProviderOrigin, ProviderRequest, ProviderResponse, ProviderStatus, ProviderTransport,
    ProviderUsage, RequestContext, RequestRewrite, ResponsesApi, ServiceTier, SimpleStreamOptions,
    StopReason, StreamOptions, Streamer, SystemMessage, TextBlock, ThinkingLevel, ToolCall,
    ToolResultMessage, ToolSpec, Transcript, UsageLimit, UserBlock, is_retryable_error, now_ms,
    transform_messages,
};
use futures::StreamExt;
use serde_json::{Value, json};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

/// Answers `count` connections in turn with a 400 and returns each request's head and body.
fn server(count: usize) -> (String, JoinHandle<Vec<(String, Value)>>) {
    let body = r#"{"error":{"message":"stop"}}"#;
    let response = format!(
        "HTTP/1.1 400 Test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    serve_http(std::iter::repeat_n(response, count))
}

fn assert_server_error(id: &str, event: AssistantEvent) {
    assert!(
        matches!(&event, AssistantEvent::Error { message, .. }
            if message.failure.as_ref().and_then(|f| f.status) == Some(400)
                && message.error_message.as_deref().is_some_and(|s| s.contains("stop"))),
        "{id}: expected fixture HTTP 400 (stop), got {event:?}"
    );
}

fn model(provider: &str, id: &str, api: ApiKind, base_url: &str) -> Model {
    fixture_model(provider, id, id, api, base_url.into(), 200_000)
}

async fn load(dir: &tempfile::TempDir) -> (Models, Arc<FileCredentialStore>) {
    let store = Arc::new(FileCredentialStore::new(dir.path().join("auth.json")));
    let models = Models::load(ModelsOptions {
        cache_dir: None,
        extended_context: false,
        config: ModelsConfig::default(),
        credentials: store.clone(),
        http_client: None,
        websocket_client: None,
    })
    .await
    .unwrap();
    (models, store)
}

/// Loads from `dir`'s cached catalog with `config`, never fetching.
async fn load_cached(dir: &tempfile::TempDir, config: Value) -> Models {
    Models::load(ModelsOptions {
        cache_dir: Some(dir.path().to_owned()),
        extended_context: false,
        config: serde_json::from_value(config).unwrap(),
        credentials: Arc::new(FileCredentialStore::new(dir.path().join("auth.json"))),
        http_client: None,
        websocket_client: None,
    })
    .await
    .unwrap()
}

fn info(models: &Models, id: &str) -> ProviderInfo {
    models
        .providers()
        .into_iter()
        .find(|info| info.id == id)
        .unwrap_or_else(|| panic!("no provider {id}"))
}

/// Streams one request and returns its terminal event.
async fn stream(models: &Models, model: &Model) -> AssistantEvent {
    stream_events(models, model).await.pop().unwrap()
}

async fn stream_events(models: &Models, model: &Model) -> Vec<AssistantEvent> {
    stream_with_options(models, model, SimpleStreamOptions::default()).await
}

async fn stream_with_options(
    models: &Models,
    model: &Model,
    options: SimpleStreamOptions,
) -> Vec<AssistantEvent> {
    let transcript = Transcript::new(vec![Message::System(SystemMessage {
        content: vec![TextBlock {
            text: "test".into(),
        }],
        ..Default::default()
    })]);
    Streamer::stream(models, model, transcript, options, CancellationToken::new())
        .collect()
        .await
}

fn oauth(access: &str, refresh: &str, expires: i64, tag: &str, base_url: &str) -> Credential {
    Credential::Oauth {
        access: access.into(),
        refresh: refresh.into(),
        expires,
        headers: BTreeMap::from([("x-scripted".to_owned(), tag.to_owned())]),
        base_url: Some(base_url.into()),
        extra: Default::default(),
    }
}

struct ScriptedLogin {
    base_url: String,
    refreshes: AtomicUsize,
}

#[async_trait]
impl ProviderLogin for ScriptedLogin {
    async fn login(&self, interaction: &dyn LoginInteraction) -> Result<Credential, Error> {
        interaction
            .open_url("https://login.test/authorize", None)
            .await;
        interaction.progress("waiting").await;
        let code = interaction
            .prompt(&LoginPrompt {
                message: "code".into(),
                placeholder: None,
                secret: false,
            })
            .await?;
        // Inside the 5-minute refresh margin: the first request refreshes.
        Ok(oauth(
            "access-0",
            &code,
            now_ms() + 60_000,
            "0",
            &self.base_url,
        ))
    }

    async fn refresh(&self, _credential: Credential) -> Result<Credential, Error> {
        self.refreshes.fetch_add(1, Ordering::SeqCst);
        Ok(oauth(
            "access-1",
            "refresh-1",
            now_ms() + 3_600_000,
            "1",
            &self.base_url,
        ))
    }
}

struct ScriptedRewrite;

#[async_trait]
impl RequestRewrite for ScriptedRewrite {
    async fn rewrite(
        &self,
        _model: &Model,
        mut request: ProviderRequest,
    ) -> Result<ProviderRequest, Error> {
        request
            .headers
            .insert("x-original-url", request.url.parse().unwrap());
        let mut url = url::Url::parse(&request.url).unwrap();
        url.set_path("/rewritten");
        url.set_query(None);
        request.url = url.into();
        request
            .headers
            .insert("x-rewritten", "yes".parse().unwrap());
        request.body["rewritten"] = json!(true);
        Ok(request)
    }
}

#[tokio::test]
async fn rewrite_runs_once_across_http_retry() {
    struct CountingRewrite(AtomicUsize);

    #[async_trait]
    impl RequestRewrite for CountingRewrite {
        async fn rewrite(
            &self,
            model: &Model,
            request: ProviderRequest,
        ) -> Result<ProviderRequest, Error> {
            self.0.fetch_add(1, Ordering::SeqCst);
            ScriptedRewrite.rewrite(model, request).await
        }
    }

    let stop = r#"{"error":{"message":"stop"}}"#;
    let (url, server) = serve_http([
        "HTTP/1.1 429 Too Many Requests\r\nretry-after-ms: 0\r\nx-should-retry: False\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".into(),
        format!("HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{stop}", stop.len()),
    ].into_iter());
    let dir = tempfile::tempdir().unwrap();
    let (models, _) = load(&dir).await;
    let model = model("scripted", "only", ApiKind::OpenAiCompletions, &url);
    let rewrite = Arc::new(CountingRewrite(AtomicUsize::new(0)));
    models
        .register(
            "host",
            Provider {
                rewrite: Some(rewrite.clone()),
                ..fixture_provider("scripted", vec![model.clone()])
            },
        )
        .unwrap();

    assert_server_error("scripted/only", stream(&models, &model).await);
    assert_eq!(rewrite.0.load(Ordering::SeqCst), 1);
    let requests = server.join().unwrap();
    let [(first, body), (second, retried)] = requests.as_slice() else {
        panic!("expected two captures, got {requests:?}");
    };
    assert!(first.starts_with("POST /rewritten "));
    assert_eq!(first.lines().next(), second.lines().next());
    for head in [first, second] {
        assert_eq!(http_header_values(head, "x-rewritten").next(), Some("yes"));
    }
    assert_eq!(body["rewritten"], true);
    assert_eq!(body, retried);
}

#[derive(Default)]
struct ScriptedInteraction {
    events: Mutex<Vec<String>>,
    prompt_gate: Option<(Notify, Notify)>,
}

#[async_trait]
impl LoginInteraction for ScriptedInteraction {
    async fn open_url(&self, url: &str, _instructions: Option<&str>) {
        self.events.lock().unwrap().push(format!("url {url}"));
    }

    async fn device_code(&self, code: &DeviceCode) {
        self.events
            .lock()
            .unwrap()
            .push(format!("code {}", code.user_code));
    }

    async fn prompt(&self, _prompt: &LoginPrompt) -> Result<String, Error> {
        if let Some((entered, resume)) = &self.prompt_gate {
            entered.notify_one();
            resume.notified().await;
        }
        Ok("pasted-code".into())
    }

    async fn select(&self, select: &LoginSelect) -> Result<String, Error> {
        Ok(select.options[0].id.clone())
    }

    async fn progress(&self, message: &str) {
        self.events
            .lock()
            .unwrap()
            .push(format!("progress {message}"));
    }
}

#[tokio::test]
async fn scripted_provider_logs_in_refreshes_and_rewrites() {
    let (url, server) = server(3);
    let dir = tempfile::tempdir().unwrap();
    let (models, store) = load(&dir).await;
    let login = Arc::new(ScriptedLogin {
        base_url: url.clone(),
        refreshes: AtomicUsize::new(0),
    });
    let apis = [
        ("anthropic", ApiKind::AnthropicMessages),
        ("completions", ApiKind::OpenAiCompletions),
        ("responses", ApiKind::OpenAiResponses),
    ];
    models
        .register(
            "host",
            Provider {
                auth: vec![
                    AuthMethod::Key(KeyAuth::default()),
                    AuthMethod::Login(login.clone()),
                ],
                rewrite: Some(Arc::new(ScriptedRewrite)),
                ..fixture_provider(
                    "scripted",
                    apis.iter()
                        .map(|(id, api)| model("scripted", id, *api, "http://127.0.0.1:9"))
                        .collect(),
                )
            },
        )
        .unwrap();
    let slot = models.credential_slot("scripted").unwrap();

    // 1. The registration is visible.
    let listed = models.providers();
    assert!(
        listed
            .iter()
            .any(|info| info.id == "scripted" && info.auth.contains(&AuthMethodInfo::Login))
    );
    assert!(models.find("scripted/anthropic").is_some());

    // 2. Login runs through the interaction and stores the credential.
    let interaction = ScriptedInteraction::default();
    models.login("scripted", &interaction).await.unwrap();
    assert_eq!(
        *interaction.events.lock().unwrap(),
        ["url https://login.test/authorize", "progress waiting"]
    );
    assert!(matches!(
        store.get(&slot).await.unwrap(),
        Some(Credential::Oauth { access, refresh, .. }) if access == "access-0" && refresh == "pasted-code"
    ));

    // 3. Every wire API refreshes once, applies the stored auth, and sends the rewrite.
    for (id, _) in apis {
        let model = models.find(&format!("scripted/{id}")).unwrap();
        let headers = BTreeMap::from([
            ("X-API-KEY".into(), None),
            ("Authorization".into(), Some("forged".into())),
        ]);
        let options = SimpleStreamOptions {
            headers,
            ..Default::default()
        };
        assert_server_error(
            id,
            stream_with_options(&models, &model, options)
                .await
                .pop()
                .unwrap(),
        );
    }
    let requests = server.join().unwrap();
    for ((head, body), (id, api)) in requests.iter().zip(apis) {
        assert!(head.starts_with("POST /rewritten "), "{id}: {head}");
        assert_eq!(
            http_header_values(head, "x-rewritten").next(),
            Some("yes"),
            "{id}"
        );
        assert_eq!(
            http_header_values(head, "x-scripted").next(),
            Some("1"),
            "{id}"
        );
        assert!(
            http_header_values(head, "x-original-url")
                .next()
                .is_some_and(|original| original.starts_with(&url)),
            "{id}: {head}"
        );
        assert_eq!(body["rewritten"], true, "{id}");
        assert_eq!(body["model"], id, "{id}");
        if api == ApiKind::AnthropicMessages {
            assert_eq!(
                http_header_values(head, "x-api-key").next(),
                Some("access-1")
            );
        } else {
            assert_eq!(
                http_header_values(head, "authorization").next(),
                Some("Bearer access-1"),
                "{id}"
            );
        }
    }
    assert_eq!(login.refreshes.load(Ordering::SeqCst), 1);

    // 4. Unregister removes the provider and its models, even for callers holding an old model.
    let stale = models.find("scripted/anthropic").unwrap();
    assert!(models.unregister("scripted"));
    assert!(models.find("scripted/anthropic").is_none());
    assert!(!models.providers().iter().any(|info| info.id == "scripted"));
    assert!(matches!(
        store.get(&slot).await.unwrap(),
        Some(Credential::Oauth { access, .. }) if access == "access-1"
    ));
    let events = stream_events(&models, &stale).await;
    assert!(
        matches!(
            events.as_slice(),
            [AssistantEvent::Error { message, .. }]
                if message.error_message.as_deref() == Some("Unknown model: scripted/anthropic")
        ),
        "unexpected events: {events:?}"
    );

    // 5. A registration replaces a loaded provider of the same id; unregister restores it.
    models
        .reload(
            serde_json::from_value(json!({"providers": {"loaded": {
                "api": "openai-completions", "baseUrl": "http://127.0.0.1:9",
                "models": [{"id": "catalog"}]
            }}}))
            .unwrap(),
            false,
        )
        .await
        .unwrap();
    let origin = |models: &Models| info(models, "loaded").origin;
    assert_eq!(origin(&models), ProviderOrigin::Loaded);
    models
        .register(
            "host",
            fixture_provider(
                "loaded",
                vec![model(
                    "loaded",
                    "only",
                    ApiKind::OpenAiResponses,
                    "http://127.0.0.1:9",
                )],
            ),
        )
        .unwrap();
    assert!(models.find("loaded/catalog").is_none());
    assert!(models.find("loaded/only").is_some());
    assert_eq!(origin(&models), ProviderOrigin::Registered);
    assert!(models.unregister("loaded"));
    assert!(models.find("loaded/catalog").is_some());
    assert!(models.find("loaded/only").is_none());
    assert_eq!(origin(&models), ProviderOrigin::Loaded);
}

#[tokio::test]
async fn stored_logins_apply_only_through_a_login_method() {
    let (url, server) = server(1);
    let dir = tempfile::tempdir().unwrap();
    let (models, store) = load(&dir).await;
    let credential_url = "http://127.0.0.1:9";
    let credential = oauth("access", "refresh", i64::MAX, "1", credential_url);
    store
        .set("loaded/scripted", credential.clone())
        .await
        .unwrap();
    let config = ModelsConfig::parse_jsonc(
        &json!({"providers": {"scripted": {
            "api": "openai-completions",
            "baseUrl": url,
            "headers": {"Authorization": "fabricated-config-header"},
            "models": [{"id": "only"}]
        }}})
        .to_string(),
    )
    .unwrap();
    models.reload(config, false).await.unwrap();
    let model = models.find("scripted/only").unwrap();
    // A `models.jsonc` provider has no login, so the stored one is not used.
    assert_eq!(models.auth(&model).await.unwrap().base_url, None);
    assert_server_error("scripted/only", stream(&models, &model).await);
    let requests = server.join().unwrap();
    assert_eq!(
        http_header_values(&requests[0].0, "authorization").next(),
        Some("fabricated-config-header")
    );

    models.reload(ModelsConfig::default(), false).await.unwrap();
    let login = Arc::new(ScriptedLogin {
        base_url: credential_url.into(),
        refreshes: AtomicUsize::new(0),
    });
    models
        .register(
            "host",
            Provider {
                auth: vec![AuthMethod::Login(login)],
                ..fixture_provider("scripted", vec![model.clone()])
            },
        )
        .unwrap();
    assert!(matches!(
        models.auth(&model).await,
        Err(Error::LoginRequired { .. })
    ));
    let slot = models.credential_slot("scripted").unwrap();
    store.set(&slot, credential).await.unwrap();
    assert_eq!(
        models.auth(&model).await.unwrap().base_url.as_deref(),
        Some(credential_url)
    );
}

enum FailingRewrite {
    Auth,
    Unavailable,
}

#[async_trait]
impl RequestRewrite for FailingRewrite {
    async fn rewrite(
        &self,
        _model: &Model,
        _request: ProviderRequest,
    ) -> Result<ProviderRequest, Error> {
        Err(match self {
            Self::Auth => Error::Auth("extension scripted is unavailable".into()),
            Self::Unavailable => Error::ProviderUnavailable {
                provider: "scripted".into(),
                reason: "rewrite refused".into(),
            },
        })
    }
}

#[tokio::test]
async fn failed_rewrite_ends_the_stream_without_sending() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let dir = tempfile::tempdir().unwrap();
    let (models, _) = load(&dir).await;
    let model = model("scripted", "only", ApiKind::OpenAiCompletions, &url);
    for rewrite in [FailingRewrite::Auth, FailingRewrite::Unavailable] {
        let typed = matches!(rewrite, FailingRewrite::Unavailable);
        models
            .register(
                "host",
                Provider {
                    rewrite: Some(Arc::new(rewrite)),
                    ..fixture_provider("scripted", vec![model.clone()])
                },
            )
            .unwrap();

        let event = stream(&models, &model).await;
        if typed {
            assert_unavailable(event, "rewrite refused");
        } else {
            let AssistantEvent::Error { message, .. } = event else {
                panic!("not an error: {event:?}");
            };
            assert!(
                message
                    .error_message
                    .as_deref()
                    .unwrap()
                    .contains("extension scripted is unavailable")
            );
            assert!(message.failure.is_none());
        }
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }
}

#[tokio::test]
async fn reload_keeps_registrations_and_survives_bad_config() {
    let (url, server) = server(1);
    let dir = tempfile::tempdir().unwrap();
    let (models, _) = load(&dir).await;
    models
        .register(
            "host",
            fixture_provider(
                "scripted",
                vec![model("scripted", "only", ApiKind::OpenAiCompletions, &url)],
            ),
        )
        .unwrap();
    let before = models.find("scripted/only").unwrap();

    let config = ModelsConfig::parse_jsonc(
        r#"{"providers":{"custom":{
            "api":"openai-completions","baseUrl":"http://127.0.0.1:9","models":[{"id":"one"}]
        }}}"#,
    )
    .unwrap();
    models.reload(config, false).await.unwrap();
    assert!(models.find("custom/one").is_some());
    assert!(models.find("scripted/only").is_some());
    assert_server_error("scripted/only", stream(&models, &before).await);
    let requests = server.join().unwrap();
    assert_eq!(requests[0].1["model"], "only");

    let broken =
        ModelsConfig::parse_jsonc(r#"{"providers":{"broken":{"models":[{"id":"x"}]}}}"#).unwrap();
    assert!(matches!(
        models.reload(broken, false).await,
        Err(Error::Config(message)) if message.contains(r#"has no "api""#)
    ));
    assert!(models.find("custom/one").is_some());
    assert!(models.find("scripted/only").is_some());
}

#[tokio::test]
async fn scripted_requests_follow_the_live_registry() {
    use axo_ai::testing::{ScriptedApi, ScriptedTurn, reply_text, serve_scripted};

    fn reply(event: AssistantEvent) -> String {
        match event {
            AssistantEvent::Done { message, .. } => match &message.content[..] {
                [AssistantBlock::Text { text, .. }] => text.clone(),
                other => panic!("unexpected content: {other:?}"),
            },
            other => panic!("expected a scripted reply, got {other:?}"),
        }
    }
    let config = |models: &str| {
        ModelsConfig::parse_jsonc(&format!(
            r#"{{"providers":{{"test":{{
                "api":"openai-completions","baseUrl":"http://127.0.0.1:9","models":[{models}]
            }}}}}}"#
        ))
        .unwrap()
    };
    let dir = tempfile::tempdir().unwrap();
    let (models, _) = load(&dir).await;
    models.reload(config(r#"{"id":"m"}"#), false).await.unwrap();
    let mut native = fixture_provider(
        "native",
        vec![model(
            "native",
            "n",
            ApiKind::OpenAiCompletions,
            "http://127.0.0.1:9",
        )],
    );
    native.auth = vec![AuthMethod::Key(KeyAuth::default())];
    models.register("host", native).unwrap();
    let before = models.providers();

    let api = Arc::new(ScriptedApi::new(vec![
        ScriptedTurn::Reply(reply_text("one")),
        ScriptedTurn::Reply(reply_text("two")),
    ]));
    serve_scripted(&models, api.clone());

    // Providers keep their registration and metadata.
    assert_eq!(models.providers(), before);
    let info = before.iter().find(|info| info.id == "native").unwrap();
    assert_eq!(info.auth, [AuthMethodInfo::Key(KeyAuth::default())]);
    assert_eq!(info.origin, ProviderOrigin::Registered);

    // A provider that needs a key is answered by the script with none stored.
    let native_model = models.find("native/n").unwrap();
    assert_eq!(reply(stream(&models, &native_model).await), "one");

    // A reload's new models reach the script.
    models
        .reload(config(r#"{"id":"m"},{"id":"m2"}"#), false)
        .await
        .unwrap();
    let m2 = models.find("test/m2").unwrap();
    assert_eq!(reply(stream(&models, &m2).await), "two");
    assert_eq!(api.requests().len(), 2);
}

/// Asserts a terminal, non-retryable `provider_unavailable` failure naming `reason`.
fn assert_unavailable(event: AssistantEvent, reason: &str) {
    let AssistantEvent::Error { message, .. } = event else {
        panic!("not an error: {event:?}");
    };
    assert!(message.error_message.as_deref().unwrap().contains(reason));
    let failure = message.failure.as_ref().unwrap();
    assert_eq!(failure.code.as_deref(), Some("provider_unavailable"));
    assert_eq!(failure.should_retry, Some(false));
    // The reason matches the transient patterns ("timed out"), yet is never retried.
    assert!(!is_retryable_error(&message));
}

#[tokio::test]
async fn provider_layers_stack_over_native_registrations_and_reveal_them() {
    let dir = tempfile::tempdir().unwrap();
    let (models, _) = load(&dir).await;
    models
        .reload(
            serde_json::from_value(json!({"providers": {"loaded": {
                "api": "openai-completions", "baseUrl": "http://127.0.0.1:9",
                "models": [{"id": "catalog"}]
            }}}))
            .unwrap(),
            false,
        )
        .await
        .unwrap();
    let native = model(
        "lab",
        "native",
        ApiKind::OpenAiCompletions,
        "http://127.0.0.1:9",
    );
    models
        .register("host", fixture_provider("lab", vec![native]))
        .unwrap();
    const BAD_FACTORS: [f64; 4] = [0.0, -1.0, f64::NAN, f64::INFINITY];
    const DIAGNOSTIC: &str = "serviceTiers: multipliers must be positive numbers";
    let native = models.find("lab/native").unwrap();
    for factor in BAD_FACTORS {
        let mut bad = native.clone();
        bad.service_tiers.insert(ServiceTier::Fast, factor);
        assert!(
            matches!(models.register("host", fixture_provider("lab", vec![bad])),
            Err(Error::Config(message)) if message == DIAGNOSTIC)
        );
        assert_eq!(models.find("lab/native").as_ref(), Some(&native));
    }
    let a_model = model("lab", "a", ApiKind::OpenAiCompletions, "http://127.0.0.1:9");
    let b_model = model("lab", "b", ApiKind::AnthropicMessages, "http://127.0.0.1:9");

    let a = models.provider_layer();
    assert_eq!(a.hidden("lab"), Some(ProviderOrigin::Registered));
    assert_eq!(a.hidden("nothing"), None);
    a.replace(vec![(
        "a".into(),
        fixture_provider("lab", vec![a_model.clone()]),
        None,
    )])
    .unwrap();
    assert_eq!(models.find("lab/a"), Some(a_model.clone()));
    assert!(models.find("lab/native").is_none());
    assert_eq!(info(&models, "lab").origin, ProviderOrigin::Layer);
    assert_eq!(info(&models, "loaded").origin, ProviderOrigin::Loaded);

    let b = models.provider_layer();
    assert_eq!(b.hidden("lab"), Some(ProviderOrigin::Layer));
    let before = models.all();
    let unchanged = before
        .iter()
        .find(|model| model.provider == "loaded" && model.id == "catalog")
        .unwrap();
    b.replace(vec![(
        "b".into(),
        fixture_provider("lab", vec![b_model.clone()]),
        None,
    )])
    .unwrap();
    assert_eq!(models.find("lab/b"), Some(b_model.clone()));
    assert!(models.find("lab/a").is_none());
    let after = models.all();
    let retained = after
        .iter()
        .find(|model| model.provider == unchanged.provider && model.id == unchanged.id)
        .unwrap();
    assert!(Arc::ptr_eq(unchanged, retained));
    assert!(before.iter().any(|m| m.provider == "lab" && m.id == "a"));
    assert!(!before.iter().any(|m| m.provider == "lab" && m.id == "b"));
    assert_eq!(
        models
            .providers()
            .iter()
            .filter(|info| info.id == "lab")
            .count(),
        1
    );

    // Every invalid batch leaves the previous layer intact, even if its first entry is valid.
    let stray = model(
        "other",
        "x",
        ApiKind::OpenAiCompletions,
        "http://127.0.0.1:9",
    );
    assert!(matches!(
        b.replace(vec![
            ("a".into(), fixture_provider("fresh", Vec::new()), None),
            ("b".into(), fixture_provider("lab", vec![stray]), None),
        ]),
        Err(Error::Config(_))
    ));
    assert!(matches!(
        b.replace(vec![
            ("a".into(), fixture_provider("fresh", Vec::new()), None),
            ("b".into(), fixture_provider("fresh", Vec::new()), None),
        ]),
        Err(Error::Config(message)) if message.contains("duplicate provider id")
    ));
    assert!(matches!(
        b.replace(vec![
            ("a".into(), fixture_provider("fresh", Vec::new()), None),
            (String::new(), fixture_provider("lab", Vec::new()), None),
        ]),
        Err(Error::Config(message)) if message == "credential owner must not be empty"
    ));
    assert!(matches!(
        models.register("", fixture_provider("fresh", Vec::new())),
        Err(Error::Config(message)) if message == "credential owner must not be empty"
    ));
    let mut mispriced = b_model.clone();
    mispriced.service_tiers.insert(ServiceTier::Standard, 2.0);
    let invalid = || fixture_provider("lab", vec![mispriced.clone()]);
    for result in [
        models.register("host", invalid()),
        b.replace(vec![
            ("a".into(), fixture_provider("fresh", Vec::new()), None),
            ("b".into(), invalid(), None),
        ]),
    ] {
        assert!(matches!(
            result,
            Err(Error::Config(message)) if message == r#"serviceTiers: "standard" has no multiplier"#
        ));
    }
    for factor in BAD_FACTORS {
        let mut bad = b_model.clone();
        bad.service_tiers.insert(ServiceTier::Fast, factor);
        assert!(matches!(b.replace(vec![
            ("a".into(), fixture_provider("fresh", Vec::new()), None),
            ("b".into(), fixture_provider("lab", vec![bad]), None),
        ]), Err(Error::Config(message)) if message == DIAGNOSTIC));
        assert_eq!(models.find("lab/b").as_ref(), Some(&b_model));
        assert!(!models.providers().iter().any(|info| info.id == "fresh"));
    }
    assert_eq!(models.find("lab/b"), Some(b_model));
    assert!(!models.providers().iter().any(|info| info.id == "fresh"));

    // The host changes its native registration and reloads while it is hidden.
    let changed = model(
        "lab",
        "changed",
        ApiKind::OpenAiCompletions,
        "http://127.0.0.1:9",
    );
    models
        .register("host", fixture_provider("lab", vec![changed.clone()]))
        .unwrap();
    models.reload(ModelsConfig::default(), false).await.unwrap();
    assert!(models.find("lab/changed").is_none());
    assert!(models.find("lab/b").is_some());

    // An empty replacement removes the newer layer's providers; dropping the older layer
    // reveals exactly the current native registration.
    b.replace(Vec::new()).unwrap();
    assert_eq!(models.find("lab/a"), Some(a_model));
    let emptied = models.all();
    b.replace(Vec::new()).unwrap();
    assert!(Arc::ptr_eq(&emptied, &models.all()));
    drop(a);
    assert_eq!(models.find("lab/changed"), Some(changed));
    assert_eq!(info(&models, "lab").origin, ProviderOrigin::Registered);
    assert!(models.find("lab/a").is_none());
    assert!(models.find("lab/native").is_none());
    drop(b);
    assert!(models.find("lab/changed").is_some());
}

struct UnreachableLogin;

#[async_trait]
impl ProviderLogin for UnreachableLogin {
    async fn login(&self, _interaction: &dyn LoginInteraction) -> Result<Credential, Error> {
        panic!("an unavailable provider must not log in");
    }

    async fn refresh(&self, _credential: Credential) -> Result<Credential, Error> {
        panic!("an unavailable provider must not refresh");
    }
}

#[tokio::test]
async fn unavailable_layer_provider_stays_selectable_and_fails_before_auth() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let dir = tempfile::tempdir().unwrap();
    let (models, _) = load(&dir).await;
    let lab = model("lab", "only", ApiKind::OpenAiCompletions, &url);
    let reason = "extension lab-provider timed out (group personal)";
    let layer = models.provider_layer();
    // Requires a key and has none: the unavailable check comes first.
    layer
        .replace(vec![(
            "extension/lab".into(),
            Provider {
                auth: vec![
                    AuthMethod::Key(KeyAuth::default()),
                    AuthMethod::Login(Arc::new(UnreachableLogin)),
                ],
                rewrite: Some(Arc::new(FailingRewrite::Auth)),
                ..fixture_provider("lab", vec![lab.clone()])
            },
            Some(reason.into()),
        )])
        .unwrap();

    assert_eq!(
        models.credential_slot("lab").unwrap(),
        "layer/extension/lab/lab"
    );
    assert_eq!(models.find("lab/only"), Some(lab.clone()));
    assert!(matches!(
        models.auth(&lab).await,
        Err(Error::ProviderUnavailable { provider, reason: r }) if provider == "lab" && r == reason
    ));
    assert!(matches!(
        models.login("lab", &ScriptedInteraction::default()).await,
        Err(Error::ProviderUnavailable { .. })
    ));
    assert_unavailable(stream(&models, &lab).await, reason);
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );

    assert!(!layer.set_unavailable("other", None));
    assert!(layer.set_unavailable("lab", None));
    assert!(matches!(
        models.auth(&lab).await,
        Err(Error::NoApiKey { provider }) if provider == "lab"
    ));
}

struct InterruptedRefresh;

#[async_trait]
impl ProviderLogin for InterruptedRefresh {
    async fn login(&self, _interaction: &dyn LoginInteraction) -> Result<Credential, Error> {
        unreachable!()
    }

    async fn refresh(&self, _credential: Credential) -> Result<Credential, Error> {
        Err(Error::ProviderUnavailable {
            provider: "lab".into(),
            reason: "extension lab-provider stopped".into(),
        })
    }
}

#[tokio::test]
async fn interrupted_refresh_keeps_its_typed_error_through_the_store() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let dir = tempfile::tempdir().unwrap();
    let (models, store) = load(&dir).await;
    let lab = model("lab", "only", ApiKind::OpenAiCompletions, &url);
    let layer = models.provider_layer();
    layer
        .replace(vec![(
            "extension/lab".into(),
            Provider {
                auth: vec![AuthMethod::Login(Arc::new(InterruptedRefresh))],
                ..fixture_provider("lab", vec![lab.clone()])
            },
            None,
        )])
        .unwrap();
    let expiring = oauth("access-0", "refresh-0", now_ms() + 60_000, "0", &url);
    let slot = models.credential_slot("lab").unwrap();
    store.set(&slot, expiring.clone()).await.unwrap();

    assert!(matches!(
        models.auth(&lab).await,
        Err(Error::ProviderUnavailable { .. })
    ));
    assert_unavailable(
        stream(&models, &lab).await,
        "extension lab-provider stopped",
    );
    assert_eq!(store.get(&slot).await.unwrap(), Some(expiring));
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[tokio::test]
async fn credential_slots_follow_the_origin_not_the_winner() {
    let dir = tempfile::tempdir().unwrap();
    let (models, store) = load(&dir).await;
    let models = Arc::new(models);
    let config = ModelsConfig::parse_jsonc(
        r#"{"providers":{"lab":{"api":"openai-completions","baseUrl":"http://127.0.0.1:9","models":[{"id":"only"}]}}}"#,
    )
    .unwrap();
    models.reload(config, false).await.unwrap();
    let model = models.find("lab/only").unwrap();
    let login = Arc::new(ScriptedLogin {
        base_url: model.base_url.clone(),
        refreshes: AtomicUsize::new(0),
    });
    let entry = || Provider {
        auth: vec![
            AuthMethod::Key(KeyAuth {
                env: vec![],
                optional: true,
            }),
            AuthMethod::Login(login.clone()),
        ],
        ..fixture_provider("lab", vec![model.clone()])
    };
    let key = |value: &str| Credential::ApiKey { key: value.into() };
    let fresh_slot = async |expected: &str| {
        let slot = models.credential_slot("lab").unwrap();
        assert_eq!(slot, expected);
        assert_eq!(models.status("lab").await.unwrap().source, None);
        slot
    };

    // Bare pre-cutover credentials must neither authenticate a new principal nor be erased.
    store.set("lab", key("ambiguous")).await.unwrap();
    let loaded = fresh_slot("loaded/lab").await;
    let expired = oauth(
        "loaded-secret",
        "loaded-refresh",
        0,
        "loaded",
        &model.base_url,
    );
    store.set(&loaded, expired.clone()).await.unwrap();
    models.register("host", entry()).unwrap();
    let native = fresh_slot("registered/host/lab").await;
    store.set(&native, key("native-secret")).await.unwrap();

    let a = models.provider_layer();
    a.replace(vec![("ext/a".into(), entry(), None)]).unwrap();
    let alpha = fresh_slot("layer/ext/a/lab").await;
    store.set(&alpha, key("alpha-secret")).await.unwrap();
    let b = models.provider_layer();
    b.replace(vec![("ext/b".into(), entry(), None)]).unwrap();
    let beta = fresh_slot("layer/ext/b/lab").await;
    models
        .login("lab", &ScriptedInteraction::default())
        .await
        .unwrap();
    assert_eq!(
        models.auth(&model).await.unwrap().api_key.as_deref(),
        Some("access-1")
    );
    assert_eq!(login.refreshes.load(Ordering::SeqCst), 1);
    assert!(matches!(
        store.get(&beta).await.unwrap(),
        Some(Credential::Oauth { access, refresh, .. }) if access == "access-1" && refresh == "refresh-1"
    ));
    assert_eq!(store.get(&alpha).await.unwrap(), Some(key("alpha-secret")));
    assert_eq!(
        store.get(&native).await.unwrap(),
        Some(key("native-secret"))
    );
    assert_eq!(store.get(&loaded).await.unwrap(), Some(expired.clone()));

    drop(b);
    assert_eq!(
        models.auth(&model).await.unwrap().api_key.as_deref(),
        Some("alpha-secret")
    );
    drop(a);
    assert_eq!(
        models.auth(&model).await.unwrap().api_key.as_deref(),
        Some("native-secret")
    );

    // Swap owners while the user is responding. Completing the login still belongs to host.
    let interaction = ScriptedInteraction {
        prompt_gate: Some((Notify::new(), Notify::new())),
        ..Default::default()
    };
    let (entered, resume) = interaction.prompt_gate.as_ref().unwrap();
    let (result, other) = tokio::join!(models.login("lab", &interaction), async {
        entered.notified().await;
        models.register("other", entry()).unwrap();
        let other = fresh_slot("registered/other/lab").await;
        resume.notify_one();
        other
    });
    result.unwrap();
    assert_eq!(store.get(&other).await.unwrap(), None);
    assert!(matches!(
        store.get(&native).await.unwrap(),
        Some(Credential::Oauth { access, refresh, .. }) if access == "access-0" && refresh == "pasted-code"
    ));
    assert!(models.unregister("lab"));
    assert_eq!(models.credential_slot("lab").unwrap(), loaded);
    // The loaded provider has no login, so its stored login is kept but unused.
    let status = models.status("lab").await.unwrap();
    assert_eq!(status.source, None);
    assert!(status.actions.logout);
    assert_eq!(store.get(&loaded).await.unwrap(), Some(expired));
    assert_eq!(store.get("lab").await.unwrap(), Some(key("ambiguous")));
}

struct ApiKeyLogin;

#[async_trait]
impl ProviderLogin for ApiKeyLogin {
    async fn login(&self, _interaction: &dyn LoginInteraction) -> Result<Credential, Error> {
        Ok(Credential::ApiKey {
            key: "from-login".into(),
        })
    }

    async fn refresh(&self, _credential: Credential) -> Result<Credential, Error> {
        unreachable!()
    }
}

#[tokio::test]
async fn login_only_policy_follows_the_winning_provider() {
    let dir = tempfile::tempdir().unwrap();
    let (models, store) = load(&dir).await;
    let (url, server) = server(1);
    let lab = model("lab", "only", ApiKind::AnthropicMessages, &url);
    let interaction = ScriptedInteraction::default();
    models
        .register(
            "host",
            Provider {
                auth: vec![
                    AuthMethod::Key(KeyAuth::default()),
                    AuthMethod::Login(Arc::new(ApiKeyLogin)),
                ],
                ..fixture_provider("lab", vec![lab.clone()])
            },
        )
        .unwrap();
    assert!(models.set_api_key("lab", " \t".into()).await.is_err());
    models.set_api_key("lab", "from-host".into()).await.unwrap();
    assert_eq!(
        models.auth(&lab).await.unwrap().api_key.as_deref(),
        Some("from-host")
    );
    models.login("lab", &interaction).await.unwrap();
    assert_eq!(
        models.auth(&lab).await.unwrap().api_key.as_deref(),
        Some("from-login")
    );

    let layer = models.provider_layer();
    let replace = |login: Arc<dyn ProviderLogin>| {
        layer
            .replace(vec![(
                "ext/lab".into(),
                Provider {
                    auth: vec![AuthMethod::Login(login)],
                    ..fixture_provider("lab", vec![lab.clone()])
                },
                None,
            )])
            .unwrap();
    };
    replace(Arc::new(ApiKeyLogin));
    let slot = models.credential_slot("lab").unwrap();
    assert!(
        models
            .providers()
            .iter()
            .any(|info| info.id == "lab" && info.auth == [AuthMethodInfo::Login])
    );
    assert!(matches!(
        models.set_api_key("lab", "forbidden".into()).await,
        Err(Error::Auth(message)) if message == "provider lab does not accept an API key"
    ));
    assert!(models.login("lab", &interaction).await.is_err());
    assert_eq!(store.get(&slot).await.unwrap(), None);

    store
        .set(
            &slot,
            Credential::ApiKey {
                key: "stale".into(),
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        models.auth(&lab).await,
        Err(Error::LoginRequired { .. })
    ));
    replace(Arc::new(ScriptedLogin {
        base_url: url,
        refreshes: AtomicUsize::new(0),
    }));
    models.login("lab", &interaction).await.unwrap();
    assert_eq!(
        models.status("lab").await.unwrap().source,
        Some(CredentialSource::Oauth)
    );
    assert_server_error("lab", stream(&models, &lab).await);
    let (head, body) = server.join().unwrap().pop().unwrap();
    assert_eq!(
        http_header_values(&head, "x-api-key").next(),
        Some("access-1")
    );
    assert_eq!(http_header_values(&head, "x-scripted").next(), Some("1"));
    assert_eq!(http_header_values(&head, "authorization").next(), None);
    assert_eq!(body["system"][0]["text"], "test");
}

#[tokio::test]
async fn keyless_responses_rewrite_reaches_http() {
    let (url, server) = server(1);
    let model = model("lab", "only", ApiKind::OpenAiResponses, &url);
    let dir = tempfile::tempdir().unwrap();
    let (models, store) = load(&dir).await;
    models
        .register(
            "host",
            Provider {
                rewrite: Some(Arc::new(ScriptedRewrite)),
                ..fixture_provider("lab", vec![model.clone()])
            },
        )
        .unwrap();
    let AssistantEvent::Error { message, .. } = stream(&models, &model).await else {
        panic!("expected the test server's error");
    };
    assert!(message.error_message.as_deref().unwrap().contains("stop"));
    let requests = server.join().unwrap();
    let head = &requests[0].0;
    assert!(head.starts_with("POST /rewritten "), "{head}");
    assert_eq!(http_header_values(head, "x-rewritten").next(), Some("yes"));
    assert_eq!(http_header_values(head, "authorization").next(), None);

    // A required but missing/empty key must fail at setup, before even invoking the rewrite.
    models
        .register(
            "host",
            Provider {
                auth: vec![AuthMethod::Key(KeyAuth::default())],
                rewrite: Some(Arc::new(FailingRewrite::Auth)),
                ..fixture_provider("lab", vec![model.clone()])
            },
        )
        .unwrap();
    let slot = models.credential_slot("lab").unwrap();
    for credential in [None, Some(Credential::ApiKey { key: String::new() })] {
        if let Some(credential) = credential {
            store.set(&slot, credential).await.unwrap();
        }
        let events = stream_events(&models, &model).await;
        assert!(
            matches!(
                events.as_slice(),
                [AssistantEvent::Error { message, .. }]
                    if message.error_message.as_deref() == Some("No API key for provider: lab")
            ),
            "{events:?}"
        );
    }
}

#[tokio::test]
async fn responses_send_prompt_as_leading_developer_item() {
    let (url, server) = server(2);
    let mut flagged = model("lab", "flagged", ApiKind::OpenAiResponses, &url);
    flagged.reasoning = true;
    flagged.compat.supports_mid_convo_system_messages = Some(true);
    let mut plain = model("lab", "plain", ApiKind::OpenAiResponses, &url);
    plain.reasoning = true;
    let dir = tempfile::tempdir().unwrap();
    let (models, _) = load(&dir).await;
    models
        .register(
            "host",
            fixture_provider("lab", vec![flagged.clone(), plain.clone()]),
        )
        .unwrap();
    let system = |text: &str| {
        Message::System(SystemMessage {
            content: vec![TextBlock { text: text.into() }],
            ..Default::default()
        })
    };
    let transcript = Transcript::new(vec![
        system("P"),
        Message::User(axo_ai::UserMessage {
            content: vec![axo_ai::UserBlock::Text { text: "u".into() }],
            timestamp: 0,
        }),
        Message::Assistant(axo_ai::testing::reply_text("a")),
        system("Q"),
    ]);
    for model in [&flagged, &plain] {
        let events: Vec<_> = Streamer::stream(
            &models,
            model,
            transcript.clone(),
            SimpleStreamOptions::default(),
            CancellationToken::new(),
        )
        .collect()
        .await;
        assert_server_error(&model.id, events.into_iter().last().unwrap());
    }
    let requests = server.join().unwrap();

    let body = &requests[0].1;
    assert!(body.get("instructions").is_none(), "{body}");
    let input = body["input"].as_array().unwrap();
    assert_eq!(input[0], json!({"role": "developer", "content": "P"}));
    let assistant = input
        .iter()
        .position(|item| item["role"] == "assistant" || item["type"] == "message")
        .unwrap();
    assert!(
        input[assistant..].contains(&json!({"role": "developer", "content": "Q"})),
        "{body}"
    );

    // Unflagged rows keep top-level instructions and no leading developer item.
    let body = &requests[1].1;
    assert_eq!(body["instructions"], "P\n\nQ", "{body}");
    assert_eq!(body["input"][0]["role"], "user", "{body}");
}

/// What a scripted transport does with one attempt.
enum Attempt {
    Status(u16),
    Sse(&'static str),
    HttpError(reqwest::Error),
    Fail,
    /// Never answers; the sender drops when axo drops the attempt.
    Hang(tokio::sync::oneshot::Sender<()>),
    /// Answers 200 with this much body, then goes silent.
    Stall(&'static str),
}

#[derive(Default)]
struct ScriptedTransport {
    attempts: Mutex<std::collections::VecDeque<Attempt>>,
    seen: Mutex<Vec<(ProviderRequest, RequestContext)>>,
}

#[async_trait]
impl ProviderTransport for ScriptedTransport {
    async fn send(
        &self,
        _model: &Model,
        request: &ProviderRequest,
        context: &RequestContext,
    ) -> Result<ProviderResponse, Error> {
        self.seen
            .lock()
            .unwrap()
            .push((request.clone(), context.clone()));
        let attempt = self.attempts.lock().unwrap().pop_front().unwrap();
        let stalls = matches!(attempt, Attempt::Stall(_));
        let (status, body) = match attempt {
            Attempt::Status(status) => (status, ""),
            Attempt::Sse(body) => (200, body),
            Attempt::HttpError(error) => return Err(error.into()),
            Attempt::Fail => return Err(Error::Auth("transport refused".into())),
            Attempt::Hang(_dropped_on_cancel) => futures::future::pending().await,
            Attempt::Stall(body) => (200, body),
        };
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("retry-after-ms", "0".parse().unwrap());
        let body = futures::stream::once(async move { Ok(bytes::Bytes::from(body)) });
        Ok(ProviderResponse {
            status,
            headers,
            body: if stalls {
                body.chain(futures::stream::pending()).boxed()
            } else {
                body.boxed()
            },
        })
    }
}

#[tokio::test]
async fn transport_owns_the_exchange() {
    const ANTHROPIC: &str = "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{}}}\n\n\
        event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n\
        event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n\
        event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n\
        event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n\
        event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n";
    const COMPLETIONS: &str = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
    const RESPONSES: &str = "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"m\",\"role\":\"assistant\",\"content\":[]}}\n\n\
        data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"ok\"}\n\n\
        data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"m\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"ok\"}]}}\n\n\
        data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":4}}}\n\n";

    let dir = tempfile::tempdir().unwrap();
    let (models, _) = load(&dir).await;
    let transport = Arc::new(ScriptedTransport::default());
    let wires = [
        (
            "anthropic",
            ApiKind::AnthropicMessages,
            ANTHROPIC,
            ThinkingLevel::Minimal,
        ),
        (
            "completions",
            ApiKind::OpenAiCompletions,
            COMPLETIONS,
            ThinkingLevel::Off,
        ),
        (
            "responses",
            ApiKind::OpenAiResponses,
            RESPONSES,
            ThinkingLevel::Off,
        ),
    ];
    models
        .register(
            "host",
            Provider {
                transport: Some(transport.clone()),
                ..fixture_provider(
                    "carried",
                    wires
                        .iter()
                        .map(|(id, api, _, thinking)| Model {
                            reasoning: true,
                            thinking_level_map: (*thinking != ThinkingLevel::Off)
                                .then(|| BTreeMap::from([(ThinkingLevel::Off, None)])),
                            ..model("carried", id, *api, "http://unreachable.invalid")
                        })
                        .collect(),
                )
            },
        )
        .unwrap();
    let session = SimpleStreamOptions {
        session_id: Some("session-1".into()),
        ..Default::default()
    };
    let run = async |id: &str, cancel: CancellationToken| {
        let transcript = Transcript::new(vec![Message::System(SystemMessage {
            content: vec![TextBlock { text: "t".into() }],
            ..Default::default()
        })]);
        let model = models.find(&format!("carried/{id}")).unwrap();
        Streamer::stream(&models, &model, transcript, session.clone(), cancel)
            .collect::<Vec<_>>()
            .await
            .pop()
            .unwrap()
    };

    // Each wire decodes the transport's body. A retry changes the attempt, not the
    // model-supported selection: unsupported Off clamps up, while supported Off stays Off.
    for (id, _, body, thinking) in wires {
        transport
            .attempts
            .lock()
            .unwrap()
            .extend([Attempt::Status(503), Attempt::Sse(body)]);
        let event = run(id, CancellationToken::new()).await;
        let AssistantEvent::Done { message, .. } = event else {
            panic!("{id}: {event:?}");
        };
        assert!(
            matches!(message.content.as_slice(), [AssistantBlock::Text { text, .. }] if text == "ok"),
            "{id}: {message:?}"
        );
        let seen = std::mem::take(&mut *transport.seen.lock().unwrap());
        let attempts: Vec<_> = seen.iter().map(|(_, context)| context.attempt).collect();
        assert_eq!(attempts, [0, 1], "{id}");
        assert!(seen.iter().all(|(request, context)| {
            request.url.starts_with("http://unreachable.invalid")
                && context.session_id.as_deref() == Some("session-1")
        }));
        for (request, context) in seen {
            assert_eq!(context.thinking, thinking, "{id}");
            if id == "anthropic" {
                // This adapter still builds the wire body using the original Off option.
                assert!(request.body.get("thinking").is_none(), "{request:?}");
            }
        }
    }

    // A custom transport's HTTP connect failure follows native retry policy; a request
    // the server may already have seen is not retried at this level.
    let send = async |url: String| {
        reqwest::Client::builder()
            .no_proxy()
            .retry(reqwest::retry::never())
            .build()
            .unwrap()
            .post(url)
            .json(&json!({}))
            .send()
            .await
            .unwrap_err()
    };
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let refused_url = format!("http://{}", closed.local_addr().unwrap());
    drop(closed);
    let refused = send(refused_url).await;
    assert!(refused.is_connect(), "{refused:?}");
    let (url, server) = serve_http([String::new()].into_iter());
    let disconnected = send(url).await;
    server.join().unwrap();
    assert!(!disconnected.is_connect(), "{disconnected:?}");
    for (error, expected) in [(refused, vec![0, 1]), (disconnected, vec![0])] {
        transport
            .attempts
            .lock()
            .unwrap()
            .extend([Attempt::HttpError(error), Attempt::Sse(COMPLETIONS)]);
        let event = run("completions", CancellationToken::new()).await;
        assert_eq!(
            matches!(event, AssistantEvent::Done { .. }),
            expected.len() == 2
        );
        assert_eq!(
            transport
                .seen
                .lock()
                .unwrap()
                .drain(..)
                .map(|(_, context)| context.attempt)
                .collect::<Vec<_>>(),
            expected
        );
        transport.attempts.lock().unwrap().clear();
    }

    // Once a response starts streaming, its incomplete body is not retried.
    transport.attempts.lock().unwrap().push_back(Attempt::Sse(
        "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n",
    ));
    assert!(
        matches!(run("completions", CancellationToken::new()).await, AssistantEvent::Error { message, .. }
        if matches!(message.content.as_slice(), [AssistantBlock::Text { text, .. }] if text == "partial"))
    );
    assert_eq!(transport.seen.lock().unwrap().drain(..).count(), 1);

    // A non-HTTP transport error ends the stream at once.
    transport.attempts.lock().unwrap().push_back(Attempt::Fail);
    let event = run("completions", CancellationToken::new()).await;
    assert!(
        matches!(&event, AssistantEvent::Error { message, .. }
            if message.error_message.as_deref().is_some_and(|text| text.contains("transport refused"))),
        "{event:?}"
    );
    assert_eq!(transport.seen.lock().unwrap().drain(..).count(), 1);

    // Cancelling drops the pending attempt.
    let (hold, dropped) = tokio::sync::oneshot::channel();
    transport
        .attempts
        .lock()
        .unwrap()
        .push_back(Attempt::Hang(hold));
    let cancel = CancellationToken::new();
    let stopper = cancel.clone();
    let (event, _) = tokio::join!(run("anthropic", cancel), async {
        while transport.seen.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
        stopper.cancel();
    });
    assert!(matches!(event, AssistantEvent::Error { .. }), "{event:?}");
    assert!(dropped.await.is_err(), "the attempt must be dropped");

    // Silence past the idle timeout fails retryably, before headers (one attempt: turn
    // retry owns it) and between body chunks.
    let quiet = SimpleStreamOptions {
        idle_timeout: Some(std::time::Duration::from_millis(50)),
        ..session.clone()
    };
    transport.seen.lock().unwrap().clear();
    let model = models.find("carried/responses").unwrap();
    for (attempt, expected) in [
        (
            Attempt::Hang(tokio::sync::oneshot::channel().0),
            "no response headers for 0.05 s",
        ),
        (
            Attempt::Stall("data: {\"type\":\"response.created\"}\n\n"),
            "no data for 0.05 s",
        ),
    ] {
        transport.attempts.lock().unwrap().push_back(attempt);
        let event = Streamer::stream(
            &models,
            &model,
            Transcript::new(Vec::new()),
            quiet.clone(),
            CancellationToken::new(),
        )
        .collect::<Vec<_>>()
        .await
        .pop()
        .unwrap();
        let AssistantEvent::Error { message, .. } = event else {
            panic!("{event:?}");
        };
        let text = message.error_message.as_deref().unwrap_or_default();
        assert!(text.contains(expected), "{text}");
        assert!(axo_ai::is_retryable_error(&message), "{text}");
        assert_eq!(transport.seen.lock().unwrap().drain(..).count(), 1);
    }
}

const RESPONSES_COMPLETED: &str =
    "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n";

fn raw_tool_spec() -> ToolSpec {
    ToolSpec {
        name: "script".into(),
        description: "Run a script".into(),
        parameters: json!({
            "type": "object",
            "properties": {"code": {"type": "string"}},
            "required": ["code"],
        }),
        raw_input: Some("code".into()),
    }
}

fn system_tools(tools_added: Vec<ToolSpec>) -> Message {
    Message::System(SystemMessage {
        tools_added,
        ..Default::default()
    })
}

async fn scripted_responses(
    model: &Model,
    messages: Vec<Message>,
    sse: &'static str,
) -> (Value, Vec<AssistantEvent>) {
    let transport = Arc::new(ScriptedTransport::default());
    transport
        .attempts
        .lock()
        .unwrap()
        .push_back(Attempt::Sse(sse));
    let events = ResponsesApi::new(reqwest::Client::new())
        .stream(
            model,
            transform_messages(Transcript::new(messages), model),
            StreamOptions {
                transport: Some(transport.clone()),
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .collect::<Vec<_>>()
        .await;
    let (request, _) = transport.seen.lock().unwrap().pop().unwrap();
    assert!(
        matches!(events.last(), Some(AssistantEvent::Done { .. })),
        "{events:?}"
    );
    (request.body, events)
}

#[tokio::test]
async fn responses_declare_raw_input_as_custom_when_supported() {
    let spec = raw_tool_spec();
    let custom = json!({"type": "custom", "name": "script", "description": "Run a script"});
    let function = json!({
        "type": "function", "name": "script", "description": "Run a script",
        "parameters": spec.parameters, "strict": null,
    });
    for (provider, flag, expected) in [
        ("openai", None, &custom),
        ("openai", Some(false), &function),
        ("lab", Some(true), &custom),
        ("lab", None, &function),
    ] {
        let mut model = model(provider, "only", ApiKind::OpenAiResponses, "http://unused");
        model.compat.supports_custom_tools = flag;
        let (body, _) = scripted_responses(
            &model,
            vec![system_tools(vec![spec.clone()])],
            RESPONSES_COMPLETED,
        )
        .await;
        assert_eq!(&body["tools"][0], expected, "{provider}/{flag:?}");
    }
}

#[tokio::test]
async fn responses_stream_custom_tool_input_as_json_arguments() {
    const SSE: &str = r#"data: {"type":"response.output_item.added","output_index":0,"item":{"type":"custom_tool_call","id":"ctc_1","call_id":"call_1","name":"script","input":""}}

data: {"type":"response.custom_tool_call_input.delta","output_index":0,"delta":"print(\"a\\\\b\");"}

data: {"type":"response.custom_tool_call_input.delta","output_index":0,"delta":"\nprint(2);"}

data: {"type":"response.custom_tool_call_input.done","output_index":0,"input":"ignored"}

data: {"type":"response.output_item.done","output_index":0,"item":{"type":"custom_tool_call","id":"ctc_1","call_id":"call_1","name":"script","input":"print(\"a\\\\b\");\nprint(2);"}}

data: {"type":"response.completed","response":{"status":"completed"}}

"#;
    let model = model("openai", "only", ApiKind::OpenAiResponses, "http://unused");
    let (_, events) =
        scripted_responses(&model, vec![system_tools(vec![raw_tool_spec()])], SSE).await;
    let Some(AssistantEvent::Done {
        reason: StopReason::ToolUse,
        message,
    }) = events.last()
    else {
        panic!("{events:?}");
    };
    let [AssistantBlock::ToolCall(call)] = message.content.as_slice() else {
        panic!("{message:?}");
    };
    assert_eq!(call.id, "call_1|ctc_1");
    assert_eq!(call.name, "script");
    let arguments = json!({"code": "print(\"a\\\\b\");\nprint(2);"});
    assert_eq!(&call.arguments, arguments.as_object().unwrap());
    assert_eq!(call.arguments_error, None);
    let deltas: String = events
        .iter()
        .filter_map(|event| match event {
            AssistantEvent::ToolCallDelta {
                content_index: 0,
                delta,
            } => Some(delta.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(serde_json::from_str::<Value>(&deltas).unwrap(), arguments);
}

#[tokio::test]
async fn responses_replay_custom_calls_and_their_results() {
    let mut target = model("openai", "only", ApiKind::OpenAiResponses, "http://unused");
    let spec = raw_tool_spec();
    let text = "print(\"a\\\\b\");\nprint(2);";
    let arguments = json!({"code": text});
    for (enabled, source_model, item_id) in [
        (true, "only", "ctc_1"),
        (false, "only", "ctc_1"),
        (true, "other", "fc_1"),
    ] {
        target.compat.supports_custom_tools = Some(enabled);
        let call_id = format!("call_1|{item_id}");
        let mut assistant = AssistantMessage::empty(&target);
        assistant.model = source_model.into();
        assistant.stop_reason = StopReason::ToolUse;
        assistant.content.push(AssistantBlock::ToolCall(ToolCall {
            id: call_id.clone(),
            name: spec.name.clone(),
            arguments: arguments.as_object().unwrap().clone(),
            arguments_error: None,
            thought_signature: None,
        }));
        let messages = vec![
            system_tools(vec![spec.clone()]),
            Message::Assistant(assistant),
            Message::ToolResult(ToolResultMessage {
                tool_call_id: call_id,
                tool_name: spec.name.clone(),
                content: vec![UserBlock::Text { text: "ok".into() }],
                details: None,
                is_error: false,
                timestamp: 0,
                duration_ms: None,
            }),
            // The latest tool list no longer declares this tool, but its calls still replay.
            Message::System(SystemMessage {
                tools_removed: vec![spec.name.clone()],
                ..Default::default()
            }),
        ];
        let (body, _) = scripted_responses(&target, messages, RESPONSES_COMPLETED).await;
        let (call, result_type) = if enabled {
            let mut call = json!({"type": "custom_tool_call", "call_id": "call_1", "name": "script", "input": text});
            if source_model == target.id {
                call["id"] = json!(item_id);
            }
            (call, "custom_tool_call_output")
        } else {
            (
                json!({"type": "function_call", "call_id": "call_1", "name": "script", "arguments": arguments.to_string()}),
                "function_call_output",
            )
        };
        assert_eq!(
            body["input"],
            json!([
                call,
                {"type": result_type, "call_id": "call_1", "output": "ok"},
            ]),
            "{enabled}/{source_model}"
        );
    }
}

#[tokio::test]
async fn responses_raw_input_follows_the_latest_declaration() {
    let target = model("openai", "only", ApiKind::OpenAiResponses, "http://unused");
    let raw = raw_tool_spec();
    let plain = ToolSpec {
        raw_input: None,
        ..raw.clone()
    };
    let arguments = json!({"code": "return 1"});
    let mut assistant = AssistantMessage::empty(&target);
    assistant.stop_reason = StopReason::ToolUse;
    assistant.content.push(AssistantBlock::ToolCall(ToolCall {
        id: "call_1|fc_1".into(),
        name: raw.name.clone(),
        arguments: arguments.as_object().unwrap().clone(),
        arguments_error: None,
        thought_signature: None,
    }));
    let messages = vec![
        system_tools(vec![raw]),
        system_tools(vec![plain]),
        Message::Assistant(assistant),
        Message::ToolResult(ToolResultMessage {
            tool_call_id: "call_1|fc_1".into(),
            tool_name: "script".into(),
            content: vec![UserBlock::Text { text: "ok".into() }],
            details: None,
            is_error: false,
            timestamp: 0,
            duration_ms: None,
        }),
    ];
    let (body, _) = scripted_responses(&target, messages, RESPONSES_COMPLETED).await;
    assert_eq!(body["input"][0]["type"], "function_call", "{body}");
    assert_eq!(body["tools"][0]["type"], "function", "{body}");
}

struct MetadataFixture {
    row: Model,
    listed: tokio::sync::mpsc::UnboundedSender<ModelAuth>,
}

#[async_trait]
impl ProviderModels for MetadataFixture {
    async fn list(&self, request: ModelsRequest) -> Result<Vec<Model>, Error> {
        self.listed.send(request.auth.unwrap()).unwrap();
        Ok(vec![self.row.clone()])
    }
}

#[async_trait]
impl ProviderLogin for MetadataFixture {
    async fn login(&self, _: &dyn LoginInteraction) -> Result<Credential, Error> {
        // A `projectId` that is not a string, which `auth` below rejects.
        Ok(Credential::Oauth {
            access: "login-access".into(),
            refresh: "login-refresh".into(),
            expires: i64::MAX,
            headers: BTreeMap::new(),
            base_url: None,
            extra: json!({"projectId": 123}).as_object().unwrap().clone(),
        })
    }

    async fn refresh(&self, credential: Credential) -> Result<Credential, Error> {
        let Credential::Oauth {
            mut extra, refresh, ..
        } = credential
        else {
            unreachable!()
        };
        assert_eq!(refresh, "old-refresh");
        extra.insert("projectId".into(), json!("project-layer"));
        extra.insert("refreshOnly".into(), json!("private-refresh-extra"));
        Ok(Credential::Oauth {
            access: "rotated-access".into(),
            refresh: "rotated-refresh".into(),
            expires: i64::MAX,
            headers: BTreeMap::from([("X-Goog-Api-Key".into(), "fabricated-stored-header".into())]),
            base_url: None,
            extra,
        })
    }

    /// Passes a string `projectId` extra as credential metadata.
    fn auth(&self, credential: &Credential) -> Result<ModelAuth, Error> {
        let mut auth = axo_ai::login_auth(credential)?;
        if let Credential::Oauth { extra, .. } = credential
            && let Some(value) = extra.get("projectId")
        {
            let value = value
                .as_str()
                .ok_or_else(|| Error::Auth("metadata must be a string".into()))?;
            auth.credential_metadata
                .insert("projectId".to_owned(), value.to_owned());
        }
        Ok(auth)
    }
}

#[tokio::test]
async fn credential_metadata_follows_the_selected_refreshed_slot() {
    let dir = tempfile::tempdir().unwrap();
    let (models, store) = load(&dir).await;
    let row = model(
        "lab",
        "only",
        ApiKind::GoogleGenerativeAi,
        "https://unreachable.invalid",
    );
    let (listed, mut listings) = tokio::sync::mpsc::unbounded_channel();
    let fixture = Arc::new(MetadataFixture {
        row: row.clone(),
        listed,
    });
    let transport = Arc::new(ScriptedTransport::default());
    let entry = || Provider {
        auth: vec![
            AuthMethod::Key(KeyAuth {
                env: vec![],
                optional: true,
            }),
            AuthMethod::Login(fixture.clone()),
        ],
        list_models: Some(fixture.clone()),
        transport: Some(transport.clone()),
        ..fixture_provider("lab", vec![row.clone()])
    };
    let seed = |access: &str, expires, project: Value| Credential::Oauth {
        access: access.into(),
        refresh: "old-refresh".into(),
        expires,
        headers: BTreeMap::new(),
        base_url: None,
        extra: json!({"projectId": project, "unselected": "private-extra"})
            .as_object()
            .unwrap()
            .clone(),
    };
    for (slot, token, expires, project) in [
        (
            "registered/host/lab",
            "native-access",
            i64::MAX,
            "project-native",
        ),
        ("layer/addon/lab", "old-access", 0, "project-stale"),
    ] {
        store
            .set(slot, seed(token, expires, json!(project)))
            .await
            .unwrap();
    }
    let layer = models.provider_layer();
    models.register("host", entry()).unwrap();
    for (project, token) in [
        ("project-native", "native-access"),
        ("project-layer", "rotated-access"),
    ] {
        if project == "project-layer" {
            layer
                .replace(vec![("addon".into(), entry(), None)])
                .unwrap();
        }
        let expected = BTreeMap::from([("projectId".to_owned(), project.to_owned())]);
        let auth = tokio::time::timeout(std::time::Duration::from_secs(2), listings.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(auth.api_key.as_deref(), Some(token));
        assert_eq!(auth.credential_metadata, expected);
        assert_eq!(
            serde_json::to_value(&auth).unwrap()["credentialMetadata"],
            json!(expected)
        );
        assert!(!format!("{auth:?}").contains(project));

        transport.attempts.lock().unwrap().extend([Attempt::Status(503), Attempt::Sse(
            "data: {\"response\":{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"ok\"}]},\"finishReason\":\"STOP\"}]}}\n\n"
        )]);
        let options = SimpleStreamOptions {
            headers: if project == "project-native" {
                BTreeMap::from([(
                    "X-GOOG-API-KEY".into(),
                    Some("fabricated-request-header".into()),
                )])
            } else {
                BTreeMap::new()
            },
            ..Default::default()
        };
        assert!(matches!(
            stream_with_options(&models, &row, options).await.last(),
            Some(AssistantEvent::Done { .. })
        ));
        let seen = std::mem::take(&mut *transport.seen.lock().unwrap());
        assert_eq!(seen.len(), 2);
        for (i, (request, context)) in seen.into_iter().enumerate() {
            assert_eq!(context.attempt as usize, i);
            assert_eq!(context.credential_metadata, expected);
            assert!(!format!("{context:?}").contains(project));
            assert_eq!(request.headers["x-goog-api-key"], token);
            assert!(request.headers["x-goog-api-key"].is_sensitive());
            assert_eq!(request.headers.len(), 3);
            assert!(!request.url.contains(project));
            assert!(!request.body.to_string().contains(project));
        }
    }
    let slot = models.credential_slot("lab").unwrap();
    assert!(
        matches!(store.get(&slot).await.unwrap(), Some(Credential::Oauth { refresh, .. }) if refresh == "rotated-refresh")
    );
    store
        .set(
            &slot,
            seed("bad", i64::MAX, json!({"secret": "must-not-log"})),
        )
        .await
        .unwrap();
    let err = models.auth(&row).await.unwrap_err();
    assert!(matches!(&err, Error::Auth(_)));
    assert!(!err.to_string().contains("must-not-log"));

    store
        .set(
            &slot,
            Credential::ApiKey {
                key: "stored-key".into(),
            },
        )
        .await
        .unwrap();
    let auth = models.auth(&row).await.unwrap();
    assert!(auth.credential_metadata.is_empty());
    assert!(
        serde_json::to_value(auth)
            .unwrap()
            .get("credentialMetadata")
            .is_none()
    );
    assert!(
        serde_json::to_value(RequestContext::default())
            .unwrap()
            .get("credentialMetadata")
            .is_none()
    );

    // A login whose credential `ProviderLogin::auth` rejects leaves the stored one alone.
    assert!(matches!(
        models.login("lab", &ScriptedInteraction::default()).await,
        Err(Error::Auth(_))
    ));
    assert_eq!(
        store.get(&slot).await.unwrap(),
        Some(Credential::ApiKey {
            key: "stored-key".into()
        })
    );
}

/// Lists two models, or fails, or returns a list naming another provider.
struct ScriptedModels {
    mode: Mutex<&'static str>,
    calls: Mutex<Vec<bool>>,
}

#[async_trait]
impl ProviderModels for ScriptedModels {
    async fn list(&self, request: ModelsRequest) -> Result<Vec<Model>, Error> {
        self.calls.lock().unwrap().push(request.auth.is_some());
        let listed = |provider: &str| {
            let mut models = ["a", "b"].map(|id| {
                model(
                    provider,
                    id,
                    ApiKind::OpenAiCompletions,
                    "http://127.0.0.1:9",
                )
            });
            models[0].provider_options = Some(json!({"wireProfile": {"level": 3}}));
            models.to_vec()
        };
        match *self.mode.lock().unwrap() {
            "fail" => Err(Error::Auth("listing refused".into())),
            "invalid" => Ok(listed("other")),
            _ => Ok(listed("lister")),
        }
    }
}

#[tokio::test]
async fn listed_models_replace_the_static_list() {
    async fn until(what: &str, done: impl Fn() -> bool) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !done() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
    }
    let dir = tempfile::tempdir().unwrap();
    // An empty cached catalog keeps the load offline.
    std::fs::write(dir.path().join("models.dev.v2.json"), "{}").unwrap();
    let load = async || {
        load_cached(
            &dir,
            json!({"refreshInterval": 0, "catalogUrl": "http://127.0.0.1:9/api.json"}),
        )
        .await
    };
    let lister = |listing: Arc<ScriptedModels>| Provider {
        auth: vec![AuthMethod::Login(Arc::new(ScriptedLogin {
            base_url: "http://127.0.0.1:9".into(),
            refreshes: AtomicUsize::new(0),
        }))],
        list_models: Some(listing),
        ..fixture_provider(
            "lister",
            vec![model(
                "lister",
                "static",
                ApiKind::OpenAiCompletions,
                "http://127.0.0.1:9",
            )],
        )
    };
    let ids = |models: &Models| -> Vec<String> {
        models
            .all()
            .iter()
            .filter(|model| model.provider == "lister")
            .map(|model| model.id.clone())
            .collect()
    };

    let models = load().await;
    let listing = Arc::new(ScriptedModels {
        mode: Mutex::new("list"),
        calls: Mutex::default(),
    });
    models.register("host", lister(listing.clone())).unwrap();
    assert_eq!(ids(&models), ["static"]);
    until("the first listing", || ids(&models) == ["a", "b"]).await;
    assert_eq!(*listing.calls.lock().unwrap(), [false]);

    models
        .login("lister", &ScriptedInteraction::default())
        .await
        .unwrap();
    until("the listing after login", || {
        listing.calls.lock().unwrap().len() == 2
    })
    .await;
    assert!(listing.calls.lock().unwrap()[1]);

    models.logout("lister").await.unwrap();
    assert_eq!(ids(&models), ["static"]);
    until("the listing after logout", || ids(&models) == ["a", "b"]).await;
    assert!(!listing.calls.lock().unwrap()[2]);

    models.relist("lister").unwrap();
    until("the listing after relist", || {
        listing.calls.lock().unwrap().len() == 4
    })
    .await;
    assert!(matches!(models.relist("unknown"), Err(Error::Config(_))));

    for mode in ["fail", "invalid"] {
        *listing.mode.lock().unwrap() = mode;
        let calls = listing.calls.lock().unwrap().len();
        let _ = models.refresh().await;
        assert_eq!(listing.calls.lock().unwrap().len(), calls + 1, "{mode}");
        assert_eq!(ids(&models), ["a", "b"], "{mode}");
    }
    drop(models);

    let restarted = load().await;
    let idle = Arc::new(ScriptedModels {
        mode: Mutex::new("list"),
        calls: Mutex::default(),
    });
    restarted.register("host", lister(idle.clone())).unwrap();
    assert_eq!(ids(&restarted), ["a", "b"]);
    let a = restarted.find("lister/a").unwrap();
    assert_eq!(
        serde_json::to_value(a).unwrap()["providerOptions"],
        json!({"wireProfile": {"level": 3}})
    );
    let b = restarted.find("lister/b").unwrap();
    assert!(
        serde_json::to_value(b)
            .unwrap()
            .get("providerOptions")
            .is_none()
    );
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(idle.calls.lock().unwrap().is_empty());
}

/// Reports a weekly limit when fetched and a 5h limit off each response's `x-used` header.
#[derive(Default)]
struct ScriptedUsage {
    fetches: Mutex<Vec<Option<String>>>,
}

#[async_trait]
impl ProviderUsage for ScriptedUsage {
    async fn fetch(&self, auth: ModelAuth) -> Result<AccountUsage, Error> {
        self.fetches.lock().unwrap().push(auth.api_key);
        Ok(AccountUsage {
            plan: Some("max".into()),
            limits: vec![UsageLimit {
                id: "weekly".into(),
                label: "Weekly".into(),
                remaining: Some(0),
                ..Default::default()
            }],
            ..Default::default()
        })
    }

    fn observe(&self, status: u16, headers: &reqwest::header::HeaderMap) -> Vec<UsageLimit> {
        let used = headers
            .get("x-used")
            .and_then(|value| value.to_str().ok()?.parse().ok());
        used.map(|used| UsageLimit {
            id: "5h".into(),
            label: format!("5 hours ({status})"),
            used: Some(used),
            ..Default::default()
        })
        .into_iter()
        .collect()
    }
}

/// Answers every attempt with a 400 carrying `x-used: 0.5`.
struct MeteredTransport;

#[async_trait]
impl ProviderTransport for MeteredTransport {
    async fn send(
        &self,
        _model: &Model,
        _request: &ProviderRequest,
        _context: &RequestContext,
    ) -> Result<ProviderResponse, Error> {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("x-used", "0.5".parse().unwrap());
        Ok(ProviderResponse {
            status: 400,
            headers,
            body: futures::stream::once(async { Ok(bytes::Bytes::from_static(b"{}")) }).boxed(),
        })
    }
}

#[tokio::test]
async fn usage_merges_fetched_and_observed_limits() {
    let dir = tempfile::tempdir().unwrap();
    let (models, _) = load(&dir).await;
    let usage = Arc::new(ScriptedUsage::default());
    models
        .register(
            "host",
            Provider {
                auth: vec![AuthMethod::Key(KeyAuth::default())],
                transport: Some(Arc::new(MeteredTransport)),
                usage: Some(usage.clone()),
                ..fixture_provider(
                    "metered",
                    vec![model(
                        "metered",
                        "m",
                        ApiKind::OpenAiCompletions,
                        "http://unreachable.invalid",
                    )],
                )
            },
        )
        .unwrap();
    let mut changes = models.subscribe_usage();
    let metered_info = info(&models, "metered");
    assert!(metered_info.usage);
    assert!(
        models
            .providers()
            .iter()
            .filter(|info| info.id != "metered")
            .all(|info| !info.usage)
    );

    // No credential: nothing is fetched.
    assert_eq!(models.refresh_usage("metered").await.unwrap(), None);
    assert!(usage.fetches.lock().unwrap().is_empty());

    // A fetch with the resolved key, then none again within five minutes.
    models.set_api_key("metered", "key-1".into()).await.unwrap();
    let report = models.refresh_usage("metered").await.unwrap().unwrap();
    assert_eq!(report.plan.as_deref(), Some("max"));
    assert!(report.fetched_at.is_some());
    assert!(report.observed_at.is_none());
    let limit = json!(report.limits[0]);
    assert_eq!(limit["remaining"], 0);
    assert!(limit.get("used").is_none());
    models.refresh_usage("metered").await.unwrap();
    assert_eq!(*usage.fetches.lock().unwrap(), [Some("key-1".to_owned())]);
    assert!(changes.has_changed().unwrap());
    changes.mark_unchanged();

    // A failed request's headers still add their limit, beside the fetched one.
    let model = models.find("metered/m").unwrap();
    let transcript = Transcript::new(vec![Message::System(SystemMessage {
        content: vec![TextBlock { text: "t".into() }],
        ..Default::default()
    })]);
    let last = Streamer::stream(
        &models,
        &model,
        transcript,
        SimpleStreamOptions::default(),
        CancellationToken::new(),
    )
    .collect::<Vec<_>>()
    .await
    .pop()
    .unwrap();
    assert!(matches!(last, AssistantEvent::Error { .. }), "{last:?}");
    let observed = models.usage("metered").unwrap();
    assert!(observed.observed_at.is_some());
    assert!(json!(observed.limits[1]).get("remaining").is_none());
    let ids: Vec<(String, String)> = observed
        .limits
        .into_iter()
        .map(|limit| (limit.id, limit.label))
        .collect();
    assert_eq!(
        ids,
        [
            ("weekly".to_owned(), "Weekly".to_owned()),
            ("5h".to_owned(), "5 hours (400)".to_owned())
        ]
    );
    assert!(changes.has_changed().unwrap());

    // A new principal forgets the report and may fetch at once.
    models.logout("metered").await.unwrap();
    assert_eq!(models.usage("metered"), None);
    models.set_api_key("metered", "key-2".into()).await.unwrap();
    models.refresh_usage("metered").await.unwrap();
    assert_eq!(usage.fetches.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn responses_carry_effort_in_configuration_updates_and_session_headers() {
    let mut model = model("lab", "only", ApiKind::OpenAiResponses, "http://unused");
    model.reasoning = true;
    model.compat.supports_mid_convo_effort = Some(true);
    let mut earlier = axo_ai::AssistantMessage::empty(&model);
    earlier.content.push(axo_ai::AssistantBlock::Text {
        text: "hi".into(),
        text_signature: None,
    });
    earlier.provider_thinking_level = Some("low".into());
    let user = |text: &str| {
        Message::User(axo_ai::UserMessage {
            content: vec![axo_ai::UserBlock::Text { text: text.into() }],
            timestamp: 0,
        })
    };
    let messages = vec![user("a"), Message::Assistant(earlier), user("b")];
    let run = |model: Model, thinking, cache_retention| {
        let messages = messages.clone();
        async move {
            let transport = Arc::new(ScriptedTransport::default());
            transport
                .attempts
                .lock()
                .unwrap()
                .push_back(Attempt::Sse(RESPONSES_COMPLETED));
            let events = ResponsesApi::new(reqwest::Client::new())
                .stream(
                    &model,
                    Transcript::new(messages),
                    StreamOptions {
                        simple: SimpleStreamOptions {
                            thinking,
                            cache_retention,
                            session_id: Some("session-1".into()),
                            ..Default::default()
                        },
                        transport: Some(transport.clone()),
                        ..Default::default()
                    },
                    CancellationToken::new(),
                )
                .collect::<Vec<_>>()
                .await;
            let Some(AssistantEvent::Done { message, .. }) = events.into_iter().last() else {
                panic!("not done");
            };
            let (request, _) = transport.seen.lock().unwrap().pop().unwrap();
            (request, message)
        }
    };

    let (request, message) = run(
        model.clone(),
        axo_ai::ThinkingLevel::High,
        axo_ai::CacheRetention::Short,
    )
    .await;
    let update =
        |effort: &str| json!({"type": "configuration_update", "reasoning": {"effort": effort}});
    let input = request.body["input"].as_array().unwrap();
    assert_eq!(input[1], update("low"));
    assert_eq!(input.last().unwrap(), &update("high"));
    assert_eq!(request.body["reasoning"]["effort"], "medium");
    assert_eq!(message.provider_thinking_level.as_deref(), Some("high"));
    assert_eq!(request.headers["session-id"], "session-1");
    assert_eq!(request.headers["x-client-request-id"], "session-1");
    assert_eq!(request.body["prompt_cache_key"], "session-1");

    // Unflagged rows send the level as the request effort; without a cache the session
    // id is not sent at all.
    model.compat.supports_mid_convo_effort = None;
    let (request, message) = run(
        model,
        axo_ai::ThinkingLevel::High,
        axo_ai::CacheRetention::None,
    )
    .await;
    assert!(
        !request.body["input"]
            .to_string()
            .contains("configuration_update")
    );
    assert_eq!(request.body["reasoning"]["effort"], "high");
    assert_eq!(message.provider_thinking_level, None);
    assert!(request.headers.get("session-id").is_none());
    assert!(request.body.get("prompt_cache_key").is_none());
}

/// A credential kept in a lab keychain: signed in while the flag is set.
#[derive(Default)]
struct LabKeychain {
    signed_in: std::sync::atomic::AtomicBool,
    logouts: AtomicUsize,
}

#[async_trait]
impl ExternalAuth for LabKeychain {
    async fn status(&self) -> ExternalStatus {
        ExternalStatus {
            signed_in: self.signed_in.load(Ordering::SeqCst),
            label: "lab keychain".into(),
            can_login: true,
            can_logout: true,
        }
    }

    async fn resolve(&self) -> Result<Option<ModelAuth>, Error> {
        Ok(self.signed_in.load(Ordering::SeqCst).then(|| ModelAuth {
            headers: BTreeMap::from([("authorization".into(), "Bearer lab-token".into())]),
            ..ModelAuth::default()
        }))
    }

    async fn login(&self, interaction: &dyn LoginInteraction) -> Result<(), Error> {
        interaction.progress("keychain").await;
        self.signed_in.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn logout(&self) -> Result<(), Error> {
        self.logouts.fetch_add(1, Ordering::SeqCst);
        self.signed_in.store(false, Ordering::SeqCst);
        Ok(())
    }
}

/// Sends one request through `transport`, answered with a 400, and returns its headers.
async fn sent_headers(
    models: &Models,
    model: &Model,
    transport: &ScriptedTransport,
) -> reqwest::header::HeaderMap {
    transport
        .attempts
        .lock()
        .unwrap()
        .push_back(Attempt::Status(400));
    stream(models, model).await;
    let (request, _) = transport.seen.lock().unwrap().pop().unwrap();
    request.headers
}

#[tokio::test]
async fn external_auth_resolves_reports_and_signs_out() {
    let dir = tempfile::tempdir().unwrap();
    let (models, _) = load(&dir).await;
    let keychain = Arc::new(LabKeychain::default());
    let transport = Arc::new(ScriptedTransport::default());
    let lab = model("lab", "only", ApiKind::AnthropicMessages, "http://unused");
    models
        .register(
            "host",
            Provider {
                auth: vec![AuthMethod::External(keychain.clone())],
                transport: Some(transport.clone()),
                ..fixture_provider("lab", vec![lab.clone()])
            },
        )
        .unwrap();

    assert!(matches!(
        models.auth(&lab).await,
        Err(Error::LoginRequired { provider }) if provider == "lab"
    ));
    assert_eq!(
        models.status("lab").await.unwrap(),
        ProviderStatus {
            state: AuthState::SignedOut,
            source: None,
            actions: AuthActions {
                set_key: false,
                login: true,
                logout: false,
            },
        }
    );
    assert_eq!(info(&models, "lab").auth, [AuthMethodInfo::External]);

    let interaction = ScriptedInteraction::default();
    models.login("lab", &interaction).await.unwrap();
    assert_eq!(*interaction.events.lock().unwrap(), ["progress keychain"]);
    let status = models.status("lab").await.unwrap();
    assert_eq!(status.state, AuthState::SignedIn);
    assert_eq!(
        status.source,
        Some(CredentialSource::External("lab keychain".into()))
    );
    assert!(status.actions.logout);
    let headers = sent_headers(&models, &lab, &transport).await;
    assert_eq!(headers["authorization"], "Bearer lab-token");
    assert!(headers["authorization"].is_sensitive());
    assert!(!headers.contains_key("x-api-key"));

    models.logout("lab").await.unwrap();
    assert_eq!(keychain.logouts.load(Ordering::SeqCst), 1);
    assert_eq!(
        models.status("lab").await.unwrap().state,
        AuthState::SignedOut
    );
}

#[tokio::test]
async fn external_auth_falls_back_to_a_key() {
    let dir = tempfile::tempdir().unwrap();
    let (models, store) = load(&dir).await;
    let keychain = Arc::new(LabKeychain::default());
    keychain.signed_in.store(true, Ordering::SeqCst);
    let lab = model("lab", "only", ApiKind::OpenAiCompletions, "http://unused");
    // `PATH` is always set, so it stands in for a key in the environment.
    models
        .register(
            "host",
            Provider {
                auth: vec![
                    AuthMethod::External(keychain.clone()),
                    AuthMethod::Key(KeyAuth {
                        env: vec!["PATH".into()],
                        optional: false,
                    }),
                ],
                ..fixture_provider("lab", vec![lab.clone()])
            },
        )
        .unwrap();
    let source = async || models.status("lab").await.unwrap().source;

    models.set_api_key("lab", "stored".into()).await.unwrap();
    assert_eq!(
        models.auth(&lab).await.unwrap().api_key.as_deref(),
        Some("stored")
    );
    assert_eq!(source().await, Some(CredentialSource::ApiKey));

    store
        .remove(&models.credential_slot("lab").unwrap())
        .await
        .unwrap();
    let auth = models.auth(&lab).await.unwrap();
    assert_eq!(auth.api_key, None);
    assert_eq!(auth.headers["authorization"], "Bearer lab-token");
    assert_eq!(
        source().await,
        Some(CredentialSource::External("lab keychain".into()))
    );

    keychain.signed_in.store(false, Ordering::SeqCst);
    assert_eq!(
        models.auth(&lab).await.unwrap().api_key,
        std::env::var("PATH").ok()
    );
    assert_eq!(source().await, Some(CredentialSource::Env("PATH".into())));
}

/// A login whose token goes in the `authorization` header, and whose revocation fails.
#[derive(Default)]
struct BearerLogin {
    revocations: AtomicUsize,
}

#[async_trait]
impl ProviderLogin for BearerLogin {
    async fn login(&self, _: &dyn LoginInteraction) -> Result<Credential, Error> {
        Ok(oauth("bearer-access", "r", i64::MAX, "b", "http://unused"))
    }

    async fn refresh(&self, credential: Credential) -> Result<Credential, Error> {
        Ok(credential)
    }

    fn auth(&self, credential: &Credential) -> Result<ModelAuth, Error> {
        let Credential::Oauth { access, .. } = credential else {
            return Err(Error::Auth("expected a login".into()));
        };
        Ok(ModelAuth {
            headers: BTreeMap::from([("authorization".into(), format!("Bearer {access}"))]),
            ..ModelAuth::default()
        })
    }

    async fn logout(&self, _credential: Credential) -> Result<(), Error> {
        self.revocations.fetch_add(1, Ordering::SeqCst);
        Err(Error::Auth("revocation endpoint is down".into()))
    }
}

#[tokio::test]
async fn login_auth_can_place_the_token_in_a_header() {
    let dir = tempfile::tempdir().unwrap();
    let (models, _) = load(&dir).await;
    let transport = Arc::new(ScriptedTransport::default());
    let lab = model("lab", "only", ApiKind::AnthropicMessages, "http://unused");
    models
        .register(
            "host",
            Provider {
                auth: vec![AuthMethod::Login(Arc::new(BearerLogin::default()))],
                transport: Some(transport.clone()),
                ..fixture_provider("lab", vec![lab.clone()])
            },
        )
        .unwrap();
    models
        .login("lab", &ScriptedInteraction::default())
        .await
        .unwrap();
    let headers = sent_headers(&models, &lab, &transport).await;
    assert_eq!(headers["authorization"], "Bearer bearer-access");
    assert!(headers["authorization"].is_sensitive());
    assert!(!headers.contains_key("x-api-key"));
}

#[tokio::test]
async fn logout_revokes_then_removes_even_when_revocation_fails() {
    let dir = tempfile::tempdir().unwrap();
    let (models, store) = load(&dir).await;
    let login = Arc::new(BearerLogin::default());
    models
        .register(
            "host",
            Provider {
                auth: vec![
                    AuthMethod::Key(KeyAuth::default()),
                    AuthMethod::Login(login.clone()),
                ],
                ..fixture_provider(
                    "lab",
                    vec![model("lab", "only", ApiKind::OpenAiCompletions, "http://x")],
                )
            },
        )
        .unwrap();
    let slot = models.credential_slot("lab").unwrap();
    models
        .login("lab", &ScriptedInteraction::default())
        .await
        .unwrap();
    models.logout("lab").await.unwrap();
    assert_eq!(login.revocations.load(Ordering::SeqCst), 1);
    assert_eq!(store.get(&slot).await.unwrap(), None);

    // A stored key is not a login: nothing to revoke.
    models.set_api_key("lab", "key".into()).await.unwrap();
    models.logout("lab").await.unwrap();
    assert_eq!(login.revocations.load(Ordering::SeqCst), 1);
    assert_eq!(store.get(&slot).await.unwrap(), None);
}

#[tokio::test]
async fn status_reports_what_remains_after_sign_out() {
    let dir = tempfile::tempdir().unwrap();
    let (models, _) = load(&dir).await;
    models
        .register(
            "host",
            Provider {
                auth: vec![AuthMethod::Key(KeyAuth {
                    env: vec!["PATH".into()],
                    optional: false,
                })],
                ..fixture_provider(
                    "lab",
                    vec![model("lab", "only", ApiKind::OpenAiCompletions, "http://x")],
                )
            },
        )
        .unwrap();
    models.set_api_key("lab", "stored".into()).await.unwrap();
    let status = models.status("lab").await.unwrap();
    assert_eq!(status.source, Some(CredentialSource::ApiKey));
    assert!(status.actions.logout);

    models.logout("lab").await.unwrap();
    assert_eq!(
        models.status("lab").await.unwrap(),
        ProviderStatus {
            state: AuthState::SignedIn,
            source: Some(CredentialSource::Env("PATH".into())),
            actions: AuthActions {
                set_key: true,
                login: false,
                logout: false,
            },
        }
    );
}

#[tokio::test]
async fn invalid_method_combinations_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let (models, _) = load(&dir).await;
    let keychain: Arc<dyn ExternalAuth> = Arc::new(LabKeychain::default());
    let login: Arc<dyn ProviderLogin> = Arc::new(BearerLogin::default());
    for (auth, expected) in [
        (
            vec![
                AuthMethod::Key(KeyAuth::default()),
                AuthMethod::Key(KeyAuth::default()),
            ],
            "provider lab: more than one key sign-in method",
        ),
        (
            vec![
                AuthMethod::Login(login.clone()),
                AuthMethod::Login(login.clone()),
            ],
            "provider lab: more than one login sign-in method",
        ),
        (
            vec![
                AuthMethod::External(keychain.clone()),
                AuthMethod::External(keychain.clone()),
            ],
            "provider lab: more than one external sign-in method",
        ),
        (
            vec![
                AuthMethod::Login(login.clone()),
                AuthMethod::External(keychain.clone()),
            ],
            "provider lab: a login and an external sign-in cannot be combined",
        ),
        (
            vec![AuthMethod::Key(KeyAuth {
                env: vec!["LAB_KEY".into(), " ".into()],
                optional: false,
            })],
            "provider lab: empty environment variable name",
        ),
    ] {
        let provider = Provider {
            auth,
            ..fixture_provider("lab", Vec::new())
        };
        assert!(
            matches!(
                models.register("host", provider),
                Err(Error::Config(message)) if message == expected
            ),
            "{expected}"
        );
    }
}

#[tokio::test]
async fn provider_names_reach_provider_info() {
    let row = json!({
        "type": "chat",
        "capabilities": {"tools": {"supported": true}},
        "recommended_api": "chat-completions",
        "api": {"chat-completions": {
            "base_url": "https://mapped.invalid",
            "sdk": {"aisdk": "@ai-sdk/openai-compatible"}
        }}
    });
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("models.dev.v2.json"),
        json!({
            "renamed": {"name": "Catalog Renamed", "models": {"row": row}},
            "catalog": {"name": "Catalog Name", "models": {"row": row}}
        })
        .to_string(),
    )
    .unwrap();
    let models = load_cached(
        &dir,
        json!({
            "refreshInterval": 0,
            "catalogUrl": "http://127.0.0.1:9/api.json",
            "providers": {"renamed": {"name": "Config Name"}}
        }),
    )
    .await;
    models
        .register(
            "host",
            Provider {
                name: Some("Lab".into()),
                ..fixture_provider("lab", Vec::new())
            },
        )
        .unwrap();
    let name = |id: &str| info(&models, id).name;
    assert_eq!(name("lab").as_deref(), Some("Lab"));
    assert_eq!(name("renamed").as_deref(), Some("Config Name"));
    assert_eq!(name("catalog").as_deref(), Some("Catalog Name"));
}
