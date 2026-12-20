use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, SystemTime};

use axo_ai::testing::{fixture_model, fixture_provider};
use axo_ai::thinking::supported_levels;
use axo_ai::{
    ApiKind, AssistantEvent, Error, FileCredentialStore, Message, Model, ModelPattern, ModelRules,
    Models, ModelsConfig, ModelsOptions, ModelsRequest, Provider, ProviderModels, ProviderRules,
    SimpleStreamOptions, Streamer, SystemMessage, TextBlock, ThinkingLevel, Transcript,
    TranscriptToolSupport, is_retryable_error,
};
use futures::StreamExt;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

/// A loopback HTTP server answering each request path (query ignored) with the status and
/// JSON body set for it, 404 otherwise, and recording every request head.
struct Feed {
    url: String,
    routes: Arc<Mutex<HashMap<String, (u16, String)>>>,
    requests: Arc<Mutex<Vec<String>>>,
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    server: Option<JoinHandle<()>>,
}

impl Feed {
    fn start() -> Feed {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let mut feed = Feed {
            url: format!("http://{addr}"),
            routes: Arc::default(),
            requests: Arc::default(),
            addr,
            stop: Arc::default(),
            server: None,
        };
        let (routes, requests) = (Arc::clone(&feed.routes), Arc::clone(&feed.requests));
        let stop = Arc::clone(&feed.stop);
        feed.server = Some(std::thread::spawn(move || {
            for stream in listener.incoming() {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                let mut stream = stream.unwrap();
                let mut head = Vec::new();
                while !head.ends_with(b"\r\n\r\n") {
                    let mut byte = [0];
                    if stream.read(&mut byte).unwrap() == 0 {
                        break;
                    }
                    head.push(byte[0]);
                }
                let head = String::from_utf8(head).unwrap();
                let target = head.split(' ').nth(1).unwrap_or_default();
                let path = target.split('?').next().unwrap_or_default();
                let (status, body) = routes
                    .lock()
                    .unwrap()
                    .get(path)
                    .cloned()
                    .unwrap_or((404, "{}".into()));
                requests.lock().unwrap().push(head);
                let response = format!(
                    "HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes());
            }
        }));
        feed
    }

    fn set(&self, path: &str, status: u16, body: &Value) {
        self.routes
            .lock()
            .unwrap()
            .insert(path.into(), (status, body.to_string()));
    }

    fn gets(&self, path: &str) -> usize {
        let prefix = format!("GET {path} ");
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|head| head.starts_with(&prefix))
            .count()
    }
}

impl Drop for Feed {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        // Wakes the blocked accept; without it the thread would never see `stop`.
        if TcpStream::connect(self.addr).is_ok()
            && let Some(server) = self.server.take()
        {
            let _ = server.join();
        }
    }
}

/// A one-provider catalog whose provider `p` has a Chat Completions model per id.
fn catalog_of(ids: &[&str]) -> Value {
    let models: serde_json::Map<String, Value> = ids
        .iter()
        .map(|id| {
            let row = dev_row("chat-completions", "@ai-sdk/openai-compatible", json!({}));
            ((*id).to_owned(), row)
        })
        .collect();
    json!({"p": {"models": models}})
}

/// Loads the registry from `dir` (catalog caches and `auth.json`) with `config` as `models.jsonc`.
async fn load(dir: &Path, config: Value, extended_context: bool) -> Models {
    Models::load(ModelsOptions {
        cache_dir: Some(dir.to_path_buf()),
        extended_context,
        config: serde_json::from_value(config).unwrap(),
        credentials: Arc::new(FileCredentialStore::new(dir.join("auth.json"))),
        http_client: None,
        websocket_client: None,
    })
    .await
    .unwrap()
}

/// A tool-calling chat row of the models.dev v2 feed served over `api` (`messages` or
/// `chat-completions`) through `sdk`, with `extra` merged over it.
fn dev_row(api: &str, sdk: &str, extra: Value) -> Value {
    let mut row = json!({
        "type": "chat",
        "capabilities": {"tools": {"supported": true}, "reasoning": {"supported": true}},
        "limit": {"context": 200000, "output": 64000},
        "recommended_api": api,
        "api": {api: {"base_url": "https://gw.example/v1/", "sdk": {"aisdk": sdk}}},
    });
    merge(&mut row, extra);
    row
}

fn merge(target: &mut Value, patch: Value) {
    match (target, patch) {
        (Value::Object(target), Value::Object(patch)) => {
            for (key, value) in patch {
                merge(target.entry(key).or_insert(Value::Null), value);
            }
        }
        (target, patch) => *target = patch,
    }
}

#[tokio::test]
async fn catalog_rows_map_from_feed_data() {
    let dir = tempfile::tempdir().unwrap();
    let messages = |extra| dev_row("messages", "@ai-sdk/anthropic", extra);
    let completions = |extra| dev_row("chat-completions", "@ai-sdk/openai-compatible", extra);
    let efforts = json!(["low", "medium", "high", "xhigh", "max"]);
    let catalog = json!({"p": {"env": ["P_KEY"], "models": {
        "adaptive": messages(json!({
            "capabilities": {"temperature": false, "reasoning": {"effort": efforts}},
            "api": {"messages": {"capabilities": {
                "system_updates": true, "effort_updates": true,
                "tools": {"updates": ["add", "remove", "replace"]}
            }}}
        })),
        "malformed": messages(json!({"limit": {"context": "invalid"}})),
        "budget": messages(json!({"capabilities": {"reasoning": {
            "effort": efforts, "budget": {"min": 1024}
        }}})),
        "toggle": messages(json!({"capabilities": {"reasoning": {
            "effort": efforts, "toggle": true
        }}})),
        "completions": completions(json!({"capabilities": {"reasoning": {
            "effort": ["none", "low", "high"]
        }}})),
        "priced": completions(json!({"cost": {"text": {
            "input": {"price": 1, "cache": {"read": 0.1, "write": {"30m": 2.5, "12h": 5}},
                      "overrides": [{"when": {"context": {"gt": 272000}}, "price": 2}]},
            "output": {"price": 4,
                       "overrides": [{"when": {"context": {"gt": 272000}}, "price": 6},
                                     {"when": {"service_tier": "flex"}, "price": 1}]}
        }}})),
        "responses": dev_row("responses", "@ai-sdk/openai", json!({})),
        "groq": dev_row("chat-completions", "@ai-sdk/groq", json!({})),
        "image": messages(json!({"type": "image"})),
    }},
    "broken": {"env": false, "models": {"valid": messages(json!({}))}},
    "openai": {"env": ["OPENAI_KEY"], "models": {
        "responses": dev_row("responses", "@ai-sdk/openai", json!({})),
        "chat": dev_row("chat-completions", "@ai-sdk/openai", json!({})),
        "off": dev_row("responses", "@ai-sdk/openai", json!({})),
    }}});
    std::fs::write(
        dir.path().join("models.dev.v2.json"),
        serde_json::to_vec(&catalog).unwrap(),
    )
    .unwrap();
    let models = load(
        dir.path(),
        json!({
            "refreshInterval": 0,
            "providers": {"openai": {"models": [{"id": "off", "compat": {"websocket": false}}]}}
        }),
        false,
    )
    .await;

    let adaptive = models.find("p/adaptive").unwrap();
    assert_eq!(adaptive.api, ApiKind::AnthropicMessages);
    assert_eq!(adaptive.base_url, "https://gw.example");
    assert_eq!(adaptive.compat.force_adaptive_thinking, Some(true));
    assert_eq!(
        supported_levels(&adaptive),
        [
            ThinkingLevel::Low,
            ThinkingLevel::Medium,
            ThinkingLevel::High,
            ThinkingLevel::XHigh,
            ThinkingLevel::Max
        ]
    );
    assert_eq!(
        adaptive.compat.supports_mid_convo_system_messages,
        Some(true)
    );
    assert_eq!(adaptive.compat.supports_mid_convo_effort, Some(true));
    assert_eq!(adaptive.compat.supports_mid_convo_tool_changes, Some(true));
    assert_eq!(adaptive.compat.supports_temperature, Some(false));
    assert_eq!(adaptive.tool_support(), TranscriptToolSupport::Changes);

    let budget = models.find("p/budget").unwrap();
    assert_eq!(budget.compat.force_adaptive_thinking, None);
    assert_eq!(budget.thinking_level_map, None);

    let toggle = models.find("p/toggle").unwrap();
    assert_eq!(supported_levels(&toggle)[0], ThinkingLevel::Off);

    let completions = models.find("p/completions").unwrap();
    assert_eq!(completions.api, ApiKind::OpenAiCompletions);
    assert_eq!(completions.base_url, "https://gw.example/v1");
    assert_eq!(
        completions.thinking_level_map.unwrap()[&ThinkingLevel::Off].as_deref(),
        Some("none")
    );

    assert_eq!(
        models.find("p/groq").unwrap().api,
        ApiKind::OpenAiCompletions
    );
    assert_eq!(
        models.find("p/responses").unwrap().api,
        ApiKind::OpenAiResponses
    );
    // Only first-party Responses defaults to WebSocket mode; a model override still wins.
    let websocket = |id| models.find(id).unwrap().compat.websocket;
    assert_eq!(websocket("p/responses"), None);
    assert_eq!(websocket("openai/responses"), Some(true));
    assert_eq!(websocket("openai/chat"), None);
    assert_eq!(websocket("openai/off"), Some(false));
    assert!(models.find("p/image").is_none());
    assert!(models.find("p/malformed").is_none());
    assert!(models.find("broken/valid").is_none());

    let cost = models.find("p/priced").unwrap().cost.unwrap();
    assert_eq!(cost.cache_write, 2.5);
    assert_eq!(cost.tiers.len(), 1);
    let tier = &cost.tiers[0];
    assert_eq!(tier.input_tokens_above, 272_000);
    assert_eq!((tier.input, tier.output), (2.0, 6.0));
    assert_eq!((tier.cache_read, tier.cache_write), (0.1, 2.5));
}

#[tokio::test]
async fn refresh_applies_new_catalog_data_and_keeps_the_last_good_one() {
    let dir = tempfile::tempdir().unwrap();
    let feed = Feed::start();
    feed.set("/api.json", 200, &catalog_of(&["a"]));
    let config = json!({"refreshInterval": 0, "catalogUrl": format!("{}/api.json", feed.url)});
    let models = load(dir.path(), config.clone(), false).await;
    assert!(models.find("p/a").is_some());

    feed.set("/api.json", 200, &catalog_of(&["a", "b"]));
    models.refresh().await.unwrap();
    assert!(models.find("p/b").is_some());

    let cache = dir.path().join("models.dev.v2.json");
    let cached = std::fs::read(&cache).unwrap();
    feed.set("/api.json", 500, &json!({}));
    assert!(models.refresh().await.is_err());
    feed.set("/api.json", 200, &json!({}));
    let error = models.refresh().await.unwrap_err().to_string();
    assert!(error.contains("no usable models"), "{error}");
    assert!(models.find("p/a").is_some() && models.find("p/b").is_some());
    assert_eq!(std::fs::read(&cache).unwrap(), cached);

    // The catalog lives in memory: neither a reload without the cache nor a failed refresh
    // loses it.
    std::fs::remove_file(&cache).unwrap();
    models
        .reload(serde_json::from_value(config).unwrap(), false)
        .await
        .unwrap();
    assert!(models.find("p/a").is_some() && models.find("p/b").is_some());
    feed.set("/api.json", 500, &json!({}));
    assert!(models.refresh().await.is_err());
    assert!(models.find("p/a").is_some() && models.find("p/b").is_some());
}

#[tokio::test]
async fn rejected_catalog_does_not_replace_bootable_cache() {
    let dir = tempfile::tempdir().unwrap();
    let feed = Feed::start();
    feed.set("/api.json", 200, &catalog_of(&["a"]));
    let config = json!({
        "refreshInterval": 0,
        "catalogUrl": format!("{}/api.json", feed.url),
        "providers": {"p": {"models": [{"id": "a", "name": "patched"}]}}
    });
    let models = load(dir.path(), config.clone(), false).await;
    let cache = dir.path().join("models.dev.v2.json");
    let cached = std::fs::read(&cache).unwrap();

    feed.set("/api.json", 200, &catalog_of(&["b"]));
    assert!(matches!(
        models.refresh().await,
        Err(Error::Config(message)) if message.contains(r#"models.jsonc: model p/a has no "api""#)
    ));
    assert_eq!(std::fs::read(&cache).unwrap(), cached);
    assert_eq!(models.find("p/a").unwrap().name, "patched");
    assert!(models.find("p/b").is_none());
    models
        .reload(serde_json::from_value(config.clone()).unwrap(), false)
        .await
        .unwrap();
    assert_eq!(models.find("p/a").unwrap().name, "patched");
    drop(models);
    let reopened = load(dir.path(), config, false).await;
    assert_eq!(reopened.find("p/a").unwrap().name, "patched");
    assert_eq!(feed.gets("/api.json"), 2);
}

#[tokio::test]
async fn stale_start_discovers_config_provider_once() {
    let dir = tempfile::tempdir().unwrap();
    let mut cache = std::fs::File::create(dir.path().join("models.dev.v2.json")).unwrap();
    serde_json::to_writer(&mut cache, &catalog_of(&["old"])).unwrap();
    cache.set_modified(SystemTime::UNIX_EPOCH).unwrap();
    drop(cache);

    let feed = Feed::start();
    feed.set("/api.json", 200, &catalog_of(&["new"]));
    feed.set("/v1/models", 200, &json!({"data": [{"id": "discovered"}]}));
    let config = json!({
        "refreshInterval": 3600,
        "catalogUrl": format!("{}/api.json", feed.url),
        "providers": {"local": {"api": "openai-completions", "baseUrl": format!("{}/v1", feed.url)}}
    });
    let models = load(dir.path(), config, false).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while models.find("p/new").is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("stale catalog was not refreshed");
    let counts = || [feed.gets("/api.json"), feed.gets("/v1/models")];
    assert_eq!(counts(), [1, 1]);
    assert!(models.find("local/discovered").is_some());

    models.refresh().await.unwrap();
    assert_eq!(counts(), [2, 2]);
}

#[tokio::test]
async fn failed_discovery_keeps_previous_models() {
    let dir = tempfile::tempdir().unwrap();
    let feed = Feed::start();
    feed.set("/v1/models", 200, &json!({"data": [{"id": "m1"}]}));
    let config = json!({
        "refreshInterval": 0,
        "catalogUrl": format!("{}/missing", feed.url),
        "providers": {"local": {"api": "openai-completions", "baseUrl": format!("{}/v1", feed.url)}}
    });
    let models = load(dir.path(), config.clone(), false).await;
    assert!(models.find("local/m1").is_some());

    feed.set("/v1/models", 500, &json!({}));
    models
        .reload(serde_json::from_value(config).unwrap(), false)
        .await
        .unwrap();
    assert!(models.find("local/m1").is_some());
}

#[tokio::test]
async fn hidden_discovery_keeps_loaded_ids_without_contacting_the_endpoint() {
    let dir = tempfile::tempdir().unwrap();
    let feed = Feed::start();
    feed.set("/api.json", 200, &catalog_of(&["a"]));
    feed.set("/v1/models", 200, &json!({"data": [{"id": "old"}]}));
    let config = json!({
        "refreshInterval": 0,
        "catalogUrl": format!("{}/api.json", feed.url),
        "providers": {
            "local": {"api": "openai-completions", "baseUrl": format!("{}/v1", feed.url)}
        }
    });
    let models = Arc::new(load(dir.path(), config.clone(), false).await);
    assert_eq!(feed.gets("/v1/models"), 1);
    let old = models.find("local/old").unwrap();
    feed.set("/v1/models", 200, &json!({"data": [{"id": "new"}]}));
    feed.set("/api.json", 200, &catalog_of(&["b"]));

    for gated in [false, true] {
        let layer = models.provider_layer();
        let mut winner = old.clone();
        winner.id = "winner".into();
        let replacement = fixture_provider(&winner.provider.clone(), vec![winner]);
        if gated {
            layer
                .replace(vec![(
                    "package".into(),
                    replacement,
                    Some("not ready".into()),
                )])
                .unwrap();
        } else {
            models.register("host", replacement).unwrap();
        }
        models
            .reload(serde_json::from_value(config.clone()).unwrap(), false)
            .await
            .unwrap();
        models.refresh().await.unwrap();
        assert_eq!(feed.gets("/v1/models"), 1);
        assert!(models.find("p/b").is_some());
        drop(layer);
        if !gated {
            assert!(models.unregister("local"));
        }
        assert_eq!(models.find("local/old").as_ref(), Some(&old));
        assert!(models.find("local/winner").is_none());
        assert!(models.find("local/new").is_none());
    }
    models.refresh().await.unwrap();
    assert_eq!(feed.gets("/v1/models"), 2);
    assert!(models.find("local/new").is_some());
    assert!(models.find("local/old").is_none());
}

/// Caches a catalog whose provider `p` has a 500K-window model `big` priced higher above
/// 272K input tokens, and a plain model `other`.
fn cache_tiered_catalog(dir: &Path) {
    let big = dev_row(
        "chat-completions",
        "@ai-sdk/openai-compatible",
        json!({
            "limit": {"context": 500000},
            "cost": {"text": {"input": {"price": 1, "overrides": [
                {"when": {"context": {"gt": 272000}}, "price": 2}
            ]}}}
        }),
    );
    let other = dev_row("chat-completions", "@ai-sdk/openai-compatible", json!({}));
    std::fs::write(
        dir.join("models.dev.v2.json"),
        serde_json::to_vec(&json!({"p": {"models": {"big": big, "other": other}}})).unwrap(),
    )
    .unwrap();
}

#[tokio::test]
async fn built_in_windows_stop_before_expensive_context_unless_enabled() {
    let dir = tempfile::tempdir().unwrap();
    cache_tiered_catalog(dir.path());
    for (extended_context, expected) in [(false, 272_000), (true, 500_000)] {
        let models = load(dir.path(), json!({"refreshInterval": 0}), extended_context).await;
        assert_eq!(models.find("p/big").unwrap().context_window, expected);
    }
}

#[tokio::test]
async fn explicit_windows_and_custom_models_bypass_price_caps() {
    let dir = tempfile::tempdir().unwrap();
    cache_tiered_catalog(dir.path());
    let config = json!({
        "refreshInterval": 0,
        "providers": {
            "p": {
                "modelOverrides": {"big": {"contextWindow": 400000}},
                "models": [
                    {"id": "other", "contextWindow": 450000},
                    {
                        "id": "custom",
                        "api": "openai-responses",
                        "baseUrl": "https://example.invalid",
                        "contextWindow": 600000,
                        "cost": {"input": 1, "output": 2, "tiers": [{
                            "inputTokensAbove": 100000,
                            "input": 2, "output": 4,
                            "cacheRead": 0, "cacheWrite": 0
                        }]}
                    }
                ]
            }
        }
    });
    let models = load(dir.path(), config, false).await;
    for (id, expected) in [
        ("p/big", 400_000),
        ("p/other", 450_000),
        ("p/custom", 600_000),
    ] {
        assert_eq!(models.find(id).unwrap().context_window, expected, "{id}");
    }
}

#[tokio::test]
async fn catalog_windows_respect_input_limits_and_lowest_price_threshold() {
    let dir = tempfile::tempdir().unwrap();
    let cases = [
        ("smaller", json!({"context": 10000, "input": 8000}), 8000),
        ("larger", json!({"context": 10000, "input": 12000}), 10000),
        ("equal", json!({"context": 10000, "input": 10000}), 10000),
        ("zero-input", json!({"context": 10000, "input": 0}), 10000),
        ("missing-input", json!({"context": 10000}), 10000),
        ("zero-context", json!({"context": 0, "input": 2000}), 4096),
        ("missing-context", json!({"input": 2000}), 4096),
        ("missing-limits", json!({}), 4096),
    ];
    let row = |limit: serde_json::Value, cost: serde_json::Value| {
        json!({
            "type": "chat",
            "capabilities": {"tools": {"supported": true}},
            "recommended_api": "messages",
            "api": {"messages": {
                "base_url": "https://api.anthropic.com/v1",
                "sdk": {"aisdk": "@ai-sdk/anthropic"}
            }},
            "limit": limit,
            "cost": cost,
        })
    };
    let mut rows = serde_json::Map::new();
    for (id, limit, _) in &cases {
        rows.insert((*id).into(), row(limit.clone(), json!({})));
    }
    for (id, input) in [("tiered", 8000), ("below-tier", 1000)] {
        rows.insert(
            id.into(),
            row(
                json!({"context": 10000, "input": input}),
                json!({"text": {"input": {"price": 1, "overrides": [
                    {"when": {"context": {"gt": 6000}}, "price": 2},
                    {"when": {"context": {"gt": 2000}}, "price": 3}
                ]}}}),
            ),
        );
    }
    std::fs::write(
        dir.path().join("models.dev.v2.json"),
        serde_json::to_vec(&json!({"anthropic": {"models": rows}})).unwrap(),
    )
    .unwrap();
    for extended_context in [false, true] {
        let models = Models::load(ModelsOptions {
            cache_dir: Some(dir.path().to_path_buf()),
            extended_context,
            config: ModelsConfig::default(),
            credentials: Arc::new(FileCredentialStore::new(dir.path().join("auth.json"))),
            http_client: None,
            websocket_client: None,
        })
        .await
        .unwrap();
        for (id, _, expected) in &cases {
            assert_eq!(
                models
                    .find(&format!("anthropic/{id}"))
                    .unwrap()
                    .context_window,
                *expected,
                "{id}, extended_context={extended_context}",
            );
        }
        assert_eq!(
            models.find("anthropic/tiered").unwrap().context_window,
            if extended_context { 8000 } else { 2000 },
        );
        assert_eq!(
            models.find("anthropic/below-tier").unwrap().context_window,
            1000
        );
    }
}

#[tokio::test]
async fn command_api_keys_are_configuration_errors() {
    let dir = tempfile::tempdir().unwrap();
    cache_tiered_catalog(dir.path());
    let config = json!({"refreshInterval": 0, "providers": {"p": {"apiKey": "!echo k"}}});
    let models = load(dir.path(), config, false).await;
    assert!(matches!(
        models.auth(&models.find("p/other").unwrap()).await,
        Err(Error::Config(message)) if message.contains("command config values")
    ));
}

#[tokio::test]
async fn subscribe_and_scoped_views_isolate_and_propagate() {
    let dir = tempfile::tempdir().unwrap();
    let credentials = Arc::new(FileCredentialStore::new(dir.path().join("auth.json")));
    let base = Models::load(ModelsOptions {
        cache_dir: None,
        extended_context: false,
        config: ModelsConfig::default(),
        credentials: credentials.clone(),
        http_client: None,
        websocket_client: None,
    })
    .await
    .unwrap();
    let scope_a = base.scoped();
    let scope_b = base.scoped();

    let mut sub_base = base.subscribe();
    let mut sub_a = scope_a.subscribe();
    let mut sub_b = scope_b.subscribe();
    assert_eq!(*sub_base.borrow(), 0);
    assert_eq!(*sub_a.borrow(), 0);
    assert_eq!(*sub_b.borrow(), 0);

    // Unchanged reload does not wake subscribers.
    base.reload(ModelsConfig::default(), false).await.unwrap();
    assert!(!sub_base.has_changed().unwrap());
    assert!(!sub_a.has_changed().unwrap());

    // Scoped layer in A is visible only in A and wakes only A.
    let layer_a = scope_a.provider_layer();
    let make_provider = |id: &str, model_id: &str| Provider {
        auth: vec![axo_ai::AuthMethod::Key(axo_ai::KeyAuth::default())],
        ..fixture_provider(
            id,
            vec![axo_ai::Model {
                prompt_cache: None,
                tool_changes: None,
                rank: None,
                label: None,
                id: model_id.into(),
                name: model_id.into(),
                api: axo_ai::ApiKind::OpenAiCompletions,
                provider: id.into(),
                base_url: "http://127.0.0.1:1/v1".into(),
                reasoning: false,
                provider_options: None,
                thinking_level_map: None,
                input: vec![axo_ai::InputKind::Text],
                cost: None,
                service_tiers: Default::default(),
                context_window: 8192,
                max_tokens: 1024,
                compat: Default::default(),
            }],
        )
    };
    layer_a
        .replace(vec![(
            "@scope/a/ext".into(),
            make_provider("acme", "a-model"),
            None,
        )])
        .unwrap();
    assert!(sub_a.has_changed().unwrap());
    let _ = *sub_a.borrow_and_update();
    assert!(!sub_base.has_changed().unwrap());
    assert!(!sub_b.has_changed().unwrap());
    assert!(scope_a.find("acme/a-model").is_some());
    assert!(base.find("acme/a-model").is_none());
    assert!(scope_b.find("acme/a-model").is_none());

    // Scope B can register the same provider id with a different model and credential slot.
    let layer_b = scope_b.provider_layer();
    layer_b
        .replace(vec![(
            "@scope/b/ext".into(),
            make_provider("acme", "b-model"),
            None,
        )])
        .unwrap();
    assert_eq!(
        scope_a.credential_slot("acme").unwrap(),
        "layer/@scope/a/ext/acme"
    );
    assert_eq!(
        scope_b.credential_slot("acme").unwrap(),
        "layer/@scope/b/ext/acme"
    );
    assert!(scope_b.find("acme/b-model").is_some());
    assert!(scope_a.find("acme/b-model").is_none());

    // Base registration propagates to base and both scopes.
    base.register("host", make_provider("shared", "s-model"))
        .unwrap();
    assert!(sub_base.has_changed().unwrap());
    assert!(sub_a.has_changed().unwrap());
    assert!(sub_b.has_changed().unwrap());
    assert!(scope_a.find("shared/s-model").is_some());
    assert!(scope_b.find("shared/s-model").is_some());

    // Dropping layer_a removes acme from A and bumps A's watch only.
    let _ = *sub_base.borrow_and_update();
    let _ = *sub_a.borrow_and_update();
    let _ = *sub_b.borrow_and_update();
    drop(layer_a);
    assert!(sub_a.has_changed().unwrap());
    assert!(!sub_base.has_changed().unwrap());
    assert!(!sub_b.has_changed().unwrap());
    assert!(scope_a.find("acme/a-model").is_none());
    assert!(scope_b.find("acme/b-model").is_some());

    // Scope priority is independent of base layer ordinals.
    let older_base = base.provider_layer();
    let local = scope_a.provider_layer();
    let newer_base = base.provider_layer();
    newer_base
        .replace(vec![(
            "host".into(),
            make_provider("ordinal", "base"),
            None,
        )])
        .unwrap();
    assert_eq!(older_base.hidden("ordinal"), None);
    assert_eq!(local.hidden("ordinal"), Some(axo_ai::ProviderOrigin::Layer));
    let mut provider = make_provider("ordinal", "local");
    provider.auth.clear();
    local
        .replace(vec![("scope".into(), provider, None)])
        .unwrap();
    let _ = *sub_base.borrow_and_update();
    let _ = *sub_a.borrow_and_update();
    let _ = *sub_b.borrow_and_update();
    let snapshot = scope_a.all();
    let model = scope_a.find("ordinal/local").unwrap();
    let mut missing = model.clone();
    missing.id = "missing".into();
    let check_snapshot = || {
        assert!(Arc::ptr_eq(&snapshot, &scope_a.all()));
        assert!(!sub_base.has_changed().unwrap());
        assert!(!sub_a.has_changed().unwrap());
        assert!(!sub_b.has_changed().unwrap());
    };
    assert!(local.set_unavailable("ordinal", Some("offline".into())));
    check_snapshot();
    assert!(
        matches!(scope_a.auth(&missing).await, Err(Error::UnknownModel { provider, model }) if provider == "ordinal" && model == "missing")
    );
    assert!(
        matches!(scope_a.auth(&model).await, Err(Error::ProviderUnavailable { provider, reason }) if provider == "ordinal" && reason == "offline")
    );
    assert!(base.find("ordinal/base").is_some());
    assert!(local.set_unavailable("ordinal", None));
    check_snapshot();
    assert!(scope_a.auth(&model).await.is_ok());
}
#[tokio::test]
async fn unknown_vs_free_cost_in_catalog_and_usage() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = json!({
        "p": {
            "models": {
                "unpriced": dev_row("chat-completions", "@ai-sdk/openai-compatible", json!({})),
                "free": dev_row(
                    "chat-completions",
                    "@ai-sdk/openai-compatible",
                    json!({"cost": {"text": {"input": {"price": 0.0}, "output": {"price": 0.0}}}})
                ),
            }
        }
    });
    tokio::fs::write(
        dir.path().join("models.dev.v2.json"),
        serde_json::to_vec(&catalog).unwrap(),
    )
    .await
    .unwrap();
    let models = load(dir.path(), json!({"refreshInterval": 0}), false).await;
    assert_eq!(models.find("p/unpriced").unwrap().cost, None);
    assert_eq!(
        models.find("p/free").unwrap().cost,
        Some(axo_ai::Cost::default())
    );

    // A cost patch on an unpriced model must name both prices; cache prices default to 0.
    let patched = |cost: Value| {
        serde_json::from_value(json!({
            "refreshInterval": 0,
            "providers": {"p": {"modelOverrides": {"unpriced": {"cost": cost}}}}
        }))
        .unwrap()
    };
    let options = |config| ModelsOptions {
        cache_dir: Some(dir.path().to_path_buf()),
        extended_context: false,
        config,
        credentials: Arc::new(FileCredentialStore::new(dir.path().join("auth.json"))),
        http_client: None,
        websocket_client: None,
    };
    match Models::load(options(patched(json!({"input": 3})))).await {
        Err(Error::Config(message)) => assert!(message.contains("needs both"), "{message}"),
        other => panic!("expected a config error, got {:?}", other.err()),
    }
    let invalid = serde_json::from_value(json!({
        "refreshInterval": 0,
        "providers": {"p": {"modelOverrides": {"unpriced": {"serviceTiers": {"standard": null}}}}}
    }))
    .unwrap();
    assert!(matches!(Models::load(options(invalid)).await,
        Err(Error::Config(message)) if message == r#"serviceTiers: "standard" has no multiplier"#
    ));
    let priced = Models::load(options(patched(json!({"input": 3, "output": 9}))))
        .await
        .unwrap();
    assert_eq!(
        priced.find("p/unpriced").unwrap().cost,
        Some(axo_ai::Cost {
            input: 3.0,
            output: 9.0,
            cache_read: 0.0,
            cache_write: 0.0,
            tiers: vec![],
        })
    );

    let mut total = axo_ai::Usage::default();
    let priced = axo_ai::Usage {
        input: 10,
        output: 5,
        total_tokens: 15,
        cost: Some(axo_ai::UsageCost {
            input: 0.01,
            output: 0.02,
            cache_read: 0.0,
            cache_write: 0.0,
            total: 0.03,
            total_from_provider: false,
        }),
        ..Default::default()
    };
    total += &priced;
    assert_eq!(total.cost.unwrap().total, 0.03);
    let unpriced = axo_ai::Usage {
        input: 10,
        output: 5,
        total_tokens: 15,
        cost: None,
        ..Default::default()
    };
    total += &unpriced;
    assert_eq!(total.cost, None);
}

/// An offline registry without catalog or config, for runtime providers only.
async fn empty_registry(dir: &Path) -> Models {
    Models::load(ModelsOptions {
        cache_dir: None,
        extended_context: false,
        config: ModelsConfig::default(),
        credentials: Arc::new(FileCredentialStore::new(dir.join("auth.json"))),
        http_client: None,
        websocket_client: None,
    })
    .await
    .unwrap()
}

/// A keyless provider `id` with one Chat Completions model per id.
fn policy_provider(id: &str, models: &[&str]) -> Provider {
    fixture_provider(
        id,
        models
            .iter()
            .map(|model| {
                fixture_model(
                    id,
                    model,
                    model,
                    ApiKind::OpenAiCompletions,
                    "http://127.0.0.1:1/v1".into(),
                    8192,
                )
            })
            .collect(),
    )
}

fn selectors(models: &Models) -> Vec<String> {
    models
        .all()
        .iter()
        .map(|model| format!("{}/{}", model.provider, model.id))
        .collect()
}

fn lit(value: &str) -> ModelPattern {
    ModelPattern::Literal(value.into())
}

fn re(expr: &str) -> ModelPattern {
    ModelPattern::Regex(expr.into())
}

fn block(patterns: &[ModelPattern]) -> ModelRules {
    ModelRules {
        allow: None,
        block: patterns.to_vec(),
        ..Default::default()
    }
}

fn allow(patterns: &[ModelPattern]) -> ModelRules {
    ModelRules {
        allow: Some(patterns.to_vec()),
        block: Vec::new(),
        ..Default::default()
    }
}

fn blocked_by(models: &Models, provider: &str) -> Vec<String> {
    models
        .providers()
        .into_iter()
        .find(|info| info.id == provider)
        .unwrap()
        .blocked_by
}

#[tokio::test]
async fn policy_layers_admit_intersect_and_restore() {
    let dir = tempfile::tempdir().unwrap();
    let models = empty_registry(dir.path()).await;
    models
        .register("host", policy_provider("p", &["a", "b", "gpt-1"]))
        .unwrap();
    models
        .register("host", policy_provider("q", &["x"]))
        .unwrap();
    let everything = ["p/a", "p/b", "p/gpt-1", "q/x"];
    assert_eq!(selectors(&models), everything);

    let one = models.policy_layer("one");
    one.replace(block(&[lit("p/a"), re("^p/gpt-")])).unwrap();
    assert_eq!(selectors(&models), ["p/b", "q/x"]);
    // Equal rules publish nothing.
    let mut changes = models.subscribe();
    let _ = *changes.borrow_and_update();
    one.replace(block(&[lit("p/a"), re("^p/gpt-")])).unwrap();
    assert!(!changes.has_changed().unwrap());
    assert!(models.find("p/a").is_none());
    assert_eq!(models.blocked_by("p", "a"), Some(vec!["one".to_owned()]));
    assert_eq!(models.blocked_by("p", "b"), None);
    assert_eq!(
        models
            .blocked()
            .iter()
            .map(|blocked| blocked.model.id.as_str())
            .collect::<Vec<_>>(),
        ["a", "gpt-1"]
    );
    assert!(blocked_by(&models, "p").is_empty());

    // An empty allow list admits nothing and blocks every provider.
    one.replace(allow(&[])).unwrap();
    assert!(selectors(&models).is_empty());
    assert_eq!(blocked_by(&models, "q"), ["one"]);

    // An invalid pattern leaves the previous rules in place.
    assert!(matches!(
        one.replace(block(&[lit("p/")])),
        Err(Error::Config(_))
    ));
    assert!(selectors(&models).is_empty());

    // Two layers: a model must pass both; dropping one restores what only it blocked.
    one.replace(block(&[lit("p/a")])).unwrap();
    let two = models.policy_layer("two");
    two.replace(allow(&[lit("p")])).unwrap();
    assert_eq!(selectors(&models), ["p/b", "p/gpt-1"]);
    assert_eq!(models.blocked_by("q", "x"), Some(vec!["two".to_owned()]));
    assert_eq!(blocked_by(&models, "q"), ["two"]);
    assert!(blocked_by(&models, "p").is_empty());
    drop(one);
    assert_eq!(selectors(&models), ["p/a", "p/b", "p/gpt-1"]);
    drop(two);
    assert_eq!(selectors(&models), everything);
    assert!(models.blocked().is_empty());
}

#[tokio::test]
async fn policy_layers_follow_their_view() {
    let dir = tempfile::tempdir().unwrap();
    let base = empty_registry(dir.path()).await;
    base.register("host", policy_provider("p", &["a"])).unwrap();
    let scope_a = base.scoped();
    let scope_b = base.scoped();
    let acme = scope_a.provider_layer();
    acme.replace(vec![(
        "scope".into(),
        policy_provider("acme", &["m"]),
        None,
    )])
    .unwrap();

    // A scope's layer stays in that scope.
    let local = scope_a.policy_layer("local");
    local.replace(block(&[lit("p")])).unwrap();
    assert_eq!(selectors(&scope_a), ["acme/m"]);
    assert_eq!(selectors(&base), ["p/a"]);
    assert_eq!(selectors(&scope_b), ["p/a"]);

    // A base layer reaches every scope, even for a provider only a scope has.
    let mut sub_a = scope_a.subscribe();
    let _ = *sub_a.borrow_and_update();
    let global = base.policy_layer("global");
    global.replace(block(&[lit("acme")])).unwrap();
    assert!(sub_a.has_changed().unwrap());
    assert!(selectors(&scope_a).is_empty());
    assert_eq!(
        scope_a.blocked_by("acme", "m"),
        Some(vec!["global".to_owned()])
    );
    assert_eq!(base.blocked_by("acme", "m"), None);
    drop(local);
    assert_eq!(selectors(&scope_a), ["p/a"]);
    drop(global);
    assert_eq!(selectors(&scope_a), ["acme/m", "p/a"]);
}

#[tokio::test]
async fn policy_literals_are_exact_and_scopes_intersect() {
    let dir = tempfile::tempdir().unwrap();
    let models = empty_registry(dir.path()).await;
    models
        .register("host", policy_provider("p", &["a", "b", "*", "org/c"]))
        .unwrap();
    models
        .register("host", policy_provider("px", &["a"]))
        .unwrap();
    models
        .register("host", policy_provider("q", &["x"]))
        .unwrap();
    let everything = ["p/a", "p/b", "p/*", "p/org/c", "px/a", "q/x"];
    let layer = models.policy_layer("host");
    let local = |allow: Option<Vec<ModelPattern>>, block: Vec<ModelPattern>| {
        BTreeMap::from([("p".to_owned(), ProviderRules { allow, block })])
    };

    // An exact provider blocks that provider only, never one it prefixes.
    layer.replace(block(&[lit("p")])).unwrap();
    assert_eq!(selectors(&models), ["px/a", "q/x"]);
    assert_eq!(blocked_by(&models, "p"), ["host"]);
    assert!(blocked_by(&models, "px").is_empty());

    // A literal `*` is the model named `*`, not a whole-provider block.
    layer
        .replace(ModelRules {
            providers: local(None, vec![lit("*")]),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(selectors(&models), ["p/a", "p/b", "p/org/c", "px/a", "q/x"]);
    assert!(blocked_by(&models, "p").is_empty());

    // `.*` hides every model it matches but does not block providers as a whole.
    layer.replace(block(&[re(".*")])).unwrap();
    assert!(selectors(&models).is_empty());
    assert!(blocked_by(&models, "p").is_empty());

    // Global and local allows must both admit; a block wins over both.
    let rules = ModelRules {
        allow: Some(vec![re("^p/"), lit("q")]),
        block: vec![],
        providers: local(Some(vec![lit("org/c"), re("^a$")]), vec![lit("a")]),
    };
    layer.replace(rules.clone()).unwrap();
    assert_eq!(selectors(&models), ["p/org/c", "q/x"]);
    assert_eq!(models.blocked_by("px", "a"), Some(vec!["host".to_owned()]));
    let snapshot = models.snapshot();
    assert_eq!(snapshot.admitted, models.all());
    assert_eq!(snapshot.blocked, models.blocked());
    assert_eq!(
        snapshot.admitted.len() + snapshot.blocked.len(),
        everything.len()
    );

    // Equal nested rules publish nothing; invalid nested rules keep the last good ones.
    let mut changes = models.subscribe();
    let generation = *changes.borrow_and_update();
    layer.replace(rules.clone()).unwrap();
    let invalid = ModelRules {
        providers: local(Some(vec![re("(")]), vec![]),
        ..rules
    };
    assert!(matches!(layer.replace(invalid), Err(Error::Config(_))));
    assert!(!changes.has_changed().unwrap());
    assert_eq!(*changes.borrow(), generation);
    assert_eq!(models.snapshot().admitted, snapshot.admitted);

    drop(layer);
    assert_eq!(selectors(&models), everything);
    assert!(changes.has_changed().unwrap());
}

#[tokio::test]
async fn only_whole_provider_rules_suppress_listing() {
    let dir = tempfile::tempdir().unwrap();
    let models = empty_registry(dir.path()).await;
    let listing = Arc::new(CountedListing(AtomicUsize::new(0)));
    let layer = models.policy_layer("host");
    layer
        .replace(ModelRules {
            block: vec![re(".*")],
            providers: BTreeMap::from([(
                "listed".to_owned(),
                ProviderRules {
                    allow: None,
                    block: vec![lit("*")],
                },
            )]),
            ..Default::default()
        })
        .unwrap();
    models
        .register(
            "host",
            Provider {
                list_models: Some(listing.clone()),
                ..policy_provider("listed", &["static"])
            },
        )
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while models.blocked_by("listed", "fresh").is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("a provider whose models are all blocked is still listed");
    assert_eq!(listing.0.load(Ordering::SeqCst), 1);
    assert!(blocked_by(&models, "listed").is_empty());
}

#[tokio::test]
async fn blocked_requests_fail_without_retry() {
    let dir = tempfile::tempdir().unwrap();
    let models = empty_registry(dir.path()).await;
    models
        .register("host", policy_provider("p", &["a"]))
        .unwrap();
    let model = models.find("p/a").unwrap();
    let layer = models.policy_layer("host policy");
    layer.replace(block(&[lit("p/a")])).unwrap();

    assert!(matches!(
        models.auth(&model).await,
        Err(Error::ModelBlocked { provider, model, by })
            if provider == "p" && model == "a" && by == ["host policy"]
    ));
    let transcript = Transcript::new(vec![Message::System(SystemMessage {
        content: vec![TextBlock {
            text: "test".into(),
        }],
        ..Default::default()
    })]);
    let events: Vec<AssistantEvent> = Streamer::stream(
        &models,
        &model,
        transcript,
        SimpleStreamOptions::default(),
        CancellationToken::new(),
    )
    .collect()
    .await;
    let [AssistantEvent::Error { message, .. }] = events.as_slice() else {
        panic!("expected one error event, got {events:?}");
    };
    let failure = message.failure.as_ref().unwrap();
    assert_eq!(failure.code.as_deref(), Some("model_blocked"));
    assert_eq!(failure.should_retry, Some(false));
    assert!(!is_retryable_error(message));
    assert_eq!(
        message.error_message.as_deref(),
        Some("Model p/a is blocked by host policy")
    );
}

/// Counts listings and lists one model of whichever provider asks.
struct CountedListing(AtomicUsize);

#[async_trait::async_trait]
impl ProviderModels for CountedListing {
    async fn list(&self, _: ModelsRequest) -> Result<Vec<Model>, Error> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(policy_provider("listed", &["fresh"]).models)
    }
}

#[tokio::test]
async fn blocked_providers_are_not_listed_until_unblocked() {
    let dir = tempfile::tempdir().unwrap();
    let base = empty_registry(dir.path()).await;
    let scope = base.scoped();
    let listing = Arc::new(CountedListing(AtomicUsize::new(0)));
    let lister = || Provider {
        list_models: Some(listing.clone()),
        ..policy_provider("listed", &["static"])
    };
    let layer = base.policy_layer("host");
    layer.replace(block(&[lit("listed")])).unwrap();
    base.register("host", lister()).unwrap();
    let scoped = scope.provider_layer();
    scoped
        .replace(vec![("scope".into(), lister(), None)])
        .unwrap();
    base.refresh().await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(listing.0.load(Ordering::SeqCst), 0);
    assert_eq!(
        base.blocked_by("listed", "static"),
        Some(vec!["host".to_owned()])
    );

    // Dropping the base layer lists both slots: the base's and the scope's own.
    drop(layer);
    tokio::time::timeout(Duration::from_secs(5), async {
        while selectors(&base) != ["listed/fresh"] || selectors(&scope) != ["listed/fresh"] {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("unblocked providers are listed");
    assert_eq!(listing.0.load(Ordering::SeqCst), 2);
}
