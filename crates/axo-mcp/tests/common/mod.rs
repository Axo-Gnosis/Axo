//! Shared offline test helpers for `axo-mcp` client integration tests.

#![allow(dead_code)]

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axo::exec::host::{ProcessSupervisor, Supervision};
use axo::{
    Axo, ConfigLayer, ConfigSource, Error as AxoError, JsonlStore, SessionOptions, UserConfig,
};
use axo_ai::testing::ScriptedApi;
use axo_ai::{
    FileCredentialStore, Message, Models, ModelsConfig, ModelsOptions, RecordedRequest,
    ScriptedTurn, UserBlock,
};
use axo_mcp::{McpConfig, McpServerConfig};
use axum::Router;
use rmcp::handler::server::ServerHandler;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::tower::{
    StreamableHttpServerConfig, StreamableHttpService,
};
use serde_json::{Value, json};

/// Loopback axum server whose task is aborted automatically on drop.
pub struct SpawnedServer {
    pub base_url: String,
    pub url: String,
    handle: tokio::task::JoinHandle<()>,
}

impl Drop for SpawnedServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

pub async fn spawn_router_on(listener: tokio::net::TcpListener, router: Router) -> SpawnedServer {
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
    let url = format!("{base_url}/mcp");
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    SpawnedServer {
        base_url,
        url,
        handle,
    }
}

pub async fn spawn_router(router: Router) -> SpawnedServer {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    spawn_router_on(listener, router).await
}

pub async fn spawn_mcp_http<S, F>(factory: F, legacy_session_mode: bool) -> SpawnedServer
where
    S: ServerHandler + Send + Sync + 'static,
    F: Fn() -> Result<S, std::io::Error> + Send + Sync + 'static,
{
    let mut cfg = StreamableHttpServerConfig::default();
    cfg.legacy_session_mode = legacy_session_mode;
    let service: StreamableHttpService<S, LocalSessionManager> =
        StreamableHttpService::new(factory, Default::default(), cfg);
    spawn_router(Router::new().nest_service("/mcp", service)).await
}

pub fn test_supervisor() -> Arc<ProcessSupervisor> {
    ProcessSupervisor::new(Supervision::ProcessGroup)
}

pub fn mcp_config<K: Into<String>>(
    entries: impl IntoIterator<Item = (K, McpServerConfig)>,
) -> McpConfig {
    let mut cfg = McpConfig::default();
    for (k, v) in entries {
        cfg.mcp_servers.insert(k.into(), v);
    }
    cfg
}

pub async fn wait_until(timeout: Duration, mut pred: impl FnMut() -> bool, what: &str) {
    let deadline = Instant::now() + timeout;
    while !pred() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

pub fn system_message_count(req: &RecordedRequest) -> usize {
    req.transcript
        .iter()
        .filter(|m| matches!(m, Message::System(_)))
        .count()
}

pub struct MemoryConfigSource(pub UserConfig);

impl ConfigSource for MemoryConfigSource {
    fn user(&self) -> Result<UserConfig, AxoError> {
        Ok(self.0.clone())
    }

    fn project(&self, _root: &Path) -> Result<ConfigLayer, AxoError> {
        Ok(ConfigLayer::default())
    }
}

pub async fn make_test_axo(
    root: &Path,
    turns: Vec<ScriptedTurn>,
    settings_json: Value,
) -> (Arc<Axo>, Arc<ScriptedApi>) {
    let api = Arc::new(ScriptedApi::new(turns));
    let config = ModelsConfig::parse_jsonc(
        &json!({
            "providers": {
                "test": {
                    "api": "anthropic-messages",
                    "baseUrl": "https://test.invalid",
                    "models": [
                        {
                            "id": "m",
                            "api": "anthropic-messages",
                            "input": ["text", "image"],
                            "compat": {
                                "supportsMidConvoSystemMessages": true,
                                "supportsMidConvoToolChanges": true
                            }
                        },
                        {
                            "id": "child",
                            "api": "anthropic-messages",
                            "input": ["text", "image"],
                            "compat": {
                                "supportsMidConvoSystemMessages": true,
                                "supportsMidConvoToolChanges": true
                            }
                        }
                    ]
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    let models = Arc::new(
        Models::load(ModelsOptions {
            http_client: None,
            websocket_client: None,
            cache_dir: None,
            config,
            extended_context: false,
            credentials: Arc::new(FileCredentialStore::new(root.join("auth.json"))),
        })
        .await
        .unwrap(),
    );
    axo_ai::testing::serve_scripted(&models, api.clone());

    let user_cfg = UserConfig {
        layer: ConfigLayer {
            origin: "user".into(),
            settings: Some(settings_json),
            ..Default::default()
        },
        context_files: Vec::new(),
    };
    let store = Arc::new(JsonlStore::new(root.join("sessions")));
    let axo = Axo::builder(models, store)
        .config(Arc::new(MemoryConfigSource(user_cfg)))
        .cache_dir(root.join("cache"))
        .supervision(Supervision::ProcessGroup)
        .build();
    (Arc::new(axo), api)
}

pub fn session_opts(cwd: &Path) -> SessionOptions {
    std::fs::create_dir_all(cwd).unwrap();
    SessionOptions {
        cwd: cwd.to_path_buf(),
        model: Some("test/m".into()),
        ..Default::default()
    }
}

pub fn tool_result_text(req: &axo_ai::RecordedRequest, call_id: &str) -> String {
    for msg in req.transcript.iter() {
        if let Message::ToolResult(tr) = msg
            && tr.tool_call_id == call_id
        {
            return tr
                .content
                .iter()
                .filter_map(|b| match b {
                    UserBlock::Text { text } => Some(text.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("\n");
        }
    }
    panic!("missing tool result for {call_id}");
}

pub fn tool_result_has_image(req: &axo_ai::RecordedRequest, call_id: &str) -> bool {
    for msg in req.transcript.iter() {
        if let Message::ToolResult(tr) = msg
            && tr.tool_call_id == call_id
        {
            return tr
                .content
                .iter()
                .any(|b| matches!(b, UserBlock::Image { .. }));
        }
    }
    false
}

pub fn last_user_message(req: &axo_ai::RecordedRequest) -> &[UserBlock] {
    for msg in req.transcript.iter().rev() {
        if let Message::User(u) = msg {
            return &u.content;
        }
    }
    panic!("missing user message");
}
