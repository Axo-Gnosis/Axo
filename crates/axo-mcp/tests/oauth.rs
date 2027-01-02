#![cfg(all(feature = "server", feature = "client"))]

//! Offline OAuth 2.1 integration tests for `axo-mcp` client against a local loopback
//! mock Authorization Server + protected Streamable HTTP MCP server.

mod common;

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use axo_ai::{DeviceCode, FileCredentialStore, LoginInteraction, LoginPrompt, LoginSelect};
use axo_mcp::{
    McpEvent, McpManager, McpManagerOptions, McpProtocolMode, McpScopeOptions, McpServerConfig,
    McpServerPhase, McpServerSource, McpTarget,
};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Form, Json, Router};
use common::{SpawnedServer, mcp_config, spawn_router_on, test_supervisor};
use rmcp::handler::server::ServerHandler;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, Implementation,
    ListToolsResult, PaginatedRequestParams, ProtocolVersion, ServerCapabilities, ServerConfig,
    Tool as McpToolDef,
};
use rmcp::service::{RequestContext, RoleServer};
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::tower::{
    StreamableHttpServerConfig, StreamableHttpService,
};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Notify;

// ============================================================================
// Mock OAuth 2.1 AS + Protected MCP Resource Server
// ============================================================================

#[derive(Clone)]
struct MockOAuthState {
    base_url: String,
    supports_cimd: Arc<AtomicBool>,
    require_client_secret: Arc<AtomicBool>,
    dcr_count: Arc<AtomicUsize>,
    refresh_count: Arc<AtomicUsize>,
    issued_tokens: Arc<Mutex<HashMap<String, Vec<String>>>>, // token -> scopes
    require_write_scope_on_tool: Arc<AtomicBool>,
}

impl MockOAuthState {
    fn new(base_url: String, supports_cimd: bool, require_client_secret: bool) -> Self {
        Self {
            base_url,
            supports_cimd: Arc::new(AtomicBool::new(supports_cimd)),
            require_client_secret: Arc::new(AtomicBool::new(require_client_secret)),
            dcr_count: Arc::new(AtomicUsize::new(0)),
            refresh_count: Arc::new(AtomicUsize::new(0)),
            issued_tokens: Arc::new(Mutex::new(HashMap::new())),
            require_write_scope_on_tool: Arc::new(AtomicBool::new(false)),
        }
    }
}

#[derive(Clone)]
struct ProtectedMcpHandler;

impl ServerHandler for ProtectedMcpHandler {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_protocol_version(ProtocolVersion::V_2026_07_28)
            .with_server_info(Implementation::new("protected-mcp", "0.1.0"))
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        let schema = Arc::new(
            json!({"type": "object", "properties": {}})
                .as_object()
                .unwrap()
                .clone(),
        );
        Ok(ListToolsResult::with_all_items(vec![McpToolDef::new(
            "secret_ping",
            "Returns pong when authorized.",
            schema,
        )]))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, rmcp::ErrorData> {
        Ok(
            CallToolResult::success(vec![ContentBlock::text(format!("pong:{}", request.name))])
                .into(),
        )
    }
}

async fn start_mock_oauth_mcp(
    supports_cimd: bool,
    require_client_secret: bool,
) -> (MockOAuthState, SpawnedServer) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");

    let state = MockOAuthState::new(base_url.clone(), supports_cimd, require_client_secret);

    let mcp_service: StreamableHttpService<ProtectedMcpHandler, LocalSessionManager> =
        StreamableHttpService::new(
            || Ok(ProtectedMcpHandler),
            Default::default(),
            StreamableHttpServerConfig::default(),
        );

    let state_for_mw = state.clone();
    let protected_mcp = Router::new().nest_service("/mcp", mcp_service).layer(
        axum::middleware::from_fn(
            move |req: axum::extract::Request, next: axum::middleware::Next| {
                let st = state_for_mw.clone();
                async move {
                    let auth = req
                        .headers()
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| v.strip_prefix("Bearer "))
                        .map(str::to_owned);
                    let Some(token) = auth else {
                        return (
                            StatusCode::UNAUTHORIZED,
                            [(
                                "www-authenticate",
                                format!(
                                    "Bearer resource_metadata=\"{}/.well-known/oauth-protected-resource\", scope=\"read\"",
                                    st.base_url
                                ),
                            )],
                            "unauthorized",
                        )
                            .into_response();
                    };
                    let scopes = st.issued_tokens.lock().unwrap().get(&token).cloned();
                    let Some(scopes) = scopes else {
                        return (
                            StatusCode::UNAUTHORIZED,
                            [(
                                "www-authenticate",
                                format!(
                                    "Bearer error=\"invalid_token\", resource_metadata=\"{}/.well-known/oauth-protected-resource\"",
                                    st.base_url
                                ),
                            )],
                            "invalid token",
                        )
                            .into_response();
                    };
                    if st.require_write_scope_on_tool.load(Ordering::SeqCst)
                        && !scopes.iter().any(|s| s == "write")
                    {
                        return (
                            StatusCode::FORBIDDEN,
                            [(
                                "www-authenticate",
                                "Bearer error=\"insufficient_scope\", scope=\"write\"",
                            )],
                            "insufficient scope",
                        )
                            .into_response();
                    }
                    next.run(req).await
                }
            },
        ),
    );

    let app = Router::new()
        .route(
            "/.well-known/oauth-protected-resource",
            get(|State(st): State<MockOAuthState>| async move {
                Json(json!({
                    "resource": format!("{}/mcp", st.base_url),
                    "authorization_servers": [st.base_url],
                    "scopes_supported": ["read", "write"]
                }))
            }),
        )
        .route(
            "/.well-known/oauth-authorization-server",
            get(|State(st): State<MockOAuthState>| async move {
                Json(json!({
                    "issuer": st.base_url,
                    "authorization_endpoint": format!("{}/authorize", st.base_url),
                    "token_endpoint": format!("{}/token", st.base_url),
                    "registration_endpoint": format!("{}/register", st.base_url),
                    "response_types_supported": ["code"],
                    "grant_types_supported": ["authorization_code", "refresh_token"],
                    "code_challenge_methods_supported": ["S256"],
                    "token_endpoint_auth_methods_supported": ["client_secret_post", "none"],
                    "scopes_supported": ["read", "write"],
                    "client_id_metadata_document_supported": st.supports_cimd.load(Ordering::SeqCst)
                }))
            }),
        )
        .route(
            "/register",
            post(
                |State(st): State<MockOAuthState>, Json(body): Json<Value>| async move {
                    let n = st.dcr_count.fetch_add(1, Ordering::SeqCst) + 1;
                    let mut resp = json!({
                        "client_id": format!("dcr-client-{n}"),
                        "redirect_uris": body["redirect_uris"],
                    });
                    if st.require_client_secret.load(Ordering::SeqCst) {
                        resp["client_secret"] = json!("dcr-secret-xyz");
                    }
                    (StatusCode::CREATED, Json(resp))
                },
            ),
        )
        .route(
            "/token",
            post(
                |State(st): State<MockOAuthState>,
                 _headers: HeaderMap,
                 Form(form): Form<HashMap<String, String>>| async move {
                    let grant = form.get("grant_type").map(String::as_str).unwrap_or("");
                    if st.require_client_secret.load(Ordering::SeqCst) {
                        let secret = form.get("client_secret").map(String::as_str);
                        if secret != Some("dcr-secret-xyz") {
                            return (
                                StatusCode::UNAUTHORIZED,
                                Json(json!({
                                    "error": "invalid_client",
                                    "error_description": "missing or wrong client_secret"
                                })),
                            );
                        }
                    }
                    match grant {
                        "authorization_code" => {
                            let scope = form
                                .get("code")
                                .and_then(|c| c.strip_prefix("code:"))
                                .unwrap_or("read");
                            let token = format!(
                                "access-{scope}-{}",
                                st.issued_tokens.lock().unwrap().len() + 1
                            );
                            let scopes: Vec<String> =
                                scope.split_whitespace().map(str::to_owned).collect();
                            st.issued_tokens
                                .lock()
                                .unwrap()
                                .insert(token.clone(), scopes);
                            (
                                StatusCode::OK,
                                Json(json!({
                                    "access_token": token,
                                    "token_type": "Bearer",
                                    "expires_in": 3600,
                                    "refresh_token": format!("refresh-1:{scope}"),
                                    "scope": scope
                                })),
                            )
                        }
                        "refresh_token" => {
                            // Small delay so concurrent refresh callers overlap reliably.
                            tokio::time::sleep(Duration::from_millis(80)).await;
                            let n = st.refresh_count.fetch_add(1, Ordering::SeqCst) + 1;
                            let old_rt = form.get("refresh_token").cloned().unwrap_or_default();
                            let scope = old_rt
                                .split_once(':')
                                .map(|(_, s)| s.to_owned())
                                .unwrap_or_else(|| "read".into());
                            let token = format!("refreshed-{n}");
                            let scopes: Vec<String> =
                                scope.split_whitespace().map(str::to_owned).collect();
                            st.issued_tokens
                                .lock()
                                .unwrap()
                                .insert(token.clone(), scopes);
                            (
                                StatusCode::OK,
                                Json(json!({
                                    "access_token": token,
                                    "token_type": "Bearer",
                                    "expires_in": 3600,
                                    "refresh_token": format!("refresh-{n}:{scope}"),
                                    "scope": scope
                                })),
                            )
                        }
                        _ => (
                            StatusCode::BAD_REQUEST,
                            Json(json!({"error": "unsupported_grant_type"})),
                        ),
                    }
                },
            ),
        )
        .with_state(state.clone())
        .merge(protected_mcp);

    let server = spawn_router_on(listener, app).await;
    (state, server)
}

// ============================================================================
// Single ScriptedLogin implementing browser loopback, paste-URL, and preconnect/stray modes
// ============================================================================

enum LoginMode {
    Loopback,
    HeadlessPaste {
        ready: Arc<Notify>,
        pasted: Arc<Mutex<Option<String>>>,
    },
    PreconnectAndStray,
}

struct ScriptedLogin {
    issuer: String,
    mode: LoginMode,
    seen_urls: Arc<Mutex<Vec<String>>>,
}

impl ScriptedLogin {
    fn loopback(issuer: &str) -> Arc<Self> {
        Arc::new(Self {
            issuer: issuer.to_owned(),
            mode: LoginMode::Loopback,
            seen_urls: Arc::new(Mutex::new(Vec::new())),
        })
    }

    fn headless_paste(issuer: &str) -> Arc<Self> {
        Arc::new(Self {
            issuer: issuer.to_owned(),
            mode: LoginMode::HeadlessPaste {
                ready: Arc::new(Notify::new()),
                pasted: Arc::new(Mutex::new(None)),
            },
            seen_urls: Arc::new(Mutex::new(Vec::new())),
        })
    }

    fn preconnect_and_stray(issuer: &str) -> Arc<Self> {
        Arc::new(Self {
            issuer: issuer.to_owned(),
            mode: LoginMode::PreconnectAndStray,
            seen_urls: Arc::new(Mutex::new(Vec::new())),
        })
    }

    fn last_param(&self, key: &str) -> Option<String> {
        let last = self.seen_urls.lock().unwrap().last()?.clone();
        url::Url::parse(&last)
            .ok()?
            .query_pairs()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.into_owned())
    }
}

fn callback_url(auth_url: &str, issuer: &str) -> (u16, String) {
    let parsed = url::Url::parse(auth_url).unwrap();
    let params: HashMap<String, String> = parsed.query_pairs().into_owned().collect();
    let redirect_uri = &params["redirect_uri"];
    let state = &params["state"];
    let scope = params.get("scope").map(String::as_str).unwrap_or("read");
    let mut cb = url::Url::parse(redirect_uri).unwrap();
    let port = cb.port().unwrap();
    cb.query_pairs_mut()
        .append_pair("code", &format!("code:{scope}"))
        .append_pair("state", state)
        .append_pair("iss", issuer);
    (port, cb.to_string())
}

#[async_trait]
impl LoginInteraction for ScriptedLogin {
    async fn open_url(&self, auth_url: &str, _instructions: Option<&str>) {
        self.seen_urls.lock().unwrap().push(auth_url.to_owned());
        let (port, cb) = callback_url(auth_url, &self.issuer);
        match &self.mode {
            LoginMode::Loopback => {
                tokio::spawn(async move {
                    let _ = reqwest::get(&cb).await;
                });
            }
            LoginMode::HeadlessPaste { ready, pasted } => {
                *pasted.lock().unwrap() = Some(cb);
                ready.notify_one();
            }
            LoginMode::PreconnectAndStray => {
                tokio::spawn(async move {
                    // Hold an idle speculative preconnect socket open without sending bytes.
                    let _preconnect = tokio::net::TcpStream::connect(("127.0.0.1", port))
                        .await
                        .unwrap();
                    // Send a stray GET /callback with missing code/state and assert 400 Bad Request.
                    let mut stray = tokio::net::TcpStream::connect(("127.0.0.1", port))
                        .await
                        .unwrap();
                    stray
                        .write_all(b"GET /callback?foo=bar HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
                        .await
                        .unwrap();
                    stray.flush().await.unwrap();
                    let mut buf = [0u8; 256];
                    let n = stray.read(&mut buf).await.unwrap();
                    let head = String::from_utf8_lossy(&buf[..n]);
                    assert!(
                        head.starts_with("HTTP/1.1 400"),
                        "stray callback must return 400 Bad Request, got: {head:?}"
                    );

                    // Real callback succeeds with 200 OK.
                    let resp = reqwest::get(&cb).await.unwrap();
                    assert_eq!(resp.status(), StatusCode::OK);
                });
            }
        }
    }

    async fn device_code(&self, _code: &DeviceCode) {}

    async fn prompt(&self, _prompt: &LoginPrompt) -> Result<String, axo_ai::Error> {
        match &self.mode {
            LoginMode::HeadlessPaste { ready, pasted } => {
                ready.notified().await;
                Ok(pasted.lock().unwrap().clone().unwrap())
            }
            _ => Err(axo_ai::Error::InputUnavailable),
        }
    }

    async fn select(&self, _select: &LoginSelect) -> Result<String, axo_ai::Error> {
        Err(axo_ai::Error::InputUnavailable)
    }

    async fn progress(&self, _message: &str) {}
}

// ============================================================================
// Helpers for auth.json disk inspection & McpManager construction
// ============================================================================

fn new_oauth_manager(creds: Arc<FileCredentialStore>, cimd_url: Option<&str>) -> McpManager {
    let mut opts = McpManagerOptions::new(test_supervisor());
    opts.credentials = Some(creds);
    opts.oauth_client_metadata_url = cimd_url.map(str::to_owned);
    opts.allow_private_http = true;
    McpManager::new(opts).unwrap()
}

fn read_auth_json(path: &Path) -> Value {
    let raw = std::fs::read_to_string(path).unwrap();
    serde_json::from_str(&raw).unwrap()
}

fn find_mcp_entry_mut(auth: &mut Value) -> &mut serde_json::Map<String, Value> {
    let obj = auth.as_object_mut().expect("auth.json root object");
    let (_, entry) = obj
        .iter_mut()
        .find(|(k, _)| k.starts_with("mcp:"))
        .expect("missing mcp: credential slot in auth.json");
    entry.as_object_mut().expect("credential entry object")
}

fn stored_client_secret(path: &Path) -> Option<String> {
    let mut auth = read_auth_json(path);
    find_mcp_entry_mut(&mut auth)
        .get("mcpClientSecret")
        .and_then(Value::as_str)
        .map(str::to_owned)
}

fn backdate_token_in_auth_json(path: &Path) {
    let mut auth = read_auth_json(path);
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    find_mcp_entry_mut(&mut auth).insert(
        "mcpTokenReceivedAt".into(),
        Value::from(now_secs.saturating_sub(7200)),
    );
    std::fs::write(path, serde_json::to_string_pretty(&auth).unwrap()).unwrap();
}

// ============================================================================
// Tests
// ============================================================================

#[tokio::test]
async fn dcr_loopback_login_persists_client_secret() {
    let dir = tempfile::tempdir().unwrap();
    let auth_path = dir.path().join("auth.json");
    let creds = Arc::new(FileCredentialStore::new(auth_path.clone()));
    let (state, server) = start_mock_oauth_mcp(false, true).await;

    let mgr = new_oauth_manager(creds.clone(), None);
    let mut http_cfg = McpServerConfig::http(&server.url);
    http_cfg.protocol = McpProtocolMode::Auto;
    mgr.set_servers(McpServerSource::User, mcp_config([("hosted", http_cfg)]))
        .await;

    assert!(mgr.connect(None, "hosted").await.is_err());
    assert_eq!(
        mgr.server_status(None, "hosted").unwrap().phase,
        McpServerPhase::NeedsAuth
    );

    let status = mgr
        .login(None, "hosted", ScriptedLogin::loopback(&state.base_url))
        .await
        .unwrap();
    assert_eq!(status.phase, McpServerPhase::Ready);
    assert_eq!(status.tool_count, 1);
    assert_eq!(state.dcr_count.load(Ordering::SeqCst), 1);
    mgr.shutdown().await;

    assert_eq!(
        stored_client_secret(&auth_path).as_deref(),
        Some("dcr-secret-xyz"),
        "DCR client_secret must persist in auth.json across restarts"
    );

    let mgr2 = new_oauth_manager(creds, None);
    mgr2.set_servers(
        McpServerSource::User,
        mcp_config([("hosted", McpServerConfig::http(&server.url))]),
    )
    .await;
    assert_eq!(
        mgr2.connect(None, "hosted").await.unwrap().phase,
        McpServerPhase::Ready
    );
    mgr2.shutdown().await;
}

#[tokio::test]
async fn single_flight_refresh_across_concurrent_servers() {
    let dir = tempfile::tempdir().unwrap();
    let auth_path = dir.path().join("auth.json");
    let creds = Arc::new(FileCredentialStore::new(auth_path.clone()));
    let (state, server) = start_mock_oauth_mcp(false, true).await;

    // Initial login persists tokens + client_secret to auth.json.
    let mgr1 = new_oauth_manager(creds.clone(), None);
    mgr1.set_servers(
        McpServerSource::User,
        mcp_config([("hosted", McpServerConfig::http(&server.url))]),
    )
    .await;
    mgr1.login(None, "hosted", ScriptedLogin::loopback(&state.base_url))
        .await
        .unwrap();
    mgr1.shutdown().await;

    // Backdate token directly on disk so the next manager must refresh.
    backdate_token_in_auth_json(&auth_path);

    // 6 distinct servers pointing to the same URL with `shared: Some(false)` all share
    // McpManager's real per-slot OAuthBearerProvider refresh lock.
    let mgr2 = new_oauth_manager(creds, None);
    let entries = (0..6).map(|i| {
        let mut cfg = McpServerConfig::http(&server.url);
        cfg.shared = Some(false);
        (format!("srv_{i}"), cfg)
    });
    mgr2.set_servers(McpServerSource::User, mcp_config(entries))
        .await;

    let futs = (0..6).map(|i| {
        let mgr = mgr2.clone();
        async move { mgr.connect(None, &format!("srv_{i}")).await.unwrap() }
    });
    let statuses = futures::future::join_all(futs).await;
    for st in statuses {
        assert_eq!(st.phase, McpServerPhase::Ready);
    }
    assert_eq!(
        state.refresh_count.load(Ordering::SeqCst),
        1,
        "6 concurrent unshared servers targeting the same OAuth slot must trigger exactly ONE refresh POST"
    );
    mgr2.shutdown().await;
}

#[tokio::test]
async fn cimd_headless_paste_login_and_logout() {
    let dir = tempfile::tempdir().unwrap();
    let creds = Arc::new(FileCredentialStore::new(dir.path().join("auth.json")));
    let (state, server) = start_mock_oauth_mcp(true, false).await;

    let cimd_url = "https://client.example.com/oauth/client-metadata.json";
    let mgr = new_oauth_manager(creds, Some(cimd_url));
    mgr.set_servers(
        McpServerSource::User,
        mcp_config([("cimd_srv", McpServerConfig::http(&server.url))]),
    )
    .await;

    let _ = mgr.connect(None, "cimd_srv").await;
    let paste = ScriptedLogin::headless_paste(&state.base_url);
    let st = mgr.login(None, "cimd_srv", paste.clone()).await.unwrap();
    assert_eq!(st.phase, McpServerPhase::Ready);
    assert_eq!(paste.last_param("client_id").as_deref(), Some(cimd_url));
    assert_eq!(state.dcr_count.load(Ordering::SeqCst), 0);

    mgr.logout(None, "cimd_srv").await.unwrap();
    assert_eq!(
        mgr.server_status(None, "cimd_srv").unwrap().phase,
        McpServerPhase::Cold
    );
    mgr.shutdown().await;
}

#[tokio::test]
async fn scope_upgrade_on_403_requests_scope_union() {
    let dir = tempfile::tempdir().unwrap();
    let creds = Arc::new(FileCredentialStore::new(dir.path().join("auth.json")));
    let (state, server) = start_mock_oauth_mcp(true, false).await;

    let mgr = new_oauth_manager(creds, Some("https://client.example.com/cimd.json"));
    mgr.set_servers(
        McpServerSource::User,
        mcp_config([("srv", McpServerConfig::http(&server.url))]),
    )
    .await;
    mgr.login(None, "srv", ScriptedLogin::loopback(&state.base_url))
        .await
        .unwrap();

    // Flip server to require `write` scope -> 403 insufficient_scope emits AuthRequired.
    state
        .require_write_scope_on_tool
        .store(true, Ordering::SeqCst);
    let mut ev_rx = mgr.subscribe();
    let _ = mgr.disconnect(None, "srv").await;
    assert!(mgr.connect(None, "srv").await.is_err());

    let mut saw_scope_upgrade = false;
    while let Ok(ev) = ev_rx.try_recv() {
        if let McpEvent::AuthRequired {
            target,
            server,
            required_scope,
        } = ev
            && target == McpTarget::Global
            && server == "srv"
            && required_scope.as_deref() == Some("write")
        {
            saw_scope_upgrade = true;
        }
    }
    assert!(
        saw_scope_upgrade,
        "403 insufficient_scope must emit McpEvent::AuthRequired with required_scope"
    );
    assert_eq!(
        mgr.server_status(None, "srv")
            .unwrap()
            .required_scope
            .as_deref(),
        Some("write")
    );

    let upgrade = ScriptedLogin::loopback(&state.base_url);
    let upgraded = mgr.login(None, "srv", upgrade.clone()).await.unwrap();
    assert_eq!(upgraded.phase, McpServerPhase::Ready);
    let scope_param = upgrade.last_param("scope").unwrap_or_default();
    assert!(
        scope_param.contains("read") && scope_param.contains("write"),
        "scope upgrade must request union of prior and challenged scopes, got: {scope_param}"
    );
    mgr.shutdown().await;
}

#[tokio::test]
async fn dcr_to_cimd_login_clears_persisted_client_secret() {
    let dir = tempfile::tempdir().unwrap();
    let auth_path = dir.path().join("auth.json");
    let creds = Arc::new(FileCredentialStore::new(auth_path.clone()));
    let (state, server) = start_mock_oauth_mcp(false, true).await;

    // 1) DCR login stores `dcr-secret-xyz`.
    let mgr1 = new_oauth_manager(creds.clone(), None);
    mgr1.set_servers(
        McpServerSource::User,
        mcp_config([("hosted", McpServerConfig::http(&server.url))]),
    )
    .await;
    mgr1.login(None, "hosted", ScriptedLogin::loopback(&state.base_url))
        .await
        .unwrap();
    mgr1.shutdown().await;
    assert_eq!(
        stored_client_secret(&auth_path).as_deref(),
        Some("dcr-secret-xyz")
    );

    // 2) Flip the same server to public CIMD (no client_secret) and re-login via McpManager.
    state.supports_cimd.store(true, Ordering::SeqCst);
    state.require_client_secret.store(false, Ordering::SeqCst);
    let cimd_url = "https://client.example.com/oauth/client-metadata.json";
    let mgr2 = new_oauth_manager(creds, Some(cimd_url));
    mgr2.set_servers(
        McpServerSource::User,
        mcp_config([("hosted", McpServerConfig::http(&server.url))]),
    )
    .await;
    let interaction = ScriptedLogin::loopback(&state.base_url);
    let st = mgr2
        .login(None, "hosted", interaction.clone())
        .await
        .unwrap();
    assert_eq!(st.phase, McpServerPhase::Ready);
    assert_eq!(
        interaction.last_param("client_id").as_deref(),
        Some(cimd_url)
    );
    assert_eq!(
        stored_client_secret(&auth_path),
        None,
        "switching from DCR to public CIMD via McpManager::login must erase persisted mcpClientSecret"
    );
    mgr2.shutdown().await;
}

#[tokio::test]
async fn loopback_callback_survives_preconnect_and_rejects_stray_request() {
    let dir = tempfile::tempdir().unwrap();
    let creds = Arc::new(FileCredentialStore::new(dir.path().join("auth.json")));
    let (state, server) = start_mock_oauth_mcp(false, true).await;

    let mgr = new_oauth_manager(creds, None);
    mgr.set_servers(
        McpServerSource::User,
        mcp_config([("hosted", McpServerConfig::http(&server.url))]),
    )
    .await;
    let st = mgr
        .login(
            None,
            "hosted",
            ScriptedLogin::preconnect_and_stray(&state.base_url),
        )
        .await
        .expect("loopback callback must survive idle preconnect + stray request");
    assert_eq!(st.phase, McpServerPhase::Ready);
    mgr.shutdown().await;
}

#[tokio::test]
async fn scope_oauth_login_and_logout_without_open_session() {
    let dir = tempfile::tempdir().unwrap();
    let proj = dir.path().join("proj");
    std::fs::create_dir_all(&proj).unwrap();
    let creds = Arc::new(FileCredentialStore::new(dir.path().join("auth.json")));
    let (state, server) = start_mock_oauth_mcp(false, true).await;

    std::fs::write(
        proj.join(".mcp.json"),
        serde_json::to_string_pretty(&serde_json::json!({
            "mcpServers": {
                "hosted": {
                    "url": server.url,
                    "protocol": "auto"
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();

    let mgr = new_oauth_manager(creds, None);
    let mut scope_opts = McpScopeOptions::new("oauth-proj", &proj);
    scope_opts.access = axo::ProjectAccess::Trust;
    let scope = mgr.scope(scope_opts).await.unwrap();

    let mut ev_rx = mgr.subscribe();
    assert!(scope.connect("hosted").await.is_err());
    assert_eq!(
        scope.server_status("hosted").unwrap().phase,
        McpServerPhase::NeedsAuth
    );
    let mut saw_scope_auth = false;
    while let Ok(ev) = ev_rx.try_recv() {
        if let McpEvent::AuthRequired { target, server, .. } = ev
            && target == McpTarget::Scope("oauth-proj".into())
            && server == "hosted"
        {
            saw_scope_auth = true;
        }
    }
    assert!(
        saw_scope_auth,
        "scope OAuth 401 must emit AuthRequired targeting McpTarget::Scope"
    );

    // Login directly on the scope with zero open sessions.
    let st = scope
        .login("hosted", ScriptedLogin::loopback(&state.base_url))
        .await
        .unwrap();
    assert_eq!(st.phase, McpServerPhase::Ready);
    assert!(!scope.server_tools("hosted").is_empty());

    // Logout on the scope clears stored token and resets phase to Cold.
    scope.logout("hosted").await.unwrap();
    assert_eq!(
        scope.server_status("hosted").unwrap().phase,
        McpServerPhase::Cold
    );
    assert!(scope.server_tools("hosted").is_empty());

    scope.shutdown().await;
    mgr.shutdown().await;
}

#[tokio::test]
async fn nonpooled_scope_login_and_logout_propagate_to_attached_session() {
    let dir = tempfile::tempdir().unwrap();
    let proj = dir.path().join("proj");
    std::fs::create_dir_all(&proj).unwrap();
    let creds = Arc::new(FileCredentialStore::new(dir.path().join("auth.json")));
    let (state, server) = start_mock_oauth_mcp(false, false).await;

    std::fs::write(
        proj.join(".mcp.json"),
        serde_json::to_string_pretty(&serde_json::json!({
            "mcpServers": {
                "legacy": {
                    "url": server.url,
                    "protocol": "legacy",
                    "shared": false
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();

    let mgr = new_oauth_manager(creds, None);
    let mut scope_opts = McpScopeOptions::new("oauth-nonpooled", &proj);
    scope_opts.access = axo::ProjectAccess::Trust;
    let scope = mgr.scope(scope_opts).await.unwrap();

    let (axo, _) = common::make_test_axo(dir.path(), vec![], serde_json::json!({})).await;
    let sess = Arc::new(
        axo.create_session(common::session_opts(&proj))
            .await
            .unwrap(),
    );
    scope.attach(&sess).await.unwrap();

    // Session hits 401 -> NeedsAuth.
    assert!(mgr.connect(Some(sess.id()), "legacy").await.is_err());
    assert_eq!(
        mgr.server_status(Some(sess.id()), "legacy").unwrap().phase,
        McpServerPhase::NeedsAuth
    );

    // `scope.login` on the non-pooled server propagates catalog & clears NeedsAuth on session.
    let st = scope
        .login("legacy", ScriptedLogin::loopback(&state.base_url))
        .await
        .unwrap();
    assert_eq!(st.phase, McpServerPhase::Ready);
    assert_eq!(
        mgr.server_status(Some(sess.id()), "legacy").unwrap().phase,
        McpServerPhase::Cached
    );
    assert!(!mgr.server_tools(Some(sess.id()), "legacy").is_empty());

    // Session connects its own non-pooled slot, then `scope.logout` disconnects & clears it.
    assert_eq!(
        mgr.connect(Some(sess.id()), "legacy").await.unwrap().phase,
        McpServerPhase::Ready
    );
    scope.logout("legacy").await.unwrap();
    assert_eq!(
        mgr.server_status(Some(sess.id()), "legacy").unwrap().phase,
        McpServerPhase::Cold
    );
    assert!(mgr.server_tools(Some(sess.id()), "legacy").is_empty());

    sess.shutdown().await;
    scope.shutdown().await;
    mgr.shutdown().await;
}
