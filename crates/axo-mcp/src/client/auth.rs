//! OAuth 2.1 integration for remote Streamable HTTP MCP servers (`rmcp::transport::auth`
//! wired to `axo_ai::CredentialStore` and `axo_ai::LoginInteraction`).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use axo_ai::{Credential, CredentialStore as AxoCredentialStore, LoginInteraction, LoginPrompt};
use oauth2::TokenResponse;
use rmcp::transport::auth::{
    AuthError, AuthorizationManager, AuthorizationRequest, AuthorizationSession,
    CredentialStore as RmcpCredentialStore, OAuthClientConfig, OAuthTokenResponse,
    StoredCredentials,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::Error;

use super::config::{McpOAuthConfig, auth_slot_key, expand_env_vars};

const REFRESH_MARGIN_SECS: u64 = 60;
const OAUTH_LOGIN_TIMEOUT: Duration = Duration::from_secs(300);
const CALLBACK_SOCKET_READ_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_CONCURRENT_CALLBACK_SOCKETS: usize = 64;
const MAX_CALLBACK_HEADER_BYTES: usize = 16 * 1024;

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct McpCredentialExtra {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    mcp_client_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    mcp_client_secret: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    mcp_issuer: Option<String>,
    #[serde(default)]
    mcp_granted_scopes: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    mcp_token_received_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    mcp_token_response: Option<OAuthTokenResponse>,
}

/// Explicit state of an in-memory `client_secret` override so switching from confidential DCR
/// to a public CIMD or secret-less pre-registered client clears any persisted secret instead of
/// resurrecting it on `save()`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
enum ClientSecretState {
    #[default]
    Unchanged,
    Clear,
    Set(String),
}

/// Adapts `Arc<dyn axo_ai::CredentialStore>` to `rmcp::transport::auth::CredentialStore`
/// while persisting `client_secret` across restarts and avoiding `FileCredentialStore`
/// `auth.json.lock` deadlocks during refresh.
#[derive(Clone)]
pub(crate) struct McpCredentialStore {
    store: Arc<dyn AxoCredentialStore>,
    slot: String,
    client_secret: Arc<Mutex<ClientSecretState>>,
}

impl McpCredentialStore {
    pub(crate) fn new(store: Arc<dyn AxoCredentialStore>, canonical_url: &str) -> Self {
        Self {
            store,
            slot: auth_slot_key(canonical_url),
            client_secret: Arc::new(Mutex::new(ClientSecretState::Unchanged)),
        }
    }

    pub(crate) fn set_client_secret(&self, secret: Option<String>) {
        let next = match secret {
            Some(s) if !s.is_empty() => ClientSecretState::Set(s),
            _ => ClientSecretState::Clear,
        };
        *self
            .client_secret
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = next;
    }

    fn cache_disk_secret_if_unchanged(&self, secret: Option<&str>) {
        let Some(sec) = secret.filter(|s| !s.is_empty()) else {
            return;
        };
        let mut guard = self
            .client_secret
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if *guard == ClientSecretState::Unchanged {
            *guard = ClientSecretState::Set(sec.to_owned());
        }
    }

    #[cfg(test)]
    async fn load_client_secret(&self) -> Option<String> {
        match self
            .client_secret
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
        {
            ClientSecretState::Set(cached) => return Some(cached),
            ClientSecretState::Clear => return None,
            ClientSecretState::Unchanged => {}
        }
        let Ok(Some(Credential::Oauth { extra, .. })) = self.store.get(&self.slot).await else {
            return None;
        };
        let secret = serde_json::from_value::<McpCredentialExtra>(Value::Object(extra))
            .ok()
            .and_then(|e| e.mcp_client_secret)
            .filter(|s| !s.is_empty());
        self.cache_disk_secret_if_unchanged(secret.as_deref());
        secret
    }
}

#[async_trait]
impl RmcpCredentialStore for McpCredentialStore {
    async fn load(&self) -> Result<Option<StoredCredentials>, AuthError> {
        let cred = self
            .store
            .get(&self.slot)
            .await
            .map_err(|err| AuthError::CredentialStoreError(err.to_string()))?;
        let Some(Credential::Oauth { extra, .. }) = cred else {
            return Ok(None);
        };
        let parsed: McpCredentialExtra =
            serde_json::from_value(Value::Object(extra)).unwrap_or_default();
        let Some(client_id) = parsed.mcp_client_id.filter(|s| !s.is_empty()) else {
            return Ok(None);
        };
        self.cache_disk_secret_if_unchanged(parsed.mcp_client_secret.as_deref());
        let stored = StoredCredentials::new(
            client_id,
            parsed.mcp_token_response,
            parsed.mcp_granted_scopes,
            parsed.mcp_token_received_at,
        )
        .with_issuer(parsed.mcp_issuer);
        Ok(Some(stored))
    }

    async fn save(&self, credentials: StoredCredentials) -> Result<(), AuthError> {
        let state = self
            .client_secret
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let secret = match state {
            ClientSecretState::Set(s) => Some(s),
            ClientSecretState::Clear => None,
            ClientSecretState::Unchanged => match self.store.get(&self.slot).await {
                Ok(Some(Credential::Oauth { extra, .. })) => {
                    serde_json::from_value::<McpCredentialExtra>(Value::Object(extra))
                        .ok()
                        .and_then(|e| e.mcp_client_secret)
                        .filter(|s| !s.is_empty())
                }
                Ok(_) => None,
                Err(err) => return Err(AuthError::CredentialStoreError(err.to_string())),
            },
        };

        let access = credentials
            .token_response
            .as_ref()
            .map(|t| t.access_token().secret().clone())
            .unwrap_or_default();
        let refresh = credentials
            .token_response
            .as_ref()
            .and_then(|t| t.refresh_token().map(|r| r.secret().clone()))
            .unwrap_or_default();
        let expires = match (
            credentials.token_received_at,
            credentials
                .token_response
                .as_ref()
                .and_then(|t| t.expires_in()),
        ) {
            (Some(recv), Some(dur)) => {
                let exp_secs =
                    i64::try_from(recv.saturating_add(dur.as_secs())).unwrap_or(i64::MAX);
                exp_secs.saturating_mul(1000)
            }
            _ => 0,
        };

        let extra_struct = McpCredentialExtra {
            mcp_client_id: Some(credentials.client_id),
            mcp_client_secret: secret,
            mcp_issuer: credentials.issuer,
            mcp_granted_scopes: credentials.granted_scopes,
            mcp_token_received_at: credentials.token_received_at,
            mcp_token_response: credentials.token_response,
        };
        let extra = match serde_json::to_value(extra_struct)
            .map_err(|e| AuthError::CredentialStoreError(e.to_string()))?
        {
            Value::Object(map) => map,
            _ => {
                return Err(AuthError::CredentialStoreError(
                    "failed to serialize MCP credential extra as JSON object".into(),
                ));
            }
        };

        let cred = Credential::Oauth {
            access,
            refresh,
            expires,
            headers: BTreeMap::new(),
            base_url: None,
            extra,
        };
        self.store
            .set(&self.slot, cred)
            .await
            .map_err(|err| AuthError::CredentialStoreError(err.to_string()))
    }

    async fn clear(&self) -> Result<(), AuthError> {
        self.set_client_secret(None);
        self.store
            .remove(&self.slot)
            .await
            .map_err(|err| AuthError::CredentialStoreError(err.to_string()))
    }
}

async fn new_auth_manager(
    canonical_url: &str,
    allow_private_http: bool,
    cred_store: McpCredentialStore,
) -> Result<AuthorizationManager, AuthError> {
    let mut mgr = if allow_private_http {
        AuthorizationManager::new_allowing_private_addresses(canonical_url).await?
    } else {
        AuthorizationManager::new(canonical_url).await?
    };
    mgr.set_credential_store(cred_store);
    Ok(mgr)
}

/// Re-applies persisted `client_id`, `granted_scopes`, and `client_secret` from a single store read.
async fn configure_stored_client(
    mgr: &mut AuthorizationManager,
    cred_store: &McpCredentialStore,
    redirect_uri: &str,
) -> Result<Option<StoredCredentials>, AuthError> {
    let Some(stored) = cred_store.load().await? else {
        return Ok(None);
    };
    let secret = match cred_store
        .client_secret
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
    {
        ClientSecretState::Set(s) => Some(s),
        ClientSecretState::Clear | ClientSecretState::Unchanged => None,
    };
    let mut cfg = OAuthClientConfig::new(stored.client_id.clone(), redirect_uri)
        .with_scopes(stored.granted_scopes.clone());
    if let Some(sec) = secret {
        cfg = cfg.with_client_secret(sec);
    }
    let _ = mgr.configure_client(cfg);
    Ok(Some(stored))
}

#[derive(Clone, Debug)]
enum TokenCacheState {
    Unknown,
    Absent,
    Cached {
        token: String,
        received_at: Option<u64>,
        expires_in: Option<Duration>,
    },
}

impl TokenCacheState {
    fn is_fresh(&self) -> bool {
        let Self::Cached {
            received_at,
            expires_in,
            ..
        } = self
        else {
            return false;
        };
        !expiry_needs_refresh(*received_at, *expires_in)
    }
}

enum TokenLoadOutcome {
    Fresh(String),
    Absent,
    NeedsRefresh,
}

/// Dynamic bearer token provider with in-memory token caching and a single async mutex
/// serializing `AuthorizationManager` init, token refreshes, and `reset()` (prevents
/// concurrent calls from double-refreshing rotating tokens and closes the reset-vs-refresh race).
pub(crate) struct OAuthBearerProvider {
    url: String,
    allow_private_http: Arc<AtomicBool>,
    cred_store: McpCredentialStore,
    /// Serializes `AuthorizationManager` initialization, token refresh, and `reset()`.
    auth_manager: tokio::sync::Mutex<Option<AuthorizationManager>>,
    /// In-memory cache of the loaded token state; cleared under `auth_manager` on `reset()`.
    token_cache: tokio::sync::RwLock<TokenCacheState>,
}

impl OAuthBearerProvider {
    pub(crate) fn new(
        url: String,
        allow_private_http: Arc<AtomicBool>,
        cred_store: McpCredentialStore,
    ) -> Self {
        Self {
            url,
            allow_private_http,
            cred_store,
            auth_manager: tokio::sync::Mutex::new(None),
            token_cache: tokio::sync::RwLock::new(TokenCacheState::Unknown),
        }
    }

    /// Invalidates any cached in-memory token and `AuthorizationManager` (called after login/logout/401).
    pub(crate) async fn reset(&self) {
        let mut mgr = self.auth_manager.lock().await;
        *mgr = None;
        *self.token_cache.write().await = TokenCacheState::Unknown;
    }

    async fn load_or_cache_fresh_token(&self) -> Result<TokenLoadOutcome, AuthError> {
        let Some(stored) = self.cred_store.load().await? else {
            *self.token_cache.write().await = TokenCacheState::Absent;
            return Ok(TokenLoadOutcome::Absent);
        };
        let Some(resp) = stored.token_response.as_ref() else {
            *self.token_cache.write().await = TokenCacheState::Absent;
            return Ok(TokenLoadOutcome::Absent);
        };
        if !token_needs_refresh(&stored) {
            let token = resp.access_token().secret().clone();
            *self.token_cache.write().await = TokenCacheState::Cached {
                token: token.clone(),
                received_at: stored.token_received_at,
                expires_in: resp.expires_in(),
            };
            return Ok(TokenLoadOutcome::Fresh(token));
        }
        Ok(TokenLoadOutcome::NeedsRefresh)
    }

    async fn get_or_init_manager<'a>(
        &self,
        slot_guard: &'a mut Option<AuthorizationManager>,
    ) -> Result<&'a mut AuthorizationManager, AuthError> {
        if slot_guard.is_none() {
            let mut mgr = new_auth_manager(
                &self.url,
                self.allow_private_http.load(Ordering::Acquire),
                self.cred_store.clone(),
            )
            .await?;
            let resolution = mgr.resolve_metadata().await?;
            mgr.set_metadata(resolution.metadata);
            if mgr.initialize_from_store().await? {
                // Re-apply persisted `client_secret` (rmcp's StoredCredentials drops it on restart).
                let _ = configure_stored_client(
                    &mut mgr,
                    &self.cred_store,
                    "http://127.0.0.1/callback",
                )
                .await?;
            }
            *slot_guard = Some(mgr);
        }
        Ok(slot_guard.as_mut().expect("just initialized"))
    }

    /// Returns a fresh bearer token, refreshing via `AuthorizationManager` when expired.
    /// Returns `Ok(None)` when no credentials exist or refresh was definitively rejected.
    pub(crate) async fn bearer_token(&self) -> Result<Option<String>, AuthError> {
        // Fast path: serve from in-memory cache without touching CredentialStore / auth.json.
        {
            let cache = self.token_cache.read().await;
            match &*cache {
                TokenCacheState::Absent => return Ok(None),
                TokenCacheState::Cached { token, .. } if cache.is_fresh() => {
                    return Ok(Some(token.clone()));
                }
                TokenCacheState::Unknown | TokenCacheState::Cached { .. } => {}
            }
        }

        // Load from store if Unknown or expired (propagating store errors without poisoning cache).
        match self.load_or_cache_fresh_token().await? {
            TokenLoadOutcome::Fresh(token) => return Ok(Some(token)),
            TokenLoadOutcome::Absent => return Ok(None),
            TokenLoadOutcome::NeedsRefresh => {}
        }

        // Slow path: serialize refresh/init/reset under `auth_manager` and re-check cache + store.
        let mut mgr_guard = self.auth_manager.lock().await;
        {
            let cache = self.token_cache.read().await;
            match &*cache {
                TokenCacheState::Absent => return Ok(None),
                TokenCacheState::Cached { token, .. } if cache.is_fresh() => {
                    return Ok(Some(token.clone()));
                }
                TokenCacheState::Unknown | TokenCacheState::Cached { .. } => {}
            }
        }
        match self.load_or_cache_fresh_token().await? {
            TokenLoadOutcome::Fresh(token) => return Ok(Some(token)),
            TokenLoadOutcome::Absent => return Ok(None),
            TokenLoadOutcome::NeedsRefresh => {}
        }

        let mgr = self.get_or_init_manager(&mut mgr_guard).await?;
        match mgr.refresh_token().await {
            Ok(new_resp) => {
                let token = new_resp.access_token().secret().clone();
                let now_secs = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .ok()
                    .map(|d| d.as_secs());
                *self.token_cache.write().await = TokenCacheState::Cached {
                    token: token.clone(),
                    received_at: now_secs,
                    expires_in: new_resp.expires_in(),
                };
                Ok(Some(token))
            }
            Err(AuthError::AuthorizationRequired | AuthError::TokenRefreshRejected(_)) => {
                *self.token_cache.write().await = TokenCacheState::Absent;
                // Return None so the HTTP request gets a 401 challenge and transitions cleanly to NeedsAuth.
                Ok(None)
            }
            Err(err) => Err(err),
        }
    }
}

fn expiry_needs_refresh(received_at: Option<u64>, expires_in: Option<Duration>) -> bool {
    let (Some(expires_in), Some(received_at)) = (expires_in, received_at) else {
        return false;
    };
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let elapsed = now_secs.saturating_sub(received_at);
    let remaining = expires_in.as_secs().saturating_sub(elapsed);
    let margin = REFRESH_MARGIN_SECS.min(expires_in.as_secs() / 2).max(1);
    remaining < margin
}

fn token_needs_refresh(stored: &StoredCredentials) -> bool {
    let Some(resp) = stored.token_response.as_ref() else {
        return false;
    };
    expiry_needs_refresh(stored.token_received_at, resp.expires_in())
}

/// Parameters for running an interactive OAuth 2.1 login (browser loopback + SSH paste-URL).
pub(crate) struct InteractiveLoginParams<'a> {
    pub(crate) server_name: &'a str,
    pub(crate) canonical_url: &'a str,
    pub(crate) oauth: Option<&'a McpOAuthConfig>,
    pub(crate) credentials: Arc<dyn AxoCredentialStore>,
    pub(crate) base_env: &'a axo::EnvMap,
    pub(crate) client_name: &'a str,
    pub(crate) host_cimd_url: Option<&'a str>,
    pub(crate) callback_port: Option<u16>,
    pub(crate) allow_private_http: bool,
    pub(crate) last_www_authenticate: Option<&'a str>,
    pub(crate) required_scope: Option<&'a str>,
    pub(crate) interaction: Arc<dyn LoginInteraction>,
}

/// Executes a full OAuth 2.1 browser + paste-URL login (supporting pre-registered client,
/// CIMD SEP-991, DCR fallback, `client_secret` persistence, and 403 `insufficient_scope` upgrade).
pub(crate) async fn run_interactive_login(params: InteractiveLoginParams<'_>) -> Result<(), Error> {
    // Bind loopback HTTP callback server on configured or ephemeral port.
    let bind_port = params.callback_port.unwrap_or(0);
    let listener = TcpListener::bind(("127.0.0.1", bind_port))
        .await
        .map_err(|err| Error::Auth(format!("failed to bind OAuth callback listener: {err}")))?;
    let local_port = listener.local_addr()?.port();
    let redirect_uri = format!("http://127.0.0.1:{local_port}/callback");

    let cred_store = McpCredentialStore::new(Arc::clone(&params.credentials), params.canonical_url);
    let mut auth_manager = new_auth_manager(
        params.canonical_url,
        params.allow_private_http,
        cred_store.clone(),
    )
    .await
    .map_err(|err| Error::Auth(format!("OAuth manager init failed: {err}")))?;

    let resolution = auth_manager
        .resolve_metadata_from_challenge(params.last_www_authenticate)
        .await
        .map_err(|err| Error::Auth(format!("OAuth metadata discovery failed: {err}")))?;
    let supports_cimd = resolution
        .metadata
        .additional_fields
        .get("client_id_metadata_document_supported")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    auth_manager.set_metadata(resolution.metadata);

    // Check if we are upgrading scopes for an already-authorized client (403 insufficient_scope).
    let auth_session = if let Some(req_scope) = params.required_scope
        && auth_manager.initialize_from_store().await.unwrap_or(false)
    {
        let mut combined_scopes: Vec<String> = Vec::new();
        if let Ok(Some(stored)) =
            configure_stored_client(&mut auth_manager, &cred_store, &redirect_uri).await
        {
            for s in stored.granted_scopes {
                if !combined_scopes.contains(&s) {
                    combined_scopes.push(s);
                }
            }
        }
        for s in req_scope.split_whitespace() {
            if !combined_scopes.iter().any(|existing| existing == s) {
                combined_scopes.push(s.to_owned());
            }
        }
        let upgrade_arg = combined_scopes.join(" ");
        let auth_url = auth_manager
            .request_scope_upgrade(&upgrade_arg)
            .await
            .map_err(|err| Error::Auth(format!("OAuth scope upgrade failed: {err}")))?;
        AuthorizationSession::for_scope_upgrade(auth_manager, auth_url, &redirect_uri)
    } else {
        let mut req = build_auth_request(
            &mut auth_manager,
            &cred_store,
            &params,
            supports_cimd,
            &redirect_uri,
        )
        .await?;
        let scopes = params.oauth.map(|cfg| cfg.scopes.as_slice()).unwrap_or(&[]);
        if scopes.is_empty() {
            req = req.with_initial_scope_selection();
        } else {
            req = req.with_scopes(scopes.to_vec());
        }
        AuthorizationSession::new(auth_manager, req)
            .await
            .map_err(|(_, err)| Error::Auth(format!("OAuth session setup failed: {err}")))?
    };

    let auth_url = auth_session.get_authorization_url().to_owned();
    let expected_state = url::Url::parse(&auth_url).ok().and_then(|u| {
        u.query_pairs()
            .find(|(k, _)| k == "state")
            .map(|(_, v)| v.into_owned())
    });

    params
        .interaction
        .open_url(
            &auth_url,
            Some("Complete sign-in in your browser, or paste the final callback URL below if running over SSH."),
        )
        .await;

    let prompt = LoginPrompt {
        message: "Paste callback URL (only needed if browser cannot reach localhost)".into(),
        placeholder: Some(format!("{redirect_uri}?code=...&state=...")),
        secret: false,
    };

    let callback_url = race_callback_or_prompt(
        listener,
        local_port,
        expected_state,
        params.interaction.as_ref(),
        &prompt,
    )
    .await?;

    auth_session
        .handle_callback_url(&callback_url)
        .await
        .map_err(|err| Error::Auth(format!("OAuth token exchange failed: {err}")))?;

    Ok(())
}

async fn build_auth_request(
    auth_manager: &mut AuthorizationManager,
    cred_store: &McpCredentialStore,
    params: &InteractiveLoginParams<'_>,
    supports_cimd: bool,
    redirect_uri: &str,
) -> Result<AuthorizationRequest, Error> {
    let oauth_cfg = params.oauth.cloned().unwrap_or_default();
    let mut req = AuthorizationRequest::new(redirect_uri)
        .with_client_name(params.client_name)
        .with_application_type("native");
    if let Some(ch) = params.last_www_authenticate {
        req = req.with_challenge(ch);
    }

    // 1. Pre-registered client_id (+ optional client_secret) takes priority.
    if let Some(client_id) = &oauth_cfg.client_id {
        req = req.with_preregistered_client(client_id.clone());
        if let Some(raw_secret) = &oauth_cfg.client_secret {
            let expanded = expand_env_vars(raw_secret, params.base_env, true).map_err(|msg| {
                Error::Config(format!(
                    "server '{}' oauth.clientSecret: {msg}",
                    params.server_name
                ))
            })?;
            cred_store.set_client_secret(Some(expanded.clone()));
            req = req.with_client_secret(expanded);
        } else {
            cred_store.set_client_secret(None);
        }
        return Ok(req);
    }

    // 2. CIMD (SEP-991) when advertised by server and configured by server or host.
    let cimd = oauth_cfg
        .client_metadata_url
        .as_deref()
        .or(params.host_cimd_url);
    if supports_cimd && let Some(cimd_url) = cimd {
        cred_store.set_client_secret(None);
        return Ok(req.with_client_metadata_url(cimd_url));
    }

    // 3. DCR fallback: call `register_client` explicitly so we capture any returned `client_secret`
    //    and persist it in `McpCredentialStore` (rmcp's `StoredCredentials` drops it on restart).
    let scope_refs: Vec<&str> = oauth_cfg.scopes.iter().map(String::as_str).collect();
    let dcr = auth_manager
        .register_client(params.client_name, redirect_uri, &scope_refs)
        .await
        .map_err(|err| Error::Auth(format!("OAuth dynamic client registration failed: {err}")))?;
    cred_store.set_client_secret(dcr.client_secret.clone());
    req = req.with_preregistered_client(dcr.client_id);
    if let Some(secret) = dcr.client_secret {
        req = req.with_client_secret(secret);
    }
    Ok(req)
}

async fn race_callback_or_prompt(
    listener: TcpListener,
    port: u16,
    expected_state: Option<String>,
    interaction: &dyn LoginInteraction,
    prompt: &LoginPrompt,
) -> Result<String, Error> {
    tokio::time::timeout(OAUTH_LOGIN_TIMEOUT, async {
        let cb_fut = wait_for_loopback_callback(listener, port, expected_state);
        let prompt_fut = interaction.prompt(prompt);
        tokio::pin!(cb_fut, prompt_fut);
        let mut prompt_active = true;
        loop {
            tokio::select! {
                cb = &mut cb_fut => return cb,
                pasted = &mut prompt_fut, if prompt_active => match pasted {
                    Ok(url) if !url.trim().is_empty() => return Ok(url.trim().to_owned()),
                    Ok(_) | Err(axo_ai::Error::InputUnavailable) => {
                        prompt_active = false;
                    }
                    Err(err) => return Err(Error::Auth(format!("OAuth login cancelled: {err}"))),
                },
            }
        }
    })
    .await
    .map_err(|_| Error::Auth("OAuth login timed out".into()))?
}

async fn wait_for_loopback_callback(
    listener: TcpListener,
    port: u16,
    expected_state: Option<String>,
) -> Result<String, Error> {
    let mut tasks: tokio::task::JoinSet<Option<String>> = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            joined = tasks.join_next(), if !tasks.is_empty() => {
                if let Some(Ok(Some(url))) = joined {
                    return Ok(url);
                }
            }
            accepted = listener.accept(), if tasks.len() < MAX_CONCURRENT_CALLBACK_SOCKETS => {
                match accepted {
                    Ok((stream, _)) => {
                        let expected = expected_state.clone();
                        tasks.spawn(async move {
                            handle_callback_socket(stream, port, expected).await
                        });
                    }
                    Err(err) => {
                        return Err(Error::Auth(format!("OAuth callback listener failed: {err}")));
                    }
                }
            }
        }
    }
}

async fn write_callback_response(
    stream: &mut TcpStream,
    status: &str,
    content_type: &str,
    body: &str,
) {
    let resp = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(resp.as_bytes()).await;
    let _ = stream.shutdown().await;
}

async fn handle_callback_socket(
    mut stream: TcpStream,
    port: u16,
    expected_state: Option<String>,
) -> Option<String> {
    let deadline = tokio::time::Instant::now() + CALLBACK_SOCKET_READ_TIMEOUT;
    let mut buf = Vec::with_capacity(1024);
    let mut chunk = [0u8; 2048];
    loop {
        let remaining = MAX_CALLBACK_HEADER_BYTES.saturating_sub(buf.len());
        if remaining == 0 {
            write_callback_response(
                &mut stream,
                "431 Request Header Fields Too Large",
                "text/plain; charset=utf-8",
                "Request header too large",
            )
            .await;
            return None;
        }
        let read_len = chunk.len().min(remaining);
        let Ok(Ok(n)) =
            tokio::time::timeout_at(deadline, stream.read(&mut chunk[..read_len])).await
        else {
            return None;
        };
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
        if buf.windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
    }

    let req_text = String::from_utf8_lossy(&buf);
    let request_line = req_text.lines().next()?;
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let path_and_query = parts.next().unwrap_or("");
    if method != "GET" || !path_and_query.starts_with('/') || path_and_query.starts_with("//") {
        write_callback_response(
            &mut stream,
            "400 Bad Request",
            "text/plain; charset=utf-8",
            "Bad Request",
        )
        .await;
        return None;
    }

    let full_url = format!("http://127.0.0.1:{port}{path_and_query}");
    let parsed = url::Url::parse(&full_url).ok();
    let mut has_code = false;
    let mut has_error = false;
    let mut state_val: Option<String> = None;
    let valid_path = parsed.as_ref().is_some_and(|u| {
        if u.path() != "/callback" {
            return false;
        }
        for (k, v) in u.query_pairs() {
            match k.as_ref() {
                "code" => has_code = true,
                "error" => has_error = true,
                "state" => state_val = Some(v.into_owned()),
                _ => {}
            }
        }
        true
    });
    let state_ok = match (&expected_state, &state_val) {
        (Some(exp), Some(got)) => exp == got,
        (Some(_), None) => false,
        (None, _) => true,
    };

    if !valid_path || !state_ok || (!has_code && !has_error) {
        write_callback_response(
            &mut stream,
            "400 Bad Request",
            "text/plain; charset=utf-8",
            "Bad Request",
        )
        .await;
        return None;
    }

    if has_error {
        let body = "<html><body><h1>Sign-in failed</h1><p>Authorization was denied or returned an error. You may close this tab and return to your terminal.</p></body></html>";
        write_callback_response(
            &mut stream,
            "400 Bad Request",
            "text/html; charset=utf-8",
            body,
        )
        .await;
        return Some(full_url);
    }

    let body = "<html><body><h1>Sign-in complete</h1><p>You may close this tab and return to your terminal.</p></body></html>";
    write_callback_response(&mut stream, "200 OK", "text/html; charset=utf-8", body).await;
    Some(full_url)
}

/// Extracts the `scope` parameter from a `WWW-Authenticate` header, respecting quoted-strings,
/// backslash escapes (including multi-byte UTF-8), and parameter name boundaries so `scope=`
/// inside another value or suffix of another parameter (such as `my_scope`) is ignored.
pub(crate) fn extract_scope_from_www_authenticate(header: &str) -> Option<String> {
    let bytes = header.as_bytes();
    let mut i = 0;
    let len = bytes.len();

    while i < len {
        while i < len && (bytes[i].is_ascii_whitespace() || bytes[i] == b',') {
            i += 1;
        }
        if i >= len {
            break;
        }
        let key_start = i;
        while i < len && !bytes[i].is_ascii_whitespace() && bytes[i] != b',' && bytes[i] != b'=' {
            i += 1;
        }
        let key = &header[key_start..i];
        let mut j = i;
        while j < len && bytes[j].is_ascii_whitespace() {
            j += 1;
        }
        if j >= len || bytes[j] != b'=' {
            i = j;
            continue;
        }
        i = j + 1;
        while i < len && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= len {
            break;
        }
        let value = if bytes[i] == b'"' {
            i += 1;
            let mut buf = String::new();
            let mut closed = false;
            while i < len {
                let b = bytes[i];
                if b == b'\\' && i + 1 < len {
                    let ch = header[i + 1..].chars().next().unwrap();
                    buf.push(ch);
                    i += 1 + ch.len_utf8();
                    continue;
                }
                if b == b'"' {
                    i += 1;
                    closed = true;
                    break;
                }
                let ch = header[i..].chars().next().unwrap();
                buf.push(ch);
                i += ch.len_utf8();
            }
            if !closed {
                return None;
            }
            buf
        } else {
            let val_start = i;
            while i < len && !bytes[i].is_ascii_whitespace() && bytes[i] != b',' {
                i += 1;
            }
            header[val_start..i].to_owned()
        };

        if key.eq_ignore_ascii_case("scope") {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_owned());
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, Ordering};

    use axo_ai::auth::CredentialUpdate;

    use super::*;

    struct MemCredStore {
        entries: Mutex<HashMap<String, Credential>>,
        fail_get: AtomicBool,
    }

    impl MemCredStore {
        fn new() -> Self {
            Self {
                entries: Mutex::new(HashMap::new()),
                fail_get: AtomicBool::new(false),
            }
        }
    }

    #[async_trait]
    impl AxoCredentialStore for MemCredStore {
        async fn get(&self, slot: &str) -> Result<Option<Credential>, axo_ai::Error> {
            if self.fail_get.load(Ordering::SeqCst) {
                return Err(axo_ai::Error::Auth("disk read failed".into()));
            }
            Ok(self
                .entries
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(slot)
                .cloned())
        }

        async fn set(&self, slot: &str, credential: Credential) -> Result<(), axo_ai::Error> {
            self.entries
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(slot.to_owned(), credential);
            Ok(())
        }

        async fn remove(&self, slot: &str) -> Result<(), axo_ai::Error> {
            self.entries
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(slot);
            Ok(())
        }

        async fn update(
            &self,
            slot: &str,
            update: CredentialUpdate,
        ) -> Result<Option<Credential>, axo_ai::Error> {
            let current = self.get(slot).await?;
            let next = update(current).await?;
            if let Some(ref cred) = next {
                self.set(slot, cred.clone()).await?;
            }
            Ok(next)
        }
    }

    #[tokio::test]
    async fn client_secret_clear_is_not_resurrected_by_load_and_save() {
        let backing = Arc::new(MemCredStore::new());
        let writer = McpCredentialStore::new(backing.clone(), "https://example.com/mcp");
        writer.set_client_secret(Some("disk-secret".into()));
        let token_resp: OAuthTokenResponse = serde_json::from_value(serde_json::json!({
            "access_token": "tok-1",
            "token_type": "Bearer"
        }))
        .unwrap();
        let creds =
            StoredCredentials::new("cid".into(), Some(token_resp), vec!["read".into()], None);
        writer.save(creds).await.unwrap();

        let store = McpCredentialStore::new(backing.clone(), "https://example.com/mcp");
        store.set_client_secret(None);
        let loaded = store.load().await.unwrap().unwrap();
        store.save(loaded).await.unwrap();

        let verifier = McpCredentialStore::new(backing, "https://example.com/mcp");
        assert_eq!(verifier.load_client_secret().await, None);
    }

    #[tokio::test]
    async fn credential_store_error_does_not_poison_absent_cache() {
        let backing = Arc::new(MemCredStore::new());
        let store = McpCredentialStore::new(backing.clone(), "https://example.com/mcp");
        let token_resp: OAuthTokenResponse = serde_json::from_value(serde_json::json!({
            "access_token": "fresh-tok",
            "token_type": "Bearer"
        }))
        .unwrap();
        store
            .save(StoredCredentials::new(
                "cid".into(),
                Some(token_resp),
                vec![],
                None,
            ))
            .await
            .unwrap();

        let provider = OAuthBearerProvider::new(
            "https://example.com/mcp".into(),
            Arc::new(AtomicBool::new(false)),
            store,
        );

        backing.fail_get.store(true, Ordering::SeqCst);
        let err = provider.bearer_token().await.unwrap_err();
        assert!(matches!(err, AuthError::CredentialStoreError(_)));

        backing.fail_get.store(false, Ordering::SeqCst);
        let token = provider.bearer_token().await.unwrap();
        assert_eq!(token.as_deref(), Some("fresh-tok"));
    }

    #[tokio::test]
    async fn loopback_callback_handles_split_packet_and_error_status() {
        // Split-packet valid callback
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(wait_for_loopback_callback(
            listener,
            port,
            Some("st123".into()),
        ));

        let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        client.write_all(b"GET /callback?code=abc").await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        client
            .write_all(b"&state=st123 HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
            .await
            .unwrap();
        let mut resp = String::new();
        client.read_to_string(&mut resp).await.unwrap();
        assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(resp.contains("Cache-Control: no-store"));
        assert_eq!(
            server.await.unwrap().unwrap(),
            format!("http://127.0.0.1:{port}/callback?code=abc&state=st123")
        );

        // ?error=... returns 400 Bad Request with Cache-Control: no-store
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(wait_for_loopback_callback(
            listener,
            port,
            Some("st456".into()),
        ));

        let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        client
            .write_all(
                b"GET /callback?error=access_denied&state=st456 HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
            )
            .await
            .unwrap();
        let mut resp = String::new();
        client.read_to_string(&mut resp).await.unwrap();
        assert!(resp.starts_with("HTTP/1.1 400 Bad Request\r\n"));
        assert!(resp.contains("Cache-Control: no-store"));
        assert_eq!(
            server.await.unwrap().unwrap(),
            format!("http://127.0.0.1:{port}/callback?error=access_denied&state=st456")
        );
    }

    #[test]
    fn extract_scope_respects_quotes_param_boundaries_and_utf8_escapes() {
        let header = r#"Bearer realm="example", my_scope="wrong", error="insufficient_scope", error_description="missing scope=fake", scope="read write""#;
        assert_eq!(
            extract_scope_from_www_authenticate(header).as_deref(),
            Some("read write")
        );
        assert_eq!(
            extract_scope_from_www_authenticate(r#"Bearer error_description="scope=fake""#),
            None
        );
        assert_eq!(
            extract_scope_from_www_authenticate(r#"Bearer my_scope="nope""#),
            None
        );
        assert_eq!(
            extract_scope_from_www_authenticate("Bearer scope=admin, realm=x").as_deref(),
            Some("admin")
        );
        assert_eq!(
            extract_scope_from_www_authenticate(r#"Bearer scope="caf\é""#).as_deref(),
            Some("café")
        );
    }
}
