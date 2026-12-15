//! The ChatGPT Codex provider for axo: ChatGPT OAuth, the account's model list, and the
//! Codex exchange over axo's OpenAI Responses adapter, on its WebSocket mode. A host registers it with
//! `Models::register(owner, axo_codex::provider(http))`.

use std::sync::Arc;

use axo_ai::AuthMethod;

mod login;
mod models;
mod transport;
mod usage;

/// The provider id.
pub const PROVIDER: &str = "openai-codex";
/// The ChatGPT backend serving Codex models.
pub const BASE_URL: &str = "https://chatgpt.com/backend-api";

/// The provider to pass to `Models::register`. `http` serves login, model listing and
/// usage, and HTTP inference. WebSocket upgrades use the Responses adapter's own
/// HTTP/1.1 client; configure `ModelsOptions::websocket_client` for proxy or TLS policy.
pub fn provider(http: reqwest::Client) -> axo_ai::Provider {
    axo_ai::Provider {
        id: PROVIDER.to_owned(),
        name: Some("OpenAI Codex".into()),
        models: models::floor(),
        auth: vec![AuthMethod::Login(Arc::new(login::CodexLogin {
            http: http.clone(),
            auth_base: login::AUTH_BASE.to_owned(),
        }))],
        rewrite: Some(Arc::new(transport::CodexRewrite)),
        transport: Some(Arc::new(transport::CodexTransport { http: http.clone() })),
        list_models: Some(Arc::new(models::CodexModels { http: http.clone() })),
        usage: Some(Arc::new(usage::CodexUsage { http })),
        stream: None,
    }
}
