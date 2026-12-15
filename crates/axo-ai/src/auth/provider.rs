//! The runtime provider seam: a provider a host registers with `Models::register`, how it
//! signs in, and the host UI a login talks to.

use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use specta::Type;

use crate::api::{ProviderStream, ProviderTransport, RequestRewrite};
use crate::auth::{Credential, ModelAuth};
use crate::error::Error;
use crate::model::Model;

/// A provider a host registers at runtime with `Models::register`.
#[derive(Clone)]
pub struct Provider {
    pub id: String,
    /// Display name; hosts fall back to `id`.
    pub name: Option<String>,
    /// Every model must have `provider == id`.
    pub models: Vec<Model>,
    /// How this provider signs in, at most one method of each kind. Empty means it needs no
    /// sign-in.
    pub auth: Vec<AuthMethod>,
    pub rewrite: Option<Arc<dyn RequestRewrite>>,
    /// Sends HTTP attempts after `rewrite`, including fallback but not WebSocket upgrades.
    pub transport: Option<Arc<dyn ProviderTransport>>,
    /// Streams this provider's requests itself, for every model it has; axo's adapters do
    /// not run. Excludes `rewrite` and `transport`. Required by provider-encoded models.
    pub stream: Option<Arc<dyn ProviderStream>>,
    /// Supplies the provider's models at runtime; `models` is then the list used until the
    /// first successful listing and after logout.
    pub list_models: Option<Arc<dyn ProviderModels>>,
    /// Reports the account's usage limits; read through `Models::usage`.
    pub usage: Option<Arc<dyn ProviderUsage>>,
}

/// One way a provider signs in.
#[derive(Clone)]
pub enum AuthMethod {
    /// An API key axo finds: `models.jsonc`, the stored key, then `env`.
    Key(KeyAuth),
    /// A login whose credential axo stores and refreshes.
    Login(Arc<dyn ProviderLogin>),
    /// A credential held outside axo: the provider says whether it is signed in and
    /// supplies each request's auth.
    External(Arc<dyn ExternalAuth>),
}

/// An API-key sign-in.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct KeyAuth {
    /// Environment variables checked in order; the first non-empty one wins.
    #[serde(default)]
    pub env: Vec<String>,
    /// The provider also runs without a key.
    #[serde(default)]
    pub optional: bool,
}

/// A credential axo does not hold: another tool's login, a system keychain, a cloud
/// identity chain.
#[async_trait]
pub trait ExternalAuth: Send + Sync {
    /// Whether a credential is configured, read locally. Never touches the network or runs
    /// a command, and says nothing about whether a server would accept it.
    async fn status(&self) -> ExternalStatus;
    /// The auth for one request; may refresh. `Ok(None)` means signed out. A provider that
    /// performs its own requests (`Provider::stream`) returns `ModelAuth::default()`.
    async fn resolve(&self) -> Result<Option<ModelAuth>, Error>;
    /// Signs in through the host UI. Called only when `ExternalStatus::can_login`.
    async fn login(&self, _interaction: &dyn LoginInteraction) -> Result<(), Error> {
        Err(Error::Auth(
            "this provider does not sign in through the host".into(),
        ))
    }
    /// Signs out. Called only when `ExternalStatus::can_logout`.
    async fn logout(&self) -> Result<(), Error> {
        Err(Error::Auth(
            "this provider does not sign out through the host".into(),
        ))
    }
}

/// What an external credential reports about itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExternalStatus {
    pub signed_in: bool,
    /// Where the credential lives, for display ("system keychain").
    pub label: String,
    pub can_login: bool,
    pub can_logout: bool,
}

/// `Credential::Oauth` as request auth: the access token as the key, with the credential's
/// headers and base URL. `Credential::ApiKey` gives the key alone.
pub fn login_auth(credential: &Credential) -> Result<ModelAuth, Error> {
    Ok(match credential {
        Credential::ApiKey { key } => ModelAuth {
            api_key: Some(key.clone()),
            ..ModelAuth::default()
        },
        Credential::Oauth {
            access,
            headers,
            base_url,
            ..
        } => ModelAuth {
            api_key: Some(access.clone()),
            headers: headers.clone(),
            base_url: base_url.clone(),
            credential_metadata: Default::default(),
        },
    })
}

/// An account's usage limits as its provider reports them.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct AccountUsage {
    /// The account's plan as a display label ("Max 5x", "plus").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<String>,
    /// The account's display identity, usually its email.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account: Option<String>,
    pub limits: Vec<UsageLimit>,
    /// When `ProviderUsage::fetch` last succeeded, in milliseconds since the epoch; `None`
    /// while every limit comes from observed responses.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fetched_at: Option<i64>,
    /// When `ProviderUsage::observe` last merged limits off a model response, in milliseconds
    /// since the epoch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_at: Option<i64>,
}

/// One limit: a usage fraction, a remaining balance, or a spend meter.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct UsageLimit {
    /// Stable within the provider (`"5h"`, `"weekly"`, `"weekly:opus"`, `"spend"`); a newer
    /// limit replaces the one with the same id.
    pub id: String,
    pub label: String,
    /// The fraction used, 0 to 1; above 1 is overage.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub used: Option<f64>,
    /// Remaining provider-defined units, even when the total is unknown. Zero means
    /// exhausted. Independent of `used` and `spend`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remaining: Option<u64>,
    /// When the limit resets, in milliseconds since the epoch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resets_at: Option<i64>,
    /// The window's length in milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_ms: Option<u64>,
    /// The model or model family the limit covers; `None` covers the whole account.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// The amounts behind a money meter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spend: Option<UsageSpend>,
}

/// A money meter's amounts, in `currency`'s major unit.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, Type)]
#[serde(rename_all = "camelCase")]
pub struct UsageSpend {
    pub used: f64,
    /// `None` is uncapped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<f64>,
    /// An ISO 4217 code, or the provider's own unit (`"credits"`).
    pub currency: String,
}

/// A provider's account usage. axo resolves the credential, keeps the latest report per
/// credential slot, and merges observed limits into it by `UsageLimit::id`.
#[async_trait]
pub trait ProviderUsage: Send + Sync {
    /// Asks the provider for the account's current limits. axo calls it at most once every
    /// five minutes per credential slot, failures included.
    async fn fetch(&self, auth: ModelAuth) -> Result<AccountUsage, Error>;
    /// The limits one response to this provider's model requests reveals (rate-limit
    /// headers). Adapters report final HTTP responses of any status and fresh WebSocket
    /// upgrades passed to decoding (101), not discarded upgrades or reused sockets.
    fn observe(&self, _status: u16, _headers: &reqwest::header::HeaderMap) -> Vec<UsageLimit> {
        Vec::new()
    }
}

/// What a provider's model listing receives.
#[derive(Debug, Clone)]
pub struct ModelsRequest {
    /// The provider's resolved credential; `None` when it has none.
    pub auth: Option<ModelAuth>,
    /// Every model the models.dev catalog maps, before `models.jsonc` and context caps.
    pub catalog: Arc<[Arc<Model>]>,
    /// `ModelsOptions::extended_context`; a provider that caps windows honours it itself.
    pub extended_context: bool,
}

/// A provider's runtime model list.
#[async_trait]
pub trait ProviderModels: Send + Sync {
    /// The provider's current models, each with `provider` equal to the provider id. An
    /// `Err` keeps the list axo already has.
    async fn list(&self, request: ModelsRequest) -> Result<Vec<Model>, Error>;
}

/// Login and refresh for one provider. axo stores the credential, decides when to
/// refresh, and builds each request's auth from the stored credential alone.
#[async_trait]
pub trait ProviderLogin: Send + Sync {
    /// Runs the login and returns the credential to store. The host cancels by dropping
    /// the future.
    async fn login(&self, interaction: &dyn LoginInteraction) -> Result<Credential, Error>;
    /// Exchanges an expiring OAuth credential for a fresh one. Runs under the credential
    /// store's exclusive lock.
    async fn refresh(&self, credential: Credential) -> Result<Credential, Error>;
    /// The request auth a stored credential gives. Runs on every request: no I/O.
    /// The default is `login_auth`.
    fn auth(&self, credential: &Credential) -> Result<ModelAuth, Error> {
        login_auth(credential)
    }
    /// Revokes `credential` at the provider on sign-out. axo removes its stored copy
    /// whether or not this succeeds.
    async fn logout(&self, _credential: Credential) -> Result<(), Error> {
        Ok(())
    }
}

/// What a login asks of the host UI. The host renders each request.
#[async_trait]
pub trait LoginInteraction: Send + Sync {
    /// Show (or open) an authorize URL. Return once it is shown; never wait for the user.
    async fn open_url(&self, url: &str, instructions: Option<&str>);
    /// Show a device code. Return once it is shown; never wait for the user.
    async fn device_code(&self, code: &DeviceCode);
    /// Ask for one line of text. The login may drop this future when the answer is no
    /// longer needed (e.g. a browser callback won). Return `Error::InputUnavailable` when no
    /// answer can ever arrive (no interactive input, or end of input), so a login with another
    /// channel keeps waiting on it; any other error cancels the login.
    async fn prompt(&self, prompt: &LoginPrompt) -> Result<String, Error>;
    /// Ask for one of `select.options`; returns the chosen `LoginOption::id`.
    async fn select(&self, select: &LoginSelect) -> Result<String, Error>;
    /// A status line for the login in progress.
    async fn progress(&self, message: &str);
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, Type)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeviceCode {
    pub user_code: String,
    pub verification_url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_in_seconds: Option<u64>,
    /// Offer to open the verification URL when the user confirms. Hosts may ignore it.
    #[serde(default = "yes")]
    pub open_browser_on_confirm: bool,
    /// Offer to copy the code, replacing the clipboard, when the user confirms. Hosts may
    /// ignore it.
    #[serde(default = "yes")]
    pub copy_code_on_confirm: bool,
}

fn yes() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, Type)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LoginPrompt {
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub placeholder: Option<String>,
    /// The answer is a secret; the host should mask it.
    pub secret: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, Type)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LoginSelect {
    pub message: String,
    pub options: Vec<LoginOption>,
    /// The option (a `LoginOption::id`) a host may pick without asking, such as a browser
    /// login over a headless one. Hosts that ignore it ask as before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, Type)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LoginOption {
    pub id: String,
    pub label: String,
}
