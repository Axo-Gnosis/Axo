//! Credentials and the auth seam every provider request goes through.

pub mod provider;
pub mod resolve;
pub mod store;

use std::collections::{BTreeMap, BTreeSet};

use async_trait::async_trait;
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::error::Error;

/// What auth resolution hands to an adapter: the key (if any), extra headers, and a
/// base URL override. A sign-in method contributes its key, headers, base URL and
/// metadata; `models.jsonc` headers and base URL win over the method's.
#[derive(Clone, Default, PartialEq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct ModelAuth {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key: Option<String>,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    /// Non-secret strings the sign-in method passes to the provider's hooks.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub credential_metadata: BTreeMap<String, String>,
}

impl std::fmt::Debug for ModelAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ModelAuth").finish_non_exhaustive()
    }
}

/// A stored credential (`auth.json` value). An OAuth credential carries everything a request
/// needs (token, extra headers, base URL); one that expires within the refresh margin is
/// first refreshed through its provider's `ProviderLogin::refresh`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, specta::Type)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Credential {
    ApiKey {
        key: String,
    },
    Oauth {
        access: String,
        refresh: String,
        /// Expiry in milliseconds since the epoch.
        expires: i64,
        /// Extra request headers this credential authorizes with.
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        headers: BTreeMap<String, String>,
        /// Base URL override for requests made with this credential.
        #[serde(default, rename = "baseUrl", skip_serializing_if = "Option::is_none")]
        // The bridge accepts an omitted override, but a supplied override must be a URL.
        #[specta(type = String)]
        base_url: Option<String>,
        /// Provider-specific fields.
        #[serde(flatten)]
        extra: Map<String, Value>,
    },
}

/// Where a provider's credential comes from, without resolving or validating it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, specta::Type)]
#[serde(tag = "type", content = "value", rename_all = "camelCase")]
pub enum CredentialSource {
    /// The `models.jsonc` key.
    Config,
    /// A stored API key.
    ApiKey,
    /// A stored login.
    Oauth,
    /// This environment variable.
    Env(String),
    /// A credential held outside axo, with its `ExternalStatus::label`.
    External(String),
}

/// What a host needs to render one provider's sign-in row. Says what is configured, never
/// that a server accepts it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct ProviderStatus {
    pub state: AuthState,
    /// Where the credential a request would use comes from; `None` unless signed in.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<CredentialSource>,
    pub actions: AuthActions,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub enum AuthState {
    SignedIn,
    /// A credential is required and none is configured.
    SignedOut,
    /// The provider runs without a credential and none is configured.
    NotNeeded,
}

/// What the host may offer now.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct AuthActions {
    /// `Models::set_api_key` is accepted.
    pub set_key: bool,
    /// `Models::login` is accepted.
    pub login: bool,
    /// `Models::logout` would remove something: a stored credential or an external sign-in.
    pub logout: bool,
}

/// A credential transform run under the store's exclusive lock: `Ok(None)` keeps the current credential.
pub type CredentialUpdate = Box<
    dyn FnOnce(Option<Credential>) -> BoxFuture<'static, Result<Option<Credential>, Error>> + Send,
>;

#[async_trait]
pub trait CredentialStore: Send + Sync {
    async fn get(&self, slot: &str) -> Result<Option<Credential>, Error>;
    /// The stored credentials of `slots`, keyed by slot; a slot with no credential is absent.
    /// Duplicate slots are read once. The default calls `get` per distinct slot, so it is no
    /// atomic snapshot; a store that can read every slot at once should override it.
    async fn get_many(&self, slots: &[&str]) -> Result<BTreeMap<String, Credential>, Error> {
        let mut found = BTreeMap::new();
        for slot in slots.iter().copied().collect::<BTreeSet<_>>() {
            if let Some(credential) = self.get(slot).await? {
                found.insert(slot.to_owned(), credential);
            }
        }
        Ok(found)
    }
    async fn set(&self, slot: &str, credential: Credential) -> Result<(), Error>;
    async fn remove(&self, slot: &str) -> Result<(), Error>;
    /// Runs `update` on `slot`'s credential while holding the store's exclusive lock
    /// (across processes) from the read to the write, and saves the result when it is
    /// `Some`. Returns the credential stored afterwards.
    async fn update(
        &self,
        slot: &str,
        update: CredentialUpdate,
    ) -> Result<Option<Credential>, Error>;
}
