//! The model registry: models.dev catalog + `models.jsonc`, plus providers a host registers
//! at runtime (with their runtime model lists), with auth resolution and dispatch to the wire
//! APIs.

pub mod catalog;
pub mod config;
pub mod discover;
pub mod rules;

mod build;
mod feeds;
mod guard;
mod listing;
mod policy;
mod registry;
mod stream;
mod usage;

#[cfg(feature = "testing")]
use std::collections::HashSet;
use std::path::PathBuf;
#[cfg(feature = "testing")]
use std::sync::PoisonError;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex, RwLock, Weak};

use tokio::sync::watch;
use tokio::task::AbortHandle;

#[cfg(feature = "testing")]
use crate::api::Streamer;
use crate::api::anthropic::AnthropicApi;
use crate::api::completions::CompletionsApi;
use crate::api::google::GoogleApi;
use crate::api::openai_responses::ResponsesApi;
use crate::auth::CredentialStore;
use crate::auth::provider::KeyAuth;
use crate::model::Model;

use self::config::ModelsConfig;
use self::feeds::Inputs;
pub use self::policy::{
    BlockedModel, ModelFilter, ModelPattern, ModelPolicyLayer, ModelRules, ProviderRules,
};
use self::registry::{Scope, State, View};

/// The admitted and blocked models of one publication, from `Models::snapshot`.
#[derive(Debug, Clone)]
pub struct ModelsSnapshot {
    /// What `Models::all` returns.
    pub admitted: Arc<[Arc<Model>]>,
    /// What `Models::blocked` returns.
    pub blocked: Vec<BlockedModel>,
}

/// Public provider metadata without credential values.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct ProviderInfo {
    pub id: String,
    /// Display name; hosts fall back to `id`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// How the provider signs in, in the order key, login, external. Empty means it needs
    /// no sign-in. `Models::status` says which is configured now.
    pub auth: Vec<AuthMethodInfo>,
    /// The provider reports account usage through `Models::usage`.
    pub usage: bool,
    /// The winning contributor of this id.
    pub origin: ProviderOrigin,
    /// Origins of the `ModelPolicyLayer`s that block this whole provider in this view: none
    /// of its models are usable and axo does not list or discover them.
    pub blocked_by: Vec<String>,
}

/// One sign-in method of a provider, without its callbacks.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, specta::Type)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum AuthMethodInfo {
    /// An API key, with the environment variables checked for it.
    Key(KeyAuth),
    /// A login whose credential axo stores.
    Login,
    /// A credential held outside axo.
    External,
}

pub struct ModelsOptions {
    /// Where the models.dev catalog is cached; `None` runs without the catalog, does no
    /// catalog I/O, and never refreshes on a timer.
    pub cache_dir: Option<PathBuf>,
    /// Run catalog models at their full window even past a context price tier; passed to
    /// runtime model listings.
    pub extended_context: bool,
    pub config: ModelsConfig,
    pub credentials: Arc<dyn CredentialStore>,
    /// Client shared by catalog, discovery, and provider requests.
    pub http_client: Option<reqwest::Client>,
    /// Client for the WebSocket upgrades of `compat.websocket` models. It must be HTTP/1.1
    /// only (`ClientBuilder::http1_only`): the upgrade is an HTTP/1.1 exchange, and one
    /// negotiated as HTTP/2 fails, sending the session over HTTP. `None` uses
    /// `api::http::websocket_client`.
    pub websocket_client: Option<reqwest::Client>,
}

/// The model registry. One instance serves the host's lifetime: `reload` rebuilds the loaded
/// catalog in place from new configuration, `refresh` (also run on a timer, see
/// `ModelsConfig::refresh_interval`) from fresh catalog data, and
/// `register`/`unregister` add and remove runtime providers. Owned `ProviderLayer`s
/// (`provider_layer`) sit above runtime registrations, and `ModelPolicyLayer`s
/// (`policy_layer`) hide the models they block. Each request resolves the current model and
/// provider by provider/id; a blocked model fails with `Error::ModelBlocked`, a missing one
/// with `Error::UnknownModel`.
pub struct Models {
    view: View,
    anthropic: Arc<AnthropicApi>,
    completions: Arc<CompletionsApi>,
    responses: Arc<ResponsesApi>,
    google: Arc<GoogleApi>,
}

/// An owned set of providers above the runtime registrations, created by
/// `Models::provider_layer`. For each provider id the newest layer containing it wins, then
/// the `Models::register` registration, then the loaded catalog. Dropping the layer removes
/// only its providers and reveals whatever they hid.
pub struct ProviderLayer {
    view: View,
    /// Creation order within its registry or scope; newer wins.
    ordinal: u64,
}

/// Where a provider comes from: see [`ProviderInfo::origin`] and [`ProviderLayer::hidden`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub enum ProviderOrigin {
    /// An older `ProviderLayer`.
    Layer,
    /// A `Models::register` registration.
    Registered,
    /// The loaded catalog (models.dev and `models.jsonc`).
    Loaded,
}

/// What the refresh timer shares with `Models`.
struct Shared {
    state: RwLock<State>,
    /// Serializes `reload` and `refresh`, and holds what the next rebuild starts from.
    inputs: tokio::sync::Mutex<Inputs>,
    /// Serializes rewrites of `<cache_dir>/provider-models.json`.
    listed_cache: tokio::sync::Mutex<()>,
    cache_dir: Option<PathBuf>,
    credentials: Arc<dyn CredentialStore>,
    http: reqwest::Client,
    /// The next `ProviderLayer` or `ModelPolicyLayer` ordinal.
    next_layer: AtomicU64,
    /// Generation counter bumped whenever the base published snapshot or provider list changes.
    changes: watch::Sender<u64>,
    /// Live scoped views derived from this registry; pruned lazily.
    scopes: Mutex<Vec<Weak<Scope>>>,
    /// The refresh timer; replaced by `reload` from any view, aborted when the root drops.
    timer: Mutex<Option<AbortHandle>>,
    /// Account usage by credential slot.
    usage: Mutex<self::usage::UsageReports>,
    /// Bumped whenever a usage report changes.
    usage_changes: watch::Sender<u64>,
    /// Test support: answers requests to these providers from a script instead of the network.
    #[cfg(feature = "testing")]
    script: RwLock<Option<Script>>,
}

/// A scripted stream installed by `testing::serve_scripted`.
#[cfg(feature = "testing")]
pub(crate) struct Script {
    pub(crate) streamer: Arc<dyn Streamer>,
    /// Provider ids listed when the script was installed.
    pub(crate) providers: HashSet<String>,
}

#[cfg(feature = "testing")]
impl Models {
    /// Installs the scripted stream, replacing any earlier one; see `testing::serve_scripted`.
    pub(crate) fn set_script(&self, script: Script) {
        *self
            .view
            .shared
            .script
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(script);
    }

    /// The scripted stream serving `provider`, if one is installed.
    fn script_for(&self, provider: &str) -> Option<Arc<dyn Streamer>> {
        self.view
            .shared
            .script
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .filter(|script| script.providers.contains(provider))
            .map(|script| script.streamer.clone())
    }
}
