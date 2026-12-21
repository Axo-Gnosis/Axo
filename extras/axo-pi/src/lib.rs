//! pi as axo model providers.
//!
//! [`Pi::start`] runs pi's own library in a private Bun helper process and publishes one
//! provider, `pi-<pi provider id>`, for each account pi has on file. pi signs in, refreshes
//! tokens, shapes requests and makes the calls; the helper follows pi's files and the
//! published set follows them. See the crate README for what the host supplies.

mod cache;
mod helper;
mod provider;
mod usage;
mod wire;

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};

use axo_ai::{Error, LoginInteraction, Models, ProviderLayer};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::helper::{BUNDLE, BUNDLE_PACKAGE, Config, Helper, shut_down};

/// Every provider this crate publishes is `PREFIX` + pi's provider id.
pub const PREFIX: &str = "pi-";

/// The credential owner of every published provider.
const OWNER: &str = "axo-pi";

/// The helper, built from `helper/` (see the README).
const BUNDLE_JS: &str = include_str!("../helper/dist/pi-helper.js");
/// pi's package manifest. pi reads its own version, which pi.dev serves model catalogs by,
/// from the nearest `package.json` above the bundle.
const BUNDLE_PACKAGE_JSON: &str = include_str!("../helper/dist/package.json");

#[derive(Debug, Clone)]
pub struct Options {
    /// The Bun that runs the helper.
    pub bun: PathBuf,
    /// A directory this crate owns: the helper bundle, the accounts cache, the helper's
    /// socket, and the login and model files in `Credentials::Separate`.
    pub dir: PathBuf,
    /// The helper's whole environment. pi needs `HOME` and `PATH`.
    pub env: axo::EnvMap,
    pub credentials: Credentials,
    /// Also publish providers pi can use only through an environment variable.
    pub ambient: bool,
}

/// Where pi keeps logins.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Credentials {
    /// pi's own agent directory (`$PI_CODING_AGENT_DIR`, else `~/.pi/agent`): an installed pi
    /// and this crate see the same logins and the same `models.json`.
    #[default]
    Shared,
    /// Files under `Options::dir`, starting empty; pi's own files are not read.
    Separate,
}

/// What [`Pi::status`] reports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    /// Whether pi's credential directory exists. `false` in shared mode before the first
    /// sign-in on a machine without pi.
    pub set_up: bool,
    pub helper: HelperState,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HelperState {
    Starting,
    Running,
    /// The last start failed, or the helper exited. The only state the next call restarts
    /// from.
    Failed(String),
    /// [`Pi::shutdown`] stopped it; no call starts it again.
    Stopped,
}

/// One published provider.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Account {
    /// The axo provider id: `PREFIX` + `pi_provider`.
    pub provider: String,
    pub pi_provider: String,
    pub name: String,
    pub method: Method,
    /// Whether [`Pi::sign_out`] removes it: only a sign-in pi stored itself.
    pub can_sign_out: bool,
    /// How many models it publishes.
    pub models: usize,
}

/// How an account signs in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Method {
    /// A subscription login pi stored.
    Oauth,
    /// An API key pi stored.
    ApiKey,
    /// A key in pi's `models.json`.
    Config,
    /// A key pi finds in the environment or elsewhere outside its files
    /// (`Options::ambient`).
    Ambient,
}

/// A provider pi can sign in to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignInOption {
    pub pi_provider: String,
    pub name: String,
    /// Each method (`Oauth` or `ApiKey`) with its label.
    pub methods: Vec<(Method, String)>,
}

/// pi's providers in a host. Clones share one helper.
#[derive(Clone)]
pub struct Pi {
    inner: Arc<Inner>,
}

pub(crate) struct Inner {
    helper: Helper,
    layer: ProviderLayer,
    http: reqwest::Client,
    dir: PathBuf,
    /// Handed to every provider's callbacks.
    this: Weak<Inner>,
    /// The accounts published now. Its lock is held while the layer is replaced, so the two
    /// agree, and fences `shutdown`: nothing is published once the helper is stopped.
    published: Mutex<Vec<wire::Account>>,
    follow: Mutex<Option<JoinHandle<()>>>,
}

impl Pi {
    /// Publishes the cached providers, then starts the helper and follows pi's files.
    /// Must be called inside a Tokio runtime. Fails only when `dir` cannot be prepared.
    pub fn start(
        models: &Models,
        supervisor: Arc<axo::ProcessSupervisor>,
        options: Options,
    ) -> Result<Pi, Error> {
        let dir = std::path::absolute(&options.dir)?;
        std::fs::create_dir_all(&dir)?;
        install(&dir)?;
        let dir_text = dir
            .to_str()
            .ok_or_else(|| Error::Config(format!("pi directory {} is not UTF-8", dir.display())))?;
        let open = serde_json::to_value(wire::OpenArgs {
            credentials: options.credentials,
            dir: dir_text,
            ambient: options.ambient,
        })?;
        let cached = cache::read(&dir);
        let (helper, changed) = Helper::new(
            Config {
                bun: options.bun,
                dir: dir.clone(),
                env: options.env,
                open,
            },
            supervisor,
            !cached.is_empty(),
        );
        let inner = Arc::new_cyclic(|this| Inner {
            helper,
            layer: models.provider_layer(),
            http: reqwest::Client::new(),
            dir,
            this: this.clone(),
            published: Mutex::new(Vec::new()),
            follow: Mutex::new(None),
        });
        inner.publish(&mut inner.published.lock().unwrap(), cached);
        let follow = tokio::spawn(follow(Arc::downgrade(&inner), changed));
        *inner.follow.lock().unwrap() = Some(follow);
        Ok(Pi { inner })
    }

    pub fn status(&self) -> Status {
        Status {
            set_up: self.inner.helper.set_up(),
            helper: self.inner.helper.state(),
        }
    }

    /// The accounts published now.
    pub fn accounts(&self) -> Vec<Account> {
        self.inner
            .published
            .lock()
            .unwrap()
            .iter()
            .map(|account| Account {
                provider: format!("{PREFIX}{}", account.provider),
                pi_provider: account.provider.clone(),
                name: account.name.clone(),
                method: account.method,
                can_sign_out: account.can_sign_out,
                models: account.models.len(),
            })
            .collect()
    }

    /// What pi can sign in to.
    pub async fn sign_in_options(&self) -> Result<Vec<SignInOption>, Error> {
        let value = self
            .inner
            .helper
            .call("signInOptions", json!({}), None)
            .await?;
        let options: Vec<wire::SignInOption> = serde_json::from_value(value)?;
        Ok(options
            .into_iter()
            .map(|option| SignInOption {
                pi_provider: option.provider,
                name: option.name,
                methods: option
                    .methods
                    .into_iter()
                    .map(|method| (method.method, method.label))
                    .collect(),
            })
            .collect())
    }

    /// Signs in to `provider` (pi's id, with or without `PREFIX`) with pi's own login,
    /// asking through `interaction`; returns once the provider is published. Signing in
    /// again replaces pi's stored credential. Cancel by dropping the future.
    pub async fn sign_in(
        &self,
        provider: &str,
        method: Method,
        interaction: &dyn LoginInteraction,
    ) -> Result<(), Error> {
        if matches!(method, Method::Config | Method::Ambient) {
            return Err(Error::Auth(format!(
                "pi cannot sign in with {method:?}; use Oauth or ApiKey"
            )));
        }
        let args = json!({ "provider": pi_id(provider), "method": method });
        self.inner
            .helper
            .call("signIn", args, Some(interaction))
            .await?;
        self.inner.relist(false).await
    }

    /// Removes pi's stored sign-in for `provider` (with or without `PREFIX`); returns once
    /// the provider is gone.
    pub async fn sign_out(&self, provider: &str) -> Result<(), Error> {
        let args = json!({ "provider": pi_id(provider) });
        self.inner.helper.call("signOut", args, None).await?;
        self.inner.relist(false).await
    }

    /// Rereads pi's files, fetches its model catalogs, and republishes.
    pub async fn refresh(&self) -> Result<(), Error> {
        self.inner.relist(true).await
    }

    /// Stops the helper and removes the providers. The cache file stays, so the next start
    /// publishes them again at once.
    pub async fn shutdown(&self) {
        let follow = self.inner.follow.lock().unwrap().take();
        if let Some(follow) = follow {
            follow.abort();
        }
        self.inner.helper.shutdown().await;
        let mut published = self.inner.published.lock().unwrap();
        if let Err(error) = self.inner.layer.replace(Vec::new()) {
            tracing::warn!("cannot remove pi's providers: {error}");
        }
        published.clear();
    }
}

impl Inner {
    /// Asks the helper for the accounts and publishes them.
    async fn relist(&self, network: bool) -> Result<(), Error> {
        let value = self
            .helper
            .call("accounts", json!({ "network": network }), None)
            .await?;
        let reply: wire::Accounts = serde_json::from_value(value)?;
        let mut published = self.published.lock().unwrap();
        if self.helper.stopped() {
            return Err(shut_down());
        }
        self.helper.set_set_up(reply.set_up);
        if let Err(error) = cache::write(&self.dir, &reply.accounts) {
            tracing::warn!("cannot write pi's accounts cache: {error}");
        }
        self.publish(&mut published, reply.accounts);
        Ok(())
    }

    /// Replaces the published providers with `accounts`, on the `published` guard the caller
    /// holds. An account whose provider axo refuses is left out with a warning.
    fn publish(&self, published: &mut Vec<wire::Account>, accounts: Vec<wire::Account>) {
        let entries = accounts
            .iter()
            .filter_map(|account| {
                let provider = provider::provider_for(account, &self.this, &self.http);
                match provider.validate() {
                    Ok(()) => Some((OWNER.to_owned(), provider, None)),
                    Err(error) => {
                        tracing::warn!("skipping pi provider {}: {error}", account.provider);
                        None
                    }
                }
            })
            .collect();
        if let Err(error) = self.layer.replace(entries) {
            tracing::warn!("cannot publish pi's providers: {error}");
            return;
        }
        *published = accounts;
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        if let Some(follow) = self.follow.get_mut().unwrap().take() {
            follow.abort();
        }
    }
}

/// Publishes the helper's accounts, offline then with catalogs, then again on every change
/// pi's files report. Holds `pi` weakly so dropping every `Pi` ends it.
async fn follow(pi: Weak<Inner>, mut changed: mpsc::UnboundedReceiver<()>) {
    for network in [false, true] {
        let Some(inner) = pi.upgrade() else { return };
        if let Err(error) = inner.relist(network).await {
            tracing::warn!("pi accounts: {error}");
            break;
        }
    }
    while changed.recv().await.is_some() {
        while changed.try_recv().is_ok() {}
        let Some(inner) = pi.upgrade() else { return };
        if let Err(error) = inner.relist(false).await {
            tracing::warn!("pi accounts: {error}");
        }
    }
}

/// Writes the embedded bundle and pi's manifest to `<dir>` when missing or different.
fn install(dir: &Path) -> Result<(), Error> {
    for (name, contents) in [(BUNDLE, BUNDLE_JS), (BUNDLE_PACKAGE, BUNDLE_PACKAGE_JSON)] {
        let path = dir.join(name);
        match std::fs::read(&path) {
            Ok(current) if current == contents.as_bytes() => {}
            _ => std::fs::write(&path, contents)?,
        }
    }
    Ok(())
}

/// pi's provider id from an id with or without `PREFIX`.
fn pi_id(provider: &str) -> &str {
    provider.strip_prefix(PREFIX).unwrap_or(provider)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_arguments_take_either_id() {
        assert_eq!(pi_id("pi-openai-codex"), "openai-codex");
        assert_eq!(pi_id("openai-codex"), "openai-codex");
    }
}
