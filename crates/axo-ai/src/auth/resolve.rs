//! Config-value interpolation, the per-request auth lookup, and the sign-in status.

use std::collections::BTreeMap;
use std::sync::Arc;

use futures::FutureExt;

use crate::auth::provider::{ExternalAuth, KeyAuth, ProviderLogin};
use crate::auth::{
    AuthActions, AuthState, Credential, CredentialSource, CredentialStore, ModelAuth,
    ProviderStatus,
};
use crate::error::Error;
use crate::types::now_ms;

/// What axo knows about one provider's sign-in: its slot and methods, read by request auth
/// (`resolve_auth`), `status`, login and logout.
pub(crate) struct ProviderAuth {
    pub id: String,
    /// Display name; hosts fall back to `id`.
    pub name: Option<String>,
    /// Opaque storage key bound to the provider origin at construction.
    pub slot: String,
    /// The raw `apiKey` from `models.jsonc`; resolved here with [`resolve_config_value`].
    pub config_api_key: Option<String>,
    pub key: Option<KeyAuth>,
    pub login: Option<Arc<dyn ProviderLogin>>,
    pub external: Option<Arc<dyn ExternalAuth>>,
}

impl ProviderAuth {
    /// Reject a login or refresh result before it reaches storage: an OAuth credential needs
    /// an access token, an API key needs a key method, and the login must be able to turn
    /// the credential into request auth.
    pub(crate) fn validate_login_credential(&self, credential: &Credential) -> Result<(), Error> {
        match credential {
            Credential::Oauth { access, .. } if access.is_empty() => {
                return Err(Error::LoginRequired {
                    provider: self.id.clone(),
                });
            }
            Credential::ApiKey { .. } if self.key.is_none() => {
                return Err(Error::Auth(format!(
                    "provider {}: login returned an API key, which this provider does not accept",
                    self.id
                )));
            }
            _ => {}
        }
        if let Some(login) = &self.login {
            login.auth(credential)?;
        }
        Ok(())
    }

    /// A provider with no sign-in method, or an optional key, runs without a credential.
    fn optional(&self) -> bool {
        match &self.key {
            Some(key) => key.optional,
            None => self.login.is_none() && self.external.is_none(),
        }
    }

    /// The first non-empty environment variable of the key method.
    fn env_credential(&self, env: impl Fn(&str) -> Option<String>) -> Option<(&str, String)> {
        self.key.as_ref()?.env.iter().find_map(|name| {
            env(name)
                .filter(|value| !value.is_empty())
                .map(|value| (name.as_str(), value))
        })
    }
}

/// OAuth tokens are refreshed when they expire within this window.
const REFRESH_MARGIN_MS: i64 = 5 * 60 * 1000;

/// Resolves a config value (API key, header value):
/// - values starting with `!` are rejected; the host must resolve commands;
/// - `$NAME` / `${NAME}` interpolate environment variables, `$$` is a literal `$` and
///   `$!` a literal `!`; anything else is literal.
pub fn resolve_config_value(value: &str) -> Result<String, Error> {
    if value.starts_with('!') {
        return Err(Error::Config(
            "command config values starting with '!' are not supported; the host resolves them before passing configuration".into(),
        ));
    }

    let mut resolved = String::new();
    let mut missing: Vec<&str> = Vec::new();
    let mut env_part =
        |name, resolved: &mut String| match std::env::var(name).ok().filter(|v| !v.is_empty()) {
            Some(found) => resolved.push_str(&found),
            None if !missing.contains(&name) => missing.push(name),
            None => {}
        };
    let mut rest = value;
    while let Some(dollar) = rest.find('$') {
        resolved.push_str(&rest[..dollar]);
        let after = &rest[dollar + 1..];
        if let Some(escaped @ ('$' | '!')) = after.chars().next() {
            resolved.push(escaped);
            rest = &after[1..];
        } else if let Some(braced) = after.strip_prefix('{') {
            let Some(end) = braced.find('}') else {
                resolved.push('$');
                rest = after;
                continue;
            };
            let name = &braced[..end];
            if !name.is_empty() && env_name_prefix_len(name) == name.len() {
                env_part(name, &mut resolved);
            } else {
                resolved.push_str(&rest[dollar..dollar + end + 3]);
            }
            rest = &braced[end + 1..];
        } else {
            let len = env_name_prefix_len(after);
            if len > 0 {
                env_part(&after[..len], &mut resolved);
            } else {
                resolved.push('$');
            }
            rest = &after[len..];
        }
    }
    resolved.push_str(rest);

    match missing.as_slice() {
        [] => Ok(resolved),
        [name] => Err(Error::Config(format!(
            "Failed to resolve config value from environment variable: {name}"
        ))),
        names => Err(Error::Config(format!(
            "Failed to resolve config value from environment variables: {}",
            names.join(", ")
        ))),
    }
}

/// Length of the `[A-Za-z_][A-Za-z0-9_]*` prefix of `text`.
fn env_name_prefix_len(text: &str) -> usize {
    let bytes = text.as_bytes();
    if !bytes
        .first()
        .is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_')
    {
        return 0;
    }
    bytes
        .iter()
        .take_while(|b| b.is_ascii_alphanumeric() || **b == b'_')
        .count()
}

/// What is configured for `info`'s sign-in and what the host may offer. Never resolves
/// config values, refreshes, or touches the network.
pub(crate) async fn status(
    info: &ProviderAuth,
    store: &dyn CredentialStore,
    env: impl Fn(&str) -> Option<String>,
) -> Result<ProviderStatus, Error> {
    let stored = store.get(&info.slot).await?;
    Ok(stored_status(info, stored.as_ref(), env).await)
}

/// `status` given `info`'s already-read stored credential: config key, then a compatible
/// stored credential, then the external sign-in (asked here), then the key's environment.
pub(crate) async fn stored_status(
    info: &ProviderAuth,
    stored: Option<&Credential>,
    env: impl Fn(&str) -> Option<String>,
) -> ProviderStatus {
    let external = match &info.external {
        Some(external) => Some(external.status().await),
        None => None,
    };
    let source = if info.key.is_some() && info.config_api_key.is_some() {
        Some(CredentialSource::Config)
    } else {
        stored.and_then(|credential| stored_source(info, credential))
    }
    .or_else(|| {
        external
            .as_ref()
            .filter(|external| external.signed_in)
            .map(|external| CredentialSource::External(external.label.clone()))
    })
    .or_else(|| {
        info.env_credential(env)
            .map(|(name, _)| CredentialSource::Env(name.to_owned()))
    });
    let state = match (&source, info.optional()) {
        (Some(_), _) => AuthState::SignedIn,
        (None, true) => AuthState::NotNeeded,
        (None, false) => AuthState::SignedOut,
    };
    let external = external.as_ref();
    ProviderStatus {
        state,
        source,
        actions: AuthActions {
            set_key: info.key.is_some(),
            login: info.login.is_some() || external.is_some_and(|e| e.can_login),
            logout: stored.is_some() || external.is_some_and(|e| e.signed_in && e.can_logout),
        },
    }
}

/// Merges a sign-in method's auth into `auth`: its key, metadata and base URL (unless
/// `models.jsonc` set one), and each header `models.jsonc` does not already set.
fn merge(auth: &mut ModelAuth, from: ModelAuth, config_base_url: bool) {
    auth.api_key = from.api_key;
    auth.credential_metadata = from.credential_metadata;
    if !config_base_url {
        auth.base_url = from.base_url;
    }
    for (name, value) in from.headers {
        if !auth
            .headers
            .keys()
            .any(|existing| existing.eq_ignore_ascii_case(&name))
        {
            auth.headers.insert(name, value);
        }
    }
}

/// The source a stored credential counts as, or `None` when the provider does not accept it:
/// a login with a non-empty access token, or a non-empty API key with a key method.
fn stored_source(info: &ProviderAuth, credential: &Credential) -> Option<CredentialSource> {
    match credential {
        Credential::Oauth { access, .. } if !access.is_empty() && info.login.is_some() => {
            Some(CredentialSource::Oauth)
        }
        Credential::ApiKey { key } if !key.is_empty() && info.key.is_some() => {
            Some(CredentialSource::ApiKey)
        }
        _ => None,
    }
}

/// Applies a stored credential the provider accepts; returns whether it did.
fn apply_stored(
    info: &ProviderAuth,
    credential: Credential,
    auth: &mut ModelAuth,
    config_base_url: bool,
) -> Result<bool, Error> {
    if stored_source(info, &credential).is_none() {
        return Ok(false);
    }
    match credential {
        Credential::ApiKey { key } => auth.api_key = Some(key),
        oauth => {
            if let Some(login) = &info.login {
                merge(auth, login.auth(&oauth)?, config_base_url);
            }
        }
    }
    Ok(true)
}

/// Resolves `models.jsonc` keys and headers, then the provider's sign-in methods in order: the
/// stored credential (refreshing a login that expires within 5 minutes), the external
/// credential, then the key's environment variables.
pub(crate) async fn resolve_auth(
    info: Arc<ProviderAuth>,
    store: Arc<dyn CredentialStore>,
    headers: BTreeMap<String, String>,
    config_base_url: bool,
) -> Result<ModelAuth, Error> {
    let config_key = info.key.is_some() && info.config_api_key.is_some();
    let mut auth = if config_key || !headers.is_empty() {
        let info = Arc::clone(&info);
        tokio::task::spawn_blocking(move || {
            Ok::<_, Error>(ModelAuth {
                api_key: match (&info.key, &info.config_api_key) {
                    (Some(_), Some(key)) => Some(resolve_config_value(key)?),
                    _ => None,
                }
                .filter(|key| !key.is_empty()),
                headers: headers
                    .into_iter()
                    .map(|(name, value)| resolve_config_value(&value).map(|value| (name, value)))
                    .collect::<Result<_, _>>()?,
                ..ModelAuth::default()
            })
        })
        .await
        .map_err(|error| Error::Config(error.to_string()))??
    } else {
        ModelAuth::default()
    };
    let mut resolved = auth.api_key.is_some();
    if !resolved {
        let stored = match (store.get(&info.slot).await?, &info.login) {
            (Some(Credential::Oauth { expires, .. }), Some(login))
                if now_ms() + REFRESH_MARGIN_MS >= expires =>
            {
                refresh(&info, Arc::clone(login), &store).await?
            }
            (other, _) => other,
        };
        if let Some(credential) = stored {
            resolved = apply_stored(&info, credential, &mut auth, config_base_url)?;
        }
    }
    if !resolved
        && let Some(external) = &info.external
        && let Some(external) = external.resolve().await?
    {
        merge(&mut auth, external, config_base_url);
        resolved = true;
    }
    if !resolved && let Some((_, key)) = info.env_credential(|name| std::env::var(name).ok()) {
        auth.api_key = Some(key);
        resolved = true;
    }
    if resolved || info.optional() {
        Ok(auth)
    } else if info.key.is_some() {
        Err(Error::NoApiKey {
            provider: info.id.clone(),
        })
    } else {
        Err(Error::LoginRequired {
            provider: info.id.clone(),
        })
    }
}

/// Refreshes the provider's OAuth credential under the store's exclusive lock. The store is
/// re-read under the lock, so a refresh another request or process finished is reused (and a
/// logout is respected). Returns the current credential.
async fn refresh(
    info: &Arc<ProviderAuth>,
    login: Arc<dyn ProviderLogin>,
    store: &Arc<dyn CredentialStore>,
) -> Result<Option<Credential>, Error> {
    // The lock and the rotated token live together in one spawned update: a cancelled request
    // can neither release the lock mid-refresh nor drop the new credential before it is saved.
    let (store, slot) = (Arc::clone(store), info.slot.clone());
    let refresh_info = Arc::clone(info);
    tokio::spawn(async move {
        store
            .update(
                &slot,
                Box::new(move |current: Option<Credential>| {
                    async move {
                        match current {
                            Some(credential @ Credential::Oauth { expires, .. })
                                if now_ms() + REFRESH_MARGIN_MS >= expires =>
                            {
                                let credential = login.refresh(credential).await?;
                                refresh_info.validate_login_credential(&credential)?;
                                Ok(Some(credential))
                            }
                            _ => Ok(None),
                        }
                    }
                    .boxed()
                }),
            )
            .await
    })
    .await
    .map_err(|err| Error::Auth(format!("{} token refresh error: {err}", info.id)))?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{FileCredentialStore, Models, ModelsConfig, ModelsOptions};

    fn login_only_info() -> ProviderAuth {
        ProviderAuth {
            id: "custom-oauth".into(),
            name: None,
            slot: "runtime/custom-oauth".into(),
            config_api_key: Some("!must not evaluate".into()),
            key: None,
            login: Some(Arc::new(KeyLogin)),
            external: None,
        }
    }

    fn oauth(access: &str, expires: i64) -> Credential {
        Credential::Oauth {
            access: access.into(),
            refresh: "synthetic-refresh".into(),
            expires,
            headers: BTreeMap::from([("X-OAuth".into(), "credential".into())]),
            base_url: Some("https://custom.example".into()),
            extra: Default::default(),
        }
    }

    struct KeyLogin;

    #[async_trait::async_trait]
    impl ProviderLogin for KeyLogin {
        async fn login(
            &self,
            _: &dyn crate::auth::provider::LoginInteraction,
        ) -> Result<Credential, Error> {
            Ok(Credential::ApiKey {
                key: "synthetic-key".into(),
            })
        }

        async fn refresh(&self, _: Credential) -> Result<Credential, Error> {
            Ok(Credential::ApiKey {
                key: "synthetic-key".into(),
            })
        }
    }

    #[tokio::test]
    async fn login_only_rejects_config_env_and_wrong_store_credentials() {
        let dir = tempfile::tempdir().unwrap();
        let store: Arc<dyn CredentialStore> =
            Arc::new(FileCredentialStore::new(dir.path().join("auth.json")));
        let info = Arc::new(login_only_info());
        // Credentials from another origin must not authorize the winning provider.
        store
            .set("loaded/custom-oauth", oauth("other-origin", i64::MAX))
            .await
            .unwrap();
        for credential in [
            None,
            Some(Credential::ApiKey {
                key: "stored-key".into(),
            }),
            Some(oauth("", i64::MAX)),
        ] {
            let stored = credential.is_some();
            if let Some(credential) = credential {
                store.set(&info.slot, credential).await.unwrap();
            } else {
                store.remove(&info.slot).await.unwrap();
            }
            let status = status(&info, store.as_ref(), |_| panic!("must not read env"))
                .await
                .unwrap();
            assert_eq!(status.state, AuthState::SignedOut);
            assert_eq!(status.source, None);
            assert_eq!(
                status.actions,
                AuthActions {
                    set_key: false,
                    login: true,
                    logout: stored,
                }
            );
            let error = resolve_auth(info.clone(), store.clone(), BTreeMap::new(), false)
                .await
                .unwrap_err();
            assert!(matches!(&error, Error::LoginRequired { provider } if provider == &info.id));
            assert_eq!(error.to_string(), "Log in to custom-oauth");
        }

        store
            .set(&info.slot, oauth("synthetic-access", i64::MAX))
            .await
            .unwrap();
        assert_eq!(
            status(&info, store.as_ref(), |_| panic!("must not read env"))
                .await
                .unwrap()
                .source,
            Some(CredentialSource::Oauth),
        );
        let auth = resolve_auth(
            info.clone(),
            store.clone(),
            BTreeMap::from([("x-oauth".into(), "config".into())]),
            false,
        )
        .await
        .unwrap();
        assert_eq!(auth.api_key.as_deref(), Some("synthetic-access"));
        assert_eq!(auth.base_url.as_deref(), Some("https://custom.example"));
        assert_eq!(
            auth.headers,
            BTreeMap::from([("x-oauth".into(), "config".into())])
        );
        let auth = resolve_auth(info, store, BTreeMap::new(), true)
            .await
            .unwrap();
        assert_eq!(auth.base_url, None);
        assert_eq!(
            auth.headers.get("X-OAuth").map(String::as_str),
            Some("credential")
        );
    }

    #[tokio::test]
    async fn login_only_rejects_wrong_kind_callback_before_write() {
        let dir = tempfile::tempdir().unwrap();
        let store: Arc<dyn CredentialStore> =
            Arc::new(FileCredentialStore::new(dir.path().join("auth.json")));
        let info = login_only_info();
        let expired = oauth("expired", 0);
        store.set(&info.slot, expired.clone()).await.unwrap();
        let key = KeyLogin.refresh(expired.clone()).await.unwrap();
        assert!(matches!(
            info.validate_login_credential(&key),
            Err(Error::Auth(message)) if message.contains("does not accept")
        ));
        assert!(matches!(
            info.validate_login_credential(&oauth("", i64::MAX)),
            Err(Error::LoginRequired { .. })
        ));
        let info = Arc::new(info);
        assert!(matches!(
            resolve_auth(info.clone(), store.clone(), BTreeMap::new(), false).await,
            Err(Error::Auth(message)) if message.contains("does not accept")
        ));
        assert_eq!(store.get(&info.slot).await.unwrap(), Some(expired));

        // A login that returns an API key is valid for a provider that also takes keys.
        let mut info = Arc::try_unwrap(info).ok().unwrap();
        info.key = Some(KeyAuth::default());
        info.config_api_key = None;
        info.validate_login_credential(&key).unwrap();
        let slot = info.slot.clone();
        let auth = resolve_auth(Arc::new(info), store.clone(), BTreeMap::new(), false)
            .await
            .unwrap();
        assert_eq!(auth.api_key.as_deref(), Some("synthetic-key"));
        assert_eq!(store.get(&slot).await.unwrap(), Some(key));
    }

    // Simulate another process replacing the credential between the initial read and lock.
    struct ReplacedStore {
        file: FileCredentialStore,
        replacement: Option<Credential>,
    }

    #[async_trait::async_trait]
    impl CredentialStore for ReplacedStore {
        async fn get(&self, slot: &str) -> Result<Option<Credential>, Error> {
            self.file.get(slot).await
        }

        async fn set(&self, slot: &str, credential: Credential) -> Result<(), Error> {
            self.file.set(slot, credential).await
        }

        async fn remove(&self, slot: &str) -> Result<(), Error> {
            self.file.remove(slot).await
        }

        async fn update(
            &self,
            slot: &str,
            update: crate::auth::CredentialUpdate,
        ) -> Result<Option<Credential>, Error> {
            match &self.replacement {
                Some(credential) => self.file.set(slot, credential.clone()).await?,
                None => self.file.remove(slot).await?,
            }
            self.file.update(slot, update).await
        }
    }

    #[tokio::test]
    async fn login_only_rechecks_credential_after_locked_refresh() {
        let dir = tempfile::tempdir().unwrap();
        let info = Arc::new(login_only_info());
        for replacement in [
            None,
            Some(Credential::ApiKey {
                key: "raced-key".into(),
            }),
            Some(oauth("", i64::MAX)),
            Some(oauth("rotated", i64::MAX)),
        ] {
            let valid = matches!(&replacement, Some(Credential::Oauth { access, .. }) if !access.is_empty());
            let store: Arc<dyn CredentialStore> = Arc::new(ReplacedStore {
                file: FileCredentialStore::new(dir.path().join("auth.json")),
                replacement: replacement.clone(),
            });
            store.set(&info.slot, oauth("expired", 0)).await.unwrap();
            let result = resolve_auth(info.clone(), store.clone(), BTreeMap::new(), false).await;
            if valid {
                assert_eq!(result.unwrap().api_key.as_deref(), Some("rotated"));
            } else {
                assert!(matches!(result, Err(Error::LoginRequired { .. })));
            }
            assert_eq!(store.get(&info.slot).await.unwrap(), replacement);
        }
    }

    #[tokio::test]
    async fn status_follows_auth_order_without_resolving_or_refreshing() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(FileCredentialStore::new(dir.path().join("auth.json")));
        let mut info = ProviderAuth {
            id: "custom".into(),
            name: None,
            slot: "loaded/custom".into(),
            config_api_key: Some("!must not execute".into()),
            key: Some(KeyAuth {
                env: vec!["EMPTY".into(), "FIRST".into(), "SECOND".into()],
                optional: true,
            }),
            login: Some(Arc::new(KeyLogin)),
            external: None,
        };
        let env = |name: &str| {
            Some(
                if name == "EMPTY" {
                    ""
                } else {
                    "environment-key"
                }
                .to_owned(),
            )
        };
        let source = async |info: &ProviderAuth, env: &dyn Fn(&str) -> Option<String>| {
            status(info, store.as_ref(), env).await.unwrap().source
        };
        store
            .set(
                &info.slot,
                Credential::ApiKey {
                    key: "stored".into(),
                },
            )
            .await
            .unwrap();
        assert_eq!(source(&info, &env).await, Some(CredentialSource::Config));
        info.config_api_key = None;
        assert_eq!(source(&info, &env).await, Some(CredentialSource::ApiKey));
        // A blank stored key is not used by a request, so it does not count as signed in.
        store
            .set(&info.slot, Credential::ApiKey { key: String::new() })
            .await
            .unwrap();
        assert_eq!(
            source(&info, &env).await,
            Some(CredentialSource::Env("FIRST".into()))
        );
        let expired = Credential::Oauth {
            access: "expired".into(),
            refresh: "must not refresh".into(),
            expires: 0,
            headers: Default::default(),
            base_url: None,
            extra: Default::default(),
        };
        store.set(&info.slot, expired.clone()).await.unwrap();
        assert_eq!(source(&info, &env).await, Some(CredentialSource::Oauth));
        assert_eq!(store.get(&info.slot).await.unwrap(), Some(expired));
        store.remove(&info.slot).await.unwrap();
        assert_eq!(
            source(&info, &env).await,
            Some(CredentialSource::Env("FIRST".into()))
        );
        assert_eq!(source(&info, &|_| Some(String::new())).await, None);
        let none = status(&info, store.as_ref(), |_| None).await.unwrap();
        assert_eq!(none.state, AuthState::NotNeeded);
        assert!(!none.actions.logout);

        let models = Models::load(ModelsOptions {
            cache_dir: None,
            extended_context: false,
            config: ModelsConfig::parse_jsonc(r#"{"providers":{"custom":{}}}"#).unwrap(),
            credentials: store,
            http_client: None,
            websocket_client: None,
        })
        .await
        .unwrap();
        assert_eq!(
            models.status("custom").await.unwrap(),
            ProviderStatus {
                state: AuthState::NotNeeded,
                source: None,
                actions: AuthActions {
                    set_key: true,
                    login: false,
                    logout: false,
                },
            }
        );
        assert!(matches!(
            models.status("unknown").await,
            Err(Error::Config(message)) if message == "unknown provider: unknown"
        ));
        let providers = models.providers();
        assert!(providers.windows(2).all(|pair| pair[0].id < pair[1].id));
        let custom = providers.iter().find(|info| info.id == "custom").unwrap();
        assert_eq!(
            custom.auth,
            vec![crate::AuthMethodInfo::Key(KeyAuth {
                env: vec![],
                optional: true
            })]
        );
    }
}
