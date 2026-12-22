use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak};

use tokio::sync::watch;

use crate::api::{ProviderStream, ProviderTransport, RequestRewrite};
use crate::auth::provider::{
    AuthMethod, ExternalAuth, KeyAuth, LoginInteraction, Provider, ProviderLogin, ProviderModels,
    ProviderUsage,
};
use crate::auth::resolve::{ProviderAuth, resolve_auth, status, stored_status};
use crate::auth::{Credential, ModelAuth, ProviderStatus};
use crate::error::Error;
use crate::model::{ApiKind, Model};

use super::build::Loaded;
use super::policy::{BlockedModel, ModelPolicyLayer, ModelRules, Policy, origins};
use super::{
    AuthMethodInfo, Models, ModelsSnapshot, ProviderInfo, ProviderLayer, ProviderOrigin, Shared,
};

/// A scoped overlay above `Shared`'s base state: its own `register`/`ProviderLayer`s win over
/// base providers for callers using the scoped `Models`, without affecting base or other scopes.
pub(super) struct Scope {
    state: RwLock<Overlay>,
    changes: watch::Sender<u64>,
}

impl Scope {
    fn read(&self) -> RwLockReadGuard<'_, Overlay> {
        self.state.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, Overlay> {
        self.state.write().unwrap_or_else(PoisonError::into_inner)
    }

    fn notify(&self, changed: bool) {
        if changed {
            self.changes.send_modify(|g| *g += 1);
        }
    }
}

/// Runtime model lists by credential slot, as `ProviderModels::list` last returned them.
pub(super) type Listed = HashMap<String, Vec<Arc<Model>>>;

pub(super) struct State {
    loaded: Loaded,
    pub(super) listed: Listed,
    overlay: Overlay,
}

impl State {
    pub(super) fn new(loaded: Loaded, listed: Listed) -> Self {
        let overlay = Overlay::new(&loaded, &listed, None);
        Self {
            loaded,
            listed,
            overlay,
        }
    }

    fn rebuild(&mut self) -> bool {
        self.overlay.rebuild(&self.loaded, &self.listed, None)
    }
}

struct Overlay {
    /// One slot per provider id; a registration fully replaces its loaded provider.
    registered: BTreeMap<String, Registered>,
    /// Non-empty layers by ordinal; the newest containing an id beats the registration.
    layers: BTreeMap<u64, BTreeMap<String, Layered>>,
    /// Model policy layers by ordinal: origin and rules.
    policies: BTreeMap<u64, Policy>,
    published: Published,
}

#[derive(Default)]
struct Published {
    /// Admitted loaded models of providers that are not replaced, then the runtime winners'
    /// admitted rows.
    snapshot: Arc<[Arc<Model>]>,
    by_id: Vec<usize>,
    providers: Vec<ProviderInfo>,
    /// Rows a policy layer rejects, sorted by provider and id.
    blocked: Vec<BlockedModel>,
}

impl Published {
    fn build(
        loaded: &Loaded,
        listed: &Listed,
        winners: &BTreeMap<&str, (&Registered, ProviderOrigin)>,
        policies: &[&Policy],
    ) -> Self {
        let mut blocked = Vec::new();
        let snapshot: Arc<[Arc<Model>]> = loaded
            .models
            .iter()
            .filter(|model| !winners.contains_key(model.provider.as_str()))
            .chain(winners.values().flat_map(|(registered, _)| {
                registered
                    .list_models
                    .as_ref()
                    .and_then(|_| listed.get(&registered.auth.slot))
                    .unwrap_or(&registered.models)
            }))
            .filter(|model| {
                let by = origins(policies.iter().copied(), |filter| {
                    !filter.admits(&model.provider, &model.id)
                });
                if by.is_empty() {
                    return true;
                }
                blocked.push(BlockedModel {
                    model: Arc::clone(model),
                    by,
                });
                false
            })
            .cloned()
            .collect();
        blocked.sort_by(|a, b| {
            (&a.model.provider, &a.model.id).cmp(&(&b.model.provider, &b.model.id))
        });
        let mut by_id: Vec<usize> = (0..snapshot.len()).collect();
        by_id.sort_unstable_by_key(|&i| (&snapshot[i].provider, &snapshot[i].id, i));
        let mut providers: BTreeMap<&str, (&ProviderAuth, bool, ProviderOrigin)> = loaded
            .providers
            .iter()
            .map(|(id, info)| (id.as_str(), (info.as_ref(), false, ProviderOrigin::Loaded)))
            .collect();
        providers.extend(winners.iter().map(|(&id, (registered, origin))| {
            (
                id,
                (
                    registered.auth.as_ref(),
                    registered.usage.is_some(),
                    *origin,
                ),
            )
        }));
        let providers = providers
            .into_values()
            .map(|(info, usage, origin)| ProviderInfo {
                id: info.id.clone(),
                name: info.name.clone(),
                auth: info
                    .key
                    .clone()
                    .map(AuthMethodInfo::Key)
                    .into_iter()
                    .chain(info.login.as_ref().map(|_| AuthMethodInfo::Login))
                    .chain(info.external.as_ref().map(|_| AuthMethodInfo::External))
                    .collect(),
                blocked_by: origins(policies.iter().copied(), |filter| {
                    filter.blocks_provider(&info.id)
                }),
                usage,
                origin,
            })
            .collect();
        Self {
            snapshot,
            by_id,
            providers,
            blocked,
        }
    }

    fn blocked(&self, provider: &str, id: &str) -> Option<&BlockedModel> {
        self.blocked
            .binary_search_by(|row| {
                (row.model.provider.as_str(), row.model.id.as_str()).cmp(&(provider, id))
            })
            .ok()
            .map(|at| &self.blocked[at])
    }

    fn lookup(&self, provider: &str, id: &str) -> Option<&Arc<Model>> {
        let at = self.by_id.partition_point(|&i| {
            let row = &self.snapshot[i];
            (row.provider.as_str(), row.id.as_str()) < (provider, id)
        });
        let row = &self.snapshot[*self.by_id.get(at)?];
        (row.provider == provider && row.id == id).then_some(row)
    }
}

impl Overlay {
    fn new(loaded: &Loaded, listed: &Listed, lower: Option<&Overlay>) -> Self {
        let mut overlay = Self {
            registered: BTreeMap::new(),
            layers: BTreeMap::new(),
            policies: BTreeMap::new(),
            published: Published::default(),
        };
        overlay.rebuild(loaded, listed, lower);
        overlay
    }

    fn extend_winners<'a>(&'a self, out: &mut BTreeMap<&'a str, (&'a Registered, ProviderOrigin)>) {
        out.extend(
            self.registered
                .iter()
                .map(|(id, registered)| (id.as_str(), (registered, ProviderOrigin::Registered))),
        );
        for layer in self.layers.values() {
            out.extend(
                layer
                    .iter()
                    .map(|(id, layered)| (id.as_str(), (&layered.provider, ProviderOrigin::Layer))),
            );
        }
    }

    /// Every provider that wins its id in this overlay over `lower`.
    fn winners<'a>(
        &'a self,
        lower: Option<&'a Overlay>,
    ) -> BTreeMap<&'a str, (&'a Registered, ProviderOrigin)> {
        let mut winners = BTreeMap::new();
        if let Some(lower) = lower {
            lower.extend_winners(&mut winners);
        }
        self.extend_winners(&mut winners);
        winners
    }

    fn rebuild(&mut self, loaded: &Loaded, listed: &Listed, lower: Option<&Overlay>) -> bool {
        let policies: Vec<&Policy> = lower
            .into_iter()
            .flat_map(|lower| lower.policies.values())
            .chain(self.policies.values())
            .collect();
        let published = Published::build(loaded, listed, &self.winners(lower), &policies);
        let changed = self.published.snapshot != published.snapshot
            || self.published.providers != published.providers
            || self.published.blocked != published.blocked;
        self.published = published;
        changed
    }

    fn runtime(&self, id: &str) -> Option<(&Registered, Option<&str>)> {
        self.layers
            .values()
            .rev()
            .find_map(|layer| layer.get(id))
            .map(|layered| (&layered.provider, layered.unavailable.as_deref()))
            .or_else(|| self.registered.get(id).map(|registered| (registered, None)))
    }

    fn hidden(&self, id: &str, before: Option<u64>) -> Option<ProviderOrigin> {
        if self
            .layers
            .range((Unbounded, before.map_or(Unbounded, Excluded)))
            .any(|(_, layer)| layer.contains_key(id))
        {
            Some(ProviderOrigin::Layer)
        } else {
            self.registered
                .contains_key(id)
                .then_some(ProviderOrigin::Registered)
        }
    }

    fn replace_layer(&mut self, ordinal: u64, entries: BTreeMap<String, Layered>) -> bool {
        if entries.is_empty() {
            self.layers.remove(&ordinal).is_some()
        } else {
            self.layers.insert(ordinal, entries);
            true
        }
    }

    fn set_unavailable(&mut self, ordinal: u64, id: &str, reason: Option<String>) -> bool {
        let Some(layered) = self
            .layers
            .get_mut(&ordinal)
            .and_then(|layer| layer.get_mut(id))
        else {
            return false;
        };
        layered.unavailable = reason;
        true
    }
}

#[derive(Clone)]
pub(super) struct View {
    pub(super) shared: Arc<Shared>,
    pub(super) scope: Option<Arc<Scope>>,
}

impl View {
    fn edit<R>(&self, publish: bool, edit: impl FnOnce(&mut Overlay) -> (R, bool)) -> R {
        if let Some(scope) = &self.scope {
            // Publishing edits follow the same base-then-scope lock order as propagation.
            let base = publish.then(|| self.shared.read());
            let mut overlay = scope.write();
            let (result, touched) = edit(&mut overlay);
            let changed = touched
                && base.as_ref().is_some_and(|base| {
                    overlay.rebuild(&base.loaded, &base.listed, Some(&base.overlay))
                });
            drop(overlay);
            drop(base);
            scope.notify(changed);
            result
        } else {
            let mut state = self.shared.write();
            let (result, touched) = edit(&mut state.overlay);
            let changed = publish && touched && state.rebuild();
            drop(state);
            self.shared.notify_base_changed(changed);
            result
        }
    }

    fn with_published<R>(&self, read: impl FnOnce(&Published) -> R) -> R {
        match &self.scope {
            Some(scope) => read(&scope.read().published),
            None => read(&self.shared.read().overlay.published),
        }
    }

    fn with_registry<R>(&self, read: impl FnOnce(&State, Option<&Overlay>) -> R) -> R {
        let base = self.shared.read();
        let scope = self.scope.as_ref().map(|scope| scope.read());
        read(&base, scope.as_deref())
    }

    /// Changes this view's policy layers; `edit` returns whether it changed anything. A base
    /// change also rebuilds every live scope even when the base itself is unchanged: base
    /// rules apply to providers only a scope has. Lists unlisted providers only when some
    /// view's publication changed, so a no-op edit costs no rebuild and no listing.
    fn edit_policies(&self, edit: impl FnOnce(&mut BTreeMap<u64, Policy>) -> bool) {
        let changed = match &self.scope {
            Some(scope) => {
                // Same base-then-scope lock order as `edit`.
                let base = self.shared.read();
                let mut overlay = scope.write();
                let changed = edit(&mut overlay.policies)
                    && overlay.rebuild(&base.loaded, &base.listed, Some(&base.overlay));
                drop(overlay);
                drop(base);
                scope.notify(changed);
                changed
            }
            None => {
                let (touched, changed) = {
                    let mut state = self.shared.write();
                    let touched = edit(&mut state.overlay.policies);
                    (touched, touched && state.rebuild())
                };
                if !touched {
                    return;
                }
                if changed {
                    self.shared.changes.send_modify(|g| *g += 1);
                }
                self.shared.rebuild_scopes() || changed
            }
        };
        if changed {
            self.spawn_unlisted();
        }
    }

    /// Whether a policy layer of this view (the base's, then the scope's) blocks provider `id`.
    fn provider_blocked(base: &State, scope: Option<&Overlay>, id: &str) -> bool {
        Self::policies(base, scope).any(|policy| policy.filter.blocks_provider(id))
    }

    /// The policy layers of this view: the base's, then the scope's.
    fn policies<'a>(
        base: &'a State,
        scope: Option<&'a Overlay>,
    ) -> impl Iterator<Item = &'a Policy> {
        base.overlay
            .policies
            .values()
            .chain(scope.into_iter().flat_map(|scope| scope.policies.values()))
    }

    fn runtime<'a>(
        base: &'a State,
        scope: Option<&'a Overlay>,
        id: &str,
    ) -> Option<(&'a Registered, Option<&'a str>)> {
        scope
            .and_then(|scope| scope.runtime(id))
            .or_else(|| base.overlay.runtime(id))
    }

    /// `id`'s winning registered or layered provider, else the loaded one. With `run`, an
    /// unavailable provider is `Error::ProviderUnavailable`.
    fn provider_auth(
        base: &State,
        scope: Option<&Overlay>,
        id: &str,
        run: bool,
    ) -> Result<Arc<ProviderAuth>, Error> {
        match Self::runtime(base, scope, id) {
            Some((_, Some(reason))) if run => Err(unavailable(id, reason)),
            Some((registered, _)) => Ok(Arc::clone(&registered.auth)),
            None => base
                .loaded
                .providers
                .get(id)
                .cloned()
                .ok_or_else(|| Error::Config(format!("unknown provider: {id}"))),
        }
    }

    /// `id`'s winning runtime provider in this view, when it is available, lists models, and
    /// no policy layer of the view blocks it.
    pub(super) fn lister(&self, id: &str) -> Option<Lister> {
        self.with_registry(|base, scope| {
            if Self::provider_blocked(base, scope, id) {
                return None;
            }
            lister(Self::runtime(base, scope, id)?)
        })
    }

    /// `id`'s winning runtime provider in this view, when it is available and reports usage.
    pub(super) fn usage_source(
        &self,
        id: &str,
    ) -> Option<(Arc<ProviderAuth>, Arc<dyn ProviderUsage>)> {
        self.with_registry(|base, scope| {
            let (registered, unavailable) = Self::runtime(base, scope, id)?;
            let usage = registered.usage.clone().filter(|_| unavailable.is_none())?;
            Some((Arc::clone(&registered.auth), usage))
        })
    }

    /// Every available winning runtime provider of this view that lists models and that no
    /// policy layer of the view blocks.
    pub(super) fn listers(&self) -> Vec<Lister> {
        self.with_registry(|base, scope| {
            let winners = match scope {
                Some(scope) => scope.winners(Some(&base.overlay)),
                None => base.overlay.winners(None),
            };
            winners
                .keys()
                .filter(|id| !Self::provider_blocked(base, scope, id))
                .filter_map(|id| lister(Self::runtime(base, scope, id)?))
                .collect()
        })
    }
}

/// A winning provider whose models axo lists: its auth (and so its slot) and its listing.
pub(super) type Lister = (Arc<ProviderAuth>, Arc<dyn ProviderModels>);

impl View {
    /// Whether `id`'s winning runtime provider in this view streams its own requests.
    pub(super) fn streams(&self, id: &str) -> bool {
        self.with_registry(|base, scope| {
            Self::runtime(base, scope, id)
                .is_some_and(|(registered, _)| registered.stream.is_some())
        })
    }
}

fn lister((registered, unavailable): (&Registered, Option<&str>)) -> Option<Lister> {
    let list = registered
        .list_models
        .clone()
        .filter(|_| unavailable.is_none())?;
    Some((Arc::clone(&registered.auth), list))
}

struct Registered {
    auth: Arc<ProviderAuth>,
    models: Vec<Arc<Model>>,
    rewrite: Option<Arc<dyn RequestRewrite>>,
    transport: Option<Arc<dyn ProviderTransport>>,
    stream: Option<Arc<dyn ProviderStream>>,
    list_models: Option<Arc<dyn ProviderModels>>,
    usage: Option<Arc<dyn ProviderUsage>>,
}

/// A provider-encoded model can only run through its provider's own stream.
pub(super) fn require_stream(id: &str, models: &[Model], stream: bool) -> Result<(), Error> {
    match models
        .iter()
        .find(|model| !stream && model.api == ApiKind::ProviderEncoded)
    {
        Some(model) => Err(Error::Config(format!(
            "provider {id}: model {} is provider-encoded but the provider has no stream",
            model.id
        ))),
        None => Ok(()),
    }
}

impl Registered {
    fn new(provider: Provider, kind: &str, owner: &str) -> Result<(String, Registered), Error> {
        if owner.is_empty() {
            return Err(Error::Config("credential owner must not be empty".into()));
        }
        let (key, login, external) = provider.checked()?;
        require_stream(&provider.id, &provider.models, provider.stream.is_some())?;
        let Provider {
            id,
            name,
            models,
            rewrite,
            transport,
            stream,
            list_models,
            usage,
            ..
        } = provider;
        let auth = Arc::new(ProviderAuth {
            id: id.clone(),
            name,
            slot: format!("{kind}/{owner}/{id}"),
            config_api_key: None,
            key,
            login,
            external,
        });
        Ok((
            id,
            Registered {
                auth,
                models: models.into_iter().map(Arc::new).collect(),
                rewrite,
                transport,
                stream,
                list_models,
                usage,
            },
        ))
    }

    fn request(&self, model: &Arc<Model>) -> Request {
        Request {
            model: model.clone(),
            auth: Arc::clone(&self.auth),
            headers: BTreeMap::new(),
            rewrite: self.rewrite.clone(),
            transport: self.transport.clone(),
            stream: self.stream.clone(),
            usage: self.usage.clone(),
            config_base_url: false,
        }
    }
}

struct Layered {
    provider: Registered,
    /// `Some` reserves the id but fails its requests and login with this reason.
    unavailable: Option<String>,
}

/// A provider's sign-in methods by kind: key, login, external.
type Methods = (
    Option<KeyAuth>,
    Option<Arc<dyn ProviderLogin>>,
    Option<Arc<dyn ExternalAuth>>,
);

impl Provider {
    /// Checks registration metadata without requiring a bound login callback, so manifests
    /// can use it before activation.
    pub fn validate(&self) -> Result<(), Error> {
        self.checked().map(drop)
    }

    /// Validates the provider and returns its sign-in methods by kind.
    fn checked(&self) -> Result<Methods, Error> {
        let id = &self.id;
        if id.is_empty() || id.contains('/') {
            return Err(Error::Config(format!("invalid provider id: {id:?}")));
        }
        let (mut key, mut login, mut external) = (None, None, None);
        let more_than_one = |kind| {
            Error::Config(format!(
                "provider {id}: more than one {kind} sign-in method"
            ))
        };
        for method in &self.auth {
            match method {
                AuthMethod::Key(method) => {
                    if key.replace(method.clone()).is_some() {
                        return Err(more_than_one("key"));
                    }
                    if method.env.iter().any(|name| name.trim().is_empty()) {
                        return Err(Error::Config(format!(
                            "provider {id}: empty environment variable name"
                        )));
                    }
                }
                AuthMethod::Login(method) => {
                    if login.replace(Arc::clone(method)).is_some() {
                        return Err(more_than_one("login"));
                    }
                }
                AuthMethod::External(method) => {
                    if external.replace(Arc::clone(method)).is_some() {
                        return Err(more_than_one("external"));
                    }
                }
            }
        }
        if login.is_some() && external.is_some() {
            return Err(Error::Config(format!(
                "provider {id}: a login and an external sign-in cannot be combined"
            )));
        }
        if self.stream.is_some() && (self.rewrite.is_some() || self.transport.is_some()) {
            return Err(Error::Config(format!(
                "provider {id}: a stream replaces rewrite and transport"
            )));
        }
        validate_models(id, &self.models)?;
        Ok((key, login, external))
    }
}

/// Every model names provider `id`, has a unique id, and has valid service tiers, cache
/// lifetimes and tool-change support.
pub(super) fn validate_models(id: &str, models: &[Model]) -> Result<(), Error> {
    let mut seen = HashSet::new();
    for model in models {
        model.validate_service_tiers()?;
        if model.tool_changes.is_some() && model.api != ApiKind::ProviderEncoded {
            return Err(Error::Config(format!(
                "provider {id}: model {}: toolChanges is only for provider-encoded models",
                model.id
            )));
        }
        if let Err(what) = model.check_prompt_cache() {
            return Err(Error::Config(format!(
                "provider {id}: model {}: {what}",
                model.id
            )));
        }
        if model.provider != id {
            return Err(Error::Config(format!(
                "provider {id}: model {} belongs to provider {}",
                model.id, model.provider
            )));
        }
        if !seen.insert(model.id.as_str()) {
            return Err(Error::Config(format!(
                "provider {id}: duplicate model {}",
                model.id
            )));
        }
    }
    Ok(())
}

fn unavailable(provider: &str, reason: &str) -> Error {
    Error::ProviderUnavailable {
        provider: provider.to_owned(),
        reason: reason.to_owned(),
    }
}

pub(super) struct Request {
    pub(super) model: Arc<Model>,
    pub(super) auth: Arc<ProviderAuth>,
    pub(super) headers: BTreeMap<String, String>,
    pub(super) rewrite: Option<Arc<dyn RequestRewrite>>,
    pub(super) transport: Option<Arc<dyn ProviderTransport>>,
    pub(super) stream: Option<Arc<dyn ProviderStream>>,
    pub(super) usage: Option<Arc<dyn ProviderUsage>>,
    pub(super) config_base_url: bool,
}

impl Models {
    /// A scoped view over this registry's shared catalog, refresh timer, and credential store.
    /// Providers added through `register` or `provider_layer` on the returned `Models` sit
    /// above the base registry for callers using this view, without affecting the base
    /// registry or sibling scopes. Dropping the scoped `Models` does not stop the base
    /// refresh timer.
    pub fn scoped(&self) -> Models {
        // Hold the base read guard until the scope is registered, so no base change can
        // land between building its state and `notify_base_changed` seeing it.
        let base = self.view.shared.read();
        let scope = Arc::new(Scope {
            state: RwLock::new(Overlay::new(
                &base.loaded,
                &base.listed,
                Some(&base.overlay),
            )),
            changes: watch::Sender::new(0),
        });
        {
            let mut scopes = self
                .view
                .shared
                .scopes
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            scopes.retain(|weak| weak.strong_count() > 0);
            scopes.push(Arc::downgrade(&scope));
        }
        drop(base);
        Models {
            view: View {
                shared: Arc::clone(&self.view.shared),
                scope: Some(scope),
            },
            anthropic: Arc::clone(&self.anthropic),
            completions: Arc::clone(&self.completions),
            responses: Arc::clone(&self.responses),
            google: Arc::clone(&self.google),
        }
    }

    /// Subscribes to changes in the published model list or provider metadata. The generation
    /// number increases whenever `all()`, `providers()` or `blocked()` actually changes (from
    /// `reload`, `refresh`, timer refreshes, runtime model listings, `register`/`unregister`,
    /// `ProviderLayer`, `ModelPolicyLayer`, or `logout`). An unchanged refresh does not bump
    /// the counter.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        match &self.view.scope {
            Some(scope) => scope.changes.subscribe(),
            None => self.view.shared.changes.subscribe(),
        }
    }

    /// Adds `provider` and its models, replacing an earlier registration of the same id. While
    /// registered it fully replaces a loaded provider of that id: the loaded models, env vars,
    /// `models.jsonc` key, headers and overrides are unused until
    /// `unregister`. A `ProviderLayer` provider of the same id hides it. `owner` is the
    /// host-assigned stable identity of the contributor whose credentials this registration uses.
    pub fn register(&self, owner: &str, provider: Provider) -> Result<(), Error> {
        let (id, registered) = Registered::new(provider, "registered", owner)?;
        self.view.edit(true, |overlay| {
            overlay.registered.insert(id.clone(), registered);
            ((), true)
        });
        self.view.spawn_listing(&id, true);
        Ok(())
    }

    /// Removes a registered provider; a loaded provider of that id is visible again. Returns
    /// whether a registration existed. Requests already started keep their model and provider;
    /// the next request resolves them again and fails with `Error::UnknownModel` if the model
    /// is no longer present.
    pub fn unregister(&self, provider: &str) -> bool {
        self.view.edit(true, |overlay| {
            let removed = overlay.registered.remove(provider).is_some();
            (removed, removed)
        })
    }

    /// A new, empty provider layer, newer than every existing one. The registry does not own
    /// it: the caller fills it with `ProviderLayer::replace` and drops it to remove it.
    pub fn provider_layer(&self) -> ProviderLayer {
        ProviderLayer {
            view: self.view.clone(),
            ordinal: self.view.shared.next_layer.fetch_add(1, Ordering::Relaxed),
        }
    }

    /// A new model policy layer of this view, admitting everything until
    /// `ModelPolicyLayer::replace` fills it. A layer on a scoped `Models` applies to that scope
    /// only; one on the base applies to the base and every scope. `origin` names the layer's
    /// owner in `BlockedModel::by`, `ProviderInfo::blocked_by` and `Error::ModelBlocked`.
    /// Dropping the layer removes its rules.
    pub fn policy_layer(&self, origin: impl Into<String>) -> ModelPolicyLayer {
        ModelPolicyLayer {
            view: self.view.clone(),
            ordinal: self.view.shared.next_layer.fetch_add(1, Ordering::Relaxed),
            origin: Arc::from(origin.into()),
        }
    }

    /// Every model a policy layer of this view blocks, sorted by provider and id.
    pub fn blocked(&self) -> Vec<BlockedModel> {
        self.view
            .with_published(|published| published.blocked.clone())
    }

    /// `all()` and `blocked()` from one publication, so no model is missing from both or
    /// listed in both when a change lands between two separate reads.
    pub fn snapshot(&self) -> ModelsSnapshot {
        self.view.with_published(|published| ModelsSnapshot {
            admitted: Arc::clone(&published.snapshot),
            blocked: published.blocked.clone(),
        })
    }

    /// The origins of the policy layers blocking `provider/id` in this view; `None` when the
    /// model is admitted or unknown.
    pub fn blocked_by(&self, provider: &str, id: &str) -> Option<Vec<String>> {
        self.view.with_published(|published| {
            published
                .blocked(provider, id)
                .map(|blocked| blocked.by.clone())
        })
    }

    /// The distinct origins of all policy layers in this view (base and scope) whose rules
    /// reject `provider/model_id`. Empty when admitted. Works for models outside the registry
    /// catalog (such as external driver models).
    pub fn policy_blockers(&self, provider: &str, model_id: &str) -> Vec<String> {
        self.view.with_registry(|base, scope| {
            origins(View::policies(base, scope), |filter| {
                !filter.admits(provider, model_id)
            })
        })
    }

    /// The distinct origins of all policy layers in this view (base and scope) whose rules
    /// block the entire `provider`. Empty when not blocked.
    pub fn provider_policy_blockers(&self, provider: &str) -> Vec<String> {
        self.view.with_registry(|base, scope| {
            origins(View::policies(base, scope), |filter| {
                filter.blocks_provider(provider)
            })
        })
    }

    /// Look up an admitted `provider/model-id` (the model id may itself contain `/`).
    pub fn find(&self, selector: &str) -> Option<Model> {
        let (provider, id) = selector.split_once('/')?;
        self.lookup(provider, id)
            .map(|model| model.as_ref().clone())
    }

    /// The current definition of an admitted model, including a reserved but unavailable
    /// winner; `None` for a blocked one (see `blocked_by`).
    pub fn lookup(&self, provider: &str, id: &str) -> Option<Arc<Model>> {
        self.view
            .with_published(|published| published.lookup(provider, id).cloned())
    }

    /// Every admitted model: loaded models of providers that are not replaced, then the
    /// winning registered and layered ones (unavailable providers included). Models a policy
    /// layer blocks are in `blocked` instead.
    pub fn all(&self) -> Arc<[Arc<Model>]> {
        self.view
            .with_published(|published| Arc::clone(&published.snapshot))
    }

    /// Every known provider, loaded and winning registered or layered, sorted by id. Blocked
    /// providers are included, with `ProviderInfo::blocked_by` set.
    pub fn providers(&self) -> Vec<ProviderInfo> {
        self.view
            .with_published(|published| published.providers.clone())
    }

    /// Opaque credential-store key for the current provider origin, even when unavailable.
    pub fn credential_slot(&self, provider: &str) -> Result<String, Error> {
        Ok(self.provider(provider, false)?.slot.clone())
    }

    /// What is configured for `provider`'s sign-in and what the host may offer. Local only:
    /// never resolves config values, refreshes, or touches the network, and says nothing
    /// about whether a server would accept the credential.
    pub async fn status(&self, provider: &str) -> Result<ProviderStatus, Error> {
        let info = self.provider(provider, false)?;
        status(&info, self.view.shared.credentials.as_ref(), |name| {
            std::env::var(name).ok()
        })
        .await
    }

    /// `providers()` with each provider's `status`, reading the credential store once through
    /// `CredentialStore::get_many`. Unavailable and model-less providers are included. The
    /// provider list and the stored credentials are each read as one snapshot, not one
    /// snapshot together; external sign-ins are still asked per provider. Fails as a whole
    /// when the store read fails.
    pub async fn providers_with_status(
        &self,
    ) -> Result<Vec<(ProviderInfo, ProviderStatus)>, Error> {
        let providers = self.view.with_registry(|base, scope| {
            scope
                .unwrap_or(&base.overlay)
                .published
                .providers
                .iter()
                .map(|info| {
                    let auth = View::provider_auth(base, scope, &info.id, false)?;
                    Ok((info.clone(), auth))
                })
                .collect::<Result<Vec<_>, Error>>()
        })?;
        let slots: Vec<&str> = providers
            .iter()
            .map(|(_, auth)| auth.slot.as_str())
            .collect();
        let stored = self.view.shared.credentials.get_many(&slots).await?;
        let mut statuses = Vec::with_capacity(providers.len());
        for (info, auth) in providers {
            let status = stored_status(&auth, stored.get(&auth.slot), |name| {
                std::env::var(name).ok()
            })
            .await;
            statuses.push((info, status));
        }
        Ok(statuses)
    }

    /// Stores an API key in the winning provider's slot. A provider without a key method
    /// fails with `Error::Auth`.
    pub async fn set_api_key(&self, provider: &str, key: String) -> Result<(), Error> {
        let info = self.provider(provider, false)?;
        if info.key.is_none() {
            return Err(Error::Auth(format!(
                "provider {} does not accept an API key",
                info.id
            )));
        }
        if key.trim().is_empty() {
            return Err(Error::Auth("API key cannot be blank".into()));
        }
        self.view
            .shared
            .credentials
            .set(&info.slot, Credential::ApiKey { key })
            .await?;
        self.credential_changed(&info, provider);
        Ok(())
    }

    /// Runs `provider`'s login through `interaction`: a login method's credential is stored,
    /// an external method signs in where it keeps its credential. Drop the future to cancel.
    /// An unavailable provider fails with `Error::ProviderUnavailable` before its login
    /// starts.
    pub async fn login(
        &self,
        provider: &str,
        interaction: &dyn LoginInteraction,
    ) -> Result<(), Error> {
        let info = self.provider(provider, true)?;
        let login = match (&info.login, &info.external) {
            (Some(login), _) => login,
            (None, Some(external)) => {
                external.login(interaction).await?;
                self.credential_changed(&info, provider);
                return Ok(());
            }
            (None, None) => {
                return Err(Error::Auth(format!(
                    "provider {provider} does not support login"
                )));
            }
        };
        let credential = login.login(interaction).await?;
        info.validate_login_credential(&credential)?;
        self.view
            .shared
            .credentials
            .set(&info.slot, credential)
            .await?;
        self.credential_changed(&info, provider);
        Ok(())
    }

    /// Signs `provider` out: revokes a stored login through `ProviderLogin::logout` (a failed
    /// revocation is logged and ignored), removes the stored credential for its current
    /// origin, and signs an external credential out when it allows that. Drops the runtime
    /// model list, so the provider shows its static models until it is listed again without a
    /// credential. When the external sign-out fails, its error is returned and the provider
    /// is listed again with whatever credential remains. Unknown providers fail with
    /// `Error::Config`; nothing to remove succeeds. Environment and `models.jsonc` keys are
    /// untouched; `status` reports what remains.
    pub async fn logout(&self, provider: &str) -> Result<(), Error> {
        let info = self.provider(provider, false)?;
        let credentials = &self.view.shared.credentials;
        if let (Some(credential @ Credential::Oauth { .. }), Some(login)) =
            (credentials.get(&info.slot).await?, &info.login)
            && let Err(error) = login.logout(credential).await
        {
            tracing::warn!("provider {provider}: revoking the login failed: {error}");
        }
        credentials.remove(&info.slot).await?;
        let signed_out = match &info.external {
            Some(external) => {
                let status = external.status().await;
                if status.signed_in && status.can_logout {
                    external.logout().await
                } else {
                    Ok(())
                }
            }
            None => Ok(()),
        };
        // A listed set belongs to the credential's principal; re-list without it.
        self.view.shared.forget_listed(&info.slot).await;
        self.credential_changed(&info, provider);
        signed_out
    }

    /// After `provider`'s credential changed: its usage and model list belong to the old one.
    fn credential_changed(&self, info: &ProviderAuth, provider: &str) {
        self.view.shared.forget_usage(&info.slot);
        self.view.spawn_listing(provider, false);
    }

    /// Resolve the key, headers, base-URL override and credential metadata for `model`.
    pub async fn auth(&self, model: &Model) -> Result<ModelAuth, Error> {
        let request = self.request(model)?;
        resolve_auth(
            request.auth,
            self.view.shared.credentials.clone(),
            request.headers,
            request.config_base_url,
        )
        .await
    }

    /// The winning registered or layered provider of `id`, else the loaded one. With `run`,
    /// an unavailable provider is `Error::ProviderUnavailable`.
    pub(super) fn provider(&self, id: &str, run: bool) -> Result<Arc<ProviderAuth>, Error> {
        self.view
            .with_registry(|base, scope| View::provider_auth(base, scope, id, run))
    }

    /// What a request to `model` runs with now: the registry's current definition of that
    /// provider/id and its provider. `ModelBlocked` when a policy layer of this view blocks
    /// it, `UnknownModel` when the registry no longer has it, `ProviderUnavailable` when its
    /// provider is reserved but cannot run.
    pub(super) fn request(&self, model: &Model) -> Result<Request, Error> {
        self.view.with_registry(|base, scope| {
            let published = &scope.unwrap_or(&base.overlay).published;
            let Some(model) = published.lookup(&model.provider, &model.id) else {
                return Err(match published.blocked(&model.provider, &model.id) {
                    Some(blocked) => Error::ModelBlocked {
                        provider: model.provider.clone(),
                        model: model.id.clone(),
                        by: blocked.by.clone(),
                    },
                    None => Error::UnknownModel {
                        provider: model.provider.clone(),
                        model: model.id.clone(),
                    },
                });
            };
            if let Some((registered, unavailability)) = View::runtime(base, scope, &model.provider)
            {
                if let Some(reason) = unavailability {
                    return Err(unavailable(&model.provider, reason));
                }
                return Ok(registered.request(model));
            }
            let auth = base
                .loaded
                .providers
                .get(&model.provider)
                .cloned()
                .ok_or_else(|| Error::Config(format!("unknown provider: {}", model.provider)))?;
            let key = (model.provider.clone(), model.id.clone());
            Ok(Request {
                model: model.clone(),
                auth,
                headers: base
                    .loaded
                    .config_headers
                    .get(&key)
                    .cloned()
                    .unwrap_or_default(),
                rewrite: None,
                transport: None,
                stream: None,
                usage: None,
                config_base_url: base.loaded.config_base_urls.contains(&key),
            })
        })
    }
}
impl Shared {
    pub(super) fn read(&self) -> RwLockReadGuard<'_, State> {
        self.state.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether loaded provider `id` may be discovered: no runtime provider replaces it in the
    /// base and no base policy layer blocks it.
    pub(super) fn discovers(&self, id: &str) -> bool {
        let state = self.read();
        state.overlay.runtime(id).is_none() && !View::provider_blocked(&state, None, id)
    }

    fn write(&self) -> RwLockWriteGuard<'_, State> {
        self.state.write().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn replace(&self, loaded: Loaded) {
        let changed = {
            let mut state = self.write();
            state.loaded = loaded;
            state.rebuild()
        };
        self.notify_base_changed(changed);
    }

    /// Changes the runtime model lists, then rebuilds the base and every live scope, since a
    /// listed slot can win in a scope without winning in the base.
    pub(super) fn edit_listed(&self, edit: impl FnOnce(&mut Listed)) {
        let changed = {
            let mut state = self.write();
            edit(&mut state.listed);
            state.rebuild()
        };
        if changed {
            self.changes.send_modify(|g| *g += 1);
        }
        self.rebuild_scopes();
    }

    fn notify_base_changed(&self, base_changed: bool) {
        // A scope's snapshot and providers derive from the base's published ones plus its own
        // overlays, so an unchanged base leaves every scope unchanged. Base policy edits are
        // the exception and rebuild scopes themselves (`View::edit_policies`).
        if !base_changed {
            return;
        }
        self.changes.send_modify(|g| *g += 1);
        self.rebuild_scopes();
    }

    /// Live scoped views, pruning dropped ones.
    pub(super) fn live_scopes(&self) -> Vec<Arc<Scope>> {
        let mut scopes = self.scopes.lock().unwrap_or_else(PoisonError::into_inner);
        scopes.retain(|weak| weak.strong_count() > 0);
        scopes.iter().filter_map(Weak::upgrade).collect()
    }

    /// Rebuilds every live scope from the base; returns whether any changed.
    pub(super) fn rebuild_scopes(&self) -> bool {
        let mut live = self.live_scopes();
        if live.is_empty() {
            return false;
        }
        let base = self.read();
        live.retain(|scope| {
            scope
                .write()
                .rebuild(&base.loaded, &base.listed, Some(&base.overlay))
        });
        drop(base);
        let changed = !live.is_empty();
        for scope in live {
            scope.notify(true);
        }
        changed
    }

    /// Ids of the loaded models of `provider`, kept when its discovery fails.
    pub(super) fn loaded_ids(&self, provider: &str) -> Vec<String> {
        self.read()
            .loaded
            .models
            .iter()
            .filter(|model| model.provider == provider)
            .map(|model| model.id.clone())
            .collect()
    }
}

impl ProviderLayer {
    /// Replaces this layer's providers with `entries`; `Some(reason)` reserves a provider as
    /// unavailable (see `set_unavailable`). Every entry is validated (`Provider::validate`,
    /// nonempty stable credential owner, no repeated id) before anything changes; on `Err`
    /// the previous contents stay. An empty list removes this layer's providers.
    pub fn replace(&self, entries: Vec<(String, Provider, Option<String>)>) -> Result<(), Error> {
        let mut layer = BTreeMap::new();
        for (owner, provider, unavailable) in entries {
            let (id, provider) = Registered::new(provider, "layer", &owner)?;
            match layer.entry(id) {
                Entry::Occupied(entry) => {
                    return Err(Error::Config(format!(
                        "duplicate provider id: {}",
                        entry.key()
                    )));
                }
                Entry::Vacant(entry) => {
                    entry.insert(Layered {
                        provider,
                        unavailable,
                    });
                }
            }
        }
        let ids: Vec<String> = layer.keys().cloned().collect();
        self.view.edit(true, |overlay| {
            ((), overlay.replace_layer(self.ordinal, layer))
        });
        for id in ids {
            self.view.spawn_listing(&id, true);
        }
        Ok(())
    }

    /// Marks this layer's provider `id` unavailable with `reason`, or available again with
    /// `None`. Its models stay listed; requests (including `Models::auth`) and logins fail
    /// with `Error::ProviderUnavailable` before any credential lookup. Returns whether this
    /// layer has `id`.
    pub fn set_unavailable(&self, id: &str, reason: Option<String>) -> bool {
        self.view.edit(false, |overlay| {
            (overlay.set_unavailable(self.ordinal, id, reason), false)
        })
    }

    /// What this layer's provider `provider` hides, or would hide if it had one: the
    /// next-older layer with that id, else a `Models::register` registration, else a loaded
    /// provider. `None` when nothing beneath has that id. Newer layers are not considered.
    pub fn hidden(&self, provider: &str) -> Option<ProviderOrigin> {
        self.view.with_registry(|base, scope| {
            let hidden = match scope {
                Some(scope) => scope
                    .hidden(provider, Some(self.ordinal))
                    .or_else(|| base.overlay.hidden(provider, None)),
                None => base.overlay.hidden(provider, Some(self.ordinal)),
            };
            hidden.or_else(|| {
                base.loaded
                    .providers
                    .contains_key(provider)
                    .then_some(ProviderOrigin::Loaded)
            })
        })
    }
}

impl Drop for ProviderLayer {
    fn drop(&mut self) {
        self.view.edit(true, |overlay| {
            ((), overlay.replace_layer(self.ordinal, BTreeMap::new()))
        });
    }
}

impl ModelPolicyLayer {
    /// Validates `rules` (`ModelRules::validate`), then swaps this layer's rules; on `Err` the
    /// previous rules stay. Equal rules change nothing. Providers the change unblocks are
    /// listed if they have no list yet.
    pub fn replace(&self, rules: ModelRules) -> Result<(), Error> {
        let filter = rules.compile()?;
        self.view.edit_policies(|policies| {
            if policies
                .get(&self.ordinal)
                .is_some_and(|current| current.rules == rules)
            {
                return false;
            }
            let origin = Arc::clone(&self.origin);
            policies.insert(
                self.ordinal,
                Policy {
                    origin,
                    rules,
                    filter,
                },
            );
            true
        });
        Ok(())
    }
}

impl Drop for ModelPolicyLayer {
    fn drop(&mut self) {
        self.view
            .edit_policies(|policies| policies.remove(&self.ordinal).is_some());
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;
    use std::time::Duration;

    use std::sync::atomic::AtomicUsize;

    use super::*;
    use crate::auth::provider::ExternalStatus;
    use crate::auth::{AuthState, CredentialSource, CredentialStore, CredentialUpdate};
    use crate::models::ModelsOptions;
    use crate::testing::fixture_provider;

    #[tokio::test]
    async fn base_replacement_and_scoped_registration_make_progress() {
        let dir = tempfile::tempdir().unwrap();
        let base = Models::load(ModelsOptions {
            cache_dir: None,
            extended_context: false,
            config: crate::ModelsConfig::parse_jsonc(
                r#"{"providers":{"base":{"api":"openai-completions","baseUrl":"http://127.0.0.1:9","models":[{"id":"m"}]}}}"#,
            )
            .unwrap(),
            credentials: Arc::new(crate::FileCredentialStore::new(
                dir.path().join("auth.json"),
            )),
            http_client: None,
            websocket_client: None,
        })
        .await
        .unwrap();
        let scope = base.scoped();
        let model = base.all()[0].clone();
        let auth = base.provider(&model.provider, false).unwrap();
        let barrier = Arc::new(Barrier::new(2));
        let base_barrier = barrier.clone();
        let (base_done, wait_base) = tokio::sync::oneshot::channel();
        let (scope_done, wait_scope) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || {
            base_barrier.wait();
            for i in 0..200 {
                base.view.shared.replace(Loaded {
                    models: if i % 2 == 0 {
                        Vec::new()
                    } else {
                        vec![model.clone()]
                    },
                    providers: [(model.provider.clone(), auth.clone())].into(),
                    config_headers: Default::default(),
                    config_base_urls: Default::default(),
                });
            }
            let _ = base_done.send(());
        });
        std::thread::spawn(move || {
            barrier.wait();
            for _ in 0..200 {
                scope
                    .register("test", fixture_provider("local", Vec::new()))
                    .unwrap();
                assert!(scope.unregister("local"));
            }
            let _ = scope_done.send(());
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            wait_base.await.unwrap();
            wait_scope.await.unwrap();
        })
        .await
        .expect("base propagation and scoped edits must not deadlock");
    }

    /// A file store that counts single and batch reads.
    struct Counted {
        file: crate::FileCredentialStore,
        gets: AtomicUsize,
        batches: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl CredentialStore for Counted {
        async fn get(&self, slot: &str) -> Result<Option<Credential>, Error> {
            self.gets.fetch_add(1, Ordering::SeqCst);
            self.file.get(slot).await
        }

        async fn get_many(&self, slots: &[&str]) -> Result<BTreeMap<String, Credential>, Error> {
            self.batches.fetch_add(1, Ordering::SeqCst);
            self.file.get_many(slots).await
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
            update: CredentialUpdate,
        ) -> Result<Option<Credential>, Error> {
            self.file.update(slot, update).await
        }
    }

    /// A store that keeps the default `get_many`.
    struct Plain(Arc<Counted>);

    #[async_trait::async_trait]
    impl CredentialStore for Plain {
        async fn get(&self, slot: &str) -> Result<Option<Credential>, Error> {
            self.0.get(slot).await
        }

        async fn set(&self, slot: &str, credential: Credential) -> Result<(), Error> {
            self.0.set(slot, credential).await
        }

        async fn remove(&self, slot: &str) -> Result<(), Error> {
            self.0.remove(slot).await
        }

        async fn update(
            &self,
            slot: &str,
            update: CredentialUpdate,
        ) -> Result<Option<Credential>, Error> {
            self.0.update(slot, update).await
        }
    }

    struct NoLogin;

    #[async_trait::async_trait]
    impl ProviderLogin for NoLogin {
        async fn login(&self, _: &dyn LoginInteraction) -> Result<Credential, Error> {
            unreachable!("status never logs in")
        }

        async fn refresh(&self, _: Credential) -> Result<Credential, Error> {
            unreachable!("status never refreshes")
        }
    }

    struct Keychain;

    #[async_trait::async_trait]
    impl ExternalAuth for Keychain {
        async fn status(&self) -> ExternalStatus {
            ExternalStatus {
                signed_in: true,
                label: "keychain".into(),
                can_login: true,
                can_logout: false,
            }
        }

        async fn resolve(&self) -> Result<Option<ModelAuth>, Error> {
            unreachable!("status never resolves")
        }
    }

    async fn load_with(credentials: Arc<dyn CredentialStore>) -> Models {
        Models::load(ModelsOptions {
            cache_dir: None,
            extended_context: false,
            config: crate::ModelsConfig::parse_jsonc(
                r#"{"providers":{
                    "keyed":{"api":"openai-completions","baseUrl":"http://127.0.0.1:9","apiKey":"literal","models":[{"id":"m"}]},
                    "lab":{"api":"openai-completions","baseUrl":"http://127.0.0.1:9","models":[{"id":"m"}]},
                    "empty":{}
                }}"#,
            )
            .unwrap(),
            credentials,
            http_client: None,
            websocket_client: None,
        })
        .await
        .unwrap()
    }

    /// Asserts `providers_with_status` is `providers` paired with each `status`, from one batch
    /// read and no single reads, and returns the statuses by id.
    async fn batch_matches_singles(
        models: &Models,
        counted: &Counted,
        path: &std::path::Path,
    ) -> BTreeMap<String, ProviderStatus> {
        let gets = counted.gets.load(Ordering::SeqCst);
        let batches = counted.batches.load(Ordering::SeqCst);
        let reads = crate::auth::store::reads::count(path);
        let batch = models.providers_with_status().await.unwrap();
        assert_eq!(crate::auth::store::reads::count(path), reads + 1);
        assert_eq!(counted.batches.load(Ordering::SeqCst), batches + 1);
        assert_eq!(counted.gets.load(Ordering::SeqCst), gets);
        assert_eq!(
            batch
                .iter()
                .map(|(info, _)| info.clone())
                .collect::<Vec<_>>(),
            models.providers()
        );
        for (info, status) in &batch {
            assert_eq!(
                *status,
                models.status(&info.id).await.unwrap(),
                "{}",
                info.id
            );
        }
        batch
            .into_iter()
            .map(|(info, status)| (info.id, status))
            .collect()
    }

    #[tokio::test]
    async fn providers_with_status_matches_status_in_one_read() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("auth.json");
        // An unrelated malformed slot never fails the batch.
        std::fs::write(&path, r#"{"unrelated":{"type":"nope"}}"#).unwrap();
        let counted = Arc::new(Counted {
            file: crate::FileCredentialStore::new(path.clone()),
            gets: AtomicUsize::new(0),
            batches: AtomicUsize::new(0),
        });
        let models = load_with(counted.clone()).await;
        let key = |value: &str| Credential::ApiKey { key: value.into() };
        let oauth = Credential::Oauth {
            access: "access".into(),
            refresh: "refresh".into(),
            expires: 0,
            headers: BTreeMap::new(),
            base_url: None,
            extra: Default::default(),
        };
        // Zero models, external sign-in beside a key method.
        models
            .register(
                "host",
                Provider {
                    auth: vec![
                        AuthMethod::External(Arc::new(Keychain)),
                        AuthMethod::Key(KeyAuth::default()),
                    ],
                    ..fixture_provider("ext", Vec::new())
                },
            )
            .unwrap();
        // A stored key the login-only provider cannot use: signed out, but removable.
        models
            .register(
                "host",
                Provider {
                    auth: vec![AuthMethod::Login(Arc::new(NoLogin))],
                    ..fixture_provider("login-only", Vec::new())
                },
            )
            .unwrap();
        counted
            .set(&models.credential_slot("login-only").unwrap(), key("k"))
            .await
            .unwrap();
        // An unavailable layered winner keeps its stored login.
        let layer = models.provider_layer();
        layer
            .replace(vec![(
                "extension/gone".into(),
                Provider {
                    auth: vec![AuthMethod::Login(Arc::new(NoLogin))],
                    ..fixture_provider("gone", Vec::new())
                },
                Some("stopped".into()),
            )])
            .unwrap();
        counted
            .set(&models.credential_slot("gone").unwrap(), oauth)
            .await
            .unwrap();
        // A scoped registration overrides the loaded `lab` with its own slot.
        let scope = models.scoped();
        scope
            .register(
                "host",
                Provider {
                    auth: vec![AuthMethod::Key(KeyAuth::default())],
                    ..fixture_provider("lab", Vec::new())
                },
            )
            .unwrap();
        let scoped_lab = scope.credential_slot("lab").unwrap();
        counted.set(&scoped_lab, key("scoped")).await.unwrap();

        let base = batch_matches_singles(&models, &counted, &path).await;
        let source =
            |statuses: &BTreeMap<String, ProviderStatus>, id: &str| statuses[id].source.clone();
        assert_eq!(source(&base, "keyed"), Some(CredentialSource::Config));
        assert_eq!(base["empty"].state, AuthState::NotNeeded);
        assert_eq!(
            source(&base, "ext"),
            Some(CredentialSource::External("keychain".into()))
        );
        assert_eq!(base["login-only"].state, AuthState::SignedOut);
        assert!(base["login-only"].actions.logout);
        assert_eq!(source(&base, "gone"), Some(CredentialSource::Oauth));
        assert_eq!(source(&base, "lab"), None);
        let scoped = batch_matches_singles(&scope, &counted, &path).await;
        assert_eq!(source(&scoped, "lab"), Some(CredentialSource::ApiKey));

        // A later batch reads the file again.
        counted.remove(&scoped_lab).await.unwrap();
        let scoped = batch_matches_singles(&scope, &counted, &path).await;
        assert_eq!(scoped["lab"].state, AuthState::SignedOut);

        // A malformed requested slot fails the whole call.
        let mut data: serde_json::Map<String, serde_json::Value> =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        data.insert(scoped_lab, serde_json::json!({"type": "nope"}));
        std::fs::write(&path, serde_json::to_string(&data).unwrap()).unwrap();
        assert!(matches!(
            scope.providers_with_status().await,
            Err(Error::Auth(message)) if message.contains("Invalid auth.json credential")
        ));
        assert_eq!(base, batch_matches_singles(&models, &counted, &path).await);

        // A store without a batch read falls back to one `get` per distinct slot.
        let plain = load_with(Arc::new(Plain(counted.clone()))).await;
        plain
            .register(
                "host",
                Provider {
                    auth: vec![AuthMethod::Login(Arc::new(NoLogin))],
                    ..fixture_provider("login-only", Vec::new())
                },
            )
            .unwrap();
        let gets = counted.gets.load(Ordering::SeqCst);
        let batches = counted.batches.load(Ordering::SeqCst);
        let slots: HashSet<String> = plain
            .providers()
            .iter()
            .map(|info| plain.credential_slot(&info.id).unwrap())
            .collect();
        let statuses = plain.providers_with_status().await.unwrap();
        assert_eq!(counted.gets.load(Ordering::SeqCst), gets + slots.len());
        assert_eq!(counted.batches.load(Ordering::SeqCst), batches);
        assert!(statuses.iter().any(|(info, status)| info.id == "login-only"
            && status.actions.logout
            && status.state == AuthState::SignedOut));
    }
}
