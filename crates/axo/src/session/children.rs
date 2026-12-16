//! Live and parked child sessions, and registries through which they report results.

use std::borrow::Cow;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use async_trait::async_trait;
use axo_agent::{AgentMessage, BeforeToolCallContext, ToolCallDecision, ToolError, ToolHooks};
use axo_ai::thinking::clamp_level;
use serde_json::Value;
use tokio::sync::{OwnedSemaphorePermit, oneshot, watch};
use tokio_util::sync::CancellationToken;
use tracing::warn;

use super::delivery::Activity;
use super::spawn::child_seed;
use super::team::TeamState;
use super::{
    Inherited, Layers, RecoveryPolicy, Registrations, Session, SessionHooks, SessionSetup, journal,
};
use crate::error::Error;
use crate::jobs::child::{ended_runs, run_message};
use crate::jobs::{ChildRef, JobRegistry};
use crate::recovery::needs_recovery;
use crate::store::{SeqEntry, SessionStore, SpawnLink, TeamLink, project};
use crate::tools::output::{YIELD, YieldState};

/// Every child session this process knows, live or parked, plus every open session's registry (children deliver through it).
#[derive(Default)]
pub(crate) struct SessionTable {
    slots: Mutex<HashMap<String, Slot>>,
    registries: Mutex<HashMap<String, Weak<JobRegistry>>>,
    /// Open sessions (root or child) indexed by canonical path key, so lock-free `Axo`
    /// queries see live in-memory journal views and active status.
    open_sessions: Mutex<HashMap<PathBuf, Weak<SessionHooks>>>,
    teams: Mutex<HashMap<String, Weak<TeamState>>>,
    // ponytail: one revive gate; per-id gates if revivals contend
    revive: tokio::sync::Mutex<()>,
    /// Reopened sessions still seeding their children in the background.
    reconciling: watch::Sender<usize>,
}

/// Counts one session's background child reconciliation until dropped.
pub(crate) struct Reconciling(Arc<SessionTable>);

impl Drop for Reconciling {
    fn drop(&mut self) {
        self.0.reconciling.send_modify(|n| *n -= 1);
    }
}

struct Slot {
    seed: Arc<ChildSeed>,
    live: Option<Arc<Session>>,
    weak: Weak<Session>,
    residency: CancellationToken,
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.residency.cancel();
    }
}

/// What reopening a child needs.
pub(crate) struct ChildSeed {
    pub(crate) path: PathBuf,
    pub(crate) inherited: Arc<Inherited>,
    pub(crate) registrations: Registrations,
    pub(crate) link: SpawnLink,
}

pub(crate) struct ChildLog {
    pub(crate) live: Option<Arc<Session>>,
    pub(crate) link: Option<SpawnLink>,
    entries: LogEntries,
}

enum LogEntries {
    Live(Arc<journal::View>),
    Stored(Vec<SeqEntry>),
}

impl ChildLog {
    pub(crate) fn output_schema(&self) -> Option<&Value> {
        self.link.as_ref()?.spec.output.as_ref()
    }

    pub(crate) fn entries(&self) -> &[SeqEntry] {
        match &self.entries {
            LogEntries::Live(view) => &view.entries,
            LogEntries::Stored(entries) => entries,
        }
    }

    /// The projected messages: the live journal's projection, else projected from the file.
    pub(crate) fn messages(&self) -> Cow<'_, [AgentMessage]> {
        match &self.entries {
            LogEntries::Live(view) => Cow::Borrowed(&view.projection.messages),
            LogEntries::Stored(entries) => Cow::Owned(project(entries, None).messages),
        }
    }
}

impl SessionTable {
    pub(crate) fn insert_live(&self, id: String, seed: Arc<ChildSeed>, session: Arc<Session>) {
        let old = {
            let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
            slots
                .insert(
                    id.clone(),
                    Slot {
                        seed: seed.clone(),
                        weak: Arc::downgrade(&session),
                        live: Some(session),
                        residency: CancellationToken::new(),
                    },
                )
                .inspect(|slot| slot.residency.cancel())
        };
        // Dropping a session can remove its children from this table.
        drop(old);
        if let Some(parent) = self.registry(&seed.link.parent_session_id) {
            parent.set_resident(&id, true);
        }
    }

    fn seed(&self, id: String, seed: Arc<ChildSeed>) {
        self.slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(id)
            .or_insert_with(|| Slot {
                seed,
                live: None,
                weak: Weak::new(),
                residency: CancellationToken::new(),
            });
    }

    /// The live session, if any, without re-pinning a parked one.
    pub(crate) fn live(&self, id: &str) -> Option<Arc<Session>> {
        let slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
        let slot = slots.get(id)?;
        slot.live.clone().or_else(|| slot.weak.upgrade())
    }

    pub(crate) fn observe(
        &self,
        id: &str,
    ) -> Option<(
        tokio::sync::broadcast::Receiver<Arc<crate::SessionEvent>>,
        CancellationToken,
    )> {
        let slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
        let slot = slots.get(id)?;
        Some((
            slot.live.as_ref()?.subscribe(),
            slot.residency.child_token(),
        ))
    }

    /// The live session, re-pinned in the table so it stays resident while it works.
    fn pin(&self, id: &str) -> Option<Arc<Session>> {
        let (session, parent) = {
            let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
            let slot = slots.get_mut(id)?;
            let repin = slot.live.is_none();
            if repin {
                slot.live = Some(slot.weak.upgrade()?);
                slot.residency = CancellationToken::new();
            }
            (
                slot.live.clone(),
                repin.then(|| slot.seed.link.parent_session_id.clone()),
            )
        };
        if let Some(parent) = parent.and_then(|parent| self.registry(&parent)) {
            parent.set_resident(id, true);
        }
        session
    }

    pub(crate) fn team(&self, parent: &str, link: &TeamLink) -> Arc<TeamState> {
        let mut teams = self.teams.lock().unwrap_or_else(PoisonError::into_inner);
        teams.retain(|_, team| team.strong_count() != 0);
        let key = format!("{parent}/{}", link.id);
        if let Some(team) = teams.get(&key).and_then(Weak::upgrade) {
            return team;
        }
        let team = Arc::new(TeamState::new(link));
        teams.insert(key, Arc::downgrade(&team));
        team
    }

    pub(crate) fn park(&self, id: &str) {
        let parked = {
            let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
            slots.get_mut(id).and_then(|slot| {
                let live = slot.live.take()?;
                slot.residency.cancel();
                Some((live, slot.seed.link.parent_session_id.clone()))
            })
        };
        if let Some((session, parent)) = parked {
            if let Some(parent) = self.registry(&parent) {
                parent.set_resident(id, false);
            }
            drop(session);
        }
    }

    pub(crate) fn remove(&self, ids: &[String]) {
        let removed: Vec<_> = {
            let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
            ids.iter()
                .filter_map(|id| slots.remove(id))
                .inspect(|slot| slot.residency.cancel())
                .collect()
        };
        drop(removed);
    }

    pub(crate) fn register(&self, session_id: String, registry: Weak<JobRegistry>) {
        self.registries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(session_id, registry);
    }

    pub(crate) fn unregister(&self, session_id: &str, registry: &Arc<JobRegistry>) {
        let mut registries = self
            .registries
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if registries
            .get(session_id)
            .is_some_and(|registered| registered.ptr_eq(&Arc::downgrade(registry)))
        {
            registries.remove(session_id);
        }
    }

    pub(crate) fn registry(&self, session_id: &str) -> Option<Arc<JobRegistry>> {
        self.registries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(session_id)
            .and_then(Weak::upgrade)
    }

    pub(crate) fn register_open(&self, canonical_path: PathBuf, hooks: Weak<SessionHooks>) {
        let mut open = self
            .open_sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        open.retain(|_, weak| weak.strong_count() > 0);
        open.insert(canonical_path, hooks);
    }

    pub(crate) fn unregister_open(&self, canonical_path: &Path, hooks: &Arc<SessionHooks>) {
        let mut open = self
            .open_sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if open
            .get(canonical_path)
            .is_some_and(|registered| registered.ptr_eq(&Arc::downgrade(hooks)))
        {
            open.remove(canonical_path);
        }
    }

    pub(crate) async fn open_session(&self, path: &Path) -> Option<Arc<SessionHooks>> {
        let path = path.to_path_buf();
        let key = tokio::task::spawn_blocking(move || crate::tools::file_key(&path))
            .await
            .ok()?;
        self.open_sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&key)
            .and_then(Weak::upgrade)
    }

    /// Counts a reopened session's child reconciliation, so lookups wait for its seeds.
    pub(crate) fn reconciling(self: &Arc<Self>) -> Reconciling {
        self.reconciling.send_modify(|n| *n += 1);
        Reconciling(self.clone())
    }

    fn seed_of(&self, id: &str) -> Option<Arc<ChildSeed>> {
        self.slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(id)
            .map(|slot| slot.seed.clone())
    }

    /// The seed of a known child; an unknown id first waits for reopened sessions to
    /// finish seeding their children.
    async fn known_seed(&self, id: &str) -> Option<Arc<ChildSeed>> {
        if let Some(seed) = self.seed_of(id) {
            return Some(seed);
        }
        // A root opened moments ago may still be seeding its children.
        let _ = self.reconciling.subscribe().wait_for(|n| *n == 0).await;
        self.seed_of(id)
    }

    /// The parent session id of a known child, live or parked. Never revives it.
    pub(crate) async fn parent_of(&self, id: &str) -> Option<String> {
        self.known_seed(id)
            .await
            .map(|seed| seed.link.parent_session_id.clone())
    }

    pub(crate) async fn session(&self, id: &str) -> Result<Arc<Session>, Error> {
        if let Some(session) = self.pin(id) {
            return Ok(session);
        }
        let seed = self
            .known_seed(id)
            .await
            .ok_or_else(|| Error::SessionNotFound(id.to_owned()))?;
        let _gate = self.revive.lock().await;
        if let Some(session) = self.pin(id) {
            return Ok(session);
        }
        let session = revive(&seed).await?;
        self.insert_live(id.to_owned(), seed, session.clone());
        Ok(session)
    }

    /// A child's link and raw entries: from the live session's journal view, else read from its file.
    pub(crate) async fn child_log(
        &self,
        store: &dyn SessionStore,
        session_id: &str,
        path: &Path,
    ) -> Result<ChildLog, Error> {
        if let Some(live) = self.live(session_id) {
            return Ok(ChildLog {
                link: live.spawn_link().cloned(),
                entries: LogEntries::Live(live.hooks.journal.view()),
                live: Some(live),
            });
        }
        let (header, entries) = store.open_read(path).await?;
        Ok(ChildLog {
            live: None,
            link: header.spawn,
            entries: LogEntries::Stored(entries),
        })
    }
}

async fn revive(seed: &ChildSeed) -> Result<Arc<Session>, Error> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    // ponytail: retry covers the in-process release race; add a closing signal if it shows up in practice
    let (header, entries, writer) = loop {
        match seed.inherited.store.open_write(&seed.path).await {
            Err(Error::SessionBusy { .. }) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            result => break result?,
        }
    };
    let projection = project(&entries, None);
    let settings = &seed.inherited.config.settings;
    let selector = projection.model.as_deref().unwrap_or_default();
    let model = settings
        .recorded_model(&seed.inherited.models, selector)?
        .model
        .ok_or_else(|| Error::ModelNotFound(selector.to_owned()))?;
    let thinking = clamp_level(
        &model,
        projection
            .thinking
            .unwrap_or(settings.default_thinking_level),
    );
    Box::pin(Session::start(SessionSetup {
        inherited: seed.inherited.clone(),
        layers: Layers {
            host: seed.registrations.clone(),
            ..Default::default()
        },
        merged: None,
        model,
        thinking,
        tier: projection.tier.unwrap_or_default(),
        session_id: header.id,
        writer,
        entries,
        projection,
        recovery: Some(RecoveryPolicy::Resume),
        link: Some(seed.link.clone()),
    }))
    .await
    .map(Arc::new)
}

pub(super) struct ChildState {
    pub(super) link: SpawnLink,
    pub(super) budget: Arc<TurnBudget>,
    pub(super) output: Option<Arc<YieldState>>,
    pub(super) team: Option<Arc<TeamState>>,
    pub(super) first_slot: Mutex<Option<oneshot::Receiver<OwnedSemaphorePermit>>>,
}

pub(super) struct TurnBudget {
    pub(super) limit: u32,
    requests: AtomicU32,
}

impl TurnBudget {
    pub(super) fn new(limit: u32) -> Self {
        Self {
            limit,
            requests: AtomicU32::new(0),
        }
    }

    pub(super) fn reset(&self) {
        self.requests.store(0, Ordering::Relaxed);
    }

    pub(super) fn request(&self) {
        self.requests.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn requests(&self) -> u32 {
        self.requests.load(Ordering::Relaxed)
    }
}

#[async_trait]
impl ToolHooks for TurnBudget {
    async fn before_tool_call(
        &self,
        call: BeforeToolCallContext<'_>,
        _cancel: &CancellationToken,
    ) -> Result<ToolCallDecision, ToolError> {
        if call.tool_call.name == YIELD {
            return Ok(ToolCallDecision::Allow);
        }
        let requests = self.requests();
        Ok(if requests >= self.limit {
            ToolCallDecision::Block {
                reason: Some("turn budget exhausted".into()),
                terminate: requests > self.limit,
                origin: None,
            }
        } else {
            ToolCallDecision::Allow
        })
    }
}

pub(super) async fn park_when_idle(
    hooks: Weak<SessionHooks>,
    mut activity: watch::Receiver<Activity>,
    mut jobs: watch::Receiver<u64>,
) {
    loop {
        tokio::select! {
            changed = activity.changed() => if changed.is_err() { return; },
            changed = jobs.changed() => if changed.is_err() { return; },
        }
        let Some(hooks) = hooks.upgrade() else { return };
        if let Some(team) = hooks.child.as_ref().and_then(|child| child.team.as_ref()) {
            team.bump();
        }
        let activity = *activity.borrow_and_update();
        let registry = &hooks.tools.runner.jobs;
        if !activity.running
            && activity.maintenance.is_none()
            && !registry.open()
            && !registry.has_pending()
        {
            hooks.inherited.sessions.park(&hooks.session_id);
        }
    }
}

/// Reports each ended run of `entries` the parent has no result for yet.
async fn report_runs(
    jobs: &JobRegistry,
    child_id: &str,
    entries: &[SeqEntry],
    output: Option<&Value>,
) -> Result<(), Error> {
    let reported = jobs.reported_runs(child_id);
    for run_id in ended_runs(entries) {
        if reported.contains(&run_id) {
            continue;
        }
        if let Some(message) = run_message(entries, &run_id, output) {
            jobs.child_message(child_id, message, false).await?;
        }
    }
    Ok(())
}

/// Reconciles every admitted child after a reopen, one at a time, until the session shuts down.
/// Boxed as `dyn Send`: `Session::start` spawns this, and it revives children through
/// `Session::start` again, so an opaque future type would be recursive.
pub(super) fn reconcile_children(
    hooks: Weak<SessionHooks>,
) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(async move {
        let children: Vec<_> = match hooks.upgrade() {
            Some(hooks) => hooks
                .tools
                .runner
                .jobs
                .children()
                .into_iter()
                .filter(|child| child.admitted)
                .collect(),
            None => return,
        };
        for child in children {
            let Some(hooks) = hooks.upgrade() else { return };
            if hooks.shutdown.load(Ordering::Acquire) {
                return;
            }
            hooks.reconcile_child(&child).await;
        }
    })
}

impl SessionHooks {
    /// Reports a child's unreported runs and revives it if it has unfinished work; a child
    /// that cannot be read or revived is logged and skipped.
    pub(super) async fn reconcile_child(&self, child: &ChildRef) {
        if let Err(error) = self.try_reconcile_child(child).await {
            warn!(%error, child_id = %child.session_id, "could not reconcile child session");
        }
    }

    async fn try_reconcile_child(&self, child: &ChildRef) -> Result<(), Error> {
        let child_id = &child.session_id;
        let jobs = &self.tools.runner.jobs;
        let sessions = &self.inherited.sessions;
        let log = sessions
            .child_log(&*self.inherited.store, child_id, &child.path)
            .await?;
        report_runs(jobs, child_id, log.entries(), log.output_schema()).await?;
        if log.live.is_some() {
            return Ok(());
        }
        let recover = needs_recovery(log.entries());
        let Some(link) = log.link else {
            warn!(%child_id, "child session has no spawn link");
            return Ok(());
        };
        sessions.seed(
            child_id.clone(),
            Arc::new(child_seed(self, child.path.clone(), link)),
        );
        if recover {
            let child = sessions.session(child_id).await?;
            // Revival recovery can end runs without settling them through the parent.
            let view = child.hooks.journal.view();
            let output = child
                .spawn_link()
                .and_then(|link| link.spec.output.as_ref());
            report_runs(jobs, child_id, &view.entries, output).await?;
        }
        Ok(())
    }
}
