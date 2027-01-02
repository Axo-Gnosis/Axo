//! Live and parked child sessions, and registries through which they report results.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use async_trait::async_trait;
use axo_agent::{AgentMessage, BeforeToolCallContext, ToolCallDecision, ToolError, ToolHooks};
use serde_json::Value;
use tokio::sync::{OwnedSemaphorePermit, oneshot, watch};
use tokio_util::sync::CancellationToken;
use tracing::warn;

use super::coordination_log::CoordinationLog;
use super::delivery::Activity;
use super::driver::{ActiveModel, SessionBackend};
use super::spawn::child_seed;
use super::team::TeamState;
use super::{
    Inherited, Layers, RecoveryPolicy, Registrations, Session, SessionHooks, SessionSetup, journal,
};
use crate::coordination::{RecipientDelivery, RecipientStatus, Sender};
use crate::error::Error;
use crate::jobs::child::{ended_runs, run_message};
use crate::jobs::{ChildRef, JobRegistry};
use crate::recovery::needs_recovery;
use crate::store::{Entry, RosterEntry, SeqEntry, SessionStore, SpawnLink, TeamLink, project};
use crate::tools::output::{YIELD, YieldState};

/// Cached team roster derived from child slots or open sessions.
#[derive(Clone)]
pub(crate) struct TeamRosterRecord {
    pub(crate) owner_session_id: String,
    pub(crate) team_id: String,
    pub(crate) name: Option<String>,
    pub(crate) roster: Vec<RosterEntry>,
}

pub(crate) enum OwnedTeam {
    None,
    One(TeamRosterRecord),
    Many(Vec<String>),
}

#[derive(Default)]
struct OpenSessions {
    /// Open sessions (root or child) indexed by canonical path key, so lock-free `Axo`
    /// queries see live in-memory journal views and active status.
    by_path: HashMap<PathBuf, Weak<SessionHooks>>,
    /// Open sessions (root or child) indexed by session id for O(1) registry/coordination/root lookups.
    by_id: HashMap<String, Weak<SessionHooks>>,
}

/// Every child session this process knows, live or parked, plus every open session.
#[derive(Default)]
pub(crate) struct SessionTable {
    open: Mutex<OpenSessions>,
    slots: Mutex<HashMap<String, Slot>>,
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
    /// Callers in `SessionTable::session` currently waiting to pin or revive this child.
    waiters: usize,
    /// `park` was requested while `waiters > 0`; defer parking until the last waiter drops.
    park_pending: bool,
}

impl Slot {
    fn take_parked(&mut self, force: bool) -> Option<(Arc<Session>, String)> {
        if !force && self.waiters > 0 {
            self.park_pending = true;
            return None;
        }
        self.park_pending = false;
        let live = self.live.take()?;
        self.residency.cancel();
        Some((live, self.seed.link.parent_session_id.clone()))
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.residency.cancel();
    }
}

/// Keeps a child slot from being parked while a `SessionTable::session` caller waits to pin it.
struct WaiterGuard<'a> {
    table: &'a SessionTable,
    id: String,
}

impl Drop for WaiterGuard<'_> {
    fn drop(&mut self) {
        let parked = {
            let mut slots = self
                .table
                .slots
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            slots.get_mut(&self.id).and_then(|slot| {
                slot.waiters = slot.waiters.saturating_sub(1);
                (slot.waiters == 0 && slot.park_pending)
                    .then(|| slot.take_parked(true))
                    .flatten()
            })
        };
        self.table.finish_park(&self.id, parked);
    }
}

/// What reopening a child needs.
#[derive(Clone)]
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
            let waiters = slots.get(&id).map_or(0, |slot| slot.waiters);
            slots
                .insert(
                    id.clone(),
                    Slot {
                        seed: seed.clone(),
                        weak: Arc::downgrade(&session),
                        live: Some(session),
                        residency: CancellationToken::new(),
                        waiters,
                        park_pending: false,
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
                waiters: 0,
                park_pending: false,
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

    pub(crate) fn team_state(&self, parent: &str, team_id: &str) -> Option<Arc<TeamState>> {
        let teams = self.teams.lock().unwrap_or_else(PoisonError::into_inner);
        let key = format!("{parent}/{team_id}");
        teams.get(&key).and_then(Weak::upgrade)
    }

    pub(crate) fn coordination(&self, root_id: &str) -> Option<Arc<CoordinationLog>> {
        self.open_hooks(root_id)
            .and_then(|hooks| hooks.coordination.clone())
    }

    pub(crate) fn descendants(&self, root_id: &str) -> Vec<String> {
        self.slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|(_, slot)| slot.seed.link.root_id() == root_id)
            .map(|(id, _)| id.clone())
            .collect()
    }

    fn roster_from_link(link: &SpawnLink) -> Option<TeamRosterRecord> {
        let team = link.team.as_ref()?;
        Some(TeamRosterRecord {
            owner_session_id: link.parent_session_id.clone(),
            team_id: team.id.clone(),
            name: team.name.clone(),
            roster: team.roster.clone(),
        })
    }

    pub(crate) fn team_roster(
        &self,
        owner_session_id: &str,
        team_id: &str,
    ) -> Option<TeamRosterRecord> {
        {
            let slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
            for slot in slots.values() {
                if slot.seed.link.parent_session_id == owner_session_id
                    && slot
                        .seed
                        .link
                        .team
                        .as_ref()
                        .is_some_and(|team| team.id == team_id)
                {
                    return Self::roster_from_link(&slot.seed.link);
                }
            }
        }
        let open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        for weak in open.by_id.values() {
            if let Some(hooks) = weak.upgrade()
                && let Some(child) = &hooks.child
                && child.link.parent_session_id == owner_session_id
                && child
                    .link
                    .team
                    .as_ref()
                    .is_some_and(|team| team.id == team_id)
            {
                return Self::roster_from_link(&child.link);
            }
        }
        None
    }

    pub(crate) fn owned_team_rosters(&self, owner_session_id: &str) -> Vec<TeamRosterRecord> {
        let mut by_id: HashMap<String, TeamRosterRecord> = HashMap::new();
        {
            let slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
            for slot in slots.values() {
                if slot.seed.link.parent_session_id == owner_session_id
                    && let Some(record) = Self::roster_from_link(&slot.seed.link)
                {
                    by_id.entry(record.team_id.clone()).or_insert(record);
                }
            }
        }
        {
            let open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
            for weak in open.by_id.values() {
                if let Some(hooks) = weak.upgrade()
                    && let Some(child) = &hooks.child
                    && child.link.parent_session_id == owner_session_id
                    && let Some(record) = Self::roster_from_link(&child.link)
                {
                    by_id.entry(record.team_id.clone()).or_insert(record);
                }
            }
        }
        let mut rosters: Vec<TeamRosterRecord> = by_id.into_values().collect();
        rosters.sort_by(|a, b| a.team_id.cmp(&b.team_id));
        rosters
    }

    pub(crate) fn resolve_owned_team(&self, owner_session_id: &str) -> OwnedTeam {
        let mut owned = self.owned_team_rosters(owner_session_id);
        match owned.len() {
            0 => OwnedTeam::None,
            1 => OwnedTeam::One(owned.remove(0)),
            _ => OwnedTeam::Many(owned.into_iter().map(|r| r.team_id).collect()),
        }
    }

    fn finish_park(&self, id: &str, parked: Option<(Arc<Session>, String)>) {
        if let Some((session, parent)) = parked {
            if let Some(parent) = self.registry(&parent) {
                parent.set_resident(id, false);
            }
            drop(session);
        }
    }

    pub(crate) fn park(&self, id: &str) {
        let parked = {
            let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
            slots.get_mut(id).and_then(|slot| slot.take_parked(false))
        };
        self.finish_park(id, parked);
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

    pub(crate) fn registry(&self, session_id: &str) -> Option<Arc<JobRegistry>> {
        self.open_hooks(session_id)
            .map(|hooks| hooks.tools.runner.jobs.clone())
    }

    pub(crate) fn register_open(&self, canonical_path: PathBuf, hooks: Weak<SessionHooks>) {
        let mut open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        open.by_id.retain(|_, weak| weak.strong_count() > 0);
        open.by_path.retain(|_, weak| weak.strong_count() > 0);
        if let Some(strong) = hooks.upgrade() {
            open.by_id
                .insert(strong.session_id.clone(), Arc::downgrade(&strong));
        }
        open.by_path.insert(canonical_path, hooks);
    }

    pub(crate) fn unregister_open(&self, canonical_path: &Path, hooks: &Arc<SessionHooks>) {
        let weak = Arc::downgrade(hooks);
        let mut open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        if open
            .by_path
            .get(canonical_path)
            .is_some_and(|registered| registered.ptr_eq(&weak))
        {
            open.by_path.remove(canonical_path);
        }
        if open
            .by_id
            .get(&hooks.session_id)
            .is_some_and(|registered| registered.ptr_eq(&weak))
        {
            open.by_id.remove(&hooks.session_id);
        }
    }

    pub(crate) fn open_hooks(&self, session_id: &str) -> Option<Arc<SessionHooks>> {
        self.open
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .by_id
            .get(session_id)
            .and_then(Weak::upgrade)
    }

    pub(crate) async fn open_session(&self, path: &Path) -> Option<Arc<SessionHooks>> {
        let path = path.to_path_buf();
        let key = tokio::task::spawn_blocking(move || crate::tools::file_key(&path))
            .await
            .ok()?;
        self.open
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .by_path
            .get(&key)
            .and_then(Weak::upgrade)
    }

    /// Counts a reopened session's child reconciliation, so lookups wait for its seeds.
    pub(crate) fn reconciling(self: &Arc<Self>) -> Reconciling {
        self.reconciling.send_modify(|n| *n += 1);
        Reconciling(self.clone())
    }

    pub(crate) fn seed_of(&self, id: &str) -> Option<Arc<ChildSeed>> {
        self.slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(id)
            .map(|slot| slot.seed.clone())
    }

    /// Updates a child slot's persisted `ChildSeed.registrations.tools` for `group` so parking and
    /// reviving the child retains lazily discovered tools.
    pub(crate) fn update_child_tools(
        &self,
        child_id: &str,
        group: &str,
        tools: &[crate::tools::HostTool],
    ) {
        let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(slot) = slots.get_mut(child_id) {
            let seed = Arc::make_mut(&mut slot.seed);
            seed.registrations
                .tools
                .retain(|tool| tool.group.as_deref() != Some(group));
            seed.registrations.tools.extend(tools.iter().cloned());
        }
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
        let _waiter = {
            let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
            slots.get_mut(id).map(|slot| {
                slot.waiters += 1;
                WaiterGuard {
                    table: self,
                    id: id.to_owned(),
                }
            })
        };
        if let Some(session) = self.pin(id) {
            return Ok(session);
        }
        let _gate = self.revive.lock().await;
        if let Some(session) = self.pin(id) {
            return Ok(session);
        }
        let _revive_guard = seed
            .link
            .team
            .as_ref()
            .and_then(|team| self.team_state(&seed.link.parent_session_id, &team.id))
            .map(|team_state| team_state.begin_revive(id));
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
    let projection = crate::store::project(&entries, None);
    let settings = &seed.inherited.config.settings;
    let selector = projection.model.as_deref().unwrap_or_default();
    let backend = projection
        .backend
        .clone()
        .unwrap_or_else(|| header.backend.clone());
    let (driver_factory, driver_launch, model, thinking, tier) = match &backend {
        SessionBackend::Native => {
            let model = settings
                .recorded_target(&seed.inherited.models, &seed.inherited.drivers, selector)?
                .target
                .and_then(|target| match target {
                    ActiveModel::Registry(m) => Some(ActiveModel::Registry(m)),
                    ActiveModel::Driver(_) => None,
                })
                .ok_or_else(|| Error::ModelNotFound(selector.to_owned()))?;
            let thinking = model.clamp_thinking(
                projection
                    .thinking
                    .unwrap_or(settings.default_thinking_level),
            );
            (
                None,
                super::DriverLaunch::Create,
                Some(model),
                Some(thinking),
                Some(projection.tier.unwrap_or_default()),
            )
        }
        SessionBackend::Driver { driver } => {
            let factory = seed
                .inherited
                .drivers
                .get(driver)
                .ok_or_else(|| Error::DriverNotFound(driver.clone()))?;
            let (model, _) = crate::axo::resolve_recorded_driver_model(
                settings,
                &seed.inherited.models,
                &seed.inherited.drivers,
                driver,
                selector,
                &projection,
            )?;
            let model = model.map(ActiveModel::Driver);
            let thinking = projection.thinking.map(|level| {
                model
                    .as_ref()
                    .map_or(level, |target| target.clamp_thinking(level))
            });
            let saved = projection
                .resumable_driver_state(driver)
                .map(|ds| ds.state.clone());
            (
                Some(factory),
                super::DriverLaunch::Resume(saved),
                model,
                thinking,
                None,
            )
        }
        SessionBackend::Driven => (None, super::DriverLaunch::Create, None, None, None),
    };
    Box::pin(Session::start(SessionSetup {
        inherited: seed.inherited.clone(),
        layers: Layers {
            host: seed.registrations.clone(),
            ..Default::default()
        },
        merged: None,
        initial_backend: header.backend,
        backend,
        driver_factory,
        driver_launch,
        model,
        thinking,
        tier,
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
    pub(super) active_slot: Mutex<Option<OwnedSemaphorePermit>>,
}

impl ChildState {
    pub(super) fn set_active_slot(&self, permit: Option<OwnedSemaphorePermit>) {
        *self
            .active_slot
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = permit;
    }

    pub(super) fn take_active_slot(&self) -> Option<OwnedSemaphorePermit> {
        self.active_slot
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }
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

pub(super) fn consumed_submissions(entries: &[SeqEntry]) -> HashSet<String> {
    entries
        .iter()
        .filter_map(|seq| match &*seq.entry {
            Entry::Message {
                submission_id: Some(id),
                ..
            } => Some(id.clone()),
            _ => None,
        })
        .collect()
}

/// Reports each ended run of `entries` the parent has no result for yet.
async fn report_runs(
    parent_hooks: &SessionHooks,
    child_id: &str,
    entries: &[SeqEntry],
    output: Option<&Value>,
) -> Result<(), Error> {
    let jobs = &parent_hooks.tools.runner.jobs;
    let reported = jobs.reported_runs(child_id);
    for run_id in ended_runs(entries) {
        if reported.contains(&run_id)
            || super::run::run_origin(entries, &run_id, &parent_hooks.session_id)
                != super::run::RunOrigin::Parent
        {
            continue;
        }
        if let Some(message) = run_message(entries, &run_id, output) {
            let text = message.text.clone();
            if let Some(msg_ref) = jobs.child_message(child_id, message, false).await?
                && let Some(log) = parent_hooks.coordination_log()
            {
                let ref_id = msg_ref.to_string();
                let job_id = msg_ref.job.to_string();
                let label = log.label_of(child_id, &job_id);
                let parent_fallback = if parent_hooks.child.is_none() {
                    "main"
                } else {
                    "parent"
                };
                let parent_label = log.label_of(&parent_hooks.session_id, parent_fallback);
                parent_hooks.record_child_result(
                    &log,
                    Sender::Agent {
                        session_id: child_id.to_owned(),
                        job_id: Some(job_id),
                        label,
                    },
                    ref_id.clone(),
                    text,
                    Some(RecipientDelivery {
                        session_id: parent_hooks.session_id.clone(),
                        label: parent_label,
                        submission_id: None,
                        message_ref: Some(ref_id),
                        status: RecipientStatus::Queued,
                    }),
                );
            }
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
        let sessions = &self.inherited.sessions;
        let log = sessions
            .child_log(&*self.inherited.store, child_id, &child.path)
            .await?;
        report_runs(self, child_id, log.entries(), log.output_schema()).await?;
        if log.live.is_some() {
            return Ok(());
        }
        let recover = needs_recovery(log.entries());
        let Some(ref link) = log.link else {
            warn!(%child_id, "child session has no spawn link");
            return Ok(());
        };
        let consumed = if recover {
            Default::default()
        } else {
            consumed_submissions(log.entries())
        };
        sessions.seed(
            child_id.clone(),
            Arc::new(child_seed(self, child.path.clone(), link.clone())),
        );
        if recover {
            let child = sessions.session(child_id).await?;
            // Revival recovery can end runs without settling them through the parent.
            let view = child.hooks.journal.view();
            let output = child
                .spawn_link()
                .and_then(|link| link.spec.output.as_ref());
            report_runs(self, child_id, &view.entries, output).await?;
        } else if let Some(coord_log) = self.coordination_log() {
            coord_log.settle_session_pending(child_id, &consumed, &HashSet::new());
        }
        Ok(())
    }
}
