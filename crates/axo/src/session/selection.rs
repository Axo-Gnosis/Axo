use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};

use axo_ai::thinking::clamp_level;
use axo_ai::{Model, ServiceTier, ThinkingLevel};
use axo_macros::expose;
use serde_json::Value;

use super::driver::{ActiveModel, SessionBackend, SessionCapabilities, SessionDriver};
use super::setup::Setup;
use super::{DriverLaunch, Engine, Session, SessionEvent, SessionHooks, detached, journal, seed};
use crate::config::TargetChoice;
use crate::error::Error;
use crate::store::{ChangeCause, CompactionReason, Entry, EntryId, SeqEntry};

/// A model, thinking level and chosen service tier, journaled in the order they are picked.
/// Fields are `None` when not applicable to the session's backend (such as `Driven`).
#[derive(Clone, Default)]
pub(super) struct Selection {
    pub(super) model: Option<ActiveModel>,
    pub(super) thinking: Option<ThinkingLevel>,
    pub(super) tier: Option<ServiceTier>,
}

/// A model selection a session could not apply mid-turn.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct RequestedTarget {
    /// The resolved `provider/model` or `driver/model` selector, without suffixes.
    pub selector: String,
    pub thinking: Option<ThinkingLevel>,
}

/// Why a requested model was skipped.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, specta::Type)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum SkipReason {
    /// The model runs on another backend: `native` or a driver id.
    CrossBackend { to: String },
    /// This backend cannot switch models.
    Unsupported,
}

/// One part of a mode's or keyword's selector that was not applied.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, specta::Type)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum SelectionSkip {
    Model {
        requested: RequestedTarget,
        reason: SkipReason,
    },
    /// This backend cannot switch the service tier.
    Tier,
}

impl Selection {
    pub(super) fn same_model(&self, other: &Self) -> bool {
        match (&self.model, &other.model) {
            (Some(a), Some(b)) => a.same_id(b),
            (None, None) => true,
            _ => false,
        }
    }

    /// Adopts a newly started driver's advertised initial model (when unset, or refreshing
    /// metadata when `(driver, id)` matches) and initial thinking level (when unset).
    pub(super) fn adopt_driver_initial(&mut self, driver: &dyn SessionDriver) {
        if let Some(advertised) = driver.initial_model() {
            match &mut self.model {
                None => self.model = Some(ActiveModel::Driver(advertised)),
                Some(ActiveModel::Driver(current))
                    if current.driver == advertised.driver && current.id == advertised.id =>
                {
                    *current = advertised;
                }
                _ => {}
            }
        }
        if let Some(level) = driver.initial_thinking()
            && self.thinking.is_none()
        {
            self.thinking = Some(level);
        }
    }

    /// The entries that move `current` to this selection. Every entry carries `cause`; without
    /// one, a thinking or tier entry the caller did not ask for (`asked`: thinking, tier)
    /// carries [`ChangeCause::Model`].
    pub(super) fn entries_from(
        &self,
        current: &Self,
        explicit_model: bool,
        cause: Option<&ChangeCause>,
        asked: (bool, bool),
    ) -> Vec<Entry> {
        let adjusted = |asked: bool| match cause {
            Some(cause) => Some(cause.clone()),
            None => (!asked).then_some(ChangeCause::Model),
        };
        selection_entries(
            self.model
                .as_ref()
                .filter(|_| explicit_model || !self.same_model(current)),
            self.thinking
                .filter(|level| Some(*level) != current.thinking),
            self.tier.filter(|tier| Some(*tier) != current.tier),
            (cause.cloned(), adjusted(asked.0), adjusted(asked.1)),
        )
    }
}

fn model_change(model: &ActiveModel, cause: Option<ChangeCause>) -> Entry {
    let (model_name, context_window) = match model {
        ActiveModel::Registry(_) => (None, None),
        ActiveModel::Driver(dm) => (Some(dm.name.clone()), dm.context_window),
    };
    Entry::ModelChange {
        base: journal::base(),
        provider: model.provider().to_owned(),
        model_id: model.id().to_owned(),
        model_name,
        context_window,
        cause,
    }
}

fn thinking_change(
    level: ThinkingLevel,
    tier: Option<ServiceTier>,
    cause: Option<ChangeCause>,
) -> Entry {
    Entry::ThinkingLevelChange {
        base: journal::base(),
        thinking_level: level,
        service_tier: tier,
        cause,
    }
}

fn tier_change(tier: ServiceTier, cause: Option<ChangeCause>) -> Entry {
    Entry::ServiceTierChange {
        base: journal::base(),
        service_tier: tier,
        cause,
    }
}

/// Causes in the order model, thinking, tier.
type Causes = (
    Option<ChangeCause>,
    Option<ChangeCause>,
    Option<ChangeCause>,
);

fn selection_entries(
    model: Option<&ActiveModel>,
    thinking: Option<ThinkingLevel>,
    tier: Option<ServiceTier>,
    (model_cause, thinking_cause, tier_cause): Causes,
) -> Vec<Entry> {
    model
        .map(|model| model_change(model, model_cause))
        .into_iter()
        .chain(thinking.map(|level| thinking_change(level, None, thinking_cause)))
        .chain(tier.map(|tier| tier_change(tier, tier_cause)))
        .collect()
}

impl SessionHooks {
    pub(super) fn resolve_target(&self, selector: &str) -> Result<TargetChoice, Error> {
        let backend = self.backend();
        let live_models = match &backend {
            SessionBackend::Driver { driver: driver_id } => self
                .external_driver()
                .map(|driver| (driver_id.as_str(), driver.available_models())),
            _ => None,
        };
        if let Some((driver_id, ref models)) = live_models {
            return self.inherited.config.settings.resolve_target_for_driver(
                &self.inherited.models,
                &self.inherited.drivers,
                driver_id,
                models,
                selector,
            );
        }
        self.inherited.config.settings.resolve_target(
            &self.inherited.models,
            &self.inherited.drivers,
            selector,
        )
    }

    /// Clamps a mid-turn `TargetChoice` from a mode or keyword so a cross-backend model or
    /// unsupported tier keeps the current session model (and any compatible thinking level)
    /// instead of failing the turn. Returns what was skipped.
    pub(super) fn mid_turn_fallback_choice(
        &self,
        mut choice: TargetChoice,
    ) -> (TargetChoice, Vec<SelectionSkip>) {
        let caps = self.capabilities();
        let mut skipped = Vec::new();
        if let Some(target) = &choice.target
            && let Some(skip) = self.model_skip(target, choice.thinking)
        {
            skipped.push(skip);
            choice.target = None;
            choice.tier = None;
            if !caps.can_switch_thinking {
                choice.thinking = None;
            }
        }
        if choice.tier.is_some() && !caps.can_switch_tier {
            skipped.push(SelectionSkip::Tier);
            choice.tier = None;
        }
        (choice, skipped)
    }

    /// Why this session cannot switch to `model` mid-turn, or `None` when it can.
    pub(super) fn model_skip(
        &self,
        model: &ActiveModel,
        thinking: Option<ThinkingLevel>,
    ) -> Option<SelectionSkip> {
        let reason = if self.is_cross_backend(model) {
            SkipReason::CrossBackend {
                to: model.backend().label(),
            }
        } else if self.check_same_backend_model(model).is_err() {
            SkipReason::Unsupported
        } else {
            return None;
        };
        Some(SelectionSkip::Model {
            requested: RequestedTarget {
                selector: model.selector(),
                thinking,
            },
            reason,
        })
    }

    /// Announces the parts of a mode or keyword selector that were not applied, if any.
    pub(super) fn announce_kept(&self, cause: ChangeCause, skipped: Vec<SelectionSkip>) {
        if !skipped.is_empty() {
            let _ = self
                .events
                .send(Arc::new(SessionEvent::SelectionKept { cause, skipped }));
        }
    }

    /// Whether `model` belongs to a different execution backend than the session's current one
    /// (excluding `SessionBackend::Driven`, which cannot switch models at all).
    pub(super) fn is_cross_backend(&self, model: &ActiveModel) -> bool {
        let current = self.backend();
        !current.is_driven() && current != model.backend()
    }

    /// Validates that switching to `model` on the current backend is permitted (rejects `Driven`
    /// and drivers with `can_switch_model == false`).
    pub(super) fn check_same_backend_model(&self, model: &ActiveModel) -> Result<(), Error> {
        let backend = self.backend();
        match (&backend, model) {
            (SessionBackend::Driven, _) => Err(Error::UnsupportedByBackend {
                capability: "set_model".into(),
                backend: backend.label(),
            }),
            (SessionBackend::Driver { driver }, ActiveModel::Driver(dm))
                if dm.driver == *driver && !self.capabilities().can_switch_model =>
            {
                Err(Error::UnsupportedByBackend {
                    capability: "set_model".into(),
                    backend: driver.clone(),
                })
            }
            _ => Ok(()),
        }
    }

    /// Rejects a requested service tier when `target` (or the current backend when `target`
    /// is `None`) cannot switch service tiers.
    pub(super) fn check_tier_for_target(
        &self,
        target: Option<&ActiveModel>,
        tier: Option<ServiceTier>,
    ) -> Result<(), Error> {
        if tier.is_none() {
            return Ok(());
        }
        let supported = target
            .map(|model| model.backend().is_native())
            .unwrap_or_else(|| self.capabilities().can_switch_tier);
        if supported {
            return Ok(());
        }
        let backend = target
            .map(|model| model.backend().label())
            .unwrap_or_else(|| self.backend().label());
        Err(Error::UnsupportedByBackend {
            capability: "set_service_tier".into(),
            backend,
        })
    }

    /// Switches this session's execution backend in place to `target`'s backend.
    /// Caller must hold `selection_order` and either an `IdleClaim` or the run's
    /// `activity.running` claim. Returns the applied selection and whether a fresh external
    /// driver conversation was seeded.
    pub(super) async fn switch_backend_locked(
        &self,
        target: ActiveModel,
        thinking: Option<ThinkingLevel>,
        tier: Option<ServiceTier>,
        extra_entries: Vec<Entry>,
        extra_setup: impl FnOnce(&mut Setup),
        cause: Option<ChangeCause>,
    ) -> Result<(Selection, bool), Error> {
        struct PreparedSwitch {
            to: SessionBackend,
            next_engine: Engine,
            next_caps: SessionCapabilities,
            applied: Selection,
            entries: Vec<Entry>,
            pending_history: Option<(Vec<SeqEntry>, &'static str)>,
            seeded: bool,
            stale_states: Vec<(String, Value)>,
        }

        let from = self.backend();
        let from_driver_id = from.driver_id().map(str::to_owned);
        if from.is_driven() {
            return Err(Error::UnsupportedByBackend {
                capability: "set_model".into(),
                backend: from.label(),
            });
        }
        if self.is_run_active() {
            return Err(Error::Busy);
        }

        let to = target.backend();
        let current = self.selection();
        let asked = (thinking.is_some(), tier.is_some());
        let desired = self.target_selection(&current, target.clone(), thinking, tier);
        if from == to {
            return Ok((desired, false));
        }

        let hooks = self.this.upgrade().ok_or(Error::SessionClosed)?;
        let cancel = tokio_util::sync::CancellationToken::new();
        let reserved = match &target {
            ActiveModel::Registry(_) => {
                if self.shutdown.load(Ordering::Acquire) {
                    return Err(Error::SessionClosed);
                }
                if self.activity.borrow().maintenance.is_some() {
                    return Err(Error::Busy);
                }
                false
            }
            ActiveModel::Driver(_) => {
                self.reserve(
                    crate::session::MaintenanceKind::BackendSwitch,
                    false,
                    cancel.clone(),
                )?;
                true
            }
        };
        struct SwitchGuard<'a> {
            hooks: &'a SessionHooks,
            reserved: bool,
            finished: bool,
        }
        impl SwitchGuard<'_> {
            fn finish(&mut self, error: Option<String>, aborted: bool) {
                if !self.finished {
                    self.finished = true;
                    if self.reserved {
                        self.hooks.end_maintenance(false, error, aborted);
                    }
                }
            }
        }
        impl Drop for SwitchGuard<'_> {
            fn drop(&mut self) {
                self.finish(None, true);
            }
        }
        let mut switch_guard = SwitchGuard {
            hooks: self,
            reserved,
            finished: false,
        };

        type SwitchOutcome = ((Selection, bool), Engine, Vec<(String, Value)>);
        let result: Result<SwitchOutcome, Error> = async {
            let prepared = match &target {
                ActiveModel::Registry(native_model) => {
                    let next_agent = hooks.build_native_engine(
                        native_model.clone(),
                        desired.thinking,
                        desired.tier,
                        self.declared_tools(),
                    );
                    let mut entries = vec![Entry::BackendChange {
                        base: journal::base(),
                        from,
                        to: SessionBackend::Native,
                        seeded: false,
                    }];
                    entries.extend(desired.entries_from(&current, true, cause.as_ref(), asked));
                    PreparedSwitch {
                        to: SessionBackend::Native,
                        next_engine: Engine::Native(next_agent),
                        next_caps: SessionCapabilities::native(),
                        applied: desired,
                        entries,
                        pending_history: None,
                        seeded: false,
                        stale_states: Vec::new(),
                    }
                }
                ActiveModel::Driver(dm) => {
                    self.check_tier_for_target(Some(&target), tier)?;
                    let factory = self.inherited.drivers.require(&dm.driver)?;
                    let (path_entries, resumable, stale_states) = {
                        let view = self.journal.view();
                        let path_entries: Vec<SeqEntry> = view
                            .projection
                            .path()
                            .iter()
                            .map(|&idx| view.entries[idx].clone())
                            .collect();
                        let resumable = view
                            .projection
                            .resumable_driver_state(&dm.driver)
                            .map(|ds| ds.state.clone());
                        let mut stale_states = if resumable.is_none() {
                            seed::collect_driver_states(&path_entries, Some(&dm.driver))
                        } else {
                            Vec::new()
                        };
                        if let Some(from_driver) = from.driver_id()
                            && from_driver != dm.driver.as_str()
                            && view
                                .projection
                                .resumable_driver_state(from_driver)
                                .is_none()
                        {
                            stale_states.extend(seed::collect_driver_states(
                                &path_entries,
                                Some(from_driver),
                            ));
                        }
                        (path_entries, resumable, stale_states)
                    };
                    let has_history = seed::has_conversation_messages(&path_entries);
                    let (pending_checkpoint, seed_override, driver_launch) =
                        if let Some(saved) = resumable.clone() {
                            (None, None, DriverLaunch::Resume(Some(saved)))
                        } else if has_history {
                            let prepared = self
                                .seed_checkpoint(
                                    &path_entries,
                                    target.context_window(),
                                    CompactionReason::BackendSwitch,
                                    seed::SWITCH_HISTORY_POINTER,
                                    &cancel,
                                )
                                .await?;
                            let cp_entry = prepared.map(|(cp, _)| cp.into_entry(&self.path));
                            let seed_override = cp_entry.as_ref().and_then(|entry| {
                                let id = EntryId(entry.id()?.to_owned());
                                let text = seed::preview_compacted_context(&path_entries, entry)?;
                                Some((id, text))
                            });
                            (cp_entry, seed_override, DriverLaunch::Create)
                        } else {
                            (None, None, DriverLaunch::Create)
                        };

                    // Wait for any detached teardown (e.g. session/close) from a prior instance
                    // of this driver so rapid `Driver -> Native -> Driver` never races it.
                    self.await_teardowns_for(&dm.driver).await;
                    self.check_live(&cancel)?;

                    // Start the new driver BEFORE writing any journal entries so a spawn failure
                    // or abort leaves zero orphan entries and keeps the previous engine intact.
                    let next_driver = hooks
                        .build_driver_engine(
                            &factory,
                            driver_launch,
                            Some(dm.id.clone()),
                            desired.thinking,
                            seed_override,
                            Some(cancel.clone()),
                        )
                        .await?;
                    if self.check_live(&cancel).is_err() {
                        next_driver.shutdown().await;
                        return Err(Error::MaintenanceAborted);
                    }
                    let next_caps = next_driver.capabilities();

                    let mut applied = desired;
                    applied.adopt_driver_initial(&*next_driver);

                    let seeded = pending_checkpoint.is_some();
                    let mut entries = Vec::new();
                    if let Some(cp_entry) = pending_checkpoint {
                        entries.push(cp_entry);
                    }
                    entries.push(Entry::BackendChange {
                        base: journal::base(),
                        from,
                        to: to.clone(),
                        seeded,
                    });
                    entries.extend(applied.entries_from(&current, true, cause.as_ref(), asked));
                    if let Some(state) = next_driver.initial_state()
                        && resumable.as_ref() != Some(&state)
                    {
                        entries.push(Entry::DriverState {
                            base: journal::base(),
                            driver: dm.driver.clone(),
                            state,
                            last_dispatched_submission_id: None,
                        });
                    }
                    let pending_history =
                        seeded.then_some((path_entries, seed::SWITCH_HISTORY_FILE));
                    PreparedSwitch {
                        to,
                        next_engine: Engine::External(next_driver),
                        next_caps,
                        applied,
                        entries,
                        pending_history,
                        seeded,
                        stale_states,
                    }
                }
            };

            let PreparedSwitch {
                to,
                next_engine,
                next_caps,
                applied,
                mut entries,
                pending_history,
                seeded,
                stale_states,
            } = prepared;
            let next_native = match &next_engine {
                Engine::Native(agent) => Some(agent.clone()),
                _ => None,
            };
            let next_driver_ref = match &next_engine {
                Engine::External(driver) => Some(driver.clone()),
                _ => None,
            };

            if self.shutdown.load(Ordering::Acquire) || cancel.is_cancelled() {
                if let Some(driver) = next_driver_ref {
                    driver.shutdown().await;
                }
                return Err(if self.shutdown.load(Ordering::Acquire) {
                    Error::SessionClosed
                } else {
                    Error::MaintenanceAborted
                });
            }
            if let Some((path_entries, filename)) = pending_history
                && let Err(err) =
                    seed::write_history(&self.path.with_extension(""), &path_entries, filename)
                        .await
            {
                if let Some(driver) = next_driver_ref {
                    driver.shutdown().await;
                }
                return Err(err);
            }
            entries.extend(extra_entries);
            if let Err(err) = self.append(entries).await {
                if let Some(driver) = next_driver_ref {
                    driver.shutdown().await;
                }
                return Err(err);
            }
            let old_engine = match self.swap_engine(to.clone(), next_engine, next_caps) {
                Ok(old) => old,
                Err(err) => {
                    if let Some(driver) = next_driver_ref {
                        driver.shutdown().await;
                    }
                    return Err(err);
                }
            };
            drop(next_driver_ref);
            *self
                .driver_context
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = None;
            self.select(|setup| {
                setup.selection = applied.clone();
                extra_setup(setup);
            });
            if next_native.is_some() {
                self.rebase_promoted();
                self.install_tools();
            }
            // Announce the backend swap BEFORE latching Setup or running non-fatal teardown so
            // hosts always observe matching backend/capabilities alongside the new Setup snapshot.
            let _ = self.events.send(Arc::new(SessionEvent::BackendChanged {
                backend: to,
                capabilities: next_caps,
            }));
            if let Err(err) = self.latch_locked().await {
                tracing::warn!(%err, "failed to latch setup after backend switch");
            }
            if let Some(next_agent) = next_native {
                if let Err(err) = self.sync_sections().await {
                    tracing::warn!(%err, "failed to sync sections after native backend switch");
                }
                next_agent.set_messages(self.journal.view().projection.messages.clone());
            }
            Ok(((applied, seeded), old_engine, stale_states))
        }
        .await;

        match &result {
            Ok(_) => switch_guard.finish(None, false),
            Err(Error::MaintenanceAborted) => switch_guard.finish(None, true),
            Err(err) => switch_guard.finish(Some(err.to_string()), false),
        }
        match result {
            Ok(((applied, seeded), old_engine, stale_states)) => {
                let old_driver = match old_engine {
                    Engine::External(driver) => Some(driver),
                    Engine::Native(_) | Engine::Driven => None,
                };
                if old_driver.is_some() || !stale_states.is_empty() {
                    let mut driver_ids = HashSet::new();
                    if let Some(from) = from_driver_id {
                        driver_ids.insert(from);
                    }
                    for (driver_id, _) in &stale_states {
                        driver_ids.insert(driver_id.clone());
                    }
                    let teardown_hooks = hooks.clone();
                    let handle = tokio::spawn(async move {
                        if let Some(old_driver) = old_driver {
                            old_driver.shutdown().await;
                        }
                        if !stale_states.is_empty() {
                            teardown_hooks.retire_driver_states(stale_states).await;
                        }
                    });
                    let mut list = self.detached_teardowns.lock().await;
                    list.retain(|(_, existing)| !existing.is_finished());
                    list.push((driver_ids, handle));
                }
                Ok((applied, seeded))
            }
            Err(err) => Err(err),
        }
    }

    /// Records differences between the current branch and the selected setup,
    /// so reopening restores what is selected. Skips model/thinking/tier entries when
    /// none are selected (e.g. `SessionBackend::Driven`).
    pub(super) async fn record_current_selection(
        &self,
        cause: Option<ChangeCause>,
    ) -> Result<(), Error> {
        let (model, thinking, tier, agent) = {
            let view = self.journal.view();
            (
                view.projection.model.clone(),
                view.projection.thinking,
                view.projection.tier,
                view.projection.agent.clone(),
            )
        };
        let _order = self.selection_order.lock().await;
        let selection = self.selection();
        let same_model = match &selection.model {
            Some(selected) => {
                model
                    .as_deref()
                    .and_then(|name| name.strip_prefix(selected.provider()))
                    .and_then(|suffix| suffix.strip_prefix('/'))
                    == Some(selected.id())
            }
            None => true,
        };
        let mut entries = selection_entries(
            selection.model.as_ref().filter(|_| !same_model),
            selection.thinking.filter(|level| thinking != Some(*level)),
            selection
                .tier
                .filter(|selected| tier.unwrap_or_default() != *selected),
            (cause.clone(), cause.clone(), cause.clone()),
        );
        // A child's persona is its SpawnLink spec; agent_change names only root catalog personas.
        if self.child.is_none() {
            let selected = self.selected_agent().map(|spec| spec.name);
            if agent != selected {
                entries.push(Entry::AgentChange {
                    base: journal::base(),
                    agent: selected,
                    cause,
                });
            }
        }
        if !entries.is_empty() {
            self.append(entries).await?;
        }
        Ok(())
    }

    /// Runs driver RPCs (model and/or thinking) before journaling when this session is
    /// backed by an external driver. Returns the finalized `Selection`.
    pub(super) async fn apply_driver_selection(
        &self,
        current: &Selection,
        desired: Selection,
        explicit_model: bool,
        asked_thinking: bool,
    ) -> Result<Selection, Error> {
        let Some(driver) = self.external_driver() else {
            return Ok(desired);
        };
        let mut applied = desired;
        if let Some(ActiveModel::Driver(dm)) = &applied.model
            && (explicit_model || !applied.same_model(current))
        {
            if !self.capabilities().can_switch_model {
                return Err(Error::UnsupportedByBackend {
                    capability: "set_model".into(),
                    backend: self.backend().label(),
                });
            }
            let updated = driver.set_model(&dm.id).await?;
            applied.model = Some(ActiveModel::Driver(updated));
        }
        if let Some(level) = applied.thinking
            && (asked_thinking || Some(level) != current.thinking)
        {
            if self.capabilities().can_switch_thinking {
                let updated = driver.set_thinking(level).await?;
                applied.thinking = Some(updated);
            } else if asked_thinking {
                return Err(Error::UnsupportedByBackend {
                    capability: "set_thinking".into(),
                    backend: self.backend().label(),
                });
            } else {
                applied.thinking = current.thinking;
            }
        }
        Ok(applied)
    }

    /// Records and selects the model, thinking level and tier.
    pub(super) async fn select_model(
        &self,
        model: ActiveModel,
        thinking: Option<ThinkingLevel>,
        tier: Option<ServiceTier>,
        cause: Option<ChangeCause>,
    ) -> Result<(), Error> {
        let _order = self.selection_order.lock().await;
        if self.backend().is_driven() {
            return Err(Error::UnsupportedByBackend {
                capability: "set_model".into(),
                backend: self.backend().label(),
            });
        }
        if self.is_cross_backend(&model) {
            let _claim = self.claim_idle_guard()?;
            self.switch_backend_locked(model, thinking, tier, Vec::new(), |_| {}, cause)
                .await?;
            return Ok(());
        }
        self.check_same_backend_model(&model)?;
        self.check_tier_for_target(Some(&model), tier)?;
        let current = self.selection();
        let asked = (thinking.is_some(), tier.is_some());
        let desired = self.target_selection(&current, model, thinking, tier);
        let target = self
            .apply_driver_selection(&current, desired, true, asked.0)
            .await?;
        self.append(target.entries_from(&current, true, cause.as_ref(), asked))
            .await?;
        let changed = self.select(|setup| setup.selection = target);
        self.latch_or_publish(changed).await
    }

    /// The chosen tier after moving from `current` to `model`: a tier named by the selector
    /// wins; otherwise it survives only on the same model or under `serviceTier.onModelChange: "keep"`.
    fn next_tier(
        &self,
        current: &Selection,
        model: &ActiveModel,
        explicit: Option<ServiceTier>,
    ) -> Option<ServiceTier> {
        match model {
            ActiveModel::Registry(native) => Some(
                self.inherited
                    .config
                    .settings
                    .service_tier
                    .on_model_change
                    .select_tier(
                        current.model.as_ref().map(|m| (m.provider(), m.id())),
                        &native.provider,
                        &native.id,
                        current.tier.unwrap_or_default(),
                        explicit,
                    ),
            ),
            ActiveModel::Driver(_) => explicit,
        }
    }

    pub(super) fn target_selection(
        &self,
        base: &Selection,
        model: ActiveModel,
        thinking: Option<ThinkingLevel>,
        tier: Option<ServiceTier>,
    ) -> Selection {
        let thinking = match (&model, thinking.or(base.thinking)) {
            (ActiveModel::Registry(native), level) => Some(clamp_level(
                native,
                level.unwrap_or(self.inherited.config.settings.default_thinking_level),
            )),
            (ActiveModel::Driver(dm), Some(level)) => Some(dm.clamp_thinking(level)),
            (ActiveModel::Driver(_), None) => None,
        };
        let tier = self.next_tier(base, &model, tier);
        Selection {
            model: Some(model),
            thinking,
            tier,
        }
    }

    pub(super) fn registry_definition(&self, model: &Model) -> Option<Arc<Model>> {
        self.inherited.models.lookup(&model.provider, &model.id)
    }

    /// Adopts the registry's definition of the selected model when it changed since this
    /// session last selected one, so limits, prices and thinking levels from a reload or
    /// refresh apply from the next request. Native sessions only. Callers hold `selection_order`.
    pub(super) async fn follow_registry_locked(&self) -> Result<(), Error> {
        let current = self.selection();
        let Some(ActiveModel::Registry(current_model)) = &current.model else {
            return Ok(());
        };
        let Some(now) = self.registry_definition(current_model) else {
            return Ok(());
        };
        let applied = self
            .registry_model
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .is_some_and(|old| Arc::ptr_eq(old, &now) || old == &now);
        if applied {
            return Ok(());
        }
        let current_thinking = current.thinking.unwrap_or_default();
        let level = clamp_level(&now, current_thinking);
        if level != current_thinking {
            self.append(vec![thinking_change(
                level,
                None,
                Some(ChangeCause::Registry),
            )])
            .await?;
        }
        self.select(|setup| {
            setup.selection.model = Some(ActiveModel::Registry((*now).clone()));
            setup.selection.thinking = Some(level);
        });
        *self
            .registry_model
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(now);
        Ok(())
    }

    /// Journal and select the two suffixes as one selection, or leave both untouched.
    pub(super) async fn select_suffixes(
        &self,
        thinking: Option<ThinkingLevel>,
        tier: Option<ServiceTier>,
        cause: Option<ChangeCause>,
    ) -> Result<(Option<ThinkingLevel>, Option<ServiceTier>), Error> {
        let caps = self.capabilities();
        if thinking.is_some() && !caps.can_switch_thinking {
            return Err(Error::UnsupportedByBackend {
                capability: "set_thinking".into(),
                backend: self.backend().label(),
            });
        }
        if tier.is_some() && !caps.can_switch_tier {
            return Err(Error::UnsupportedByBackend {
                capability: "set_service_tier".into(),
                backend: self.backend().label(),
            });
        }
        let _order = self.selection_order.lock().await;
        let current = self.selection();
        let Some(current_model) = current.model.as_ref() else {
            if let (Some(driver), Some(requested)) = (self.external_driver(), thinking)
                && tier.is_none()
            {
                let applied = driver.set_thinking(requested).await?;
                if Some(applied) == current.thinking {
                    return Ok((Some(applied), None));
                }
                self.append(vec![thinking_change(applied, None, cause)])
                    .await?;
                let changed = self.select(|setup| {
                    setup.selection.thinking = Some(applied);
                });
                self.latch_or_publish(changed).await?;
                return Ok((Some(applied), None));
            }
            return Err(Error::UnsupportedByBackend {
                capability: if thinking.is_some() {
                    "set_thinking"
                } else {
                    "set_service_tier"
                }
                .into(),
                backend: self.backend().label(),
            });
        };
        let mut level = thinking
            .map(|level| current_model.clamp_thinking(level))
            .or(current.thinking);
        if let (Some(driver), Some(requested)) = (self.external_driver(), thinking) {
            let clamped = current_model.clamp_thinking(requested);
            level = Some(driver.set_thinking(clamped).await?);
        }
        let chosen = tier.or(current.tier);
        let effective = match (current_model, chosen) {
            (ActiveModel::Registry(model), Some(chosen)) => Some(model.effective_tier(chosen)),
            _ => chosen,
        };
        let thinking_changed = level != current.thinking;
        let tier_changed = chosen != current.tier;
        let entry = if thinking_changed && let Some(level) = level {
            thinking_change(level, tier_changed.then_some(chosen).flatten(), cause)
        } else if tier_changed && let Some(chosen) = chosen {
            tier_change(chosen, cause)
        } else {
            return Ok((level, effective));
        };
        self.append(vec![entry]).await?;
        let changed = self.select(|setup| {
            setup.selection.thinking = level;
            setup.selection.tier = chosen;
        });
        self.latch_or_publish(changed).await?;
        Ok((level, effective))
    }

    /// Applies a resolved `/model` selector and any thinking or tier suffixes.
    pub(super) async fn select_choice(
        &self,
        choice: TargetChoice,
        cause: Option<ChangeCause>,
    ) -> Result<(), Error> {
        match choice.target {
            Some(model) => {
                self.select_model(model, choice.thinking, choice.tier, cause)
                    .await
            }
            None => {
                self.select_suffixes(choice.thinking, choice.tier, cause)
                    .await?;
                Ok(())
            }
        }
    }
}

#[expose(block = SESSION_SELECTION, object = "session")]
impl Session {
    /// The selected model, if this backend has one (`None` on `Driven`).
    #[ext]
    pub fn model(&self) -> Option<ActiveModel> {
        self.hooks.selection().model
    }

    /// The thinking level applied to the selected model, if any.
    #[ext]
    pub fn thinking(&self) -> Option<ThinkingLevel> {
        self.hooks.selection().thinking
    }

    /// The chosen service tier; it applies only on models that support it.
    #[ext]
    pub fn service_tier(&self) -> Option<ServiceTier> {
        self.hooks.selection().tier
    }

    /// The tier requests are sent with on the selected model, if applicable.
    #[ext]
    pub fn effective_service_tier(&self) -> Option<ServiceTier> {
        let selection = self.hooks.selection();
        match (selection.model.as_ref(), selection.tier) {
            (Some(ActiveModel::Registry(model)), Some(tier)) => Some(model.effective_tier(tier)),
            (_, tier) => tier,
        }
    }

    /// Models available on this session's backend: registry models on `Native`, live
    /// driver-advertised models (falling back to the host registry) on `Driver`, empty on `Driven`.
    #[ext]
    pub fn available_models(&self) -> Vec<ActiveModel> {
        match self.hooks.backend() {
            SessionBackend::Native => self
                .hooks
                .inherited
                .models
                .all()
                .iter()
                .map(|m| ActiveModel::Registry((**m).clone()))
                .collect(),
            SessionBackend::Driver { driver: driver_id } => {
                let live = self
                    .hooks
                    .external_driver()
                    .map(|driver| driver.available_models())
                    .unwrap_or_default();
                let models = if live.is_empty() {
                    self.hooks.inherited.drivers.models_for(&driver_id)
                } else {
                    live
                };
                let active_driver = self.hooks.selection().model.and_then(|m| match m {
                    ActiveModel::Driver(dm) => Some((dm.driver, dm.id)),
                    ActiveModel::Registry(_) => None,
                });
                models
                    .into_iter()
                    .filter(|dm| {
                        self.hooks
                            .inherited
                            .models
                            .policy_blockers(&dm.driver, &dm.id)
                            .is_empty()
                            || active_driver
                                .as_ref()
                                .is_some_and(|(d, id)| d == &dm.driver && id == &dm.id)
                    })
                    .map(ActiveModel::Driver)
                    .collect()
            }
            SessionBackend::Driven => Vec::new(),
        }
    }

    /// Thinking levels supported on this session's backend and current model.
    #[ext]
    pub fn available_thinking(&self) -> Vec<ThinkingLevel> {
        match self.hooks.backend() {
            SessionBackend::Native => self
                .hooks
                .selection()
                .model
                .as_ref()
                .and_then(ActiveModel::as_registry)
                .map(axo_ai::thinking::supported_levels)
                .unwrap_or_default(),
            SessionBackend::Driver { .. } => {
                if !self.capabilities().can_switch_thinking {
                    return Vec::new();
                }
                let live = self
                    .hooks
                    .external_driver()
                    .map(|driver| driver.available_thinking())
                    .unwrap_or_default();
                if !live.is_empty() {
                    return live;
                }
                self.hooks
                    .external_driver()
                    .and_then(|driver| driver.initial_model())
                    .or_else(|| {
                        self.hooks
                            .selection()
                            .model
                            .as_ref()
                            .and_then(ActiveModel::as_driver)
                            .cloned()
                    })
                    .map(|dm| dm.thinking_levels)
                    .unwrap_or_default()
            }
            SessionBackend::Driven => Vec::new(),
        }
    }

    /// Switches the model (and execution backend in place when idle), clamping the thinking
    /// level to it. Returns `Error::Busy` for cross-backend switches while a run is active.
    #[ext]
    pub async fn set_model(&self, model: ActiveModel) -> Result<(), Error> {
        let hooks = self.hooks.clone();
        detached(async move { hooks.select_model(model, None, None, None).await }).await
    }

    /// Resolves a model selector (`provider/model`, `driver/model`, `@role`, or suffixes)
    /// and applies it, switching backends in place when idle.
    #[ext]
    pub async fn select_model(&self, selector: &str) -> Result<(), Error> {
        let choice = self.hooks.resolve_target(selector)?;
        let hooks = self.hooks.clone();
        detached(async move { hooks.select_choice(choice, None).await }).await
    }

    /// Sets the thinking level, clamped to the model, from the next request (immediately when
    /// no run is active); returns the level applied.
    #[ext]
    pub async fn set_thinking(&self, level: ThinkingLevel) -> Result<ThinkingLevel, Error> {
        let hooks = self.hooks.clone();
        detached(async move {
            let (applied, _) = hooks.select_suffixes(Some(level), None, None).await?;
            Ok(applied.unwrap_or(level))
        })
        .await
    }

    /// Chooses the service tier from the next request (immediately when no run is active);
    /// returns the tier the selected model applies.
    #[ext]
    pub async fn set_service_tier(&self, tier: ServiceTier) -> Result<ServiceTier, Error> {
        let hooks = self.hooks.clone();
        detached(async move {
            let (_, effective) = hooks.select_suffixes(None, Some(tier), None).await?;
            Ok(effective.unwrap_or(tier))
        })
        .await
    }
}
