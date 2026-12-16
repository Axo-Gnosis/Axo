use std::sync::{Arc, PoisonError};

use axo_ai::thinking::clamp_level;
use axo_ai::{Model, ServiceTier, ThinkingLevel};
use axo_macros::expose;

use super::{Session, SessionHooks, detached, journal};
use crate::config::ModelChoice;
use crate::error::Error;
use crate::store::{ChangeCause, Entry};

/// A model, thinking level and chosen service tier, journaled in the order they are picked.
#[derive(Clone)]
pub(super) struct Selection {
    pub(super) model: Model,
    pub(super) thinking: ThinkingLevel,
    pub(super) tier: ServiceTier,
}

impl Selection {
    pub(super) fn same_model(&self, other: &Self) -> bool {
        self.model.provider == other.model.provider && self.model.id == other.model.id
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
            (explicit_model || !self.same_model(current)).then_some(&self.model),
            (self.thinking != current.thinking).then_some(self.thinking),
            (self.tier != current.tier).then_some(self.tier),
            (cause.cloned(), adjusted(asked.0), adjusted(asked.1)),
        )
    }
}

fn model_change(model: &Model, cause: Option<ChangeCause>) -> Entry {
    Entry::ModelChange {
        base: journal::base(),
        provider: model.provider.clone(),
        model_id: model.id.clone(),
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
    model: Option<&Model>,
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
    pub(super) fn resolve_model(&self, selector: &str) -> Result<ModelChoice, Error> {
        self.inherited
            .config
            .settings
            .resolve_model(&self.inherited.models, selector)
    }

    /// Records differences between the current branch and the selected setup,
    /// so reopening restores what is selected.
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
        let same_model = model
            .as_deref()
            .and_then(|name| name.strip_prefix(&selection.model.provider))
            .and_then(|suffix| suffix.strip_prefix('/'))
            == Some(selection.model.id.as_str());
        let mut entries = selection_entries(
            (!same_model).then_some(&selection.model),
            (thinking != Some(selection.thinking)).then_some(selection.thinking),
            (tier.unwrap_or_default() != selection.tier).then_some(selection.tier),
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

    /// Records and selects the model, thinking level and tier.
    pub(super) async fn select_model(
        &self,
        model: Model,
        thinking: Option<ThinkingLevel>,
        tier: Option<ServiceTier>,
        cause: Option<ChangeCause>,
    ) -> Result<(), Error> {
        let _order = self.selection_order.lock().await;
        let current = self.selection();
        let asked = (thinking.is_some(), tier.is_some());
        let target = self.target_selection(&current, model, thinking, tier);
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
        model: &Model,
        explicit: Option<ServiceTier>,
    ) -> ServiceTier {
        self.inherited
            .config
            .settings
            .service_tier
            .on_model_change
            .select_tier(
                Some((&current.model.provider, &current.model.id)),
                model,
                current.tier,
                explicit,
            )
    }

    pub(super) fn target_selection(
        &self,
        base: &Selection,
        model: Model,
        thinking: Option<ThinkingLevel>,
        tier: Option<ServiceTier>,
    ) -> Selection {
        Selection {
            thinking: clamp_level(&model, thinking.unwrap_or(base.thinking)),
            tier: self.next_tier(base, &model, tier),
            model,
        }
    }

    pub(super) fn registry_definition(&self, model: &Model) -> Option<Arc<Model>> {
        self.inherited.models.lookup(&model.provider, &model.id)
    }

    /// Adopts the registry's definition of the selected model when it changed since this
    /// session last selected one, so limits, prices and thinking levels from a reload or
    /// refresh apply from the next request. A copy the host set stays while the registry is
    /// unchanged, and so does a model the registry no longer has or a policy layer now blocks
    /// (its request then fails with `UnknownModel` or `ModelBlocked`). Callers hold
    /// `selection_order`.
    pub(super) async fn follow_registry_locked(&self) -> Result<(), Error> {
        let current = self.selection();
        let Some(now) = self.registry_definition(&current.model) else {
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
        // Provider and id are unchanged, so only a clamped thinking level is journaled.
        let level = clamp_level(&now, current.thinking);
        if level != current.thinking {
            self.append(vec![thinking_change(
                level,
                None,
                Some(ChangeCause::Registry),
            )])
            .await?;
        }
        self.select(|setup| {
            setup.selection.model = (*now).clone();
            setup.selection.thinking = level;
        });
        // `select` records the definition only when the model value changed.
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
    ) -> Result<(ThinkingLevel, ServiceTier), Error> {
        let _order = self.selection_order.lock().await;
        let current = self.selection();
        let level = thinking.map_or(current.thinking, |level| clamp_level(&current.model, level));
        let chosen = tier.unwrap_or(current.tier);
        let effective = current.model.effective_tier(chosen);
        let entry = if level != current.thinking {
            thinking_change(level, (chosen != current.tier).then_some(chosen), cause)
        } else if chosen != current.tier {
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
        choice: ModelChoice,
        cause: Option<ChangeCause>,
    ) -> Result<(), Error> {
        match choice.model {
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
    /// The selected model.
    #[ext]
    pub fn model(&self) -> Model {
        self.hooks.selection().model
    }

    /// The thinking level applied to the selected model.
    #[ext]
    pub fn thinking(&self) -> ThinkingLevel {
        self.hooks.selection().thinking
    }

    /// The chosen service tier; it applies only on models that support it.
    #[ext]
    pub fn service_tier(&self) -> ServiceTier {
        self.hooks.selection().tier
    }

    /// The tier requests are sent with on the selected model.
    #[ext]
    pub fn effective_service_tier(&self) -> ServiceTier {
        let selection = self.hooks.selection();
        selection.model.effective_tier(selection.tier)
    }

    /// Switches the model, clamping the thinking level to it: from the next request,
    /// immediately when no run is active.
    #[ext]
    pub async fn set_model(&self, model: Model) -> Result<(), Error> {
        let hooks = self.hooks.clone();
        detached(async move { hooks.select_model(model, None, None, None).await }).await
    }

    /// Sets the thinking level, clamped to the model, from the next request (immediately when
    /// no run is active); returns the level applied.
    #[ext]
    pub async fn set_thinking(&self, level: ThinkingLevel) -> Result<ThinkingLevel, Error> {
        let hooks = self.hooks.clone();
        detached(async move {
            hooks
                .select_suffixes(Some(level), None, None)
                .await
                .map(|s| s.0)
        })
        .await
    }

    /// Chooses the service tier from the next request (immediately when no run is active);
    /// returns the tier the selected model applies.
    #[ext]
    pub async fn set_service_tier(&self, tier: ServiceTier) -> Result<ServiceTier, Error> {
        let hooks = self.hooks.clone();
        detached(async move {
            hooks
                .select_suffixes(None, Some(tier), None)
                .await
                .map(|s| s.1)
        })
        .await
    }
}
