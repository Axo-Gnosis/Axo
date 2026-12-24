//! The request setup: persona, mode, model, thinking level and service tier. Setters change
//! the selected setup; the latch copies it to the effective one requests run with.

use std::sync::{Arc, PoisonError, Weak};

use axo_agent::Tool;
use axo_ai::{Model, ServiceTier, ThinkingLevel};

use super::driver::ActiveModel;
use super::modes::ModeYield;
use super::selection::Selection;
use super::{SessionEvent, SessionHooks};
use crate::context::agents::AgentSpec;
use crate::context::modes::ModeSpec;
use crate::error::Error;
use crate::store::ReplySetup;

/// The five values that shape one model request. `model`, `thinking`, and `service_tier`
/// are `None` when the backend does not have them (for example `SessionBackend::Driven`).
#[derive(Debug, Clone, PartialEq, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct RequestSetup {
    /// The root persona's name, or the child's spec name.
    pub agent: Option<String>,
    pub mode: Option<String>,
    pub model: Option<ActiveModel>,
    pub thinking: Option<ThinkingLevel>,
    /// The chosen tier; the model applies it only where supported (`Model::effective_tier`).
    pub service_tier: Option<ServiceTier>,
}

/// What was last picked, and what requests run with. They differ while a run has not yet
/// reached a request boundary since the pick, and for the moment an idle setter takes to
/// install its pick.
#[derive(Debug, Clone, PartialEq, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct SetupSnapshot {
    pub selected: RequestSetup,
    pub effective: RequestSetup,
}

#[derive(Clone)]
pub(super) struct Setup {
    pub(super) agent: Option<AgentSpec>,
    pub(super) mode: Option<Arc<ModeSpec>>,
    pub(super) selection: Selection,
}

impl Setup {
    pub(super) fn public(&self) -> RequestSetup {
        RequestSetup {
            agent: self.agent.as_ref().map(|spec| spec.name.clone()),
            mode: self.mode.as_ref().map(|spec| spec.name.clone()),
            model: self.selection.model.clone(),
            thinking: self.selection.thinking,
            service_tier: self.selection.tier,
        }
    }
}

pub(super) struct SetupState {
    pub(super) selected: Setup,
    pub(super) effective: Setup,
    /// The effective mode's `yield`, if it has a result.
    pub(super) yield_tool: Option<Arc<dyn Tool>>,
}

impl SetupState {
    pub(super) fn new(setup: Setup, hooks: Weak<SessionHooks>) -> Self {
        Self {
            yield_tool: ModeYield::for_mode(setup.mode.as_ref(), hooks),
            selected: setup.clone(),
            effective: setup,
        }
    }

    pub(super) fn snapshot(&self) -> SetupSnapshot {
        SetupSnapshot {
            selected: self.selected.public(),
            effective: self.effective.public(),
        }
    }
}

fn same_mode(a: &Option<Arc<ModeSpec>>, b: &Option<Arc<ModeSpec>>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
        (None, None) => true,
        _ => false,
    }
}

fn same_selection(a: &Selection, b: &Selection) -> bool {
    a.model == b.model && a.thinking == b.thinking && a.tier == b.tier
}

impl SessionHooks {
    pub(super) fn setup(&self) -> std::sync::MutexGuard<'_, SetupState> {
        self.setup.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The selected model, thinking level and tier.
    pub(super) fn selection(&self) -> Selection {
        self.setup().selected.selection.clone()
    }

    /// The model, thinking level and tier requests run with.
    pub(super) fn effective_selection(&self) -> Selection {
        self.setup().effective.selection.clone()
    }

    pub(super) fn effective_model(&self) -> Option<ActiveModel> {
        self.setup().effective.selection.model.clone()
    }

    /// The effective `axo-ai` registry model on native sessions; `None` on Driven/External.
    pub(super) fn effective_registry_model(&self) -> Option<Model> {
        self.setup()
            .effective
            .selection
            .model
            .as_ref()
            .and_then(|model| model.as_registry().cloned())
    }

    pub(super) fn selected_mode(&self) -> Option<Arc<ModeSpec>> {
        self.setup().selected.mode.clone()
    }

    pub(super) fn effective_mode(&self) -> Option<Arc<ModeSpec>> {
        self.setup().effective.mode.clone()
    }

    pub(super) fn selected_agent(&self) -> Option<AgentSpec> {
        self.setup().selected.agent.clone()
    }

    pub(super) fn effective_agent(&self) -> Option<AgentSpec> {
        self.setup().effective.agent.clone()
    }

    pub(super) fn setup_snapshot(&self) -> SetupSnapshot {
        self.setup().snapshot()
    }

    pub(super) fn has_pending_setup(&self) -> bool {
        let setup = self.setup();
        setup.selected.public() != setup.effective.public()
    }

    /// The effective persona and mode, for stamping a reply.
    pub(super) fn reply_setup(&self) -> ReplySetup {
        let setup = self.setup();
        ReplySetup {
            agent: setup.effective.agent.as_ref().map(|spec| spec.name.clone()),
            mode: setup.effective.mode.as_ref().map(|spec| spec.name.clone()),
        }
    }

    /// Applies `change` to the selected setup; returns whether it changed. Publishing is left
    /// to [`latch_or_publish`](Self::latch_or_publish) or the latch. Callers hold
    /// `selection_order` and have journaled the change.
    pub(super) fn select(&self, change: impl FnOnce(&mut Setup)) -> bool {
        let mut setup = self.setup();
        let before = setup.selected.public();
        change(&mut setup.selected);
        if setup.selected.selection.model != before.model {
            *self
                .registry_model
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = setup
                .selected
                .selection
                .model
                .as_ref()
                .and_then(|model| model.as_registry())
                .and_then(|model| self.registry_definition(model));
        }
        setup.selected.public() != before
    }

    /// Ends a setter: latches now when no turn run is active (publishing the new setup once);
    /// otherwise publishes the `changed` selection, which the run latches at its next request
    /// or when it settles. Uses `!is_run_active()` (NOT `!activity.running`) so host
    /// maintenance claims such as `accept_result` and `restore_files` still latch immediately.
    /// Callers hold `selection_order`.
    pub(super) async fn latch_or_publish(&self, changed: bool) -> Result<(), Error> {
        if !self.is_run_active() {
            return self.latch_locked().await;
        }
        if changed {
            let setup = self.setup();
            let _ = self
                .events
                .send(Arc::new(SessionEvent::Setup(setup.snapshot())));
            drop(setup);
            self.notify_driver_setup_changed();
        }
        Ok(())
    }

    /// Makes the selected setup effective; see [`latch_locked`](Self::latch_locked).
    pub(super) async fn latch(&self) -> Result<(), Error> {
        let _order = self.selection_order.lock().await;
        self.latch_locked().await
    }

    /// Copies the selected setup to the effective one. The only code that installs the
    /// native agent's model, thinking and tier, the persona's prompt and tools, and the
    /// tool-policy scope. Callers hold `selection_order`.
    pub(super) async fn latch_locked(&self) -> Result<(), Error> {
        if self.backend().is_native() {
            self.follow_registry_locked().await?;
        }
        let (selected, effective) = {
            let setup = self.setup();
            (setup.selected.clone(), setup.effective.clone())
        };
        let agent_changed = selected.agent != effective.agent;
        let mode_changed = !same_mode(&selected.mode, &effective.mode);
        let model_changed = selected.selection.model != effective.selection.model;
        let selection_changed = !same_selection(&selected.selection, &effective.selection);
        let reshaped = if agent_changed {
            Some(self.reshape(selected.agent.clone()).await)
        } else {
            None
        };
        {
            let mut setup = self.setup();
            setup.effective = selected.clone();
            if mode_changed {
                setup.yield_tool =
                    ModeYield::for_mode(setup.effective.mode.as_ref(), self.this.clone());
            }
        }
        if let Some((shape, nested)) = reshaped {
            *self
                .prompt
                .shape
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = shape;
            self.tools
                .context
                .reset(nested.root, nested.names, &nested.startup, &nested.seen);
            let view = self.journal.view();
            self.tools
                .context
                .restore_from_projection(&view.entries, &view.projection);
            self.prompt.rebuild();
        }
        if selection_changed && let Some(agent) = self.native_agent() {
            let selection = &selected.selection;
            agent.set_selection(
                model_changed
                    .then(|| {
                        selection
                            .model
                            .as_ref()
                            .and_then(ActiveModel::as_registry)
                            .cloned()
                    })
                    .flatten(),
                selection.thinking.unwrap_or_default(),
                selection.tier.unwrap_or_default(),
            );
        }
        if agent_changed || mode_changed {
            self.rescope();
        }
        let reserve = self.child.is_none()
            && (selected.mode.is_some() || !self.definitions.get().modes.is_empty());
        let restaged = {
            let mut base = self
                .shape_base
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if base.tool_base.reserve_mode_tools == reserve {
                false
            } else {
                Arc::make_mut(&mut base.tool_base).reserve_mode_tools = reserve;
                true
            }
        };
        let promoted = if self.backend().is_native() {
            self.promote_requested()
        } else {
            false
        };
        if restaged {
            self.restage();
            self.prompt.rebuild();
        } else if agent_changed || promoted || mode_changed {
            self.install_tools();
        }
        if agent_changed || mode_changed || selection_changed {
            let setup = self.setup();
            let _ = self
                .events
                .send(Arc::new(SessionEvent::Setup(setup.snapshot())));
        }
        if agent_changed || model_changed {
            self.emit_context();
        }
        if agent_changed || mode_changed || selection_changed || restaged {
            self.notify_driver_setup_changed();
        }
        Ok(())
    }
}
