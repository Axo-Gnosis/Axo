use std::sync::{Arc, OnceLock, PoisonError, Weak};

use async_trait::async_trait;
use axo_agent::{AgentMessage, ExecutionMode, Replay, Tool, ToolContext, ToolError, ToolOutput};
use axo_ai::{ToolCall, UserBlock};
use axo_macros::expose;
use serde_json::{Value, json};
use tracing::warn;

use super::delivery::Claim;
use super::prompt::{ToolInvocationStyle, render_mode_block};
use super::selection::{RequestedTarget, SelectionSkip};
use super::{
    ResultResolution, Selection, Session, SessionEvent, SessionHooks, SetupSnapshot, detached,
    journal,
};
use crate::config::TargetChoice;
use crate::context::modes::ModeSpec;
use crate::error::Error;
use crate::store::{ChangeCause, Entry, ModeRestore, present};
use crate::tools::output::{YIELD, tool_schema, wrapped, yielded_value};

pub(crate) const MODE_NOTICE: &str = "mode_notice";

/// Mode state at the position navigation is leaving.
pub(super) struct ModeOrigin {
    mode: Option<Arc<ModeSpec>>,
    restore: Option<ModeRestore>,
}

struct ModeTarget {
    selection: Selection,
    restore: Option<ModeRestore>,
    asked: (bool, bool),
    skipped: Vec<SelectionSkip>,
}

impl ModeTarget {
    /// The mode runs with `selection` as it is.
    fn keeping(selection: Selection) -> Self {
        Self {
            selection,
            restore: None,
            asked: (false, false),
            skipped: Vec::new(),
        }
    }
}

/// What a mode change does with a selector it cannot fully apply.
#[derive(Clone)]
pub(super) enum ModeModel {
    /// Fail before anything is written.
    Require,
    /// Keep the current model and announce what was skipped.
    Fallback,
    /// A handoff already chose the model: a selector naming another one is ignored. Leaving
    /// the mode restores the selection given here, recorded in the source session.
    HandedOff(Option<ModeRestore>),
}

/// `selection` as recorded on entering a mode; `None` without a model to return to.
fn mode_restore(selection: &Selection) -> Option<ModeRestore> {
    selection.model.as_ref().map(|model| ModeRestore {
        provider: model.provider().to_owned(),
        model_id: model.id().to_owned(),
        thinking_level: selection.thinking,
        service_tier: selection.tier.unwrap_or_default(),
    })
}

impl SessionHooks {
    pub(super) fn mode_origin(&self) -> ModeOrigin {
        ModeOrigin {
            mode: self.selected_mode(),
            restore: self.journal.view().projection.mode_restore.clone(),
        }
    }

    pub(super) fn catalog_mode(&self, name: &str) -> Option<Arc<ModeSpec>> {
        self.definitions
            .get()
            .modes
            .iter()
            .find(|spec| spec.name == name)
            .cloned()
    }

    /// The mode called `name`: the selected one, which may be pinned past a catalog change,
    /// else the catalog's.
    fn mode_named(&self, name: &str) -> Option<Arc<ModeSpec>> {
        self.selected_mode()
            .filter(|spec| spec.name == name)
            .or_else(|| self.catalog_mode(name))
    }

    /// Follows the current position's mode after navigation. Crossing into or out of a mode
    /// switches the model as entering or leaving it would, then records the selection. The
    /// caller latches afterwards.
    pub(super) async fn rebase_mode(&self, origin: ModeOrigin) -> Result<(), Error> {
        let left = origin.mode;
        let target = {
            let view = self.journal.view();
            let name = view.projection.mode.as_ref();
            left.as_ref()
                .filter(|spec| Some(&spec.name) == name)
                .cloned()
                .or_else(|| name.and_then(|name| self.catalog_mode(name)))
        };
        let crossed =
            target.as_ref().map(|spec| &spec.name) != left.as_ref().map(|spec| &spec.name);
        let switched = if crossed {
            let _order = self.selection_order.lock().await;
            let current = self.selection();
            // A restore on another backend cannot be reached by navigating either.
            let (base, _) = self.restore_base(origin.restore.filter(|_| left.is_some()), &current);
            let ModeTarget {
                selection, restore, ..
            } = self
                .mode_target(target.as_deref(), &base, &ModeModel::Require)
                .unwrap_or_else(|error| {
                    // The leaf is already written; navigation must not fail half-moved.
                    warn!(%error, "mode model unavailable after navigation");
                    ModeTarget::keeping(base)
                });
            self.select(|setup| setup.selection = selection.clone());
            Some((selection, restore))
        } else {
            None
        };
        self.record_current_selection(Some(ChangeCause::Navigation))
            .await?;
        if let (Some(spec), Some((selection, restore))) = (&target, switched) {
            let _order = self.selection_order.lock().await;
            let live = self.selection();
            if live.same_model(&selection)
                && live.thinking == selection.thinking
                && live.tier == selection.tier
                && self.journal.view().projection.mode_restore != restore
            {
                self.append(vec![Entry::ModeChange {
                    base: journal::base(),
                    mode: Some(spec.name.clone()),
                    restore,
                    cause: Some(ChangeCause::Navigation),
                    result: None,
                }])
                .await?;
            }
        }
        self.select(|setup| setup.mode = target);
        Ok(())
    }

    pub(super) async fn select_mode(
        &self,
        spec: Option<Arc<ModeSpec>>,
        cause: Option<ChangeCause>,
        model: ModeModel,
    ) -> Result<(), Error> {
        let _order = self.selection_order.lock().await;
        self.select_mode_locked(spec, cause, None, model)
            .await
            .map(drop)
    }

    /// The selection to restore when this session's mode `name` ends after a handoff: the
    /// one recorded on entering its current mode, else the live one when the handoff is what
    /// enters `name`.
    pub(super) fn handoff_restore(&self, name: &str) -> Option<ModeRestore> {
        let view = self.journal.view();
        let restore = view.projection.mode_restore.clone();
        if restore.is_some() || view.projection.mode.as_deref() == Some(name) {
            return restore;
        }
        mode_restore(&self.selection())
    }

    async fn leave_mode(
        &self,
        expected: &Arc<ModeSpec>,
        cause: Option<ChangeCause>,
    ) -> Result<(), ToolError> {
        let _order = self.selection_order.lock().await;
        if !self
            .selected_mode()
            .is_some_and(|mode| Arc::ptr_eq(&mode, expected))
        {
            return Err(ToolError(
                "yield is unavailable: its mode is no longer active".into(),
            ));
        }
        self.select_mode_locked(None, cause, None, ModeModel::Require)
            .await
            .map(drop)
            .map_err(|error| ToolError(error.to_string()))
    }

    // Caller holds selection_order through the journal write and the selection. `result` is
    // the accepted value recorded on the `mode_change`. Returns the restore of the left mode
    // that another backend kept from applying.
    async fn select_mode_locked(
        &self,
        spec: Option<Arc<ModeSpec>>,
        cause: Option<ChangeCause>,
        result: Option<Value>,
        model: ModeModel,
    ) -> Result<Option<RequestedTarget>, Error> {
        let name = spec.as_ref().map(|spec| spec.name.clone());
        let (restore, left) = {
            let view = self.journal.view();
            if view.projection.mode == name {
                return Ok(None);
            }
            (
                view.projection.mode_restore.clone(),
                view.projection.mode.clone(),
            )
        };
        let current = self.selection();
        let (base, restore_skip) = match model {
            ModeModel::HandedOff(_) => (current.clone(), None),
            ModeModel::Require | ModeModel::Fallback => self.restore_base(restore, &current),
        };
        let ModeTarget {
            selection: desired,
            restore,
            asked,
            skipped,
        } = self.mode_target(spec.as_deref(), &base, &model)?;
        let target = self
            .apply_driver_selection(&current, desired, false, asked.0)
            .await?;
        let selection_cause = match &name {
            Some(name) => ChangeCause::ModeEntered { name: name.clone() },
            None => ChangeCause::ModeExited {
                name: left.unwrap_or_default(),
            },
        };
        let mut entries = target.entries_from(&current, false, Some(&selection_cause), asked);
        entries.push(Entry::ModeChange {
            base: journal::base(),
            mode: name,
            restore,
            cause,
            result,
        });
        self.append(entries).await?;
        let changed = self.select(|setup| {
            setup.selection = target;
            setup.mode = spec;
        });
        self.latch_or_publish(changed).await?;
        let restore_skipped = match &restore_skip {
            Some(SelectionSkip::Model { requested, .. }) => Some(requested.clone()),
            _ => None,
        };
        self.announce_kept(
            selection_cause,
            restore_skip.into_iter().chain(skipped).collect(),
        );
        Ok(restore_skipped)
    }

    /// The reviewed result waiting at `view`'s position: the latest `yield` submitted since
    /// the current mode was entered, unless that result was already accepted on any branch.
    /// A change to another mode, or none, ends it.
    pub(super) fn pending_result_in(&self, view: &journal::View) -> Option<PendingResult> {
        let name = view.projection.mode.as_ref()?;
        let spec = self.mode_named(name)?;
        let review = spec.result.as_ref().filter(|result| result.review)?;
        for &at in view.projection.path().iter().rev() {
            let entry = &*view.entries[at].entry;
            // A `mode_change` naming the same mode is navigation re-recording it.
            if let Entry::ModeChange { mode, .. } = entry
                && mode.as_ref() != Some(name)
            {
                return None;
            }
            if let Some((call_id, is_error, details)) = entry.yield_result() {
                // A refused call submitted nothing, so it leaves an earlier review standing.
                if is_error {
                    continue;
                }
                let details = details?;
                if details.get("outcome").and_then(Value::as_str) != Some("submitted")
                    || details.get("mode").and_then(Value::as_str) != Some(name.as_str())
                {
                    return None;
                }
                // Settled once accepted, even from a position before the acceptance.
                let accepted = view.entries.iter().any(|seq| {
                    matches!(
                        &*seq.entry,
                        Entry::ModeChange {
                            result: Some(_),
                            cause: Some(ChangeCause::Tool { call_id: accepted_id }),
                            ..
                        } if accepted_id == call_id
                    )
                });
                if accepted {
                    return None;
                }
                return Some(PendingResult {
                    call_id: call_id.to_owned(),
                    mode: name.clone(),
                    result: details.get("result").cloned().unwrap_or(Value::Null),
                    schema: review.schema.clone(),
                });
            }
        }
        None
    }

    /// The call id and value of the accepted result that ended the mode at `view`'s position.
    fn accepted_result_in(view: &journal::View) -> Option<(&str, &Value)> {
        view.projection
            .path()
            .iter()
            .rev()
            .find_map(|&at| match &*view.entries[at].entry {
                Entry::ModeChange { result, cause, .. } => Some((result, cause)),
                _ => None,
            })
            .and_then(|(result, cause)| match (result, cause) {
                (Some(value), Some(ChangeCause::Tool { call_id })) => {
                    Some((call_id.as_str(), value))
                }
                _ => None,
            })
    }

    /// Announces a change of the pending review since the last announcement.
    pub(super) fn sync_pending_result(&self) {
        // Locked before reading so a later caller always announces a view at least as new.
        let mut announced = self
            .announced_result
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let view = self.journal.view();
        let current = self.pending_result_in(&view);
        if *announced == current {
            return;
        }
        if let Some(old) = announced.take()
            && current
                .as_ref()
                .is_none_or(|new| new.call_id != old.call_id)
        {
            let outcome = if Self::accepted_result_in(&view)
                .is_some_and(|(call_id, _)| call_id == old.call_id)
            {
                ResultResolution::Accepted
            } else {
                ResultResolution::Superseded
            };
            let _ = self.events.send(Arc::new(SessionEvent::ModeResultResolved {
                call_id: old.call_id,
                outcome,
            }));
        }
        if let Some(new) = &current {
            let _ = self.events.send(Arc::new(SessionEvent::ModeResult {
                call_id: new.call_id.clone(),
                mode: new.mode.clone(),
                result: new.result.clone(),
                awaiting_review: true,
            }));
        }
        *announced = current;
    }

    /// The selection a mode change starts from: the one recorded on entering the left mode,
    /// else the live one. Restoring the selected model keeps its current copy, which a host
    /// may have supplied. A recorded model this backend cannot switch to is returned as a
    /// skip; one that no longer resolves is dropped.
    fn restore_base(
        &self,
        restore: Option<ModeRestore>,
        current: &Selection,
    ) -> (Selection, Option<SelectionSkip>) {
        let unchanged = || (current.clone(), None);
        let Some(restore) = restore else {
            return unchanged();
        };
        let live = current
            .model
            .as_ref()
            .filter(|m| m.provider() == restore.provider && m.id() == restore.model_id);
        let model = match live {
            Some(model) => model.clone(),
            None => {
                let selector = format!("{}/{}", restore.provider, restore.model_id);
                let Some(target) = self
                    .resolve_target(&selector)
                    .ok()
                    .and_then(|choice| choice.target)
                else {
                    return unchanged();
                };
                if let Some(skip) = self.model_skip(&target, restore.thinking_level) {
                    return (current.clone(), Some(skip));
                }
                target
            }
        };
        let tier = model.as_registry().map(|_| restore.service_tier);
        let selection = Selection {
            model: Some(model),
            // Nothing recorded: the level cannot be unset, so the live one stays.
            thinking: restore.thinking_level.or(current.thinking),
            tier,
        };
        (selection, None)
    }

    /// The model, level and tier `spec` runs with from `base`, plus the selection to restore on
    /// leaving it when they differ, and `(asked_thinking, asked_tier)` from the mode selector.
    fn mode_target(
        &self,
        spec: Option<&ModeSpec>,
        base: &Selection,
        model: &ModeModel,
    ) -> Result<ModeTarget, Error> {
        let choice = spec
            .and_then(|spec| spec.model.as_deref())
            .map(|selector| self.resolve_target(selector));
        let choice = match model {
            ModeModel::HandedOff(_) => choice.and_then(Result::ok).filter(|choice| {
                choice.target.as_ref().is_none_or(|target| {
                    base.model
                        .as_ref()
                        .is_some_and(|chosen| chosen.same_id(target))
                })
            }),
            ModeModel::Require | ModeModel::Fallback => choice.transpose()?,
        };
        let mut target = match choice {
            Some(choice) => self.mode_choice_target(choice, spec.is_some(), base, model)?,
            None => ModeTarget::keeping(base.clone()),
        };
        if let ModeModel::HandedOff(restore) = model {
            target.restore.clone_from(restore);
        }
        Ok(target)
    }

    fn mode_choice_target(
        &self,
        choice: TargetChoice,
        entering: bool,
        base: &Selection,
        model: &ModeModel,
    ) -> Result<ModeTarget, Error> {
        let strict = matches!(model, ModeModel::Require);
        let (choice, skipped) = if strict {
            (choice, Vec::new())
        } else {
            self.mid_turn_fallback_choice(choice)
        };
        let asked = (choice.thinking.is_some(), choice.tier.is_some());
        if let Some(target) = &choice.target {
            self.check_model_backend(target, choice.thinking)?;
        }
        if choice.tier.is_some() && !self.capabilities().can_switch_tier {
            return Err(Error::UnsupportedByBackend {
                capability: "set_service_tier".into(),
                backend: self.backend.label(),
            });
        }
        let Some(model) = choice
            .target
            .filter(|model| {
                base.model
                    .as_ref()
                    .is_none_or(|existing| !existing.same_id(model))
            })
            .or_else(|| base.model.clone())
        else {
            if !strict {
                return Ok(ModeTarget {
                    skipped,
                    ..ModeTarget::keeping(base.clone())
                });
            }
            return Err(Error::UnsupportedByBackend {
                capability: "set_model".into(),
                backend: self.backend.label(),
            });
        };
        let selection = self.target_selection(base, model, choice.thinking, choice.tier);
        let changed = !base.same_model(&selection)
            || base.thinking != selection.thinking
            || base.tier != selection.tier;
        Ok(ModeTarget {
            restore: (entering && changed).then(|| mode_restore(base)).flatten(),
            selection,
            asked,
            skipped,
        })
    }

    fn mode_notice_for(&self, mode: Option<&Arc<ModeSpec>>) -> Option<(Option<String>, String)> {
        let announced = self
            .journal
            .view()
            .projection
            .messages
            .iter()
            .rev()
            .find_map(|message| match message {
                AgentMessage::Custom(message) if message.custom_type == MODE_NOTICE => Some(
                    message
                        .details
                        .as_ref()
                        .and_then(|details| details.get("mode"))
                        .and_then(|mode| mode.as_str())
                        .map(str::to_owned),
                ),
                _ => None,
            })
            .flatten();
        let name = mode.map(|mode| mode.name.as_str());
        if announced.as_deref() == name {
            return None;
        }
        let text = if let Some(mode) = mode {
            let mut text = announced
                .as_ref()
                .map(|previous| format!("Mode \"{previous}\" has ended.\n"))
                .unwrap_or_default();
            text.push_str(&render_mode_block(
                &mode.name,
                &mode.body,
                &mode.tools,
                mode.result.is_some(),
                ToolInvocationStyle::CallEnvelope,
            ));
            text
        } else {
            let announced = announced.as_deref().unwrap_or_default();
            match Self::accepted_result_in(&self.journal.view()) {
                Some((_, value)) => format!(
                    "Mode \"{announced}\" has ended: the user accepted its result. The accepted value is:\n{value}\nIts instructions and tool limits no longer apply."
                ),
                None => format!(
                    "Mode \"{announced}\" has ended; its instructions and tool limits no longer apply."
                ),
            }
        };
        Some((name.map(str::to_owned), text))
    }

    pub(super) fn pending_mode_notice_text(&self) -> Option<String> {
        let mode = self.selected_mode();
        self.mode_notice_for(mode.as_ref()).map(|(_, text)| text)
    }

    pub(super) fn mode_notice(&self) -> Option<Entry> {
        let mode = self.effective_mode();
        let (name, text) = self.mode_notice_for(mode.as_ref())?;
        Some(Entry::CustomMessage {
            base: journal::base(),
            custom_type: MODE_NOTICE.into(),
            display: false,
            details: Some(json!({"mode": name})),
            content: vec![UserBlock::Text { text }],
        })
    }
}

#[expose(block = SESSION_MODES, object = "session")]
impl Session {
    /// Selects a root-session mode; its instructions, limits and model apply from the next request,
    /// immediately when no run is active.
    #[ext]
    pub async fn set_mode(&self, name: Option<&str>) -> Result<(), Error> {
        self.reject_child()?;
        let spec = name
            .map(|name| {
                self.hooks
                    .catalog_mode(name)
                    .ok_or_else(|| Error::ModeNotFound(name.to_owned()))
            })
            .transpose()?;
        let hooks = self.hooks.clone();
        detached(async move { hooks.select_mode(spec, None, ModeModel::Require).await }).await
    }

    /// The selected mode, including a selection waiting for the next request boundary.
    #[ext]
    pub fn mode(&self) -> Option<Arc<ModeSpec>> {
        self.hooks.selected_mode()
    }

    /// The selected setup and the one requests run with.
    #[ext]
    pub fn setup(&self) -> SetupSnapshot {
        self.hooks.setup_snapshot()
    }

    /// Accepts the pending review: the mode ends and the accepted value is recorded on its
    /// `mode_change`. `options.message`, else the mode's `result.then`, is then submitted as
    /// a follow-up, which starts a run; a blank message submits nothing. `Error::Busy` while
    /// a run or maintenance is active; an invalid replacement leaves the review pending. An
    /// error after the mode change was written (a failed setup latch or follow-up) leaves the
    /// result accepted: check `LiveSnapshot::pending_result` to tell the two apart.
    #[ext]
    pub async fn accept_result(
        &self,
        call_id: &str,
        options: AcceptResultOptions,
    ) -> Result<ResultAccepted, Error> {
        self.reject_child()?;
        let hooks = self.hooks.clone();
        let call_id = call_id.to_owned();
        let AcceptResultOptions {
            replacement,
            message,
        } = options;
        let (then, restore_skipped) = detached(async move {
            // Owns the session like a run, so no prompt starts while the mode ends.
            hooks.claim_idle_live()?;
            let _claim = Claim(&hooks);
            let _order = hooks.selection_order.lock().await;
            let pending = hooks
                .pending_result_in(&hooks.journal.view())
                .filter(|pending| pending.call_id == call_id)
                .ok_or_else(|| Error::NoPendingResult(call_id.clone()))?;
            if let Some(value) = &replacement {
                let validator = jsonschema::validator_for(&pending.schema)
                    .map_err(|error| Error::InvalidInput(error.to_string()))?;
                validator.validate(value).map_err(|error| {
                    Error::InvalidInput(format!("Invalid mode result: {error}"))
                })?;
            }
            let accepted = replacement.unwrap_or(pending.result);
            let then = hooks
                .mode_named(&pending.mode)
                .and_then(|spec| spec.result.as_ref().and_then(|result| result.then.clone()));
            let restore_skipped = hooks
                .select_mode_locked(
                    None,
                    Some(ChangeCause::Tool { call_id }),
                    Some(accepted),
                    ModeModel::Require,
                )
                .await?;
            Ok::<_, Error>((then, restore_skipped))
        })
        .await?;
        let explicit_message = message.is_some();
        let next = match message {
            Some(text) if text.trim().is_empty() => None,
            Some(text) => Some(text),
            None => then,
        };
        if let Some(next) = next
            && (explicit_message || self.capabilities().can_prompt)
        {
            self.follow_up(next).await?;
        }
        Ok(ResultAccepted { restore_skipped })
    }
}

/// What accepting a mode result left for the host to do.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct ResultAccepted {
    /// The selection the mode should have restored, when its model is on another backend.
    /// The session stays on its current model; `Session::handoff` continues on this one.
    pub restore_skipped: Option<RequestedTarget>,
}

/// Host review edits. `replacement: None` keeps the model's value; `message: None` falls back
/// to the mode's `result.then`, and a blank message starts no run.
#[derive(Debug, Clone, Default, PartialEq, serde::Deserialize, specta::Type)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct AcceptResultOptions {
    #[serde(default, deserialize_with = "present")]
    #[specta(type = Option<Value>)]
    pub replacement: Option<Value>,
    pub message: Option<String>,
}

/// A mode result waiting for the host's review.
#[derive(Debug, Clone, PartialEq, serde::Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct PendingResult {
    pub call_id: String,
    pub mode: String,
    pub result: Value,
    /// The original mode's result schema, used to validate host replacements.
    pub schema: Value,
}

pub(super) struct ModeYield {
    mode: Arc<ModeSpec>,
    parameters: Value,
    hooks: Weak<SessionHooks>,
}

impl ModeYield {
    pub(super) fn for_mode(
        mode: Option<&Arc<ModeSpec>>,
        hooks: Weak<SessionHooks>,
    ) -> Option<Arc<dyn Tool>> {
        let mode = mode?;
        let result = mode.result.as_ref()?;
        Some(Arc::new(Self {
            mode: mode.clone(),
            parameters: tool_schema(&result.schema),
            hooks,
        }))
    }
}

#[async_trait]
impl Tool for ModeYield {
    fn name(&self) -> &str {
        YIELD
    }

    fn description(&self) -> &str {
        let spec = self.mode.result.as_ref().expect("mode result");
        match (spec.review, wrapped(&spec.schema)) {
            (true, true) => {
                "Submit this mode's result for the user's review and end your turn. Call it last. The arguments must match the result schema; if they are rejected, fix the listed errors and call yield again. Put the result in \"result\"."
            }
            (true, false) => {
                "Submit this mode's result for the user's review and end your turn. Call it last. The arguments must match the result schema; if they are rejected, fix the listed errors and call yield again."
            }
            (false, true) => {
                "End the current mode by returning its result. The arguments must match the result schema; if they are rejected, fix the listed errors and call yield again. Put the result in \"result\"."
            }
            (false, false) => {
                "End the current mode by returning its result. The arguments must match the result schema; if they are rejected, fix the listed errors and call yield again."
            }
        }
    }

    fn parameters(&self) -> &Value {
        &self.parameters
    }

    fn replay(&self, _call: &ToolCall) -> Replay {
        if self.mode.result.as_ref().expect("mode result").review {
            Replay::Safe
        } else {
            Replay::Never
        }
    }

    fn nestable(&self) -> bool {
        false
    }

    fn execution_mode(&self) -> ExecutionMode {
        ExecutionMode::Sequential
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        let hooks = self
            .hooks
            .upgrade()
            .ok_or_else(|| ToolError("Session closed".into()))?;
        // Serialize the active-mode check with selection changes.
        let order = hooks.selection_order.lock().await;
        let active = {
            let state = hooks.setup();
            state
                .effective
                .mode
                .as_ref()
                .is_some_and(|mode| Arc::ptr_eq(mode, &self.mode))
                && state
                    .selected
                    .mode
                    .as_ref()
                    .is_some_and(|mode| Arc::ptr_eq(mode, &self.mode))
        };
        if !active {
            return Err(ToolError(
                "yield is unavailable: its mode is no longer active".into(),
            ));
        }
        let spec = self.mode.result.as_ref().expect("mode result");
        let result = yielded_value(&spec.schema, &cx.call.arguments);
        if spec.review {
            drop(order);
            // `ModeResult` is announced once the loop journals this result.
            return Ok(ToolOutput {
                content: vec![UserBlock::Text {
                    text: "Result submitted for review. Your turn ends here. The mode stays active: the user will accept the result or reply with changes.".into(),
                }],
                details: Some(json!({ "mode": self.mode.name, "outcome": "submitted", "result": result })),
                end_run: true,
                ..ToolOutput::default()
            });
        }
        let _ = hooks.events.send(Arc::new(SessionEvent::ModeResult {
            call_id: cx.call.id.clone(),
            mode: self.mode.name.clone(),
            result: result.clone(),
            awaiting_review: false,
        }));
        drop(order);
        let mode = self.mode.clone();
        let cause = Some(ChangeCause::Tool {
            call_id: cx.call.id.clone(),
        });
        detached(async move { hooks.leave_mode(&mode, cause).await }).await?;
        let next = spec.then.clone();
        let mut text = format!("Result accepted. Mode \"{}\" has ended.", self.mode.name);
        if let Some(next) = &next {
            text.push_str("\n\n");
            text.push_str(next);
        }
        Ok(ToolOutput {
            content: vec![UserBlock::Text { text }],
            details: Some(
                json!({ "mode": self.mode.name, "outcome": "accepted", "result": result }),
            ),
            end_run: next.is_none(),
            ..ToolOutput::default()
        })
    }
}

pub(super) const ENTER_MODE: &str = "enter_mode";

pub(super) struct EnterModeTool {
    modes: Vec<Arc<ModeSpec>>,
    description: String,
    parameters: Value,
    hooks: OnceLock<Weak<SessionHooks>>,
}

impl EnterModeTool {
    pub(super) fn new(modes: &[Arc<ModeSpec>]) -> Option<Self> {
        let modes: Vec<_> = modes
            .iter()
            .filter(|mode| !mode.disable_model_invocation)
            .cloned()
            .collect();
        if modes.is_empty() {
            return None;
        }
        let mut description = "Switch this session into a mode: instructions, and sometimes tool limits, for one kind of work.\nModes:".to_owned();
        for mode in &modes {
            description.push_str(&format!("\n- {}: {}", mode.name, mode.description));
        }
        let names: Vec<_> = modes.iter().map(|mode| &mode.name).collect();
        let parameters = json!({
            "type": "object", "properties": { "mode": { "type": "string", "enum": names } },
            "required": ["mode"], "additionalProperties": false
        });
        Some(Self {
            modes,
            description,
            parameters,
            hooks: OnceLock::new(),
        })
    }

    pub(super) fn attach(&self, hooks: Weak<SessionHooks>) {
        let _ = self.hooks.set(hooks);
    }
}

#[async_trait]
impl Tool for EnterModeTool {
    fn name(&self) -> &str {
        ENTER_MODE
    }
    fn description(&self) -> &str {
        &self.description
    }
    fn parameters(&self) -> &Value {
        &self.parameters
    }
    fn replay(&self, _call: &ToolCall) -> Replay {
        Replay::Safe
    }

    fn nestable(&self) -> bool {
        false
    }

    fn execution_mode(&self) -> ExecutionMode {
        ExecutionMode::Sequential
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        let name = cx
            .call
            .arguments
            .get("mode")
            .and_then(Value::as_str)
            .ok_or_else(|| ToolError("enter_mode needs a mode name".into()))?;
        let spec = self
            .modes
            .iter()
            .find(|mode| mode.name == name)
            .cloned()
            .ok_or_else(|| ToolError(format!("Mode not found: {name}")))?;
        let hooks = self
            .hooks
            .get()
            .and_then(Weak::upgrade)
            .ok_or_else(|| ToolError("Session closed".into()))?;
        let cause = Some(ChangeCause::Tool {
            call_id: cx.call.id.clone(),
        });
        detached(async move {
            hooks
                .select_mode(Some(spec), cause, ModeModel::Fallback)
                .await
        })
        .await
        .map_err(|error| ToolError(error.to_string()))?;
        Ok(ToolOutput {
            content: vec![UserBlock::Text {
                text: format!(
                    "Mode \"{name}\" starts with your next step; its instructions follow."
                ),
            }],
            ..ToolOutput::default()
        })
    }
}
