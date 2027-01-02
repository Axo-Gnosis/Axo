//! Extension model policy: each enabled extension's rules on its manager's `Models` view,
//! from its manifest or replaced at runtime through `host.setModelPolicy`.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;

use axo::ext::{Caller, InvokeError, Meta};
use axo_ai::{ModelPolicyLayer, ModelRules};
use axo_macros::expose;
use serde_json::Value;

use crate::Inner;
use crate::peer::Refusal;
use crate::reconcile::Accepted;

/// One extension's model policy layer and the rules it set at runtime, which win over its
/// manifest's.
pub(crate) struct ExtensionPolicy {
    layer: ModelPolicyLayer,
    runtime: Option<ModelRules>,
}

impl Inner {
    /// Applies `id`'s effective rules (`runtime`, else `manifest`) to its layer, creating the
    /// layer on first use and dropping it when neither has rules. On `Err` nothing changes.
    fn apply_policy(
        &self,
        policies: &mut HashMap<String, ExtensionPolicy>,
        id: &str,
        runtime: Option<ModelRules>,
        manifest: Option<&ModelRules>,
    ) -> Result<(), axo_ai::Error> {
        let Some(rules) = runtime.as_ref().or(manifest).cloned() else {
            policies.remove(id);
            return Ok(());
        };
        match policies.entry(id.to_owned()) {
            Entry::Occupied(mut entry) => {
                entry.get().layer.replace(rules)?;
                entry.get_mut().runtime = runtime;
            }
            Entry::Vacant(entry) => {
                let layer = self.models.policy_layer(format!("extension {id}"));
                layer.replace(rules)?;
                entry.insert(ExtensionPolicy { layer, runtime });
            }
        }
        Ok(())
    }

    /// Brings every layer in line with the accepted extensions: manifest rules apply while an
    /// extension is enabled, running or not; a disabled extension's layer drops.
    pub(crate) fn sync_policies(
        &self,
        policies: &mut HashMap<String, ExtensionPolicy>,
        accepted: &HashMap<String, Accepted>,
    ) -> Result<(), axo_ai::Error> {
        policies.retain(|id, _| accepted.contains_key(id));
        for (id, entry) in accepted {
            let runtime = policies.get(id).and_then(|policy| policy.runtime.clone());
            self.apply_policy(policies, id, runtime, entry.member.model_policy.as_ref())?;
        }
        Ok(())
    }
}

pub(crate) struct PolicyTarget {
    /// The unit (host or scope) whose `Models` view the calling extension belongs to.
    unit: Arc<Inner>,
}

struct PolicyWire<'a> {
    target: &'a PolicyTarget,
    caller: &'a Caller,
}

#[expose(block = HOST_POLICY, object = "hostPolicy", target = PolicyTarget)]
impl<'a> PolicyWire<'a> {
    fn wire(target: &'a PolicyTarget, caller: &'a Caller) -> Self {
        Self { target, caller }
    }

    /// Replaces this extension's model policy in its manager's view; `null` restores the
    /// manifest's. The rules last until the extension is disabled or the manager shuts down.
    #[ext]
    pub fn set_model_policy(&self, rules: Option<ModelRules>) -> Result<(), InvokeError> {
        let id = self.caller.namespace.as_deref().ok_or_else(|| {
            InvokeError::InvalidArguments("setModelPolicy needs a calling extension".into())
        })?;
        if let Some(rules) = &rules {
            rules
                .validate()
                .map_err(|error| InvokeError::InvalidArguments(error.to_string()))?;
        }
        let unit = &self.target.unit;
        let mut state = unit.lock();
        let state = &mut *state;
        let Some(entry) = state.accepted.get(id) else {
            return Err(InvokeError::InvalidArguments(format!(
                "extension {id} is not enabled"
            )));
        };
        unit.apply_policy(
            &mut state.policies,
            id,
            rules,
            entry.member.model_policy.as_ref(),
        )
        .map_err(|error| InvokeError::InvalidArguments(error.to_string()))
    }
}

#[doc(hidden)]
pub fn policy_methods() -> impl Iterator<Item = &'static Meta> {
    HOST_POLICY.entries.iter().map(|entry| &entry.meta)
}

pub(super) struct PolicyCall(
    for<'a> fn(&'a PolicyTarget, &'a Caller, Vec<Value>) -> axo::ext::CallFut<'a>,
);

pub(super) fn lookup(name: &str) -> Option<PolicyCall> {
    HOST_POLICY
        .entries
        .iter()
        .find(|entry| entry.meta.name == name)?
        .call
        .map(PolicyCall)
}

impl PolicyCall {
    pub(super) async fn invoke(
        self,
        unit: Arc<Inner>,
        caller: Caller,
        args: Vec<Value>,
    ) -> Result<Value, Refusal> {
        (self.0)(&PolicyTarget { unit }, &caller, args)
            .await
            .map_err(Into::into)
    }
}
