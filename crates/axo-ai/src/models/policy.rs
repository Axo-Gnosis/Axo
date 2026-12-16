//! Model policy layers: allow and block rules any holder of a `Models` handle attaches to
//! its view. A model is usable only if every layer of the view admits it.

use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::error::Error;
use crate::model::Model;

use super::registry::View;

/// Which models a policy layer admits. Patterns: `provider` (the whole provider) or
/// `provider/model`; `*` matches any run of characters in either half.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModelRules {
    /// `None`: no allow restriction. `Some(list)`: only matching models; an empty list admits none.
    #[serde(default)]
    pub allow: Option<Vec<String>>,
    #[serde(default)]
    pub block: Vec<String>,
}

impl ModelRules {
    /// `Error::Config` when a pattern or either half of a `provider/model` pattern is empty.
    pub fn validate(&self) -> Result<(), Error> {
        for pattern in self.allow.iter().flatten().chain(&self.block) {
            let (provider, model) = split(pattern);
            if provider.is_empty() || model.is_some_and(str::is_empty) {
                return Err(Error::Config(format!(
                    "invalid model policy pattern: {pattern:?}"
                )));
            }
        }
        Ok(())
    }
}

/// A model a policy layer blocks in this view, with the origins of every blocking layer.
#[derive(Debug, Clone, PartialEq, Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct BlockedModel {
    pub model: Arc<Model>,
    pub by: Vec<String>,
}

/// An owned set of model rules in one registry view, created by `Models::policy_layer`. Every
/// layer of the view (a scoped view also sees its base's) must admit a model for it to be
/// listed or requested. Dropping the layer removes its rules.
pub struct ModelPolicyLayer {
    pub(super) view: View,
    pub(super) ordinal: u64,
    pub(super) origin: Arc<str>,
}

/// A layer's origin and rules as the registry stores them.
pub(super) type Policy = (Arc<str>, ModelRules);

// ponytail: `*` has no escape; a model id containing `*` over-matches. Add an escape if one shows up.
/// A pattern's provider glob and model glob; no `/` means the whole provider.
fn split(pattern: &str) -> (&str, Option<&str>) {
    match pattern.split_once('/') {
        Some((provider, model)) => (provider, Some(model)),
        None => (pattern, None),
    }
}

/// Whether `pattern`, whose `*` matches any run of characters, matches all of `text`.
fn glob(pattern: &str, text: &str) -> bool {
    let mut parts = pattern.split('*');
    // A literal (most allow lists) is one equality check.
    let (Some(first), Some(last)) = (parts.next(), parts.next_back()) else {
        return pattern == text;
    };
    // The suffix is reserved first so the middle parts cannot consume it.
    let Some(mut rest) = text
        .strip_prefix(first)
        .and_then(|rest| rest.strip_suffix(last))
    else {
        return false;
    };
    for part in parts {
        match rest.find(part) {
            Some(at) => rest = &rest[at + part.len()..],
            None => return false,
        }
    }
    true
}

fn matches(pattern: &str, provider: &str, id: &str) -> bool {
    let (provider_glob, model_glob) = split(pattern);
    glob(provider_glob, provider) && model_glob.is_none_or(|model_glob| glob(model_glob, id))
}

/// No block pattern matches the model, and with an allow list, some allow pattern does.
pub(super) fn admits_model(rules: &ModelRules, provider: &str, id: &str) -> bool {
    !rules
        .block
        .iter()
        .any(|pattern| matches(pattern, provider, id))
        && rules
            .allow
            .as_ref()
            .is_none_or(|allow| allow.iter().any(|pattern| matches(pattern, provider, id)))
}

/// The rules reject every model of `provider` whatever its model list: a whole-provider block
/// pattern matches it, or no allow pattern names it. Decides whether axo contacts it at all.
pub(super) fn blocks_provider(rules: &ModelRules, provider: &str) -> bool {
    rules
        .block
        .iter()
        .any(|pattern| !pattern.contains('/') && glob(pattern, provider))
        || rules
            .allow
            .as_ref()
            .is_some_and(|allow| !allow.iter().any(|pattern| glob(split(pattern).0, provider)))
}

/// The distinct origins of the `policies` whose rules `reject`.
pub(super) fn origins<'a>(
    policies: impl IntoIterator<Item = &'a Policy>,
    reject: impl Fn(&ModelRules) -> bool,
) -> Vec<String> {
    let mut by: Vec<String> = Vec::new();
    for (origin, rules) in policies {
        if reject(rules) && !by.iter().any(|seen| **seen == **origin) {
            by.push(origin.to_string());
        }
    }
    by
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn globs_and_provider_blocks() {
        assert!(glob("*", ""));
        assert!(glob("gpt-*", "gpt-5"));
        assert!(glob("*-mini", "o4-mini"));
        assert!(glob("a*b*c", "axxbyyc"));
        assert!(glob("a*b*c", "abc"));
        assert!(!glob("a*b*c", "axxbyy"));
        assert!(!glob("a*a", "a"));
        assert!(glob("a**", "a"));
        assert!(glob("gpt-5", "gpt-5"));
        assert!(!glob("gpt", "gpt-5"));
        assert!(glob("org/*", "org/model"));
        let rules = ModelRules {
            allow: Some(vec!["open*/gpt-*".into()]),
            block: vec!["openai/gpt-4*".into(), "bad".into()],
        };
        assert!(admits_model(&rules, "openai", "gpt-5"));
        assert!(!admits_model(&rules, "openai", "gpt-4o"));
        assert!(!admits_model(&rules, "openai", "o3"));
        assert!(!blocks_provider(&rules, "openai"));
        assert!(blocks_provider(&rules, "anthropic"));
        assert!(blocks_provider(&rules, "bad"));
        assert!(rules.validate().is_ok());
        for pattern in ["", "/m", "p/"] {
            let rules = ModelRules {
                allow: None,
                block: vec![pattern.into()],
            };
            assert!(rules.validate().is_err(), "{pattern:?}");
        }
    }
}
