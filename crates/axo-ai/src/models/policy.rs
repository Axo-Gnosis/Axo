//! Model policy layers: allow and block rules any holder of a `Models` handle attaches to
//! its view. A model is usable only if every layer of the view admits it.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use regex::{Regex, RegexBuilder};
use serde::{Deserialize, Serialize};

use crate::error::Error;
use crate::model::Model;

use super::registry::View;

const REGEX_SIZE_LIMIT: usize = 1 << 20;

/// One model policy pattern; in JSON `{"literal": ".."}` or `{"regex": ".."}`.
///
/// A global `Literal` is a provider id (the whole provider) or an exact `provider/model`
/// selector split at its first `/`, both halves non-empty. A per-provider `Literal` is an
/// exact, non-empty model id, which may itself contain `/`. Literals match only themselves:
/// `*` is an ordinary character. A `Regex` (non-empty, Rust `regex` syntax) is searched
/// anywhere in the full `provider/model` selector (global) or the model id (per-provider);
/// anchor it with `^` and `$` to match the whole text.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub enum ModelPattern {
    Literal(String),
    Regex(String),
}

/// Per-provider model rules: patterns match that provider's model ids only.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProviderRules {
    /// `None`: no allow restriction for this provider. `Some(list)`: only matching model ids;
    /// an empty list admits none.
    #[serde(default)]
    pub allow: Option<Vec<ModelPattern>>,
    #[serde(default)]
    pub block: Vec<ModelPattern>,
}

/// Which models a policy layer admits. Global `allow` and `block` patterns match a model's
/// provider and `provider/model` selector; `providers` adds per-provider rules whose patterns
/// match only that provider's model ids. A model passes when the global rules and its
/// provider's rules both admit it; in each, a matching `block` pattern wins over `allow`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModelRules {
    /// `None`: no allow restriction. `Some(list)`: only matching models; an empty list admits none.
    #[serde(default)]
    pub allow: Option<Vec<ModelPattern>>,
    #[serde(default)]
    pub block: Vec<ModelPattern>,
    /// Per-provider rules; each entry restricts only that provider's models.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub providers: BTreeMap<String, ProviderRules>,
}

impl ModelRules {
    /// `Error::Config` when any pattern, regex, or provider key is invalid.
    pub fn validate(&self) -> Result<(), Error> {
        self.compile().map(drop)
    }

    /// Compiles the rules into a filter that evaluates them as a `ModelPolicyLayer` does.
    /// `Error::Config` when any pattern, regex, or provider key is invalid.
    pub fn compile(&self) -> Result<ModelFilter, Error> {
        let global = Filter::compile(self.allow.as_deref(), &self.block, Scope::Global)?;
        let allow_providers = global.allow.as_ref().map_or_else(HashSet::new, |allow| {
            allow
                .exact
                .iter()
                .map(|value| value.split_once('/').map_or(value.as_str(), |(p, _)| p))
                .map(str::to_owned)
                .collect()
        });
        let providers = self
            .providers
            .iter()
            .map(|(provider, rules)| {
                if provider.is_empty() || provider.contains('/') {
                    return Err(Error::Config(format!(
                        "invalid model policy provider: {provider:?}"
                    )));
                }
                let filter = Filter::compile(rules.allow.as_deref(), &rules.block, Scope::Local)?;
                Ok((provider.clone(), filter))
            })
            .collect::<Result<_, Error>>()?;
        Ok(ModelFilter {
            global,
            allow_providers,
            providers,
        })
    }
}

/// Compiled `ModelRules`, from `ModelRules::compile`.
#[derive(Debug)]
pub struct ModelFilter {
    global: Filter,
    /// The provider halves of the global allow list's literals.
    allow_providers: HashSet<String>,
    providers: HashMap<String, Filter>,
}

impl ModelFilter {
    /// Whether these rules admit `provider/id`, exactly as a `ModelPolicyLayer` with them
    /// would: the global rules and `provider`'s own rules must both admit it.
    pub fn admits(&self, provider: &str, id: &str) -> bool {
        if !self.global.unrestricted() {
            let selector = format!("{provider}/{id}");
            if !self.global.admits(&[provider, &selector], &selector) {
                return false;
            }
        }
        self.providers
            .get(provider)
            .is_none_or(|local| local.admits(&[id], id))
    }

    /// The rules reject every model of `provider` whatever its model list: a global literal
    /// blocks the provider, a global allow list has no regex and no literal naming it, or its
    /// own allow list is empty. Decides whether axo contacts it at all.
    pub(super) fn blocks_provider(&self, provider: &str) -> bool {
        self.global.block.exact.contains(provider)
            || self.global.allow.as_ref().is_some_and(|allow| {
                allow.regex.is_empty() && !self.allow_providers.contains(provider)
            })
            || self
                .providers
                .get(provider)
                .and_then(|local| local.allow.as_ref())
                .is_some_and(List::is_empty)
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

/// A layer's rules as the registry stores them.
pub(super) struct Policy {
    pub(super) origin: Arc<str>,
    /// The rules as given, to recognise an unchanged replacement.
    pub(super) rules: ModelRules,
    pub(super) filter: ModelFilter,
}

#[derive(Clone, Copy)]
enum Scope {
    /// Literals are a provider or a `provider/model` selector.
    Global,
    /// Literals are a model id.
    Local,
}

/// One pattern list: literals in a set, then regexes.
#[derive(Debug)]
struct List {
    exact: HashSet<String>,
    regex: Vec<Regex>,
}

impl List {
    fn compile(patterns: &[ModelPattern], scope: Scope) -> Result<Self, Error> {
        let mut list = Self {
            exact: HashSet::new(),
            regex: Vec::new(),
        };
        for pattern in patterns {
            match pattern {
                ModelPattern::Literal(value) => {
                    let valid = match scope {
                        Scope::Global => match value.split_once('/') {
                            Some((provider, model)) => !provider.is_empty() && !model.is_empty(),
                            None => !value.is_empty(),
                        },
                        Scope::Local => !value.is_empty(),
                    };
                    if !valid {
                        return Err(Error::Config(format!(
                            "invalid model policy literal: {value:?}"
                        )));
                    }
                    list.exact.insert(value.clone());
                }
                ModelPattern::Regex(expr) => list.regex.push(compile_regex(expr)?),
            }
        }
        Ok(list)
    }

    fn is_empty(&self) -> bool {
        self.exact.is_empty() && self.regex.is_empty()
    }

    /// Whether one of `exact` is a literal of the list or a regex matches `text`.
    fn matches(&self, exact: &[&str], text: &str) -> bool {
        exact.iter().any(|value| self.exact.contains(*value))
            || self.regex.iter().any(|re| re.is_match(text))
    }
}

/// One scope's optional allow list and block list.
#[derive(Debug)]
struct Filter {
    allow: Option<List>,
    block: List,
}

impl Filter {
    fn compile(
        allow: Option<&[ModelPattern]>,
        block: &[ModelPattern],
        scope: Scope,
    ) -> Result<Self, Error> {
        Ok(Self {
            allow: allow.map(|allow| List::compile(allow, scope)).transpose()?,
            block: List::compile(block, scope)?,
        })
    }

    fn unrestricted(&self) -> bool {
        self.allow.is_none() && self.block.is_empty()
    }

    /// No block pattern matches, and an allow list, if any, has a match.
    fn admits(&self, exact: &[&str], text: &str) -> bool {
        !self.block.matches(exact, text)
            && self
                .allow
                .as_ref()
                .is_none_or(|allow| allow.matches(exact, text))
    }
}

fn compile_regex(expr: &str) -> Result<Regex, Error> {
    if expr.is_empty() {
        return Err(Error::Config("empty model policy regex".into()));
    }
    RegexBuilder::new(expr)
        .size_limit(REGEX_SIZE_LIMIT)
        .build()
        .map_err(|err| Error::Config(format!("invalid model policy regex {expr:?}: {err}")))
}

/// The distinct origins of the `policies` whose filters `reject`.
pub(super) fn origins<'a>(
    policies: impl IntoIterator<Item = &'a Policy>,
    reject: impl Fn(&ModelFilter) -> bool,
) -> Vec<String> {
    let mut by: Vec<String> = Vec::new();
    for policy in policies {
        if reject(&policy.filter) && !by.iter().any(|seen| **seen == *policy.origin) {
            by.push(policy.origin.to_string());
        }
    }
    by
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lit(value: &str) -> ModelPattern {
        ModelPattern::Literal(value.into())
    }

    fn re(expr: &str) -> ModelPattern {
        ModelPattern::Regex(expr.into())
    }

    fn local(allow: Option<Vec<ModelPattern>>, block: Vec<ModelPattern>) -> ModelRules {
        ModelRules {
            providers: BTreeMap::from([("p".into(), ProviderRules { allow, block })]),
            ..Default::default()
        }
    }

    #[test]
    fn literals_are_exact_and_regexes_search() {
        let rules = ModelRules {
            allow: Some(vec![lit("p"), lit("q/gpt-5"), re("^r/.*:free$")]),
            block: vec![lit("p/a*"), re("preview")],
            providers: BTreeMap::new(),
        }
        .compile()
        .unwrap();
        // An exact provider admits all of it; a selector literal only itself.
        assert!(rules.admits("p", "a"));
        assert!(rules.admits("p", "org/b"));
        assert!(rules.admits("q", "gpt-5"));
        assert!(!rules.admits("q", "gpt-5-mini"));
        assert!(rules.admits("r", "x/y:free"));
        assert!(!rules.admits("r", "x/y"));
        // `*` in a literal is itself; block wins over allow.
        assert!(rules.admits("p", "ab"));
        assert!(!rules.admits("p", "a*"));
        assert!(!rules.admits("p", "m-preview-1"));
        // Exact provider halves and any regex decide provider blocking.
        assert!(!rules.blocks_provider("p"));
        assert!(!rules.blocks_provider("z"));
        let literal_only = ModelRules {
            allow: Some(vec![lit("q/gpt-5")]),
            ..Default::default()
        }
        .compile()
        .unwrap();
        assert!(!literal_only.blocks_provider("q"));
        assert!(literal_only.blocks_provider("p"));
    }

    #[test]
    fn star_and_dot_star_never_block_a_whole_provider() {
        for rules in [
            local(None, vec![lit("*")]),
            local(None, vec![re(".*")]),
            ModelRules {
                block: vec![lit("p/*"), re(".*")],
                ..Default::default()
            },
        ] {
            let filter = rules.compile().unwrap();
            assert!(!filter.blocks_provider("p"), "{rules:?}");
        }
        let star = local(None, vec![lit("*")]).compile().unwrap();
        assert!(!star.admits("p", "*"));
        assert!(star.admits("p", "a"));
        let all = local(None, vec![re(".*")]).compile().unwrap();
        assert!(!all.admits("p", "a"));
        let provider = ModelRules {
            block: vec![lit("p")],
            ..Default::default()
        }
        .compile()
        .unwrap();
        assert!(provider.blocks_provider("p"));
        assert!(!provider.blocks_provider("px"));
        assert!(provider.admits("px", "a"));
    }

    #[test]
    fn scopes_intersect() {
        let both = |global: Option<Vec<ModelPattern>>, local_allow: Option<Vec<ModelPattern>>| {
            let mut rules = local(local_allow, vec![]);
            rules.allow = global;
            rules.compile().unwrap()
        };
        // Neither allow: everything; one: that one decides; both: both must admit.
        assert!(both(None, None).admits("p", "a"));
        assert!(!both(Some(vec![re("^p/a$")]), None).admits("p", "b"));
        assert!(!both(None, Some(vec![lit("a")])).admits("p", "b"));
        assert!(both(None, Some(vec![lit("a")])).admits("q", "b"));
        let filter = both(Some(vec![re("^p/a$")]), Some(vec![re("^b$")]));
        assert!(!filter.admits("p", "a") && !filter.admits("p", "b"));
        let filter = both(Some(vec![lit("p")]), Some(vec![lit("org/a")]));
        assert!(filter.admits("p", "org/a") && !filter.admits("p", "a"));
        // A local block vetoes a global allow; an empty local allow denies the provider.
        let mut veto = local(None, vec![lit("a")]);
        veto.allow = Some(vec![lit("p/a")]);
        assert!(!veto.compile().unwrap().admits("p", "a"));
        let empty = both(None, Some(vec![]));
        assert!(empty.blocks_provider("p") && !empty.admits("p", "a"));
        assert!(!empty.blocks_provider("q"));
        let deny_all = both(Some(vec![]), None);
        assert!(deny_all.blocks_provider("q") && !deny_all.admits("q", "a"));
    }

    #[test]
    fn invalid_patterns_and_keys_are_rejected() {
        for pattern in [lit(""), lit("/m"), lit("p/"), re(""), re("[unclosed")] {
            let rules = ModelRules {
                block: vec![pattern.clone()],
                ..Default::default()
            };
            assert!(rules.validate().is_err(), "{pattern:?}");
        }
        for pattern in [lit(""), re(""), re("(unclosed")] {
            assert!(
                local(Some(vec![pattern.clone()]), vec![])
                    .validate()
                    .is_err()
            );
        }
        // Local literals may contain `/`.
        assert!(local(Some(vec![lit("org/m")]), vec![]).validate().is_ok());
        for key in ["", "a/b"] {
            let bad = ModelRules {
                providers: BTreeMap::from([(key.into(), ProviderRules::default())]),
                ..Default::default()
            };
            assert!(bad.validate().is_err(), "{key:?}");
        }
        // Over the compiled-size limit.
        assert!(local(None, vec![re("a{1000}{1000}")]).validate().is_err());
    }

    #[test]
    fn wire_shape_is_externally_tagged() {
        let rules: ModelRules = serde_json::from_value(serde_json::json!({
            "block": [{"literal": "p"}, {"regex": "^q/"}],
            "providers": {"r": {"allow": [{"literal": "a"}]}}
        }))
        .unwrap();
        assert_eq!(rules.block, [lit("p"), re("^q/")]);
        for bad in [
            serde_json::json!({"block": ["p"]}),
            serde_json::json!({"block": [{"literal": "p", "regex": "q"}]}),
            serde_json::json!({"block": [{"glob": "p"}]}),
        ] {
            assert!(
                serde_json::from_value::<ModelRules>(bad.clone()).is_err(),
                "{bad}"
            );
        }
    }
}
