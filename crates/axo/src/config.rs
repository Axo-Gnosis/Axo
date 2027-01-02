//! Settings and the configuration contract hosts implement.

use std::path::{Path, PathBuf};

use axo_agent::QueueMode;
use axo_ai::{CacheRetention, Models, ServiceTier, ThinkingLevel};
use axo_macros::expose;
use indexmap::IndexMap;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value, json};

use crate::context::agents::ContextFiles;
use crate::context::keywords::KeywordSettings;
use crate::context::project_root;
use crate::error::Error;
use crate::session::{ActiveModel, DriverRegistry};

pub(crate) fn home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .filter(|home| !home.is_empty())
        .map(PathBuf::from)
}

/// The settings object. Unknown keys are ignored; every field has a default.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, specta::Type)]
#[serde(rename_all = "camelCase", default)]
pub struct Settings {
    /// `provider/model-id`.
    pub default_model: Option<String>,
    /// Role name → selector (`provider/model[:thinking][:tier]` or suffixes alone); `@role` selectors expand through it. User settings only.
    pub model_roles: IndexMap<String, String>,
    pub default_thinking_level: ThinkingLevel,
    /// What happens to the chosen service tier when the model changes. User settings only.
    pub service_tier: ServiceTierSettings,
    /// Anthropic prompt-cache lifetime per session kind. User settings only.
    pub cache_ttl: CacheTtlSettings,
    /// When axo keeps a 5-minute prompt cache warm; see `CacheWarming`. User settings only.
    pub cache_warming: CacheWarming,
    /// User settings only: also read `~/.agents/AGENTS.md` and `~/.agents/skills`.
    pub home_agents_dir: bool,
    pub steering_mode: QueueMode,
    pub follow_up_mode: QueueMode,
    pub context_files: IndexMap<String, bool>,
    pub nested_context_files: bool,
    pub bash: BashSettings,
    pub ask: AskSettings,
    /// Script execution and limits. User settings only.
    pub codemode: CodemodeSettings,
    pub read: ReadSettings,
    pub project: ProjectSettings,
    pub compaction: CompactionSettings,
    pub retry: RetrySettings,
    pub subagents: SubagentSettings,
    pub keywords: KeywordSettings,
    /// Extensions to load, in priority order: the last one declaring a provider ID wins it.
    /// User settings only.
    #[serde(deserialize_with = "enabled_extensions")]
    #[specta(type = specta_serde::Phased<Vec<EnabledExtension>, EnabledExtensionsInput>)]
    pub extensions: Vec<EnabledExtension>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            default_model: None,
            model_roles: IndexMap::new(),
            default_thinking_level: ThinkingLevel::Medium,
            service_tier: ServiceTierSettings::default(),
            cache_ttl: CacheTtlSettings::default(),
            cache_warming: CacheWarming::default(),
            home_agents_dir: false,
            steering_mode: QueueMode::All,
            follow_up_mode: QueueMode::OneAtATime,
            context_files: default_context_files(),
            nested_context_files: true,
            bash: BashSettings::default(),
            ask: AskSettings::default(),
            codemode: CodemodeSettings::default(),
            read: ReadSettings::default(),
            project: ProjectSettings::default(),
            compaction: CompactionSettings::default(),
            retry: RetrySettings::default(),
            subagents: SubagentSettings::default(),
            keywords: KeywordSettings::default(),
            extensions: Vec::new(),
        }
    }
}

/// One extension the user enabled. Members sharing a `group` share one runner process.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Deserialize, Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct EnabledExtension {
    pub id: String,
    #[serde(default)]
    pub group: Option<String>,
}

/// Why a list of enabled extensions is not a valid configuration.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ExtensionListError {
    #[error(
        "invalid extension id {0:?}: expected a name, or publisher/name for an installed extension; each part is a lower-case ASCII letter or digit followed by letters, digits, '-', '_' or '.'"
    )]
    InvalidId(String),
    #[error(
        "extension {id:?} has invalid group {group:?}: expected a lower-case ASCII letter or digit followed by letters, digits, '-', '_' or '.'"
    )]
    InvalidGroup { id: String, group: String },
    #[error("extension {0:?} is enabled more than once")]
    Duplicate(String),
}

#[expose]
impl EnabledExtension {
    /// Checks every ID and group name and rejects a repeated ID. Settings run this while
    /// deserializing; hosts passing a typed list run it themselves.
    #[ext(skip = "no receiver; validates the host's own extension list")]
    pub fn validate_all(extensions: &[EnabledExtension]) -> Result<(), ExtensionListError> {
        let mut seen = std::collections::HashSet::with_capacity(extensions.len());
        for extension in extensions {
            if !valid_extension_id(&extension.id) {
                return Err(ExtensionListError::InvalidId(extension.id.clone()));
            }
            if let Some(group) = &extension.group
                && !valid_extension_name(group)
            {
                return Err(ExtensionListError::InvalidGroup {
                    id: extension.id.clone(),
                    group: group.clone(),
                });
            }
            if !seen.insert(extension.id.as_str()) {
                return Err(ExtensionListError::Duplicate(extension.id.clone()));
            }
        }
        Ok(())
    }
}

/// A plain name for an authored extension, or `publisher/name` for an installed one.
pub fn valid_extension_id(id: &str) -> bool {
    valid_extension_name(id)
        || id.split_once('/').is_some_and(|(publisher, name)| {
            valid_extension_name(publisher) && valid_extension_name(name)
        })
}

/// `[a-z0-9][a-z0-9._-]*`: never empty, `.`/`..` or a path separator.
fn valid_extension_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    bytes
        .next()
        .is_some_and(|first| first.is_ascii_lowercase() || first.is_ascii_digit())
        && bytes.all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_' | b'.')
        })
}

#[allow(dead_code)]
#[derive(Deserialize, specta::Type)]
#[serde(untagged)]
enum EnabledExtensionsInput {
    List(Vec<EnabledExtension>),
}

fn enabled_extensions<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<EnabledExtension>, D::Error> {
    let extensions = Vec::<EnabledExtension>::deserialize(deserializer)?;
    EnabledExtension::validate_all(&extensions).map_err(serde::de::Error::custom)?;
    Ok(extensions)
}

/// Child-session budgets and defaults. User settings only.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, specta::Type)]
#[serde(rename_all = "camelCase", default)]
pub struct SubagentSettings {
    /// Deepest spawn: a root session is depth 0, its children 1.
    pub max_depth: u32,
    /// Child runs that may run at once under one root session; more wait first in, first out.
    pub max_concurrent: usize,
    /// Model requests per child run before the wrap-up turn; an agent's `maxTurns` overrides it.
    pub max_turns: u32,
    /// Selector for children whose cascade names no model.
    pub default_model: Option<String>,
    /// Agent name → selector.
    pub models: IndexMap<String, String>,
    /// Children's context files: `"nested"` (default) area files only, `false` none, `true` the session's, or a name→bool map over `contextFiles`.
    #[serde(deserialize_with = "crate::context::agents::context_files_switch")]
    #[specta(type = specta_serde::Phased<Option<ContextFiles>, Option<crate::context::agents::RawContextFiles>>)]
    pub context_files: Option<ContextFiles>,
    /// Children's service tier when their cascade names none: `standard` (default) or the parent's (`inherit`).
    pub service_tier: SubagentTier,
}

impl Default for SubagentSettings {
    fn default() -> Self {
        Self {
            max_depth: 1,
            max_concurrent: 8,
            max_turns: 200,
            default_model: None,
            models: IndexMap::new(),
            context_files: Some(ContextFiles::Nested),
            service_tier: SubagentTier::Standard,
        }
    }
}

/// Service-tier spreading rules. User settings only: a wider spread raises spending.
#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize, specta::Type)]
#[serde(rename_all = "camelCase", default)]
pub struct ServiceTierSettings {
    /// `reset` (default) returns to `standard` when the model changes; `keep` carries the tier over.
    pub on_model_change: TierOnModelChange,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize, specta::Type)]
#[serde(rename_all = "lowercase")]
pub enum TierOnModelChange {
    #[default]
    Reset,
    Keep,
}

impl TierOnModelChange {
    pub(crate) fn select_tier(
        self,
        previous: Option<(&str, &str)>,
        provider: &str,
        model_id: &str,
        chosen: ServiceTier,
        explicit: Option<ServiceTier>,
    ) -> ServiceTier {
        explicit.unwrap_or_else(|| {
            if self == Self::Keep || previous == Some((provider, model_id)) {
                chosen
            } else {
                ServiceTier::Standard
            }
        })
    }
}

/// Anthropic prompt-cache lifetime per session kind. User settings only: 1-hour writes cost more.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize, specta::Type)]
#[serde(rename_all = "camelCase", default)]
pub struct CacheTtlSettings {
    /// Root sessions; `None` (default) picks 1h on unpriced first-party Anthropic routes
    /// (subscription), 5m otherwise.
    pub root: Option<CacheTtl>,
    /// Child sessions; default 5m.
    pub child: CacheTtl,
}

/// One Anthropic prompt-cache lifetime.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize, specta::Type)]
pub enum CacheTtl {
    #[default]
    #[serde(rename = "5m")]
    Short,
    #[serde(rename = "1h")]
    Long,
}

impl From<CacheTtl> for CacheRetention {
    fn from(ttl: CacheTtl) -> Self {
        match ttl {
            CacheTtl::Short => Self::Short,
            CacheTtl::Long => Self::Long,
        }
    }
}

/// When a 5-minute Anthropic cache is kept warm by re-sending the last request's prefix.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize, specta::Type)]
#[serde(rename_all = "lowercase")]
pub enum CacheWarming {
    /// Never.
    Off,
    /// During pauses inside a run (tool calls, waits), up to 60 minutes.
    Streaming,
    /// Also while a root session is idle, up to 30 minutes.
    #[default]
    Idle,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize, specta::Type)]
#[serde(rename_all = "lowercase")]
pub enum SubagentTier {
    #[default]
    Standard,
    Inherit,
}

/// What a unified target selector picks across `Models` and [`DriverRegistry`]:
/// a registry or driver model, a thinking level, a service tier, or a combination.
#[derive(Debug, Clone)]
pub struct TargetChoice {
    /// The selected registry or external driver model, if the selector names one.
    pub target: Option<ActiveModel>,
    /// The selected thinking level, if the selector names one.
    pub thinking: Option<ThinkingLevel>,
    /// The service tier, if the selector names one; `Standard` when it says `:standard`.
    pub tier: Option<ServiceTier>,
}

/// What a list of target selectors picks: the first one naming a model wins; the first
/// thinking/tier suffix seen up to it is kept.
pub(crate) struct TargetCascade<'a> {
    pub target: Option<ActiveModel>,
    pub thinking: Option<ThinkingLevel>,
    pub tier: Option<ServiceTier>,
    pub selector: Option<&'a str>,
}

#[expose]
impl Settings {
    pub(crate) fn first_target<'a>(
        &self,
        models: &Models,
        drivers: &DriverRegistry,
        selectors: impl IntoIterator<Item = Option<&'a str>>,
    ) -> Result<TargetCascade<'a>, Error> {
        let mut cascade = TargetCascade {
            target: None,
            thinking: None,
            tier: None,
            selector: None,
        };
        for selector in selectors.into_iter().flatten() {
            let choice = self.resolve_target(models, drivers, selector)?;
            cascade.thinking = cascade.thinking.or(choice.thinking);
            cascade.tier = cascade.tier.or(choice.tier);
            if choice.target.is_some() {
                cascade.target = choice.target;
                cascade.selector = Some(selector);
                break;
            }
        }
        Ok(cascade)
    }

    /// Resolves a selector across both `axo-ai`'s `Models` registry and `DriverRegistry`,
    /// expanding a user-defined `@role` if present.
    #[ext(
        skip = "takes live registries; the model command via session.runCommand and models.complete/stream resolve selectors"
    )]
    pub fn resolve_target(
        &self,
        models: &Models,
        drivers: &DriverRegistry,
        selector: &str,
    ) -> Result<TargetChoice, Error> {
        self.resolve_target_with(models, drivers, None, selector)
    }

    /// Resolves a selector like [`Self::resolve_target`], falling back to live models
    /// advertised by `driver_id` when the registry does not contain the model.
    pub(crate) fn resolve_target_for_driver(
        &self,
        models: &Models,
        drivers: &DriverRegistry,
        driver_id: &str,
        live_models: &[crate::session::DriverModel],
        selector: &str,
    ) -> Result<TargetChoice, Error> {
        self.resolve_target_with(models, drivers, Some((driver_id, live_models)), selector)
    }

    fn resolve_target_with(
        &self,
        models: &Models,
        drivers: &DriverRegistry,
        live_driver: Option<(&str, &[crate::session::DriverModel])>,
        selector: &str,
    ) -> Result<TargetChoice, Error> {
        let Some(rest) = selector.strip_prefix('@') else {
            return plain_target(models, drivers, live_driver, selector);
        };
        let mut parts = rest.split(':');
        let name = parts.next().expect("split always yields a first part");
        let suffixes = Suffixes::parse(selector, parts)?;
        let value = self
            .model_roles
            .get(name)
            .ok_or_else(|| Error::UnknownModelRole(name.to_owned()))?;
        if value.starts_with('@') {
            return Err(Error::InvalidModelSelector {
                selector: value.clone(),
                message: format!("model role \"{name}\" names another role"),
            });
        }
        let mut choice =
            plain_target(models, drivers, live_driver, value).map_err(|error| match error {
                Error::ModelBlocked { model, by, .. } => Error::ModelBlocked {
                    model,
                    role: Some(name.to_owned()),
                    by,
                },
                error => error,
            })?;
        choice.thinking = suffixes.thinking.or(choice.thinking);
        choice.tier = suffixes.tier.or(choice.tier);
        Ok(choice)
    }

    /// Resolves a session's recorded target like [`Self::resolve_target`], keeping a
    /// registry model a policy layer now blocks so the session still opens.
    pub(crate) fn recorded_target(
        &self,
        models: &Models,
        drivers: &DriverRegistry,
        selector: &str,
    ) -> Result<TargetChoice, Error> {
        match self.resolve_target(models, drivers, selector) {
            Err(Error::ModelBlocked { model, role, by }) => {
                let found = models.blocked().into_iter().find(|blocked| {
                    model.split_once('/').is_some_and(|(provider, id)| {
                        blocked.model.provider == provider && blocked.model.id == id
                    })
                });
                match found {
                    Some(blocked) => Ok(TargetChoice {
                        target: Some(ActiveModel::Registry(blocked.model.as_ref().clone())),
                        thinking: None,
                        tier: None,
                    }),
                    None => match model
                        .split_once('/')
                        .and_then(|(driver, id)| drivers.find_model(driver, id))
                    {
                        Some(dm) => Ok(TargetChoice {
                            target: Some(ActiveModel::Driver(dm)),
                            thinking: None,
                            tier: None,
                        }),
                        None => Err(Error::ModelBlocked { model, role, by }),
                    },
                }
            }
            result => result,
        }
    }
}

#[derive(Default)]
struct Suffixes {
    thinking: Option<ThinkingLevel>,
    tier: Option<ServiceTier>,
}

impl Suffixes {
    fn push(&mut self, segment: &str) -> Result<(), String> {
        if let Ok(level) = segment.parse::<ThinkingLevel>() {
            if self.thinking.is_some() {
                return Err("more than one thinking level".into());
            }
            self.thinking = Some(level);
        } else if let Ok(tier) = segment.parse::<ServiceTier>() {
            if self.tier.is_some() {
                return Err("more than one service tier".into());
            }
            self.tier = Some(tier);
        } else {
            return Err(format!("unknown thinking level or service tier: {segment}"));
        }
        Ok(())
    }

    fn parse<'a>(selector: &str, parts: impl Iterator<Item = &'a str>) -> Result<Self, Error> {
        let mut suffixes = Self::default();
        for segment in parts {
            suffixes
                .push(segment)
                .map_err(|message| Error::InvalidModelSelector {
                    selector: selector.to_owned(),
                    message,
                })?;
        }
        Ok(suffixes)
    }
}

fn plain_target(
    models: &Models,
    drivers: &DriverRegistry,
    live_driver: Option<(&str, &[crate::session::DriverModel])>,
    selector: &str,
) -> Result<TargetChoice, Error> {
    if let Some(rest) = selector.strip_prefix(':') {
        let suffixes = Suffixes::parse(selector, rest.split(':'))?;
        return Ok(TargetChoice {
            target: None,
            thinking: suffixes.thinking,
            tier: suffixes.tier,
        });
    }
    if let Some((model, suffixes)) = candidates(selector, |candidate| models.find(candidate)) {
        return Ok(TargetChoice {
            target: Some(ActiveModel::Registry(model)),
            thinking: suffixes.thinking,
            tier: suffixes.tier,
        });
    }
    let blocked = candidates(selector, |candidate| {
        let (provider, id) = candidate.split_once('/')?;
        let by = models.blocked_by(provider, id)?;
        Some((candidate.to_owned(), by))
    });
    if let Some(((model, by), _)) = blocked {
        return Err(Error::ModelBlocked {
            model,
            role: None,
            by,
        });
    }
    if let Some((model, suffixes)) = candidates(selector, |candidate| {
        let (driver, id) = candidate.split_once('/')?;
        drivers.find_model(driver, id).or_else(|| {
            let (live_id, live_models) = live_driver?;
            (driver == live_id)
                .then(|| live_models.iter().find(|m| m.id == id).cloned())
                .flatten()
        })
    }) {
        let by = models.policy_blockers(&model.driver, &model.id);
        if !by.is_empty() {
            return Err(Error::ModelBlocked {
                model: model.selector(),
                role: None,
                by,
            });
        }
        return Ok(TargetChoice {
            target: Some(ActiveModel::Driver(model)),
            thinking: suffixes.thinking,
            tier: suffixes.tier,
        });
    }
    Err(Error::ModelNotFound(selector.to_owned()))
}

/// Tries `find` on the whole selector, then with one and with two `:` suffixes stripped,
/// returning the first hit with the suffixes it stripped.
fn candidates<T>(selector: &str, mut find: impl FnMut(&str) -> Option<T>) -> Option<(T, Suffixes)> {
    if let Some(found) = find(selector) {
        return Some((found, Suffixes::default()));
    }
    let mut remaining = selector;
    let mut suffixes = Suffixes::default();
    for _ in 0..2 {
        let (prefix, segment) = remaining.rsplit_once(':')?;
        suffixes.push(segment).ok()?;
        if let Some(found) = find(prefix) {
            return Some((found, suffixes));
        }
        remaining = prefix;
    }
    None
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, specta::Type)]
#[serde(rename_all = "camelCase", default)]
pub struct RetrySettings {
    pub max_retries: u32,
    pub base_delay_ms: u64,
    pub max_delay_ms: u64,
}

impl Default for RetrySettings {
    fn default() -> Self {
        Self {
            max_retries: 3,
            base_delay_ms: 2_000,
            max_delay_ms: 60_000,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, specta::Type)]
#[serde(rename_all = "camelCase", default)]
pub struct CompactionSettings {
    pub enabled: bool,
    pub max_context: Option<u64>,
    pub reserve_tokens: Option<u64>,
    pub keep_recent_tokens: Option<u64>,
    pub summary_request: SummaryRequest,
}

impl Default for CompactionSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            max_context: Some(400_000),
            reserve_tokens: None,
            keep_recent_tokens: None,
            summary_request: SummaryRequest::Live,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize, specta::Type)]
#[serde(rename_all = "lowercase")]
pub enum SummaryRequest {
    #[default]
    Live,
    Separate,
}

fn default_context_files() -> IndexMap<String, bool> {
    [
        "AGENTS.md",
        "AGENTS.local.md",
        "CLAUDE.md",
        "CLAUDE.local.md",
        ".agents/AGENTS.md",
    ]
    .into_iter()
    .map(|name| (name.to_owned(), true))
    .collect()
}

/// What projects may contribute. Read from user settings only.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize, specta::Type)]
#[serde(rename_all = "camelCase", default)]
pub struct ProjectSettings {
    pub files: ProjectFiles,
    /// Access for a project no `paths` glob matches.
    pub access: ProjectAccess,
    /// Glob over the project root → access; the last matching glob wins. `~/` expands to `$HOME`.
    pub paths: IndexMap<String, ProjectAccess>,
}

#[expose]
impl ProjectSettings {
    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn access_for(&self, root: &Path) -> ProjectAccess {
        let mut access = self.access;
        for (pattern, &value) in &self.paths {
            let expanded;
            let glob = if let Some(suffix) = pattern.strip_prefix("~/") {
                let Some(home) = home_dir() else {
                    continue;
                };
                expanded = home.join(suffix).to_string_lossy().into_owned();
                &expanded
            } else {
                pattern.as_str()
            };
            match globset::GlobBuilder::new(glob)
                .literal_separator(true)
                .build()
            {
                Ok(glob) if glob.compile_matcher().is_match(root) => access = value,
                Ok(_) => {}
                Err(err) => tracing::warn!(pattern, %err, "invalid project.paths glob"),
            }
        }
        access
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, specta::Type)]
#[serde(rename_all = "camelCase", default)]
pub struct ProjectFiles {
    /// Project `.agents/skills` discovery and explicit project skill roots.
    pub skills: bool,
    /// Acquisition of the host's project layer (`ConfigSource::project`).
    pub config: bool,
    /// Project `.mcp.json` / `mcp.json` server discovery (still requires `ProjectAccess::Trust`).
    pub mcp: bool,
}

impl Default for ProjectFiles {
    fn default() -> Self {
        Self {
            skills: true,
            config: true,
            mcp: true,
        }
    }
}

#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Deserialize, Serialize, specta::Type,
)]
#[serde(rename_all = "lowercase")]
pub enum ProjectAccess {
    /// Nothing from the project is read.
    Ignore,
    /// Read project files; dev-shell execution remains disabled.
    #[default]
    Read,
    /// Everything, including what runs code.
    Trust,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, specta::Type)]
#[serde(rename_all = "camelCase", default)]
pub struct BashSettings {
    pub dev_shell: DevShellMode,
    /// Flake output reference appended to the flake directory, e.g. `.#default`.
    pub dev_shell_ref: String,
    /// Extra globs (relative to the flake directory) whose changes force a recapture.
    pub dev_shell_watch: Vec<String>,
    pub dev_shell_timeout_ms: u64,
    /// Set `CI=true` in the command environment.
    pub ci: bool,
    /// Milliseconds before a foreground command becomes a background job; zero disables it.
    pub promote_after_ms: u64,
    /// Refuse a bash command that is one file view or search a built-in tool does.
    pub block_tool_views: bool,
}

impl Default for BashSettings {
    fn default() -> Self {
        Self {
            dev_shell: DevShellMode::Off,
            dev_shell_ref: ".#default".to_owned(),
            dev_shell_watch: Vec::new(),
            dev_shell_timeout_ms: 600_000,
            ci: true,
            promote_after_ms: 60_000,
            block_tool_views: false,
        }
    }
}

/// How bash commands pick up a project environment.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Deserialize, Serialize, specta::Type,
)]
#[serde(rename_all = "lowercase")]
pub enum DevShellMode {
    /// Host environment only.
    #[default]
    Off,
    /// The allowed `.envrc` via direnv.
    Direnv,
    /// The nearest `flake.nix` dev shell (up to the git root); `.envrc` is ignored.
    Nix,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize, specta::Type)]
#[serde(rename_all = "camelCase", default)]
pub struct AskSettings {
    /// Auto-select the recommended option after this long; `None` waits forever.
    pub timeout_ms: Option<u64>,
}

/// The `codemode` tool; a user setting.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, specta::Type)]
#[serde(rename_all = "camelCase", default)]
pub struct CodemodeSettings {
    pub enabled: bool,
    /// Milliseconds before a foreground script becomes a background job; zero disables it.
    pub promote_after_ms: u64,
    pub cpu_ms: u64,
    pub memory_mb: u32,
    pub max_calls: u32,
    pub max_in_flight: u32,
    pub max_output_tokens: u32,
}

impl Default for CodemodeSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            promote_after_ms: 60_000,
            cpu_ms: 30_000,
            memory_mb: 256,
            max_calls: 1000,
            max_in_flight: 16,
            max_output_tokens: 10_000,
        }
    }
}

/// The `read` tool.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, specta::Type)]
#[serde(rename_all = "camelCase", default)]
pub struct ReadSettings {
    /// Unranged reads of Rust, TypeScript, JavaScript or Svelte files of at least this many bytes return an outline; 0 turns outlines off.
    pub outline_min_bytes: u64,
}

impl Default for ReadSettings {
    fn default() -> Self {
        Self {
            outline_min_bytes: 24_000,
        }
    }
}

/// Overridable prompt names. Order is irrelevant.
pub const PROMPT_NAMES: [&str; 8] = [
    "SYSTEM",
    "WORK",
    "PROSE",
    "SUMMARY",
    "COMPACTION",
    "COMPACTION_UPDATE",
    "COMPACTION_SPLIT_TURN",
    "SIDE",
];

/// One prompt override as the host holds it. `text` is untrimmed; axo trims.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct PromptOverride {
    pub origin: String,
    pub text: String,
}

/// One raw, unvalidated configuration contribution.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ConfigLayer {
    /// Names the layer in errors and warnings (a path, a URL, "host defaults", ...).
    pub origin: String,
    /// The settings object. `None` and `Some(Value::Null)` both mean "no settings".
    pub settings: Option<Value>,
    /// Overrides keyed by a `PROMPT_NAMES` entry. A missing key means no override; an empty text is an override.
    pub prompts: IndexMap<String, PromptOverride>,
    /// Skill roots searched after project `.agents/skills` and before home fallback.
    /// Project roots precede user roots at `Read` or `Trust` when `project.files.skills` is enabled.
    pub skill_roots: Vec<PathBuf>,
    /// Agent definition roots, walked recursively for `*.md`. On the project layer
    /// they are honored only at `ProjectAccess::Trust`.
    pub agent_roots: Vec<PathBuf>,
    /// Mode definition roots, honored on the project layer only at `ProjectAccess::Trust`.
    pub mode_roots: Vec<PathBuf>,
    /// Keyword definition roots, honored on the project layer only at `ProjectAccess::Trust`.
    pub keyword_roots: Vec<PathBuf>,
}

/// The user's configuration: the layer plus the user's filesystem resources.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct UserConfig {
    pub layer: ConfigLayer,
    /// Context files loaded after `~/.agents/AGENTS.md` and before the project walk; missing files are skipped.
    pub context_files: Vec<PathBuf>,
}

/// Hosts are trusted integration code; the project layer is untrusted data.
/// Calls are blocking and run on the caller's async task. Hosts report an unreadable
/// path as `Error::Io`, invalid content they parse as `Error::Config { origin, .. }`, and
/// any other acquisition failure as `Error::Host(Box::new(err))`.
// ponytail: blocking calls; make async if a host needs network-backed config
pub trait ConfigSource: Send + Sync {
    /// Sampled once when effective configuration is resolved, before any project callback.
    /// Session creation first asks the store to create a writer; opening first opens the
    /// writer and rejects child sessions; `Axo::schemes` first reads the saved header.
    /// Failures before resolution do not call `user`. `Axo::catalog` and `Axo::stream`
    /// also resolve configuration; `Axo::complete` uses `stream`.
    fn user(&self) -> Result<UserConfig, Error>;
    /// The project contribution for a session in `cwd`. The project root is `axo::context::project_root(cwd)`.
    /// Called at most once per such call, after `user`, and only when the effective access is `Read` or `Trust`
    /// and the user's `project.files.config` is true.
    fn project(&self, cwd: &Path) -> Result<ConfigLayer, Error>;
}

/// What one session runs with.
#[derive(Debug, Clone, PartialEq, Serialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct EffectiveConfig {
    pub access: ProjectAccess,
    pub settings: Settings,
    /// Trimmed. The project's override wins per name.
    pub prompts: IndexMap<String, PromptOverride>,
    /// Allowed project skill roots, followed by user skill roots.
    pub skill_roots: Vec<PathBuf>,
    /// Trusted project agent roots, followed by user agent roots.
    pub agent_roots: Vec<PathBuf>,
    /// Trusted project mode roots, followed by user mode roots.
    pub mode_roots: Vec<PathBuf>,
    /// Trusted project keyword roots, followed by user keyword roots.
    pub keyword_roots: Vec<PathBuf>,
    pub context_files: Vec<PathBuf>,
}

/// Top-level settings keys only the user layer may set; `EffectiveConfig::resolve` drops
/// them from project layers.
pub const USER_ONLY_KEYS: &[&str] = &[
    "project",
    "homeAgentsDir",
    "modelRoles",
    "subagents",
    "serviceTier",
    "cacheTtl",
    "cacheWarming",
    "extensions",
    "codemode",
];

#[expose]
impl EffectiveConfig {
    /// Samples `source.user()`, derives access (`access` overrides the user policy), then,
    /// unless access is `Ignore` or `project.files.config` is false, applies
    /// `source.project(cwd)`. Objects merge key by key with the project winning; arrays
    /// replace. The project never sets user-only keys, and below `Trust` the effective
    /// dev shell is always off, regardless of its source.
    #[ext(skip = "takes the host's config source; host.catalog returns the resolved config")]
    pub fn resolve(
        source: &dyn ConfigSource,
        cwd: &Path,
        access: Option<ProjectAccess>,
    ) -> Result<Self, Error> {
        let UserConfig {
            layer: user,
            context_files,
        } = source.user()?;
        let mut merged = json!({ "contextFiles": default_context_files() });
        let policy = match validate(&user.origin, user.settings)? {
            Some((value, parsed)) => {
                deep_merge(&mut merged, value);
                parsed.project
            }
            None => ProjectSettings::default(),
        };
        let mut prompts = prompt_overrides(user.prompts)?;
        let access = access.unwrap_or_else(|| policy.access_for(&project_root(cwd)));

        let mut project_origin = None;
        let mut dev_shell_from_project = false;
        let mut skill_roots = Vec::new();
        let mut agent_roots = Vec::new();
        let mut mode_roots = Vec::new();
        let mut keyword_roots = Vec::new();
        if access != ProjectAccess::Ignore && policy.files.config {
            let project = source.project(cwd)?;
            if policy.files.skills {
                skill_roots.extend(project.skill_roots);
            }
            if access == ProjectAccess::Trust {
                agent_roots.extend(project.agent_roots);
            } else if !project.agent_roots.is_empty() {
                tracing::warn!(origin = %project.origin, "agent roots need a trusted project; ignored");
            }
            if access == ProjectAccess::Trust {
                mode_roots.extend(project.mode_roots);
            } else if !project.mode_roots.is_empty() {
                tracing::warn!(origin = %project.origin, "mode roots need a trusted project; ignored");
            }
            if access == ProjectAccess::Trust {
                keyword_roots.extend(project.keyword_roots);
            } else if !project.keyword_roots.is_empty() {
                tracing::warn!(origin = %project.origin, "keyword roots need a trusted project; ignored");
            }
            if let Some((mut value, _)) = validate(&project.origin, project.settings)? {
                let object = value.as_object_mut().expect("validated settings object");
                filter_project(object, USER_ONLY_KEYS, &project.origin);
                dev_shell_from_project = value.pointer("/bash/devShell").is_some();
                deep_merge(&mut merged, value);
                project_origin = Some(project.origin);
            }
            prompts.extend(prompt_overrides(project.prompts)?);
        }
        skill_roots.extend(user.skill_roots);
        agent_roots.extend(user.agent_roots);
        mode_roots.extend(user.mode_roots);
        keyword_roots.extend(user.keyword_roots);
        let origin = project_origin.as_deref().unwrap_or(&user.origin);
        let mut settings: Settings =
            serde_json::from_value(merged).map_err(|error| config_error(origin, error))?;
        if access != ProjectAccess::Trust && settings.bash.dev_shell != DevShellMode::Off {
            let dev_shell_origin = if dev_shell_from_project {
                origin
            } else {
                &user.origin
            };
            tracing::warn!(origin = %dev_shell_origin, "bash.devShell needs a trusted project; resolved to off");
            settings.bash.dev_shell = DevShellMode::Off;
        }
        Ok(Self {
            access,
            settings,
            prompts,
            skill_roots,
            agent_roots,
            mode_roots,
            keyword_roots,
            context_files,
        })
    }

    /// `settings.default_model` with `$VAR` expanded and `!command` values rejected.
    /// Sessions call this only when neither `SessionOptions::model`, the session's recorded model,
    /// nor the root agent's model selects one, so an unresolvable value fails only that selection.
    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn default_model(&self) -> Result<Option<String>, Error> {
        let Some(model) = &self.settings.default_model else {
            return Ok(None);
        };
        let bytes = model.as_bytes();
        let has_var = bytes.windows(2).any(|pair| {
            pair[0] == b'$' && (pair[1] == b'{' || pair[1] == b'_' || pair[1].is_ascii_alphabetic())
        });
        if model.starts_with('!') || has_var {
            Ok(Some(axo_ai::resolve_config_value(model)?))
        } else {
            Ok(Some(model.clone()))
        }
    }
}

fn config_error(origin: &str, message: impl ToString) -> Error {
    Error::Config {
        origin: origin.to_owned(),
        message: message.to_string(),
    }
}

/// Validates one layer's settings on their own so a bad value is reported against the
/// origin that holds it, returning the object and its parse. `None` and `null` are no
/// settings.
fn validate(origin: &str, settings: Option<Value>) -> Result<Option<(Value, Settings)>, Error> {
    match settings {
        None | Some(Value::Null) => Ok(None),
        Some(value @ Value::Object(_)) => {
            let parsed =
                Settings::deserialize(&value).map_err(|error| config_error(origin, error))?;
            Ok(Some((value, parsed)))
        }
        Some(_) => Err(config_error(origin, "expected a JSON object")),
    }
}

/// Trims each override and rejects names outside `PROMPT_NAMES`.
fn prompt_overrides(
    prompts: IndexMap<String, PromptOverride>,
) -> Result<IndexMap<String, PromptOverride>, Error> {
    prompts
        .into_iter()
        .map(|(name, PromptOverride { origin, text })| {
            if !PROMPT_NAMES.contains(&name.as_str()) {
                return Err(config_error(
                    &origin,
                    format!("unknown prompt override \"{name}\""),
                ));
            }
            let text = text.trim().to_owned();
            Ok((name, PromptOverride { origin, text }))
        })
        .collect()
}

/// Strips user-only keys that a project layer may not set.
fn filter_project(object: &mut Map<String, Value>, user_only_keys: &[&str], origin: &str) {
    for key in user_only_keys {
        if object.remove(*key).is_some() {
            tracing::warn!(origin = %origin, "\"{key}\" is a user setting; ignored in project settings");
        }
    }
}

/// Merges `overlay` into `base`: objects merge key by key, anything else (arrays
/// included) replaces.
fn deep_merge(base: &mut Value, overlay: Value) {
    match (base, overlay) {
        (Value::Object(base), Value::Object(overlay)) => {
            for (key, value) in overlay {
                match base.get_mut(&key) {
                    Some(slot) => deep_merge(slot, value),
                    None => {
                        base.insert(key, value);
                    }
                }
            }
        }
        (base, overlay) => *base = overlay,
    }
}
