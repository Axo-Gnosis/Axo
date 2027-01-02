# Configuration

`axo` is a library: it owns no configuration directory, no configuration file names, and no environment variable that locates either. It owns configuration **formats and semantics**: the settings schema, validation, merging, trust filtering, and value resolution, all in one evaluator (`EffectiveConfig::resolve`). Hosts own **names, locations, and acquisition**: they hand axo raw layers through the `ConfigSource` trait. axo does own the cross-tool `.agents` conventions (`~/.agents/AGENTS.md`, `~/.agents/skills`, project `.agents/skills`), each behind a user-only switch: `homeAgentsDir` (default `false`) and `project.files.skills`. `Models`, the `SessionStore`, and the cache directory are host-supplied too (see [Host-owned resources](#host-owned-resources)), so `Axo::builder(models, store)` and `AxoBuilder::build` perform no configuration I/O. Command supervision (`Supervision`) is host-only as well: it has no settings key and is set only through `AxoBuilder::supervision` (see [Command supervision](#command-supervision-axosupervision)).

## Configuration source (`axo::ConfigSource`)

A host implements `ConfigSource` and passes it to `AxoBuilder::config(Arc<dyn ConfigSource>)`. Both methods are blocking and run on the caller's async task.

| Method | Signature | Contract |
| :--- | :--- | :--- |
| `user` | `fn user(&self) -> Result<UserConfig, Error>` | Called once per effective configuration resolution, before any `project` call; see [Lifecycle](#lifecycle) for when this happens |
| `project` | `fn project(&self, cwd: &Path) -> Result<ConfigLayer, Error>` | The project contribution for a session in `cwd`; the project root is `axo::context::project_root(cwd)` (the git root, or `cwd` outside a repository). Called at most once per such call, after `user`, and only when the effective access is `Read` or `Trust` and the user's `project.files.config` is `true` |

An error from either method fails the operation that requested configuration, unchanged. Hosts report an unreadable path as `Error::Io { path, source }`, invalid content they parse (for example malformed JSONC) as `Error::Config { origin, message }`, and any other acquisition failure as `Error::Host(Box::new(err))`, which carries the host's own error.

| Type | Fields | Meaning |
| :--- | :--- | :--- |
| `ConfigLayer` | `origin: String`, `settings: Option<Value>`, `prompts: IndexMap<String, PromptOverride>`, `skill_roots: Vec<PathBuf>`, `agent_roots: Vec<PathBuf>`, `mode_roots: Vec<PathBuf>`, `keyword_roots: Vec<PathBuf>` | One raw, unvalidated contribution. `origin` names the layer in errors and warnings. `settings` is the [settings](#settings-axosettings) object; `None` and `Some(Value::Null)` both mean no settings. `prompts` is keyed by a `PROMPT_NAMES` entry: a missing key means no override, an empty text is an override. For definition roots in the project layer, see [Project access](#project-access-project--axoprojectsettings) |
| `PromptOverride` | `origin: String`, `text: String` | One prompt override as the host holds it; `text` is untrimmed, axo trims it |
| `UserConfig` | `layer: ConfigLayer`, `context_files: Vec<PathBuf>` | The user's layer plus context files loaded after `~/.agents/AGENTS.md` and before the project walk (missing files are skipped) |
| `EffectiveConfig` | `access: ProjectAccess`, `settings: Settings`, `prompts: IndexMap<String, PromptOverride>`, `skill_roots: Vec<PathBuf>`, `context_files: Vec<PathBuf>`, `agent_roots: Vec<PathBuf>`, `mode_roots: Vec<PathBuf>`, `keyword_roots: Vec<PathBuf>` | Effective access, merged and filtered settings (`defaultModel` still unresolved; see `EffectiveConfig::default_model`), trimmed prompt overrides (project wins per name), allowed project skill roots then user skill roots, user context files, and agent, mode, and keyword roots (trusted project roots first, then user roots) |

`PROMPT_NAMES` lists the overridable prompts: `SYSTEM`, `WORK`, `PROSE` (system prompt sections; an empty override disables the section) and `SUMMARY`, `COMPACTION`, `COMPACTION_UPDATE`, `COMPACTION_SPLIT_TURN` (summarizer prompts) and `SIDE` (side-request rules); an empty summarizer or `SIDE` override records a `Diagnostic` and keeps the bundled prompt. See [`prompts-and-context.md`](prompts-and-context.md).

Definition roots are Rust fields on `ConfigLayer`, not keys in the settings JSON. This type has no serde representation: axo defines no `modeRoots` or `keywordRoots` configuration key. Hosts choose how to acquire `mode_roots` and `keyword_roots` and populate the layer. A project layer's non-empty agent, mode, or keyword roots below `Trust` are ignored with a `tracing` warning carrying its `origin`.

### Evaluation (`EffectiveConfig::resolve`)

`EffectiveConfig::resolve(source: &dyn ConfigSource, cwd: &Path, access: Option<ProjectAccess>) -> Result<EffectiveConfig, Error>` is the single evaluator. `Axo::create_session`, `Axo::open_session`, `Axo::schemes`, and `Axo::catalog` use the access override from `SessionOptions::project_access`. Standalone model requests use `Axo::stream`, which resolves with an empty path and `Some(ProjectAccess::Ignore)`: only the user layer is sampled, and a user-layer error fails the request. Hosts may also call the evaluator directly.

1. **Sample the user layer:** `source.user()`.
2. **Validate the user settings on their own:** `None` or `null` is no settings; a non-object is `Error::Config { origin, message: "expected a JSON object" }`; a value that does not deserialize as `Settings` is `Error::Config` with the layer's `origin` and the deserializer's message. The valid object is merged over the defaults.
3. **Validate the user prompt overrides:** a name outside `PROMPT_NAMES` is `Error::Config` with that override's `origin` and the message `unknown prompt override "<name>"`; texts are trimmed.
4. **Derive access:** an explicit `access` wins; otherwise the `project` policy of this same user sample decides via `ProjectSettings::access_for(project_root(cwd))` (see [Project access](#project-access-project--axoprojectsettings)). A project layer can never raise its own access.
5. **Apply the project layer unless access is `Ignore` or the user's `project.files.config` is `false`:** call `source.project(cwd)` and validate its settings as in step 2 before any filtering, so an invalid value fails with the project's `origin` even for a key that would be stripped. Strip the user-only keys (`USER_ONLY_KEYS`: `project`, `homeAgentsDir`, `modelRoles`, `subagents`, `serviceTier`, `cacheTtl`, `cacheWarming`, `extensions`, and `codemode`), logging a `tracing` warning carrying the layer's `origin` for each stripped key. The rest deep-merges over the user settings: objects merge key by key with the project winning, arrays and scalars replace. Project prompt overrides (validated as in step 3) replace the user's per name, at `Read` and `Trust`. Project definition roots follow the [project resource gates](#project-resources). At `Ignore`, or with `project.files.config: false`, `project` is not called and no project contribution applies.
6. **Deserialize the merged object** into `Settings`; an error is attributed to the last applied origin (the project's when project settings were merged, else the user's). Below `Trust`, any enabled `bash.devShell` resolves to `"off"`, regardless of which layer enabled it, with one warning naming that setting's winning origin.

Project skill roots from the acquired layer precede user roots and require the user's `project.files.skills` at both `Read` and `Trust`. `project.files.config: false` prevents acquiring that layer at all. User skill roots are never gated by project settings. Discovery still searches project `.agents/skills` before explicit roots and optional home `.agents/skills` afterward.

`defaultModel` is not resolved here: `EffectiveConfig::default_model` expands its `$VAR` at model selection and rejects values starting with `!`, only when neither `SessionOptions::model`, the session's recorded model, nor the root agent's model selects one (see [Config values](#config-values)).

Unknown keys are ignored in every layer.

### Lifecycle

- **Sampling:** `Axo::create_session`, `Axo::open_session`, `Axo::schemes`, and `Axo::catalog` sample `user()` afresh when they reach configuration resolution, so settings and policy changes apply without rebuilding `Axo`. `Axo::stream` also samples `user()` on every request; `Axo::complete` and the extension's `models.stream` and `models.complete` use the same path.
- **Per session:** a session keeps the `EffectiveConfig` it started with. Settings, prompt overrides (including `SYSTEM`, `WORK`, and `PROSE` when the system prompt is rebuilt for a new date or dev-shell note), skill roots, and context-file paths are fixed at create or open.
- **Forks:** `Session::fork` inherits the parent's resolved `EffectiveConfig` and never calls the source.
- **Children:** `Session::spawn` and `Session::spawn_team` inherit the parent's resolved configuration without sampling the source, applying the child defaults below. The resolved `AgentSpec` is saved in each child's header and reused on revival; agent-file edits do not change an existing child.
- **Build:** `Axo::builder` and `AxoBuilder::build` call no source method.

### Trust boundary

Hosts are trusted integration code; project layers are untrusted data. axo enforces the rules above on whatever `ConfigSource::project` returns: it never calls `project` at `Ignore`, never lets a project layer set user-only keys or its own access, and below `Trust` resolves `bash.devShell` to `"off"` even when enabled in user settings. Config values starting with `!` are rejected at every access level; they never run code. I/O the host performs before or while producing a layer (for example reading a project file inside `user`, or computing `project` eagerly) is outside axo's guarantee: a host that must not touch an ignored project must not read it on its own.

### Absent inputs

| Absent input | Effect |
| :--- | :--- |
| config (`AxoBuilder::config` unset) | Default settings and no project layer: `user` is an empty `UserConfig`, `project` an empty `ConfigLayer` |
| `cache_dir` (`AxoBuilder::cache_dir` unset) | No `docs` system prompt section and no `axo://` scheme; Nix dev shells (`bash.devShell` `nix`) fall back to the host environment with a warning |
| models / store | Compile-time required: `Axo::builder(models: Arc<Models>, store: Arc<dyn SessionStore>)` |

## Host-owned resources

| Resource | Supplied through | How axo uses it |
| :--- | :--- | :--- |
| Models and credentials | `Axo::builder(models, ..)` with an `Arc<Models>` | The host builds `Models` with `Models::load(ModelsOptions { cache_dir, extended_context, config, credentials, http_client, websocket_client })`; see [Models & Credentials](#models-axo_aimodelsconfig--credentials) |
| Session store | `Axo::builder(.., store)` with an `Arc<dyn SessionStore>` | `JsonlStore::new(root)` or any `SessionStore`; see [Session Storage](sessions-and-compaction.md#session-storage-jsonlstore--sessionstore) |
| Cache directory | `AxoBuilder::cache_dir(PathBuf)` | Bundled documentation materialized under `<cache_dir>/docs/` (the `docs` section and `axo://` URLs) and captured Nix dev-shell environments under `<cache_dir>/devshell/`. The `models.dev` catalog cache is separate: it lives wherever the host points `ModelsOptions::cache_dir` |
| Harness name | `AxoBuilder::name(name) -> Result<Self, Error>` | Defaults to `axo`; names the docs scheme and section and the bundled `SYSTEM`/`SUMMARY` self-references. Names must match `^[a-z][a-z0-9+.-]+$`; `out`, `file`, `skill`, `local`, `proc`, `agent`, `tool`, and `board` are reserved. Invalid or reserved names return `Error::Scheme` here; `build()` stays infallible |
| Skills and user context files | `ConfigLayer::skill_roots`, `UserConfig::context_files` | Explicit skill roots searched project-first then user; user-wide instruction files in the order given |
| Agent definitions | `ConfigLayer::agent_roots` | Explicit roots recursively searched for frontmatter-bearing `*.md` files; trusted project roots precede user roots. No implicit `.agents/` discovery. See [Agent definitions](prompts-and-context.md#agent-definitions) |
| Mode definitions | `ConfigLayer::mode_roots` | Explicit roots recursively searched for markdown definitions; trusted project roots precede user roots. Root sessions select modes through `Session::set_mode`, `Command::Mode`, or deferred `enter_mode` when model invocation is enabled. Instructions, tool limits, and mode `yield` become effective at the next request boundary, or at once when no run is active. See [Mode definitions](prompts-and-context.md#mode-definitions) for metadata and [Root-session modes](extending.md#root-session-modes) for selection, model restoration, host review, events, and child limits |
| Keyword definitions | `ConfigLayer::keyword_roots` | Explicit roots recursively searched for markdown definitions; trusted project roots precede user roots. A root session matches active keyword names in user-typed prose, adds their bodies to that user message, and applies the first matched keyword's `model` like `/model`. The [`keywords`](#keywords-keywords--keywordsettings) settings switch them off globally or by name. See [Keyword definitions](prompts-and-context.md#keyword-definitions) |
| External drivers | `AxoBuilder::driver(Arc<dyn SessionDriverFactory>) -> Result<Self, Error>` | Registers external session harness backends (`SessionBackend::Driver`) addressed by `<driver>/<id>` model selectors and exposed through `Axo::drivers()` (`DriverRegistry`). Driver IDs must be non-empty, colon-free, slash-free, without whitespace, and not `native` or `driven` |
| Bun extensions | `ExtensionOptions` passed to `Extensions::new` (crate `axo-extensions`) | The Bun executable, package roots, the managed extension store, data and runtime directories, runner environment and automatic dependency installs are host choices; construction rejects relative paths. Settings only list which extensions are enabled (see [Extensions](#extensions-extensions--axoenabledextension)). axo never searches the working directory, `PATH`, or home directories for packages or Bun. See [Bun extensions](extending.md#4-bun-extensions-axo-extensions) |

With `homeAgentsDir: true` in the user layer, axo also reads the ecosystem files `~/.agents/AGENTS.md` (before `UserConfig::context_files`) and `~/.agents/skills/` (after explicit skill roots).

Mode result handling and `disable-model-invocation` belong to each mode definition rather than the settings JSON (`ModeResult` defaults to a string `schema`, `review: false`, and `then: None`). See [Mode definitions](prompts-and-context.md#mode-definitions) for frontmatter, reserved `call`/`yield` names, and model entry, and [Model entry and result review](extending.md#model-entry-and-result-review) for review decisions, continuation, and events.

The `drive` example requires `--dir <dir>`; `memory` uses it only with `--model`. Both ship a host with a JSONC `settings.jsonc` user layer (whose `extendedContext` boolean the example itself reads for `ModelsOptions::extended_context`), `prompts/<NAME>.md` overrides, `skills/`, `AGENTS.md`, `models.jsonc`, `auth.json`, `sessions/`, and `cache/` (both `cache_dir`s). That layout belongs to the examples, not to axo.

### Project resources

| Resource | Access required | Gate | Purpose |
| :--- | :--- | :--- | :--- |
| Project layer (`ConfigSource::project`) | `read` (`trust` for code-running keys) | `project.files.config` | Project settings merged on top of user settings, project prompt overrides, and gated definition roots |
| `.agents/skills/` | `read` | `project.files.skills` | Project skills discovered from `cwd` up to the git root |
| `ConfigLayer::skill_roots` (project layer) | `read` | `project.files.config` and `project.files.skills` | Explicit project skill roots, after project `.agents/skills` and before explicit user roots |
| `ConfigLayer::{agent_roots, mode_roots, keyword_roots}` (project layer) | `trust` | `project.files.config` | Explicit project definition roots, before the corresponding user roots |
| `AGENTS.md`, `CLAUDE.md`, … | `read` | `contextFiles` map | Context files loaded from the git root to `cwd` at startup and on demand in subdirectories |
| `.mcp.json`, `mcp.json` (`axo-mcp` client) | `trust` | `project.files.mcp` | First existing file among `<root>/.mcp.json`, `<root>/mcp.json`, and `<cwd>/.mcp.json` (when `cwd` differs from the git root), discovered by `axo-mcp` `McpManager` (ignored under `Ignore`; reported as `McpServerPhase::Untrusted` under `Read`). See [MCP client](extending.md#session-backends-external-drivers-mcp--acp) for parsing and validation rules |

## Settings (`axo::Settings`)

A layer's `settings` is a JSON object (`serde_json::Value`); how a host stores or produces it is the host's business. Each layer is validated on its own before merging, so a type error names the offending layer's `origin`. User and allowed project objects deep-merge key by key with the project winning; arrays replace. Unknown keys are ignored. Every field has a default:

```json
{
  "defaultModel": null,
  "modelRoles": {},
  "serviceTier": { "onModelChange": "reset" },
  "cacheTtl": { "root": null, "child": "5m" },
  "cacheWarming": "idle",
  "subagents": {
    "maxDepth": 1,
    "maxConcurrent": 8,
    "maxTurns": 50,
    "defaultModel": null,
    "serviceTier": "standard",
    "models": {},
    "contextFiles": "nested"
  },
  "defaultThinkingLevel": "medium",
  "homeAgentsDir": false,
  "steeringMode": "all",
  "followUpMode": "one-at-a-time",
  "nestedContextFiles": true,
  "contextFiles": {
    "AGENTS.md": true,
    "AGENTS.local.md": true,
    "CLAUDE.md": true,
    "CLAUDE.local.md": true,
    ".agents/AGENTS.md": true
  },
  "bash": {
    "devShell": "off",
    "devShellRef": ".#default",
    "devShellWatch": [],
    "devShellTimeoutMs": 600000,
    "ci": true,
    "promoteAfterMs": 60000,
    "blockToolViews": false
  },
  "ask": {
    "timeoutMs": null
  },
  "codemode": {
    "enabled": true,
    "promoteAfterMs": 60000,
    "cpuMs": 30000,
    "memoryMb": 256,
    "maxCalls": 1000,
    "maxInFlight": 16,
    "maxOutputTokens": 10000
  },
  "read": {
    "outlineMinBytes": 24000
  },
  "keywords": {
    "enabled": true,
    "disabled": []
  },
  "compaction": {
    "enabled": true,
    "maxContext": 400000,
    "reserveTokens": null,
    "keepRecentTokens": null,
    "summaryRequest": "live"
  },
  "retry": {
    "maxRetries": 3,
    "baseDelayMs": 2000,
    "maxDelayMs": 60000
  },
  "project": {
    "files": {
      "skills": true,
      "config": true,
      "mcp": true
    },
    "access": "read",
    "paths": {}
  },
  "extensions": []
}
```

### Top-level keys

| Key | Rust field | Default | Scope | Meaning |
| :--- | :--- | :--- | :--- | :--- |
| `defaultModel` | `default_model` | `None` | User or project | A [model selector](#model-selectors). Accepts `$ENV` (see [Config values](#config-values)); resolved by `EffectiveConfig::default_model` only when a session falls back to it and references `$NAME`/`${NAME}` (`$$`/`$!` escapes alone leave it unchanged). Values starting with `!` are rejected when selected |
| `defaultThinkingLevel` | `default_thinking_level` | `"medium"` | User or project | `"off"`, `"minimal"`, `"low"`, `"medium"`, `"high"`, `"xhigh"`, or `"max"` (clamped to the active model via `clamp_level`) |
| `serviceTier` | `service_tier` | {"onModelChange": "reset"} | User only | `onModelChange` controls a switch to another model without an explicit tier: "reset" selects standard; "keep" carries the chosen tier over |
| `cacheTtl` | `cache_ttl` | {"root": null, "child": "5m"} | User only | Anthropic prompt-cache lifetime (`CacheTtlSettings`) of root and child sessions, `"5m"` or `"1h"`. See [Prompt caching](#prompt-caching-cachettl--cachewarming) |
| `cacheWarming` | `cache_warming` | `"idle"` | User only | `CacheWarming`: `"off"`; `"streaming"` warms during pauses inside a run only; `"idle"` also warms an idle root session for up to 30 minutes. See [Prompt caching](#prompt-caching-cachettl--cachewarming) |
| `modelRoles` | `model_roles` | `{}` | User only | Role name → [model selector](#model-selectors); expanded by `@role`. A role cannot name another role. Ignored with a warning in project settings |
| `homeAgentsDir` | `home_agents_dir` | `false` | User only | Also load `~/.agents/AGENTS.md` and `~/.agents/skills/`. Ignored with a warning in project settings |
| `steeringMode` | `steering_mode` | `"all"` | User or project | `QueueMode::All` (`"all"`, every queued steer enters at the next drain point) or `QueueMode::OneAtATime` (`"one-at-a-time"`, one per drain point) |
| `followUpMode` | `follow_up_mode` | `"one-at-a-time"` | User or project | `QueueMode::OneAtATime` (`"one-at-a-time"`) or `QueueMode::All` (`"all"`) |
| `contextFiles` | `context_files` | 5 built-in names | User or project | Ordered map of relative paths to booleans merged onto the built-in default map |
| `nestedContextFiles` | `nested_context_files` | `true` | User or project | Attach unseen subdirectory context files onto `read`, `write`, and `edit` results and successful `bash` file views (see [On-demand nested context files](prompts-and-context.md#on-demand-nested-context-files-nestedcontext)) |
| `bash` | `bash` | See below | User or project | Supervised subprocess and dev-shell execution (`BashSettings`) |
| `ask` | `ask` | See below | User or project | Question tool configuration (`AskSettings`) |
| `codemode` | `codemode` | See [Codemode](#codemode) | User only | Enable and limit the built-in script tool (`CodemodeSettings`). Ignored with a warning in project settings |
| `read` | `read` | See below | User or project | `read` tool output (`ReadSettings`) |
| `keywords` | `keywords` | See below | User or project | Keyword matching switches (`KeywordSettings`) |
| `project` | `project` | See below | User only | Project access boundaries and policy (`ProjectSettings`) |
| `compaction` | `compaction` | See below | User or project | Session compaction triggers and reserve (`CompactionSettings`) |
| `retry` | `retry` | See below | User or project | Transient model request retry policy (`RetrySettings`) |
| `subagents` | `subagents` | See below | User only | Child-session budgets and defaults (`SubagentSettings`). Ignored with a warning in project settings |
| `extensions` | `extensions` | `[]` | User only | Enabled extension packages in priority order (`EnabledExtension`). Ignored with a warning in project settings. See [Extensions](#extensions-extensions--axoenabledextension) |

### Prompt caching (`cacheTtl` / `cacheWarming`)

`cacheTtl` controls breakpoint lifetime on Anthropic Messages and Anthropic-format Chat Completions rows (`cacheControlFormat`), and is passed to a provider's own stream as `SimpleStreamOptions::cache_retention`. On Anthropic Messages, axo marks the system prompt, the last tool, and the last user or system message.

| Key | Rust field | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `cacheTtl.root` | `root` | `null` | `null`: `1h` on unpriced `https://api.anthropic.com` Anthropic Messages routes (subscription), `5m` otherwise |
| `cacheTtl.child` | `child` | `"5m"` | Child sessions' lifetime |

- **One lifetime per request:** `1h` marks tools, system and messages together, so no 5-minute breakpoint precedes a 1-hour one. The route default applies when the model's `api` is Anthropic Messages, its `cost` is unknown, and its base URL is `https://api.anthropic.com`. Live summaries always send 5-minute breakpoints; one-shot separate summary requests carry none.
- **Warming:** while the session pauses, axo refreshes a live short-tier cache on a warm-capable model. For the default 5-minute Anthropic Messages cache, it re-sends the prefix 270 seconds after the request or previous warm with `max_tokens: 0`, non-streaming and without thinking. Inside a run (tool calls, waits, children) it warms for up to 60 minutes after the request; an idle root session with `"idle"` warms for up to 30 minutes; children never warm while idle. A warm is sent only when its expected saving reaches 12,500 input-token equivalents, priced from the model's cache write and read prices (else the `anthropic` catalog row, else 1.25 and 0.1 on a subscription route), and only while the cache is still live. Without usable ratios after these fallbacks, or with budget (non-adaptive) thinking, axo skips warming. A new request, compaction, navigation, or a model, thinking or tier change stops warming the old prefix; a warm the provider rejects with HTTP 400 turns warming off for the session.
- **Lifetimes come from the model:** `Model::cache_lifetimes()` returns a `ModelPromptCache { short, long, warm }`: the model's `promptCache` when set, else 300 and 3600 seconds with `warm: true` for every `anthropic-messages` model, else unknown. A session tracks cache expiry (and clears stale context when the cache has gone cold) only for a model whose lifetime is known, warms only a model with `warm: true`, and schedules each warm at nine tenths of the short lifetime, at least 10 seconds before it ends (270 seconds for 5 minutes). `promptCache` can be set on a registered model or in `models.jsonc`; lifetimes must be positive, and a short lifetime of 10 seconds or less is never warmed. `warm: true` is accepted only where a warm request exists: on an `anthropic-messages` model, and on a `provider-encoded` model, whose provider answers `SimpleStreamOptions::warm` by refreshing the cached prefix with zero output tokens where possible, otherwise the smallest output cap needed for a refresh (for example, one token). On any other API it is a configuration error, because each warm would be a full generation.
- **Usage:** hosts see warm requests as `usage` entries with `kind: "cache_warm"`; any output may be billed but the session discards it without executing tool calls or adding a turn to context.

### Model selectors

Model strings in `SessionOptions::model`, `defaultModel`, agent, mode, and keyword definitions, and `/model` accept `provider/model`, `@role`, or suffixes alone. A selector may have up to two colon-separated suffixes in either order: one thinking level and one service tier. The tiers are "standard" (no tier), "flex", "fast", and "ultrafast". For example, both **@bard:low:fast** and **@bard:fast:low** choose low thinking and fast service. Within admitted rows, exact IDs match before suffixes are split, so `ollama/qwen3:8b` remains intact. Only if neither matches does axo repeat the search over blocked rows: an admitted suffix match beats a blocked exact ID. A bare model ID is not looked up.

For example, user settings `"modelRoles": {"bard": "anthropic/claude-sonnet-4-5:high"}` make `@bard:low` choose that model with low thinking. Each explicit suffix overrides only the corresponding role value. An unknown role is `Error::UnknownModelRole`; a role naming another role, or an invalid suffix on a role or suffix-only selector, is `Error::InvalidModelSelector`. An unmatched plain selector is `Error::ModelNotFound`; one resolving only to a model a [model policy layer](#runtime-providers-login-and-reload) blocks is `Error::ModelBlocked { model, role, by }` (code `model_blocked`) instead, with the canonical `provider/id` and the origins of the blocking layers. Through `@role` it also names the role, displayed as `@<role>: Model <provider>/<id> is blocked by <origins>`. Hosts can call `Settings::resolve_target(&Models, &DriverRegistry, selector)` to obtain a `TargetChoice` covering both registry models (`ActiveModel::Registry`) and registered external driver models (`ActiveModel::Driver`, addressed as `<driver>/<id>`). When `SessionOptions::backend` is omitted, a selector naming a registered driver selects `SessionBackend::Driver { driver }`. On an existing idle session (except `SessionBackend::Driven`), selecting a model on another backend switches backends in place.

At session start, model sources are `SessionOptions::model`, the session's last model, the root agent's model, then `defaultModel`. Suffix-only selectors continue to the next source; the first model wins, and later sources are not consulted. Thinking uses explicit `SessionOptions::thinking`, then the first selector thinking level encountered through the winning model, then the recorded thinking level, then `defaultThinkingLevel`, clamped to the model. The first tier suffix through the winning model wins. Without one, reopening restores the recorded tier for the same model; switching models follows the rule below. If no source supplies a model, start returns `Error::NoModel`. A blocked model in `SessionOptions::model` or the root agent fails start with `Error::ModelBlocked`, but a recorded selector resolving only to a blocked model does not: the session opens with it selected and its next request fails as blocked (see [Requests](#runtime-providers-login-and-reload)). A recorded selector the registry no longer has is skipped: the next source applies, and the session keeps the diagnostic `model "<selector>" from the session is unavailable; using <provider>/<id>`. Reviving a parked child keeps a blocked recorded model the same way, but fails with `Error::ModelNotFound` on a missing one; spawning a child whose selector names a blocked model fails the spawn.

`/model` accepts the same selectors through `Session::run_command`: suffixes alone keep the current model. Without a thinking suffix, the current thinking level is preserved (clamped to the new model). Without a tier suffix, selecting the same model keeps its tier; selecting a different model resets to standard unless the user's `serviceTier` setting specifies "keep" for `onModelChange`. Use **:standard** to turn a tier off explicitly, or **/tier fast** to change just the tier from the next request. `Session::set_model` takes a resolved `ActiveModel`, not a string.

The chosen tier stays recorded even if the model cannot use it: requests use standard until the chosen tier is [supported](#models-axo_aimodelsconfig--credentials) or the selection changes. Children start at standard unless their selector names a tier or the user opts into inheritance below. Compaction summaries always use standard. A fast request that gets HTTP 429 follows the ordinary retry policy at fast; axo never retries it at standard to avoid the rate limit.

A mode's selector is applied by `Session::set_mode`, not by the startup model-source cascade. Mode-owned changes save the model, thinking level, and chosen tier for restoration on exit or switching modes; a later recorded change to any of them clears that restoration. See [Root-session modes](extending.md#root-session-modes).

### Child sessions (`subagents` / `axo::SubagentSettings`)

The whole block is **user-only**, including in trusted projects. These settings govern children started through `Session::spawn`, `Session::spawn_team` or the model's `spawn` tool, not the root session's run.

| Key | Rust field | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `subagents.maxDepth` | `max_depth` | `1` | Maximum child depth: root sessions are depth 0, their children depth 1. `0` disables spawning. The model's `spawn` tool is offered only below this depth, after applying the agent's tool allowlist |
| `subagents.maxConcurrent` | `max_concurrent` | `8` | Shared child-run slots under one root session. Runs beyond the limit queue FIFO; `0` is treated as `1`. The root takes no slot. Teams larger than the limit are rejected; their first runs reserve member slots together, later runs queue individually. See [Budgets and lifecycle](sessions-and-compaction.md#budgets-and-lifecycle) |
| `subagents.maxTurns` | `max_turns` | `50` | Model requests per child run before its wrap-up turn; an agent's `maxTurns` overrides it. Calls in the last budgeted turn are blocked; wrap-up calls terminate the run. `yield` is exempt so a child with an output schema can still return its result. See [Child sessions](sessions-and-compaction.md#child-sessions) |
| `subagents.defaultModel` | `default_model` | `None` | Fallback child model selector before inheriting the parent's live model |
| `subagents.models` | `models` | `{}` | Catalog agent name → model selector |
| subagents.serviceTier | `service_tier` | "standard" | Without a tier suffix through the winning child selector, "standard" selects no tier; "inherit" uses the parent's chosen tier |
| `subagents.contextFiles` | `context_files` | `"nested"` | Default child context-file policy: `"nested"` loads no startup files and attaches context files from directories below the project root on first touch; files in the root directory and user/home files never attach. `false` disables home, user, project, and nested context files; `true` uses the inherited session settings; a name-to-boolean map overrides the inherited `contextFiles` map |

Child model selection considers `SpawnRequest::model`, the named agent's entry in `subagents.models`, the resolved spec's model, then `subagents.defaultModel`. The first selector naming a model wins; otherwise the parent's live model is inherited. The first thinking suffix encountered through that winning selector wins, otherwise the parent's live thinking level is used, clamped to the selected model. These child selectors use [model selector](#model-selectors) syntax, not the environment-expanding `defaultModel` fallback.

An agent's explicit context-file map, `"nested"`, or `false` overrides the child default. Omitted or `true` on the agent uses `subagents.contextFiles`. Children always disable `ask` and inherit the current host prompt sections; see [Child prompts](prompts-and-context.md#child-prompts).

See [Spawning child sessions](extending.md#spawning-child-sessions) and [Spawning and returning results](prompts-and-context.md#spawning-and-returning-results) for call-level `output` overrides, team resolution, and child tool filtering, and [Root-session modes](extending.md#root-session-modes) for inherited mode tool limits.

### Project access (`project` / `axo::ProjectSettings`)

The `project` block is **user-only**: it is honored only in the user layer. In a project layer it is stripped before merging and logged as a warning, so a project can never choose its own access.

- `project.files` (`axo::ProjectFiles`):
  - `project.files.skills` (`true`): read project `.agents/skills/` and use explicit `skill_roots` from the project layer if acquired.
  - `project.files.config` (`true`): acquire the host's project layer (`ConfigSource::project`), which supplies settings, prompt overrides, and definition roots subject to the [project resource gates](#project-resources). `false` skips that layer without disabling project context files or `.agents/skills/` discovery.
  - `project.files.mcp` (`true`): allow project `.mcp.json` / `mcp.json` server discovery by `axo-mcp` `McpManager` when project access is `Trust`. At `Read` or `Ignore`, project MCP servers are never started (`McpServerPhase::Untrusted` at `Read`).
- `project.access` (`"read"`): default `ProjectAccess` when no glob in `project.paths` matches the project root (the git root, or `cwd` outside a repository).
- `project.paths` (`{}`): ordered map of globs over the project root to `"ignore"`, `"read"`, or `"trust"` (an invalid glob is skipped with a warning). Evaluated in map order with the last matching pattern winning (for example `{"/repo/**": "trust", "~/scratch/**": "ignore"}`). `~/` expands to `$HOME` (skipped if `HOME` is unset), and `/` is matched literally (`literal_separator(true)`).

| `ProjectAccess` | Effect |
| :--- | :--- |
| `Ignore` (`"ignore"`) | `ConfigSource::project` is not called. Loads no project settings, prompt overrides, context files, or skills; `bash.devShell` resolves to `"off"` |
| `Read` (`"read"`) | Applies project settings and prompt overrides, and loads enabled markdown context files and skills. Below `Trust`, `bash.devShell` resolves to `"off"` with a warning naming the winning origin, even if enabled in user settings |
| `Trust` (`"trust"`) | Permits project settings and lets `bash.devShell` take effect regardless of which layer enabled it. Config values starting with `!` remain unsupported |

A Rust host can override the resolved access level per session via `SessionOptions::project_access`; it takes precedence over the user policy.

### Execution environment (`bash` / `axo::BashSettings`)

| Key | Rust field | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `bash.devShell` | `dev_shell` | `"off"` | `DevShellMode::Off` (`"off"`), `Direnv` (`"direnv"`), or `Nix` (`"nix"`). Takes effect only at `Trust`, whether enabled in user or project settings |
| `bash.devShellRef` | `dev_shell_ref` | `".#default"` | Flake output reference appended to the flake directory when capturing with `nix print-dev-env` |
| `bash.devShellWatch` | `dev_shell_watch` | `[]` | Additional globs relative to the flake root whose mtime/size changes trigger recapture |
| `bash.devShellTimeoutMs` | `dev_shell_timeout_ms` | `600000` | Timeout in milliseconds for `nix print-dev-env` or `direnv export json` |
| `bash.ci` | `ci` | `true` | Set `CI=true` in the command environment |
| `bash.promoteAfterMs` | `promote_after_ms` | `60000` | Promote a still-running command to a background job after this many milliseconds; `0` disables timed promotion, but explicit async execution and pending steering still promote. Applies to model-issued `bash` and host tools using `SessionTools::run_command`; nested commands promote only when explicitly async |
| `bash.blockToolViews` | `block_tool_views` | `false` | Refuse a `bash` command that is a single file view or search a built-in tool can do (no compound, no redirect, no filter but `head`, `tail` or `sed -n 'A,Bp'`); the error names the replacement call. Hosts can build their own policy on `axo::classify_bash` |

In `DevShellMode::Nix`, `DevShellEnv` finds the nearest ancestor containing `flake.nix` (stopping at the git root), captures the environment by evaluating `nix print-dev-env` output in a clean `bash` (GC root `--profile` at `<cache_dir>/devshell/<hash>/gcroot` under the host's `AxoBuilder::cache_dir`, where `<hash>` is a 16-hex-digit key of flake dir, ref, system, and `devShellWatch` globs), and watches `flake.nix`, `flake.lock`, git-tracked `*.nix` files, and `devShellWatch`. Concurrent `bash` calls share a single in-flight capture per key. If capture fails, commands fall back to the host environment and prefix the next `bash` result with a capture failure notice (once per session).

Nix mode needs a cache directory: without `AxoBuilder::cache_dir` it logs `bash.devShell "nix" needs a cache directory (AxoBuilder::cache_dir); using the host environment` and uses `StaticEnv` with the host environment snapshot. Direnv mode needs none.

In `DevShellMode::Direnv`, `DevShellEnv` searches for the nearest `.envrc` from `cwd` up to the filesystem root `/` and executes `direnv export json` bounded by `devShellTimeoutMs`. A missing `direnv` or a blocked or denied `.envrc` falls back to the host environment without a warning. A failed or timed-out export, including a supervision failure, also falls back but logs a `tracing` warning. No fallback adds a model-facing notice. Lookups and exports are cached for 5 s.

Every subprocess `DevShellEnv` runs (`direnv export json`, `direnv status --json`, `git ls-files`, `nix print-dev-env`, and the capture `bash` that sources the dev-shell script) goes through the session's `ProcessSupervisor` in its own container (a process group or, in cgroup mode, a job cgroup), as an internal foreground capture: it is never a background job, never promotable, and never listed under `proc://`. `devShellTimeoutMs` kills the whole container, not just the direct child, and the capture `bash` container is killed as soon as the environment dump is read, so services or traps started by `shellHook` die with it. A supervision failure (cgroup mode without a usable root or a supervisor that does not report ready) is handled like any other capture failure: resolution falls back to the host environment (with the capture failure notice in `Nix` mode). Environment resolution always finishes before the `bash` tool starts its command, so the background-promotion timer and steer promotion only begin once the command runs; `Session::abort` still cancels a capture in progress.

### Command supervision (`axo::Supervision`)

Every local command, `bash` tool calls and dev-shell capture alike, runs in its own container through the session's `ProcessSupervisor`. The host picks the container kind with the `Supervision` enum; there are two modes and no third: no PID namespaces, no `unsafe` or in-process fork path, and no silent downgrade from one mode to the other.

`Supervision` is host configuration, not a settings key; no configuration layer can change it. Hosts pass it to `AxoBuilder::supervision`; without one, `Supervision::default()` (`ProcessGroup`) applies:

| Variant | Fields | Meaning and limits |
| :--- | :--- | :--- |
| `ProcessGroup` (default) | none | Each command leads its own process group. Stopping or timing out a `bash` command sends the group SIGTERM, then SIGKILL after 1 s; dropping an unclosed `Process` (or an `output` deadline) sends SIGKILL immediately. A best-effort `sh` guard kills the group if the host process dies. Needs no helper executable, no delegation, and no privileges. Descendants that leave the group (`setsid`, double fork) are not tracked: they survive the job and are not listed under `proc://` |
| `Cgroup { program, args, cgroup_root }` | `program: PathBuf`, `args: Vec<OsString>`, `cgroup_root: Option<PathBuf>` | Each command gets its own cgroup v2 job directory, so every descendant, detached or not, stays contained and killable. axo runs the host-provided supervisor command `program args… guard <dir>` and `program args… enter <dir> <command…>`; the host must route those arguments to `axo::exec::supervisor::run`. A bare `program` name is resolved on axo's own `PATH` at spawn. `cgroup_root` is an existing delegated cgroup v2 directory under which job cgroups are created; `None` uses axo's own cgroup, read from the `0::` line of `/proc/self/cgroup` under `/sys/fs/cgroup`. Fails closed when unavailable |

No supervisor binary is distributed: the supervisor is the host's own executable (or any executable the host controls) with a routing prefix of the host's choosing. The route must be the first thing `main` does, synchronously, before any runtime, threads, or host setup:

```rust,no_run
use std::ffi::{OsStr, OsString};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use axo::JsonlStore;
use axo::{Axo, Supervision};
use axo_ai::{FileCredentialStore, Models, ModelsConfig, ModelsOptions};

const SUPERVISOR_ROUTE: &str = "__axo-supervisor";

fn main() -> ExitCode {
    // axo spawned this process as a guard or entry: hand over before anything else.
    if std::env::args_os().nth(1).as_deref() == Some(OsStr::new(SUPERVISOR_ROUTE)) {
        return axo::exec::supervisor::run(std::env::args_os().skip(2));
    }
    let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
    runtime.block_on(async {
        let state = PathBuf::from("/var/lib/my-host");
        let models = Models::load(ModelsOptions {
            http_client: None,
            websocket_client: None,
            cache_dir: None,
            extended_context: false,
            config: ModelsConfig::default(),
            credentials: Arc::new(FileCredentialStore::new(state.join("credentials.json"))),
        })
        .await
        .expect("models");
        let store = Arc::new(JsonlStore::new(state.join("sessions")));
        let supervision = Supervision::Cgroup {
            program: std::env::current_exe().expect("current executable"),
            args: vec![OsString::from(SUPERVISOR_ROUTE)],
            cgroup_root: None,
        };
        let _axo = Axo::builder(Arc::new(models), store)
            .supervision(supervision)
            .build();
        // ... run sessions ...
    });
    ExitCode::SUCCESS
}
```

Hosts that keep the default need no routing at all: `Axo::builder(models, store).build()` runs commands in process groups.

- **Delegated cgroup (cgroup mode only):** the root must be a cgroup v2 directory the axo process can create subdirectories in, with `cgroup.kill` available (Linux 5.14+). Under systemd that means running the host in a unit or scope with `Delegate=yes` (for example `systemd-run --user --scope -p Delegate=yes …`), or creating a delegated subtree and passing it as `cgroup_root`. Systemd only provides the delegation; axo never calls systemd at runtime and needs no systemd API.
- **When it is checked:** `AxoBuilder::build` is synchronous and infallible, so supervision never fails it. In cgroup mode, the first command probes the root by creating and removing `axo-probe-<uuidv7>` and checking for `cgroup.kill`; the result, success or failure, is cached for the lifetime of that `Axo`. Process-group mode has nothing to probe.
- **Cgroup root:** whether explicit (`cgroup_root`) or derived from `/proc/self/cgroup`, the root is canonicalized (symlinks resolved) before the probe and must lie under `/sys/fs/cgroup`; one that does not fails with the reason `it is not inside the cgroup v2 hierarchy at /sys/fs/cgroup`.
- **Failures (cgroup mode only):** an unusable root reports `Command supervision unavailable: cannot create a job cgroup under {root}: {err}. Run the host in a delegated cgroup (systemd: Delegate=yes), set cgroup_root in Supervision::Cgroup, or use Supervision::ProcessGroup.` (where `{err}` is the OS error, `/proc/self/cgroup names no cgroup v2 path`, `it is not inside the cgroup v2 hierarchy at /sys/fs/cgroup`, or `it has no cgroup.kill (cgroup v2 on Linux 5.14+ required)`); a supervisor that cannot start reports `Command supervisor {program} failed to start: {err}`; one that starts but does not report `ready` within 5 s reports `Command supervisor {program} did not report ready; the host must route these arguments to axo::exec::supervisor::run`. The `bash` tool returns the message as its error and runs nothing; dev-shell resolution falls back as described above. axo never switches to process groups on its own.
- **Per command, process-group mode:** the command starts with `process_group(0)`, so its pgid is its pid. The guard is `sh -c 'read _; kill -KILL -- -"$0"' <pgid>` holding a pipe from axo, started in its own process group as well: if axo dies, the pipe closes and the guard kills the group; when the job closes normally axo kills the guard first. The guard is best effort (if `sh` cannot start, a warning is logged and the command still runs), and losing the guard never kills the job. Because neither the command nor the guard shares the host's foreground process group, a Ctrl-C or SIGTSTP at the host's terminal reaches no job and no watcher.
- **Per command, cgroup mode:** each command gets `<root>/axo-job-<uuidv7>`. A `guard` process stays in axo's own cgroup and watches axo through a pidfd while axo watches it; whichever survives the other writes `cgroup.kill` and removes the directory, so detached (`setsid`, double-forked, `nohup`) descendants never outlive both. Only the simultaneous death of axo and the guardian leaves a job behind. The command itself starts as `enter`, which joins the job cgroup, verifies the move, and then `exec`s the program. The guardian and the `enter` root each start in their own process group (`process_group(0)`), like the command in process-group mode, so terminal signals aimed at the host reach neither. The supervisor process inherits the host's own (trusted) launch environment, which a wrapped host executable may need to start at all; the command environment travels over `enter`'s stdin and is applied only after cgroup entry, at `exec`, so nothing in the job environment (such as `LD_PRELOAD`) runs before the process is inside its cgroup. `enter` exits 125 when it cannot read its environment or join and verify the cgroup, 127 when the program is not found, and 126 for other `exec` failures.
- **Descendants:** in process-group mode, in-group descendants stay supervised, drained to the command's output file, inspectable through `proc://`, and stoppable with `kill` (see [Background Jobs](prompts-and-context.md#background-jobs-cratesaxosrcjobsmodrs-cratesaxosrcjobscommandrs)); `setsid` escapees need cgroup mode. When the host is PID 1 or a child subreaper, a job's leftover processes are reparented to it; axo reaps those zombies itself (a non-blocking `waitpgid` on the job's group) so the container empties and the job can close instead of hanging on them.

### Keywords (`keywords` / `KeywordSettings`)

| Key | Rust field | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `keywords.enabled` | `enabled` | `true` | `false` stops every keyword from firing: nothing is matched, injected, or highlighted by `Session::keyword_matches` |
| `keywords.disabled` | `disabled` | `[]` | Keyword names that never fire. Unknown names are ignored. Like any array, a project value replaces the user's list rather than extending it |

Both keys apply only to root sessions; children never match keywords. Disabled keywords still load and appear in `Session::keywords()` and `Catalog::keywords`, so hosts can render toggles. Settings are fixed for the session's lifetime (see [Lifecycle](#lifecycle)). See [Keyword definitions](prompts-and-context.md#keyword-definitions) for matching and model selection.

### Question tool (`ask` / `axo::AskSettings`)

| Key | Rust field | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `ask.timeoutMs` | `timeout_ms` | `None` | Optional timeout in milliseconds for `ask` tool calls. When it elapses, only the model's `recommended` option(s), `prefill` and `default` values are submitted, with `null` for every question without one; the first option is never guessed. The result is not an error and its `details` carry `"timedOut": true`. See [Ask documents for hosts](extending.md#ask-documents-for-hosts) |

A queued steer settles a pending question instead of waiting behind it: `ask` returns a non-error result, "The user did not answer. They sent a message instead; it follows this result.", with `details.outcome == "steered"`, and the steer is delivered right after. See [Queued input for hosts](extending.md#queued-input-for-hosts).

### Codemode

`Settings::codemode` is user-only, even for trusted projects. The [tool](prompts-and-context.md#codemode) is on by default; set `codemode.enabled` to `false` to withhold it. Scripts gain no authority of their own: every call goes through the session's normal tool routing, validation, mode limits, and hooks.

| Key | Rust field | Default | Meaning |
| :--- | :--- | ---: | :--- |
| `codemode.enabled` | `enabled` | `true` | Offer the built-in script tool, subject to normal session tool filtering |
| `codemode.promoteAfterMs` | `promote_after_ms` | `60000` | Milliseconds before a foreground script promotes to a background job; `0` disables timed promotion |
| `codemode.cpuMs` | `cpu_ms` | `30000` | VM execution budget in milliseconds; excludes waiting on host calls |
| `codemode.memoryMb` | `memory_mb` | `256` | VM heap cap in MiB |
| `codemode.maxCalls` | `max_calls` | `1000` | Maximum host requests per script, including tool discovery |
| `codemode.maxInFlight` | `max_in_flight` | `16` | Maximum tool calls running concurrently per script |
| `codemode.maxOutputTokens` | `max_output_tokens` | `10000` | Inline output budget, approximated as four bytes per token; longer output goes to an `out://` file |

### Read tool (`read` / `axo::ReadSettings`)

| Key | Rust field | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `read.outlineMinBytes` | `outline_min_bytes` | `24000` | Unranged reads of `.rs`, `.ts`, `.tsx`, `.js`, `.mjs` or `.svelte` files at least this large return a declaration outline (`N⇥` rows, `… a-b` folds, a footer naming a selector); `0` disables. Ranged reads are always verbatim |

### Compaction (`compaction` / `axo::CompactionSettings`)

| Key | Rust field | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `compaction.enabled` | `enabled` | `true` | Enable automatic threshold maintenance and one-shot overflow recovery. Manual `Session::compact()` and `Session::shake()` work even when `false` |
| `compaction.maxContext` | `max_context` | `Some(400_000)` | Cap on the effective context window `W`; an explicit `null` clears the cap (`None`) |
| `compaction.reserveTokens` | `reserve_tokens` | `None` | Explicit token reserve; when `null` or omitted, derived (see [Window and trigger math](sessions-and-compaction.md#window-and-trigger-math-limitsresolve)) |
| `compaction.keepRecentTokens` | `keep_recent_tokens` | `None` | Explicit retained-tail and user-carryover budget; when `null` or omitted, derived (see [Window and trigger math](sessions-and-compaction.md#window-and-trigger-math-limitsresolve)) |
| `compaction.summaryRequest` | `summary_request` | `"live"` | `SummaryRequest::Live` (`"live"`) or `SummaryRequest::Separate` (`"separate"`) |

### Transient retries (`retry` / `axo::RetrySettings`)

These settings govern both failed turns and summary requests; they do not change the fixed request-level transport retries.

| Key | Rust field | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `retry.maxRetries` | `max_retries` | `3` | Maximum retries after the initial attempt; `0` disables turn and summary retries |
| `retry.baseDelayMs` | `base_delay_ms` | `2000` | Exponential backoff base in milliseconds, doubled for each retry when no server delay is supplied; an unrepresentable delay stops retrying |
| `retry.maxDelayMs` | `max_delay_ms` | `60000` | Maximum accepted server-requested delay in milliseconds; a larger hint stops retrying rather than being clamped |

### Extensions (`extensions` / `axo::EnabledExtension`)

`extensions` lists the extension packages the user enables, as `{ "id": "...", "group": "..." }` objects (`group` optional):

```json
{
  "extensions": [
    { "id": "lab-provider" },
    { "id": "alpha", "group": "personal" },
    { "id": "beta", "group": "personal" },
    { "id": "acme/linter" }
  ]
}
```

- **Validation:** group names and the IDs of authored extensions match `[a-z0-9][a-z0-9._-]*`, so neither is empty, `.`, `..`, or contains a path separator. An installed extension's ID is `publisher/name`, each part following the same rule (see [Packaging and install](extending.md#packaging-and-install)). A malformed entry or an ID listed twice fails the layer with `Error::Config` while deserializing (`ExtensionListError`: `InvalidId`, `InvalidGroup`, `Duplicate`); entries are never silently deduplicated. Hosts passing a typed list call `EnabledExtension::validate_all` (`ExtensionSet::configure` runs it too).
- **Order:** list order is priority order. The last declaring extension wins for a provider ID and for same-kind named session contributions, subject to the [session composition rules](extending.md#session-composition).
- **Groups:** members sharing a `group` share one Bun runner process (and its crash budget); an extension without a group gets its own. Group names and extension IDs are separate namespaces.
- **User only:** a project layer's `extensions` is stripped with a warning at `Read` and `Trust`, so a repository can neither enable code nor change ordering or grouping.
- **Not loaded by core:** `axo` parses and validates the list into `Settings::extensions`; the host passes it to an `Extensions` manager from the `axo-extensions` crate. Package roots, the extension store, the Bun executable, and data locations have no settings keys. See [Bun extensions](extending.md#4-bun-extensions-axo-extensions).


## Models (`axo_ai::ModelsConfig`) & Credentials

The host builds one `Models` for its lifetime and passes it to `Axo::builder`; axo never loads models itself. `Models::load(ModelsOptions { cache_dir, extended_context, config, credentials, http_client, websocket_client })` combines the `models.dev` catalog and the host's `ModelsConfig` (see [Catalog and refresh](#catalog-and-refresh)); providers the host registers add their own models (see [Runtime providers, login, and reload](#runtime-providers-login-and-reload)). `cache_dir: None` runs without the catalog, does no catalog I/O and never refreshes on a timer. Configuration changes go through `Models::reload` on the same instance (see [Runtime providers, login, and reload](#runtime-providers-login-and-reload)). `ModelsOptions::http_client` optionally supplies the HTTP client shared by catalog fetches, discovery and adapters. Without one, the default client sends `User-Agent: axo/<version>` and has no read or global request timeout; a supplied client's policies take precedence. `ModelsOptions::websocket_client` optionally supplies the HTTP/1.1-only client that opens Responses WebSockets (see "OpenAI Responses WebSocket" below); without one, `api::http::websocket_client()` builds the default client limited to HTTP/1.1. When migrating Rust literals, add `websocket_client: None` for that independent default. Neither it nor `ResponsesApi::new` inherits proxy or TLS settings from the HTTP client. For matching policy, supply both clients (direct callers use `ResponsesApi::with_websocket_client`). A host that keeps its `ModelsConfig` as JSONC text can parse it with `ModelsConfig::parse_jsonc` (UTF-8 BOM, comments, and trailing commas accepted; empty text is the default config). Its JSON shape:

```json
{
  "providers": {
    "zebes": {
      "api": "openai-completions",
      "baseUrl": "http://zebes:8080/v1",
      "apiKey": "local",
      "models": [
        {
          "id": "qwen3.8-27b",
          "name": "Qwen 3.8 27B",
          "contextWindow": 65536,
          "maxTokens": 16384,
          "reasoning": true
        }
      ]
    },
    "anthropic": {
      "modelOverrides": {
        "claude-sonnet-4-5": {
          "contextWindow": 200000
        }
      }
    }
  }
}
```

- **Top-level fields:** `providers` (below), `refreshInterval` (seconds between automatic refreshes; absent is 7200, `0` turns the timer off), and `catalogUrl` (where the models.dev v2 catalog is fetched; absent is `https://models.dev/experimental/v2.0/api.json`).
- **Provider entries (`providers.<id>`):** with the ID of a catalog provider, an entry patches that provider; otherwise it defines a new one. Fields: `name` (display name, reported as `ProviderInfo::name`; wins over the catalog's), `api` (`ApiKind`), `baseUrl`, `apiKey` (raw config value), `headers` (map of string to raw config value), `compat` (arbitrary JSON map), `models` (list of `ModelConfig`, or absent for discovery), and `modelOverrides` (map of model ID to `ModelPatch`).
- **Model fields (`ModelConfig` / `ModelPatch`):** `id` (required on definitions in `models`), `name`, `api`, `baseUrl`, `reasoning` (boolean), `thinkingLevelMap`, `input` (list of `"text"`, `"image"`), `cost` (`CostPatch`: `input`, `output`, `cacheRead`, `cacheWrite`, and `tiers`), `serviceTiers`, `contextWindow`, `maxTokens`, `promptCache` (`short` and `long` lifetimes in seconds, `warm`), `rank` (place among similar matches in model lists, lower first), `label` (a short note shown next to the model), `headers`, and `compat`.
- **Merge semantics:** fields set in `ModelPatch` replace existing scalars; `thinkingLevelMap` merges per level, `compat` deep-merges, headers merge into existing headers, and `cost.tiers` replaces. A `cost` patch on a model with no known price must set both `input` and `output` (else `Error::Config`); its unset `cacheRead`/`cacheWrite` default to 0 and `tiers` to none.
- **Service tiers:** The `models.dev` catalog supplies price multipliers (or ratios derived from input prices); registered providers supply their own. Override these per model in `models.jsonc` with `serviceTiers`: a positive finite number adds or replaces that tier's multiplier on the model's base rates, and `null` removes it. A "standard" key is rejected: standard always uses the base rates. `Model::effective_tier` uses a non-standard tier only if it is listed in the model's service tiers; `anthropic-messages` models can use only `fast`, `google-generative-ai` models always use standard, even if other non-standard tiers are listed, and a `provider-encoded` model can use every tier it lists.
  All tier multipliers must be positive and finite, including those in native provider registrations, provider-layer replacements, and extension manifests. Invalid catalog factors or derived price ratios do not advertise a tier; absent another valid value, selecting it falls back to standard.
- **`ApiKind` (`api`):** `"anthropic-messages"`, `"openai-completions"`, or `"openai-responses"` (OpenAI Responses at `<baseUrl>/responses` with a bearer key), or `"google-generative-ai"` (Gemini `generateContent` at `<baseUrl>/models/<id>:streamGenerateContent?alt=sse` with an `x-goog-api-key` header).
  A fifth kind, `"provider-encoded"`, marks a model whose requests only its provider's own stream can perform (see [Runtime providers, login, and reload](#runtime-providers-login-and-reload)). It is valid on registered providers and extension manifests that supply a stream; `models.jsonc` rejects it.
- **Chat Completions `compat` keys:** `requiresToolsWithToolHistory` sends `tools: []` when the history has tool calls but no tool is offered (unset omits the field); `requiresNonNullAssistantContent` sends `""` instead of `null` for an assistant message without text; `promptCacheKeyMode` (`"auto"`, `"enabled"`, `"disabled"`) controls `prompt_cache_key`, which `"auto"` sends only when the URL contains `api.openai.com`; no mode sends it when caching is off. Only reasoning models use `developer`; with `supportsDeveloperRole` unset this requires provider ID `openai` or a URL containing `api.openai.com`. On OpenAI Responses, `promptCacheKeyMode: "disabled"` omits the key, and `sessionAffinityFormat` picks the session headers (`session-id` and `x-client-request-id`, or `x-session-id` on OpenRouter).
- **Provider-billed cost:** OpenRouter responses report the amount billed. axo records it as `UsageCost::total` with `total_from_provider: true` (JSON `totalFromProvider`); the component fields stay catalog estimates and need not add up to it, and an unpriced model gets the billed total with zero components. A summed `Usage` keeps the flag only when every part had it.
- **Gemini thinking and signatures:** a `"google-generative-ai"` reasoning model whose level is mapped in `thinkingLevelMap` sends `thinkingConfig.thinkingLevel` (the mapped value, upper-cased); any other level sends a `thinkingBudget` (1024 minimal, 2048 low, 8192 medium, 16384 above), and Off sends a budget of 0 unless Off is mapped. Catalog rows with a minimum budget above 0 and no toggle cannot turn thinking off, so Off moves up. Thought signatures Gemini returns on text, thought and function-call parts are kept on the transcript (`textSignature`, `GoogleThoughtSignature` replay, `ToolCall::thought_signature`) and replayed on their original parts to the same model; a function call without a valid signature is sent with Gemini's skip-validation sentinel. Signed parts stay separate content blocks. Parallel tool results are paired by local call ID only (a routed result may name the inner tool; the wire names the model's call), then sent in call order as one user turn, with any images in a separate turn. A tool result that does not directly follow its assistant message, a duplicate result ID, a call without a result, or an empty call ID fails before sending. In-band stream errors keep only the numeric code, canonical status and retry classification. `STOP` and `MAX_TOKENS` with calls end as tool use, while `CONTINUATION` ends as length without automatic replay. The raw finish reason is preserved.
- **Auto-discovery:** If a custom `"openai-completions"` provider omits `models` (`None`) and supplies `baseUrl`, `Models::load`, `Models::reload` and `Models::refresh` query `<baseUrl>/models` to populate its model list. When that request fails, the provider keeps the models it had (none on the first load) and a warning is logged. If a registration or layer hides a loaded provider, discovery skips its endpoint and keeps its previous model IDs.

- **Price-tier window caps:** For catalog models with `cost.tiers`, `ModelsOptions::extended_context` set to `false` caps `context_window` at the lowest `inputTokensAbove` threshold in `cost.tiers`. Models defined in the `ModelsConfig` or patched via `modelOverrides.contextWindow` keep their explicit window. This is a host choice passed to `Models::load` and `Models::reload`, not a settings key.
- **Sign-in methods:** a provider lists how it signs in as `Provider::auth: Vec<AuthMethod>`, at most one of each kind; an empty list means it needs no sign-in.
  - `AuthMethod::Key(KeyAuth { env, optional })`: an API key axo finds in `models.jsonc`, the credential store or the environment variables `env` (checked in order). With `optional` the provider also runs without one. Catalog providers have a required key with their models.dev `env`; `models.jsonc` providers absent from the catalog have an optional key with no variables, so they may run keyless, including those using `"anthropic-messages"`.
  - `AuthMethod::Login(Arc<dyn ProviderLogin>)`: a login whose credential axo stores and refreshes.
  - `AuthMethod::External(Arc<dyn ExternalAuth>)`: a credential held outside axo (another tool's login, a system keychain, a cloud identity chain). The provider reports whether it is signed in and supplies each request's auth.

  A login and an external method cannot be combined, since both answer `Models::login`.
- **Credentials (resolution order):** for each request `Models` resolves:
  1. For loaded providers only, `ProviderConfig::api_key` in the `ModelsConfig` (a [config value](#config-values): `$ENV` or literal). `ModelsConfig` headers are resolved with it.
  2. The stored credential in `ModelsOptions::credentials`, keyed by an opaque slot tied to the provider's origin, not by provider ID alone. The slots are `loaded/<id>` for catalog and config providers, `registered/<owner>/<id>` for registrations, and `layer/<owner>/<id>` for provider layers. `Models::credential_slot(provider)` returns the winning provider's slot, even if that provider is unavailable. `FileCredentialStore::new(path)` stores a `{ "<slot>": Credential }` JSON object; old entries keyed by bare provider IDs are not used. The file is replaced by rename with mode `0600`, and every write holds an exclusive lock on the `<path>.lock` sidecar. A `Credential::Oauth` counts only with a login method: one that expires within 5 minutes is first refreshed in the same slot through `ProviderLogin::refresh` under the lock, then `ProviderLogin::auth` turns it into the request's auth (by default `login_auth`: the access token as the key, with the credential's `headers` and `baseUrl`). A `Credential::ApiKey` counts only with a key method. Any other stored credential is ignored.
  3. With an external method, `ExternalAuth::resolve`; `None` means signed out.
  4. With a key method, the first non-empty variable in `env` (for example `$ANTHROPIC_API_KEY`).
  5. Nothing found: a provider with no methods or an optional key runs without a credential; with a required key the request fails with `Error::NoApiKey { provider }`, otherwise with `Error::LoginRequired { provider }`. `Models::auth(&model)` uses the same resolution.

  Registered and layered winners do not inherit a loaded provider’s configured key, headers or `baseUrl`. A login or external method’s `baseUrl`, if present, overrides the model endpoint.

A nonempty resolved key owns the adapter's authentication header (`x-api-key`, `authorization`, or `x-goog-api-key`): configured, stored, and per-request headers cannot replace or remove it. With no resolved key, those headers can supply it, and that header (or `authorization`) is marked sensitive like a key, so a login that puts its token in a header is redacted the same way. A provider's own rewrite or transport can still adapt the finished request.

Hosts can inspect providers with `Models::providers()`, which returns `ProviderInfo` sorted by ID for the winning origin of each provider: `id`, the display `name` (absent when unknown; hosts fall back to the id), `auth` (a list of `AuthMethodInfo`: `{ "type": "key", "env": [..], "optional": bool }`, `{ "type": "login" }`, `{ "type": "external" }`, in that order), whether the provider supports `Models::usage` (`usage`), and `origin: ProviderOrigin` (`Layer`, `Registered`, or `Loaded`; serialized as `"layer"`, `"registered"`, or `"loaded"`). For extension ownership of a layered provider, see [Winners](extending.md#winners-collisions-and-unavailability).

`Models::status(provider)` returns the `ProviderStatus` a host renders one sign-in row from, without exposing secrets:

- `state: AuthState`: `SignedIn` when a credential is configured, `SignedOut` when one is required and none is, `NotNeeded` when the provider runs without one and none is configured.
- `source: Option<CredentialSource>`: where the credential a request would use comes from, in the resolution order above: `Config`, `ApiKey`, `Oauth`, `External(label)` (with `ExternalStatus::label`) or `Env(name)`; absent unless signed in.
- `actions: AuthActions`: `set_key` (`Models::set_api_key` is accepted), `login` (offer sign-in for a login method or an external one reporting `can_login`), and `logout` (`Models::logout` would remove something: a stored credential, or an external sign-in that reports `can_logout`).

It reads the credential store and asks an external method's `ExternalAuth::status` (a local check by contract), but never resolves config values, refreshes tokens, or makes network requests; an unknown provider returns `Error::Config`. It says what is configured, never that a server accepts it: no local check can tell that a refresh token was revoked, and an access token's expiry is not a sign-in expiry (axo refreshes it silently), so there is no expiry field. A sign-in that stopped working shows up as `Error::LoginRequired` or `Error::Auth` on the request. After a sign-out, a remaining environment or `models.jsonc` key shows as `SignedIn` with that source and `actions.logout == false`, so the host can tell the user what still applies.

`Models::providers_with_status()` returns `Models::providers()` (same order, unavailable and model-less providers included) paired with what `Models::status` would return for each, as `Vec<(ProviderInfo, ProviderStatus)>`. It reads every winning provider's slot with one `CredentialStore::get_many(slots)` call, so a host listing many providers does not read the store once per row; `FileCredentialStore` answers that with a single read of its file and parses only the requested slots, so a malformed entry in an unrelated slot is ignored while a malformed requested one fails the whole call. Each call reads the store again; nothing is cached. The provider list and the stored credentials are each one snapshot, not one transaction across the two, and `ExternalAuth::status` is still asked once per external provider. A store or lookup error fails the call. `CredentialStore::get_many` returns the present credentials keyed by slot (absent means none stored) and reads duplicate slots once; its default calls `get` per distinct slot with no atomicity promise, so custom stores keep working and may override it.

`Models::set_api_key(provider, key)` stores a nonblank user-entered key in the winning provider's slot; a provider without a key method fails with `Error::Auth`.

`CredentialSource`, `ProviderStatus`, `AuthState` and `AuthActions` are defined in `axo_ai::auth`; they, `AuthMethodInfo`, `KeyAuth`, `AuthMethod`, `ExternalAuth`, `ExternalStatus` and `login_auth` are re-exported from `axo_ai`.

### Catalog and refresh

Model metadata is data: new models and changed limits, prices, thinking levels and capability flags reach a running registry without an axo release. axo maps the feeds below and has no per-model rules; a model whose metadata is wrong is fixed with a `ModelsConfig` patch or upstream in models.dev.

- **Catalog (`models.dev` v2):** cached as `<cache_dir>/models.dev.v2.json`. A row becomes a model when it is a tool-calling `chat` model with a servable `api` entry: one keyed `messages` (`"anthropic-messages"`), `generate-content` (`"google-generative-ai"`), `responses` (`"openai-responses"`) or `chat-completions` (`"openai-completions"`), whatever SDK package it names, at a `base_url` that resolves (env templates such as `${AZURE_RESOURCE_NAME}` resolve like [config values](#config-values); entries that do not are skipped). The row's `recommended_api` entry is used when servable; otherwise the first servable entry in the order `messages`, `generate-content`, `responses`, `chat-completions` (a model's native wire before the OpenAI-compatible shim). Entries naming a package that is not the wire its key names, or that needs auth axo lacks, are never servable: `gitlab-ai-provider`, `watsonx-ai-provider`, `@jerome-benoit/sap-ai-provider-v2` (their own API paths and auth), `@ai-sdk/google-vertex` and `@ai-sdk/google-vertex/anthropic` (Google Cloud credentials), `@ai-sdk/azure` (an `api-key` header rather than a bearer key) and `@ai-sdk/amazon-bedrock/mantle` (AWS credentials). Only providers that contribute a model are listed, with their `env` variables. Mapped fields: name, the smaller of the `context` and `input` limits, `output` as `maxTokens`, image input, `reasoning`, prices (the 5-minute cache-write price when several TTLs are listed, and context-size overrides as `cost.tiers`).
- **Thinking levels:** levels follow the row's `reasoning.effort` list; a level it does not list is unsupported. Off maps to `"none"` when listed, stays available when the row has a `toggle` or `budget`, and is unsupported otherwise. Anthropic Messages rows with efforts and no `budget` use adaptive thinking (`forceAdaptiveThinking`); with a `budget` they keep budget thinking and the default levels.
- **Anthropic Messages capabilities:** `temperature: false` sets `supportsTemperature: false`; system and effort updates set `supportsMidConvoSystemMessages` and `supportsMidConvoEffort`, and tool updates listing add, remove and replace set `supportsMidConvoToolChanges`. The same flags are not mapped for Chat Completions rows; set them with `compat` where wanted.
- **Anthropic tool names:** names pass through unchanged, without prefixing, hashing long names or reverse lookup. Providers needing translation must handle both directions (for example with a provider stream); request rewriting alone cannot translate replies. Native tool changes use a deferred placeholder whose name avoids real tool names in the transcript.
- **OpenAI Responses rows:** a row flagged `supportsMidConvoSystemMessages` sends the prompt as a leading input item (`developer` for reasoning models unless `supportsDeveloperRole` is false, `system` otherwise) and later prompt changes as further items, instead of top-level `instructions`. First-party `openai` rows set the flag; host-registered rows (for example Codex) set it themselves.
- **OpenAI Responses WebSocket:** a nonempty `session_id` and `compat.websocket: true` enable sockets even with prompt caching off. First-party `openai` Responses rows enable them. Set `providers.<id>.compat.websocket` to override the catalog default. Registered providers (such as Codex) supply their own static and listed rows. `Models` resolves the published row by provider and ID, so neither a catalog override nor editing a returned copy changes those rows. To disable sockets, control both lists or omit the session ID (also losing default affinity). Direct adapter callers can change the flag on the model they pass.
  - **Reuse:** the adapter keys connections by session, rewritten URL and headers, including credentials. A concurrent request for a busy key gets a one-shot connection. Idle sockets expire after five minutes or at age 45 minutes, checked on the next request.
  - **Continuation:** `response.create` omits the HTTP fields `stream`, `stream_options` and `background`. If the input extends the previous input plus the replayed response, and every body field except `input`, `previous_response_id` and `max_output_tokens` matches, axo sends just the new items and `previous_response_id`. Otherwise it sends the full input. A `previous_response_not_found` on a continuation resends the full input once.
  - **Recovery:** a stale connection and `websocket_connection_limit_reached` share one reconnect. A failed upgrade (including the 15-second connect timeout) or broken socket before the first event falls back to HTTP and marks that key HTTP-only for the adapter's lifetime. A mid-response disconnect also marks the key but fails the request without replay. Cancellation and read idle timeout end the request without fallback. Zero idle timeout disables the read guard; writes are cancellable but not idle-timed.
- **Raw-text tool input:** OpenAI Responses models with `supportsCustomTools` send tools that declare `ToolSpec::raw_input` as unconstrained custom tools. This flag defaults to true for provider `openai` and false elsewhere. The transcript still stores the input as a string property in the usual tool arguments object. Other models receive the tool's JSON schema and use ordinary function calls.
- **Subscription providers:** axo has none built in. Providers that sign in to a subscription (for example ChatGPT Codex or a Claude subscription) are registered by the host with `Models::register`, using `transport`, `list_models` and `usage` for their wire differences and account limits (see [Runtime providers, login, and reload](#runtime-providers-login-and-reload)).
- **Loading:** `Models::load` reads the catalog cache and the [runtime model list](#runtime-providers-login-and-reload) cache. When the catalog cache is missing it fetches the catalog once before building; a failure logs a warning and loads without the catalog.
- **Refresh:** `Models::refresh()` fetches the catalog, re-runs discovery and rebuilds in place, then re-lists runtime providers that list their models; registrations are kept. A catalog that fails to download or parse, or contains no usable model, returns `Err`, is not cached, and leaves the previous catalog in place; a failed discovery request or listing only logs and keeps the previous models. With a cache directory, a timer runs it every `refreshInterval` seconds, first when the cached catalog reaches that age (at once if it is older). Hosts call `refresh` to fetch on demand.

### Runtime providers, login, and reload

One `Models` serves the host's lifetime; registrations and open sessions survive configuration changes.

- **Registration:** `Models::register(owner, Provider { id, name, models, auth, rewrite, transport, stream, list_models, usage })` adds a provider and its models. The `owner: &str` is a non-empty, stable, host-assigned contributor identity used to select the credential slot described above. The provider id must be non-empty without `/`; every model must name that provider, have a unique id, omit a `standard` service-tier multiplier, and use only positive finite multipliers for other tiers. `auth` holds at most one [sign-in method](#models-axo_aimodelsconfig--credentials) of each kind, never a login together with an external method, and no empty environment variable name. Violations return `Error::Config` (`provider {id}: more than one {key|login|external} sign-in method`, `provider {id}: a login and an external sign-in cannot be combined`, `provider {id}: empty environment variable name`). A second registration of the same id replaces the first. While registered, a provider fully replaces a loaded provider of that id: the loaded models, environment variables, `ModelsConfig` key, headers and overrides are unused. `Models::unregister(id)` removes the registration (returning whether one existed), and a loaded provider of that id is visible again.
- **Provider layers:** `Models::provider_layer()` returns a new, empty `ProviderLayer` that the caller owns; `Models` keeps no handle to it. For each provider id the newest layer containing it wins, then the `Models::register` registration, then the loaded catalog; there is no other priority. `ProviderLayer::replace(entries: Vec<(String, Provider, Option<String>)>)` takes `(owner, provider, unavailable)` entries. It validates each entry with the registration rules above, including a non-empty credential owner, and rejects repeated provider ids before swapping the layer's whole contents at once. On `Err` the previous contents stay, and an empty list removes the layer's providers. `register`, `unregister`, and `reload` keep working underneath a layer: a hidden registration changes in place and reappears exactly when the layer stops claiming its id. Dropping the layer removes only its providers. `ProviderLayer::hidden(id)` reports what a layer's provider hides as a `ProviderOrigin` (`Layer`, `Registered`, or `Loaded`). The [extension bridge](extending.md#4-bun-extensions-axo-extensions) is the layer's in-tree user.
- **Unavailable providers:** an entry with `Some(reason)`, or one later marked by `ProviderLayer::set_unavailable(id, Some(reason))`, keeps its id reserved: its models remain visible in reads, and `Models::providers` keeps its metadata, but `Models::login`, `Models::auth`, and every request fail with `Error::ProviderUnavailable { provider, reason }` (display `provider {provider}: {reason}`) before any key or credential lookup and before a wire request is built; `Models::status` still inspects. `set_unavailable(id, None)` makes it runnable again without rebuilding the model list. A stream that fails this way ends with an `AssistantEvent::Error` whose message carries `ProviderFailure { code: Some("provider_unavailable"), should_retry: Some(false), .. }` (`Error::provider_failure`), so neither turn nor summary retries repeat it, whatever its text says.
- **Model policy layers:** `Models::policy_layer(origin)` returns a new `ModelPolicyLayer` that the caller owns and that admits everything until `ModelPolicyLayer::replace(ModelRules { allow, block, providers })` sets its rules. `origin` is a human-readable name for the layer's owner (for example `extension lab`) that appears in errors and listings. Every pattern is a `ModelPattern`, in JSON `{ "literal": "..." }` or `{ "regex": "..." }`; there is no glob or prefix syntax and `*` is an ordinary character. A global literal is exact: `provider` names the whole provider and `provider/model` (split at the first `/`, both halves nonempty) names one selector. A global regex searches the full `provider/model` selector and is unanchored unless it anchors itself (`^p/gpt-` matches `p/gpt-5` and any future `p/gpt-` ID; `.*` matches every selector). Optional per-provider `providers` maps a provider ID to `ProviderRules { allow, block }`, whose patterns match only that provider's bare model IDs (a literal is one exact ID, slashes allowed; a regex searches the ID) without affecting other providers. In JSON, `ModelRules` is `{ "allow": [..], "block": [..], "providers": { "<provider>": { "allow": [..], "block": [..] } } }`, all optional, unknown fields rejected. A model passes a layer when no global or per-provider `block` matches and each present `allow` list (global and provider-specific) independently matches: an absent `allow` restricts nothing, an empty one admits nothing. A model is usable only when every layer of the view admits it, so layers intersect and none can re-admit what another blocks. `replace` compiles and checks the rules with `ModelRules::validate` (`Error::Config` on an empty or malformed literal, an empty or invalid regex or one exceeding the 1 MiB compiled size limit, or an invalid provider key) before swapping them; on `Err` the previous rules stay, and rules equal to the current ones change nothing (no generation bump). Dropping the layer removes its rules. `ModelRules::compile()` returns the same evaluation as an opaque `ModelFilter` whose `admits(provider, id)` answers for one layer alone (a host can compile a single draft pattern this way to preview what it matches). `Models::snapshot()` returns `ModelsSnapshot { admitted, blocked }`, both lists from one published state. Layers on the base `Models` apply to the base and every scoped view; a layer on a [scoped view](#runtime-providers-login-and-reload) applies to that view only.
  - **What a block hides:** blocked models leave `Models::all`, `Models::find` and `Models::lookup`. `Models::blocked()` returns them as `BlockedModel { model, by }` sorted by provider and ID, with the origins of every layer that rejects the model, and `Models::blocked_by(provider, id)` returns those origins for one model (`None` when it is not blocked). Providers stay in `Models::providers` and `Models::providers_with_status`, and `ProviderInfo::blocked_by` lists the origins of layers that block the whole provider: a global `block` literal names exactly that provider, a global `allow` list has no regex and no literal whose provider half is that provider, or the provider's own rules have an explicitly empty `allow` list. Nothing else blocks a whole provider: a literal `*` or a regex `.*` hides every matching model but leaves the provider listed and discoverable, so models it lists later are still checked one by one. Sign-in, status and usage (`login`, `logout`, `set_api_key`, `status`, `usage`, `refresh_usage`) keep working for blocked providers.
  - **No network for blocked providers:** a provider blocked as a whole in a view is not listed through `ProviderModels` for that view, and one blocked in the base is skipped by auto-discovery, keeping its previous model IDs; a blocked provider also keeps its last runtime list. A slot shared by several views still lists when some view admits its provider. When replacement or removal changes a view’s published models, blocked rows or provider metadata, the affected view schedules eligible listing providers with no list yet. Background listings (including `relist`) require a current Tokio runtime; without one they are skipped.
- **Reads:** `Models::find(selector)` returns an owned `Model`, and `Models::lookup(provider, id) -> Option<Arc<Model>>` returns a shared definition. `Models::all()` returns an `Arc<[Arc<Model>]>` snapshot: loaded models of providers that are not replaced, then the winning registered or layered providers' models in provider-id order. All three include reserved but unavailable winners and exclude models a [policy layer](#runtime-providers-login-and-reload) blocks. `Model::cost` is `Option<Cost>` (`None` when the price is unknown, distinct from `Some` with `$0`), and `Usage::cost` is `Option<UsageCost>`.
- **Change notifications:** `Models::subscribe() -> tokio::sync::watch::Receiver<u64>` returns a cloneable generation counter that increments whenever `all()`, `blocked()` or `providers()` actually changes (from `reload`, `refresh`, timer refreshes, runtime model listings, `register`/`unregister`, `ProviderLayer`, `ModelPolicyLayer`, or `logout`). An unchanged refresh does not bump the counter.
- **Scoped views:** `Models::scoped() -> Models` returns a lightweight view backed by the same catalog, refresh timer, and `CredentialStore`, with its own `register`/`unregister`, `provider_layer()`, `subscribe()`, and `Streamer` resolution. Providers added to a scope sit above base providers for callers using that view (such as sessions configured with `SessionOptions::models`) without affecting the base registry or sibling scopes. Base catalog changes propagate to live scopes and wake their subscribers when their effective view changes. Dropping a scoped `Models` does not stop the base refresh timer.
- **Requests:** Each request looks up the model by provider and ID and uses the current registry definition and winning provider, resolving credentials for that request and using that provider's rewrite hook. Registry changes do not affect a request already underway. If a policy layer blocks the model, the request ends without sending anything with `axo_ai::Error::ModelBlocked { provider, model, by }` (display `Model <provider>/<id> is blocked by <origins>`), whose `ProviderFailure` has `code: Some("model_blocked")` and `should_retry: Some(false)`, so no retry repeats it. If the model is otherwise no longer in the registry, the request ends with `Unknown model: <provider>/<id>` without sending anything.
- **Open sessions:** before each request a session compares the registry's definition of its model with the one it last applied. When a reload or refresh changed it, the session adopts it for that request (limits, prices, thinking levels and capabilities), clamping and journaling its thinking level if needed; no `model_change` is written. An `ActiveModel` the host set with `Session::set_model` stays in effect until the registry's definition changes; a model the registry no longer has, including one a policy layer now blocks, stays selected, and its requests fail as above until the layer admits it again or the session switches models. A blocked recording can reopen. A missing recording reopens on the next [model source](#model-selectors), with a session diagnostic naming both models.
- **Reload:** `Models::reload(config, extended_context)` rebuilds the loaded catalog in place from the catalog already in memory (read at load or fetched by the last successful refresh) without reading the cache or fetching them, re-running model discovery, so hosts call it after `models.jsonc` or a stored key changes. It restarts the refresh timer with the new `refreshInterval`. Registrations are kept; on `Err` (for example a custom model without `api`) nothing changes. Reloads and refreshes run one at a time.
- **Login & logout:** `Models::login(provider, interaction)` runs the provider's `ProviderLogin::login` and stores the returned `Credential` in the slot of the provider origin selected at the start of login; drop the future to cancel. Before storing, axo checks the result: an OAuth credential needs a non-empty access token (else `Error::LoginRequired`), an API key needs a key method (else `Error::Auth`), and `ProviderLogin::auth` must accept it; refresh results get the same check. With an external method instead, `Models::login` calls `ExternalAuth::login(interaction)`, which signs in wherever the provider keeps its credential. An unknown provider returns `Error::Config`; one with neither method returns `Error::Auth`. `Models::logout(provider)` signs out: it passes a stored OAuth credential to `ProviderLogin::logout` so the provider can revoke it (a failure is logged and ignored), removes the stored credential from the winning origin's slot, calls `ExternalAuth::logout` when the external method reports `signed_in` and `can_logout`, and drops the slot's runtime model list, so the provider shows its static models until relisting resolves auth again. When `ExternalAuth::logout` fails, `Models::logout` returns its error and the provider is listed again with whatever credential remains (the external one may still be live). It succeeds when there is nothing to remove and fails with `Error::Config` for an unknown provider. Environment and `models.jsonc` keys are untouched; `Models::status` reports what still applies. `ProviderLogin::refresh` receives the whole expiring credential and returns its replacement. The host implements `LoginInteraction` to render each request: `open_url` and `device_code` (`DeviceCode`) return once shown, `prompt` (`LoginPrompt`, with `secret` for masked input) and `select` (`LoginSelect` of `LoginOption`s) return the answer, and `progress` shows a status line. `LoginSelect::default` names an option the host may pick without asking, and `DeviceCode::open_browser_on_confirm` and `DeviceCode::copy_code_on_confirm` (both default true) say whether to offer opening the URL and copying the code; a host may ignore all three. A login may drop a pending `prompt` when the answer is no longer needed; a `prompt` that can collect no input at all (no interactive input, or end of input) returns `Error::InputUnavailable` so the login keeps waiting on its other channels, while any other error cancels it.
- **External sign-in:** an `ExternalAuth` implements `status()`, a local check returning `ExternalStatus { signed_in, label, can_login, can_logout }` (it must not touch the network or run a command, and says nothing about whether a server would accept the credential; `label` names where the credential lives, for display), and `resolve()`, the auth for one request (it may refresh; `Ok(None)` means signed out; a provider that performs its own requests through `Provider::stream` returns `ModelAuth::default()`). `login(interaction)` and `logout()` are optional: the defaults fail with `Error::Auth`, and `Models::login` dispatches directly, so hosts should check `actions.login` first. Only external logout is gated by `signed_in` and `can_logout`.
- **Credential metadata:** a login or external method may pass non-secret strings to the provider's own hooks as `ModelAuth::credential_metadata`, for example fields of the stored credential's extras that its `ProviderLogin::auth` copies out (an `auth` that rejects a credential, say because such a field is not a string, fails the request, and a login or refresh result it rejects is never stored). axo passes them to model listing and usage in `ModelAuth::credential_metadata` and to each transport attempt as `RequestContext::credential_metadata`. API keys (stored, configured or from the environment) contribute no metadata. The map serializes as `credentialMetadata` when nonempty. axo does not put it in the wire request, pass it to rewrites, or include it in debug output. The provider decides whether to use it.
- **Request rewrite:** a registered provider's `RequestRewrite::rewrite(model, request)` receives the `ProviderRequest` (`url`, `headers`, JSON `body`) each adapter built and returns its replacement. Responses rewrites the `ws://` or `wss://` request before looking up the connection, even for keys marked HTTP-only. HTTP fallback rewrites the original HTTP request separately. HTTP retries reuse the result. An `Err` ends the stream with an `AssistantEvent::Error` carrying its message and prevents that send; an `Error::ProviderUnavailable` also carries the non-retryable `provider_unavailable` failure above. Cancellation drops a pending rewrite. Neither cancellation nor failure undoes an earlier socket attempt. Model discovery requests are not rewritten. The rewritten request is not journaled.
- **Transport:** a provider's `ProviderTransport::send(model, request, context)` sends each HTTP attempt (including fallback, never upgrades) instead of axo's HTTP client and returns a `ProviderResponse { status, headers, body }`. It runs after `rewrite` and receives the request axo built (and the rewrite returned) plus a `RequestContext { session_id, thinking, attempt, credential_metadata }`; it may change the request, call other endpoints first, or synthesize the response. `thinking` is the provider-neutral `ThinkingLevel` clamped to the model's supported levels. It is stable across retries and describes the selection before wire translation or rewrite, not necessarily what the request body encodes. axo owns retries: it treats the response exactly as one from its own client, so a retryable status is retried as the next `attempt` (0 first) with the usual backoff, another error status becomes the failure, and a success body is decoded as the model's wire. An `Error::Http` connect failure is retried like one from axo's client; neither sender retries a timeout, request error or other send error at the transport level, since the server may already be running inference (turn retry still applies). An extension transport cannot signal a connect failure today, so its send errors are never retried at this level. Other errors and failures while reading the response body are not retried at the transport level. They end the stream with an `AssistantEvent::Error` carrying its message (with the `provider_unavailable` failure for `Error::ProviderUnavailable`). Cancelling drops the pending `send` future or the body stream, which cancels the attempt.
- **Provider stream:** a provider's `ProviderStream::stream(model, transcript, ProviderStreamRequest { options, auth }, cancel)` performs the whole exchange and returns `AssistantEvent`s, for every model the provider has, whatever `api` the model names. axo still looks the model up, resolves the credential and adapts the transcript for the model (`transform_messages`), but it builds no request: `rewrite`, `transport`, HTTP-level retries, the idle guard and `ProviderUsage::observe` do not run, and registration rejects a `stream` together with `rewrite` or `transport`. A model with `api: "provider-encoded"` has no other route: registration and dynamic listing both reject such rows without a `stream`, and tool-call ids reach it unchanged.
  axo checks the events instead of trusting them. `Start` comes first (a lone terminal `Error` is a valid setup failure), each block event names a block of its kind opened at the next index, `Done` carries `Stop`, `Length` or `ToolUse` and `Error` carries `Error` or `Aborted`, and the terminal reason equals its message's `stop_reason`. axo overwrites `api`, `provider` and `model` on `Start` and on the terminal message with the registry's. A broken order ends the reply with `Provider stream protocol error: ...` (not retried); a stream that ends without a terminal event ends it with `Provider stream ended without a terminal event` (retried like any transient failure); cancelling ends it as `Aborted`. Each of these keeps the partial message and drops the provider's stream, which is how the provider learns to stop. Nothing after the terminal event is read.
  The provider reports a failure as a terminal `Error` whose message has `failure: ProviderFailure { status, code, retry_after_ms, should_retry }` filled, so turn retry and overflow recovery can classify it. It applies `SimpleStreamOptions::idle_timeout` itself, for which `axo_ai::idle_events(model, stream, timeout)` ends a silent stream with a retryable timeout error (extension streams get it from the bridge). A terminal `Error` that arrives without content, such as that timeout, is given the content streamed before it. `axo_ai::error_event(model, error)` builds the terminal event of a stream that fails before producing anything. A provider-encoded model declares `Model::tool_changes` for [tool-list capabilities](#tool-list-capabilities), its `serviceTiers` for the tiers it accepts, and `promptCache` for cache tracking and warming; opaque reasoning it needs back goes in `ReasoningReplay::ProviderOwned`, which axo stores and returns only to the same provider, API and model.
- **Runtime model lists:** a provider with `list_models` supplies its models through `ProviderModels::list(ModelsRequest { auth, catalog, extended_context })`: `auth` is `None` on `NoApiKey` or `LoginRequired`; successful resolution supplies `Some` even for empty auth (no methods or an optional key), `catalog` every model the models.dev catalog maps before `models.jsonc` and context caps, and `extended_context` the host's window choice, which the provider applies itself (axo never caps or patches registered models). Until the first successful listing, and after logout, `Provider::models` stands in. axo lists when the provider is registered or layered and has no list yet, after a successful `Models::login` or `Models::set_api_key`, after `Models::logout` (which first drops the list and shows the static models, then resolves auth again, including any remaining credentials), on every `Models::refresh` and timer refresh (all winning listing providers of the registry and its scopes, concurrently), on a `Models::reload` that changes `extended_context`, and whenever the host or an extension calls `Models::relist(provider)`. `relist` is for a provider whose models depend on state axo cannot see, such as an account changed outside axo: it lists that one provider in the background, a failed listing keeps the previous list, a provider that does not list is left alone, and an unknown provider fails with `Error::Config`. Listing runs only for an available winner. Lists are kept per [credential slot](#models-axo_aimodelsconfig--credentials), since they belong to the credential's principal, and cached in `<cache_dir>/provider-models.json` (no file without a cache directory), so a restart shows the last list without calling the provider. `Model::provider_options` (`providerOptions` in JSON, omitted when absent) persists optional, provider-owned wire options with the row. It is descriptor data, not a place for credentials or account metadata, and is not forwarded automatically. An `Err` from `list`, or a list that fails registration validation (a model naming another provider, a duplicate id, an invalid service tier), logs a warning and keeps the previous list.
- **Account usage:** a provider with `usage` reports its account's limits through `ProviderUsage` (reflected as `ProviderInfo::usage`). `fetch(auth)` asks the provider (for example a subscription's usage endpoint) and returns an `AccountUsage { plan, account, limits, fetched_at, observed_at }`; each `UsageLimit { id, label, used, remaining, resets_at, window_ms, model, spend }` reports the data the provider supplies: `used` is a fraction (above 1 is overage), `remaining` is a count of units left and does not imply a known capacity, times in milliseconds since the epoch. `observe(status, headers)` reads limits from final HTTP responses (even errors) and fresh WebSocket upgrades (101) handed to the decoder after the first event, even if decoding fails. Reused sockets, refused or discarded upgrades and provider-owned streams do not trigger it. Only nonempty limits update `observed_at`. axo keeps one report per credential slot: `Models::refresh_usage(provider)` fetches unless that slot was fetched in the last five minutes (failures count, so a throttled endpoint is not hammered) and replaces the report; observed limits replace limits of the same `id` and append the rest. `Models::usage(provider)` returns the report without contacting anyone, `None` for a provider without `usage` or with nothing known yet; `refresh_usage` returns `Ok(None)` for missing required credentials, can fetch with empty resolved auth and returns `Err` on a failed fetch, keeping the previous report. `Models::subscribe_usage()` bumps whenever a report changes. `login`, `set_api_key` and `logout` forget the slot's report. Requests a host sends outside `Models` (its own HTTP) are not observed. Extension providers do not report usage yet.

### Tool-list capabilities

`Model::tool_support() -> TranscriptToolSupport` is the shared adapter and session capability check for changing tools after the first request without losing the cached prefix. `TranscriptToolSupport` is exported from `axo_ai`: `None` means a current top-level list only; `Additions` permits later additions; `Changes` also permits removal and redefinition.

| API | Compat requirements | Support |
| :--- | :--- | :--- |
| `anthropic-messages` | `supportsMidConvoSystemMessages` and `supportsMidConvoToolChanges` | `Changes` |
| `openai-responses` | `supportsMidConvoSystemMessages` and `supportsAdditionalTools` | `Changes` |
| `openai-responses` | Otherwise, `supportsToolSearch` | `Additions` |
| `openai-completions` | `supportsMidConvoSystemMessages` and `supportsMidConvoToolAdditions` | `Additions` |
| `provider-encoded` | None: the model's `toolChanges` (`"none"`, `"additions"`, `"changes"`), absent meaning `"none"` | As declared |

An absent flag counts as false for this check; all other combinations return `None`. `toolChanges` on a model of any other API is rejected at registration. Sessions use this capability to promote a deferred tool after its documentation is read. Without promotion, calling or mounting deferred tools leaves the system prompt and declared tool list unchanged while a dispatcher is already present; see [Deferred and hidden tools](prompts-and-context.md#deferred-and-hidden-tools).

## Config values

Three kinds of value are resolved by `axo_ai::resolve_config_value` instead of being used as written: `apiKey` and `headers` values in the `ModelsConfig` (on providers, models, and `modelOverrides`), and `defaultModel` in settings.

| Form | Result |
| :--- | :--- |
| Leading `!` | Rejected with a config error; axo never executes command config values |
| `$NAME` / `${NAME}` | Replaced by the environment variable; can appear anywhere in the value (`"Bearer $TOKEN"`) |
| `$$` / `$!` | A literal `$` / `!` (start a literal value that begins with `!` with `$!`) |
| anything else | Used as written |

```json
{
  "providers": {
    "zebes": {
      "api": "openai-completions",
      "baseUrl": "http://zebes:8080/v1",
      "apiKey": "$ZEBES_API_KEY",
      "headers": { "X-Team": "$ZEBES_TEAM" }
    }
  }
}
```

- **When:** `apiKey` and `headers` resolve when a request needs them, and also while `Models::load` discovers a provider's models. `defaultModel` resolves through `EffectiveConfig::default_model` only when a session create or open falls back to it (no `SessionOptions::model`, recorded model, or root agent model); `Axo::schemes` never resolves it.
- **No command cache:** config-value resolution performs environment expansion only and caches no command results.
- **Failures:** a leading `!`, or an unset or empty environment variable, is a config error.
- **Host-resolved values:** if a host obtains configuration by executing code, it must do so itself before handing the resulting values to axo.
