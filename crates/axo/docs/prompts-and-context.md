# Prompts, Context Files, Skills & Agents

`axo` represents the system prompt and tool set as `SystemMessage` entries inside the transcript (`crates/axo/src/context/prompt.rs`). Replaying the transcript reconstructs the exact prompt and tool definitions at any point in a session, and mid-session updates emit a diff `SystemMessage` containing only changed sections (`Some(rendered)`) or removed sections (`None`).

Hosts inspect this without rebuilding or I/O through `Session::inspect_prompt`: `latest_built` is the local builder's latest sections, possibly awaiting recording; `recorded` replays sections from the selected transcript. Neither claims to be the exact provider-wire request. `Session::context_files` separately reports startup loader inventory and nested blocks remaining in projected tool results; section overrides can hide loaded startup files. `Session::file_ledger` exposes recorded full-file hashes, not fresh disk reads.

Provider requests use `Transcript::new` with the system prompt and tool declarations already carried by `Message::System` entries. Construction removes failed or aborted assistant turns and their tool results from the request; the persisted session history retains them.

Start-time diagnostics for context files, skills, agent and mode definitions, tool allowlists, schemes and bundled docs, prompt overrides, host sections, and reserved or hidden command names remain available to the host through `session.diagnostics()` (`&[Diagnostic]`) and are still logged as warnings. Runtime `NestedContext` read errors are only logged, not retained in this startup snapshot.

## System Prompt Sections

`build_sections` produces an `IndexMap<String, String>` where each non-empty body is wrapped in `<name>\n{body}\n</name>` in this exact order:

| # | Section | Source |
| :--- | :--- | :--- |
| 1 | `delegation` | Children only: fixed bundled `crates/axo/prompts/DELEGATION.md`; always first, not overridable or removable |
| 2 | `system` | `SYSTEM` override, else bundled `crates/axo/prompts/SYSTEM.md` |
| 3 | `agent` | Trimmed, non-empty body of the root persona or the child's resolved spec; omitted when there is none |
| 4 | `docs` | `"<name>'s documentation, including how to extend it: <name>://README.md"` (`name` defaults to `axo`; materialized from the bundled docs; only when the host set `AxoBuilder::cache_dir`); omitted when the session has no tools |
| 5 | `tools` | Deduplicated, trimmed `Tool::prompt_guidelines()` from the direct tools in the prompt shape, formatted as `- {rule}` bullets; deferred-tool promotions do not add guidelines here |
| 6 | `schemes` | URL path guidance and one bullet per scheme's non-empty prompt documentation; omitted when the session has no tools |
| 7 | `work` | `WORK` override (no bundled default; omitted unless provided) |
| 8 | `prose` | `PROSE` override, else bundled `crates/axo/prompts/PROSE.md` |
| 9 | `project_context` | `<project_instructions path="…">\n{content}\n</project_instructions>` blocks joined by `\n\n` |
| 10 | `skills` | Skill catalog with `skill://<name>` locations when `read` or `bash` is active and at least one skill has `disable_model_invocation == false` |
| 11 | `team` | Team members only: fixed identity, charter, member brief, ordered roster and messaging guidance |
| 12 | `cwd` | `sources.cwd.display()` |
| 13 | `dev_shell` | Trimmed `Resolved::prompt_note` from the active `ExecEnv` (`"Commands run inside the Nix dev shell of {dir}; its tools are already on PATH."`). Direnv and host environments add no note |
| 14 | `date` | Local date formatted as `%Y-%m-%d`, refreshed when a prompt runs on a new day |
| 15 | `<host sections>` | Entries from `SessionOptions::host.sections`, as later changed by `Session::set_section` (one section) or `Session::set_sections` (the whole set), followed by the sections of keyed `SessionOptions::layers`, as later replaced by `Session::set_layer`: `Some(body)` inserts or replaces in place, `None` removes the section, so a layer entry can override or remove a host section. Children inherit the parent's live host and layer sections joined at spawn |

The fixed child sections are inserted after overrides: `delegation` first, and `team` immediately before `cwd` (at the end if `cwd` is absent). An agent's section switches cannot remove them.

### Bundled documentation (`docs`)

The URLs below use the default harness name, `axo`. `AxoBuilder::name` renames the docs scheme to `<name>://` and names the harness in the `docs` section's text; the section key stays `docs`. Materialization rewrites literal `axo://` URLs in bundled documentation; crate names stay `axo`. Only the bundled `SYSTEM` and `SUMMARY` prompts expand their `{name}` placeholders; host overrides are used verbatim.

When the host sets `AxoBuilder::cache_dir`, constructing a session's schemes (including through `Axo::schemes` for a closed session) materializes the bundled index and its guides into `<cache_dir>/docs/`, updating files on disk only when their contents differ. Child sessions reuse their parent's docs availability instead of materializing again. The `docs` section points to `axo://README.md`, which resolves to the bundled entry point in that directory. If that directory cannot be written, scheme construction records a `Diagnostic` (retained by an open session, only logged by `Axo::schemes`) and omits both the `docs` section and the built-in `axo://` scheme. Prompt refreshes only render the already-loaded sources; they perform no filesystem I/O. Without a cache directory, axo writes nothing, omits the `docs` section without a diagnostic, and registers no `axo://` scheme.

### Built-in tool guidelines (`tools`)

Before agent allowlists and depth filtering, the built-in order is `read`, `write`, `edit`, `bash`, `grep`, `find`, `wait`, `kill`, `spawn`, `send`, followed by `ask` and `codemode` when enabled. `spawn` is withheld when the session's depth is at least `subagents.maxDepth` (roots have depth 0). Filtering it after the allowlist avoids an unknown-tool diagnostic for an inherited allowlist naming `spawn`. `kill` and `send` bypass agent allowlists, then presence is derived from the effective tools: `kill` exists when `bash`, `spawn`, or `codemode` remains (each can leave a background job); `send` exists when `spawn` remains or the session has a parent or teammates. Children with an output schema receive `yield` after the allowlist regardless of whether it names that tool. `call` is appended when deferred tools remain or the root has [mode tools reserved](#model-entry-and-results).

Only `read`, `write`, `edit`, `bash`, `grep`, and `codemode` define `prompt_guidelines()` in the built-in tool set:
- `read`: `"Use read for files and directories instead of cat, sed, nl or ls; path:5-16,960-973 reads ranges and a list of paths reads several. write over an existing file needs a read first; edit needs only oldText that matches the current file exactly once."` and `"Read small files whole; for large files, find the spot with grep and read only the ranges you need."`
- `write`: `"Use write only for new files or complete rewrites."`
- `edit`: `"When changing several places in one file, use one edit call with several entries in edits[]."` and `"When changing several files, send their edit calls together in one message instead of one file per turn."`
- `bash`: `"Use bash for pipelines, counts, git, jq, builds and tests; use the file tools for viewing and searching files."`, ``"Scope output with the command's own flags (`--quiet`, `--stat`, `-q`, `rg -l`/`-c`). Don't pipe build or test output into `head`/`tail`: the result keeps its head and tail and saves the full log."``, `"A background job's result arrives automatically as a message; never poll it with read, sleep or repeated commands. Call wait when you have nothing else to do until it finishes."` and `"List jobs with read proc:// and stop one with kill."` (see [Background Jobs](#background-jobs-cratesaxosrcjobsmodrs-cratesaxosrcjobscommandrs))
- `grep`: `"For several file types, use one brace glob (glob: '*.{rs,ts}') instead of several --include."`
- `codemode`: `"Prefer codemode when a step takes several tool calls whose raw results you don't need to read one by one: loops over files or items, edits across several files, independent calls run together with Promise.all, or large results you filter, count or summarize before printing. One script costs one turn and returns only what you print or return."`, `"Call tools directly for a single call, or when each result decides your next step."`

For filesystem targets, `read` refuses non-regular files other than directories, and `edit` refuses files whose contents are not valid UTF-8. `write` to an existing file requires that this session last saw the file's current contents through `read`, `write`, or `edit`; any `read`, ranged or outlined, records the whole file's hash, while `bash` output grants nothing. Writable `bash` / `run_command` executions record the filesystem mutations they observe as `ChangeSource::Observed` records (`ledger: None`), which never unlock `write` either. `edit` needs no earlier read: every `oldText` must match the current file exactly once. Both are `ExecutionMode::Sequential`, so a `read` issued earlier in the same batch finishes first.

`read` output: each text read is one block headed `<path> (<N> lines)` (with a selector, `<path>:<ranges> (<N> lines)`), followed by `N⇥text` rows (line number, tab, text; one trailing `\r` is not shown). A selector follows the path's last `:`: `N`, `N-`, `N-M`, `N+K` or `-N`, comma-joined, clamped to the file, sorted and merged; a literal path containing `:` that exists wins over the selector, and a suffix that does not parse as a selector is part of the path. One call reads up to 20 paths in argument order and shares one 2,000-line / 50 KB budget; a cut block ends with `[Showing lines a-b of N. Continue with <path>:<ranges>]` naming the unread ranges (`of N (50.0KB limit).` on a byte cut, `[Output limit reached before line N. Continue with …]` when no line fits, `[Line N is <size>, exceeds 50.0KB limit. …]` for one over-long line: both files and virtual URLs add the `lineBytes` request (below) for that line and, when requested lines follow it, a separate selector for those later lines, including disjoint ranges), and a path the budget cannot reach gets `[<path>: not read, output limit reached; read it in another call]`. With several paths, a failing path becomes a `<path>: <error>` block and the call fails only when every path does. A directory lists its entries one level deep (`<path>/ (<N> entries)`, directories ending in `/`, ignore files applied, at most 500, then `[N more entries; use find to search]`), with no ledger record. A file containing a NUL byte reads as `Binary file: <path> (N bytes)`; a selector on a directory, image or binary file is an error. Without a selector, `.rs`, `.ts`, `.tsx`, `.js`, `.mjs` and `.svelte` files (not `.d.ts`, `.d.js`, `.min.js`, `.min.ts`) of at least `read.outlineMinBytes` bytes (`ReadSettings::outline_min_bytes`) return a declaration outline: kept rows plus `… a-b` folds and an `[Outline: …]` footer naming selectors (`[Showing outline rows up to line L of N. …]` when the budget cuts the outline). `details.reads` lists one entry per text read or directory: `{ path, totalLines, lines: [[a, b], …], outline, truncated, notice }` with the ranges actually shown, or `{ path, directory: true, entries, notice }`; `details.files` holds the ledger records. `notice` is the block's bracketed footer exactly as shown, or `null`.

**Paging one long line.** A text file or virtual URL (a scheme URL that resolves to `Target::Virtual`, such as `proc://agent_N/result`) can hold one line larger than the 50 KB budget, which no selector can show. `lineBytes` pages that line by bytes: `read {"path":"proc://agent_1/result","lineBytes":{"line":1,"offset":0}}` (or with a file path). `path` must be one file or virtual URL, as a string or a one-element list, without a selector; in this mode the path or URL is taken literally, so a trailing `:N` is part of it. `line` is 1-based and `offset` a zero-based UTF-8 byte offset into the displayed line; both are required, no other fields are accepted, and a top-level `offset` is still rejected. Lines are split exactly as in ordinary reads, including the hidden trailing `\r`.

Each page is one `N⇥<slice>` row under a header naming the line and the byte range `[offset,end)`. The slice is cut at a character boundary so the row fits the direct 50 KB budget, and always makes progress. While more of the line remains, the page ends with a copyable JSON `read` request whose `offset` is `end`; follow it from page to page. An offset equal to the line's length returns an empty final page. Line 0, a line past the end, an offset past the line or inside a character are tool errors. Directories (`lineBytes applies to files`), images, and binary files (`lineBytes applies to text`) are rejected, and page reads never record a full-file read in the ledger, so they cannot authorize replacing the whole file via `write`. Each page renders the resource afresh rather than from a snapshot, so a resource that changes between calls (a running child's status, for example) can shift under the offsets.

A page read's `details.reads` entry keeps the usual fields, with `lines: [[N, N]]`, `lineBytes: { line, offset }`, and `nextOffset` only while more of the line remains; `truncated` means more of that line remains.

`grep` output: in `content` mode matches are grouped under each file's path, groups separated by a blank line: `N:line` for a match, `N-line` for context (`before`/`after` override `context` per side), `--` between separate windows, and `onlyMatching` prints only the matched text in `N:` rows; `files` mode lists paths and `count` mode lists `path:N` rows. `path` takes one entry or a list of up to 20: files or directories, a file with a line selector (`src/a.rs:10-80` or `src/a.rs:-60`), and `!glob` exclusions. Content mode keeps 10 matches per file when a directory or several paths are searched and 50 for a single file, stops at `limit` matches (default 100; files in the other modes) and truncates lines to 500 characters; output is capped at 50 KB. `find` lists matching paths up to its `limit` (default 1000) under the same byte cap. When a cap is reported or output is truncated, the text ends with one bracketed line (a limit reads `<limit> matches|files|results limit reached. Use limit=<2×limit> for more, or refine pattern`) after a blank line and `details` records it: `notice` (that line exactly), `matchLimitReached` (`grep`) or `resultLimitReached` (`find`) with the limit, `cappedFiles` (`grep`: the files that hit the per-file cap), `linesTruncated` (`grep`) and `truncation` (the byte cap). Otherwise there are no `details`.

`codemode` is present unless `codemode.enabled` is `false`, subject to session tool filtering. Agent `tools` allowlists may name `codemode` without producing an unknown-tool diagnostic when it is disabled. Its guidelines say when to prefer it; the [description and script contract below](#codemode) say how scripts work. See [Codemode settings](configuration.md#codemode).

### Deferred and hidden tools

Host tools may be direct (`HostTool::direct`), deferred (`HostTool::deferred`), or hidden (`HostTool::hidden`). Direct tools contribute declarations and guidelines to the initial prompt. Deferred tools remain callable, stay out of initial declarations, and are announced individually in `tool_catalog` notices. Hidden tools (`Exposure::Hidden`, default for external MCP servers) stay out of both initial declarations and per-tool `tool_catalog` notices, and never promote on `read("tool://<name>")`; they are discovered on demand via grouped `tool://<group>/` listings (set with `HostTool::with_group`) or `codemode` (`searchTools()` / `describeTool()`) and executed through `call` or `codemode`. Agent allowlists and mode `ToolLimits` filter all three exposures. A deferred or hidden name colliding with a direct tool is ignored with a diagnostic; among deferred/hidden duplicates, the later wins, with the diagnostic `deferred tool "<name>" from <winner> replaces the one from <loser>`.

The name `call` is always reserved for the dispatcher: host direct, deferred, or hidden tools with that name are ignored with diagnostic `host tool "call" is reserved for deferred tools; ignored`, even when no deferred or hidden tools or modes remain.

Before a request, changes in deferred names or schemas/descriptions are announced as a persisted, non-display `tool_catalog` custom message with `details.added`, `details.removed`, `details.updated`, and `details.fingerprints` (maps of announced tool names to SHA-256 content fingerprints). Reconciliation folds additions, removals, and updates from **all surviving catalog notices in projection order**, rather than using a latest-notice snapshot, then compares that announced set with the current catalog. It lists additions and updates with summaries and removed names, rather than changing the system prompt. Summaries use the first non-blank description line, remove control characters and stop at 200 characters; the announcement explicitly treats summaries as descriptions, not instructions.

The reserved, read-only `tool://` scheme lists the current deferred catalog (including tools already promoted to direct declarations), compact summaries of any grouped hidden tools (`tool://<group>/`), and any ungrouped hidden tools under `Hidden tools:`. An empty catalog reads `No deferred tools.`. `call` is declared whenever deferred tools exist, modes are available, or at least one `ToolGroupLoader` is registered and the session's allowlist and `ToolLimits` can permit lazily loaded tools. `read tool://<group>/` lists the tools belonging to `<group>` without queueing promotion; when `<group>` currently has no registered tools and the session's policy can permit lazy tools, `tool://` invokes registered `ToolGroupLoader` hooks on `Registrations::tool_group_loaders` so lazy providers (such as cold `axo-mcp` servers) can connect and populate the group in the same call (on child sessions, permitted factories for `<group>` are imported from the root session and persisted across park/revive; disallowed children never invoke loaders). `read tool://<name>` returns the full description, guidelines, compact (single-line) JSON Schema (capped at 32 KiB total), and a `call` example; an unknown name reports `No deferred tool named <name>; read tool:// to list them.`. Writes fail with `tool:// is read-only; run a deferred tool with call.`. Only the model's `read` tool requests promotion, and only for `Exposure::Deferred` tools after it successfully reads a named tool; reading `tool://` itself never promotes tools. Use `Session::tools` for a side-effect-free snapshot of registered tools.

Use `call {"tool":"name","args":{…}}`: `tool` is required and `args` is an optional object defaulting to `{}`. Routing resolves against the effective direct, deferred, and hidden tools, retaining the original call id while using the target name and arguments for execution and results (see [Implementing `axo_agent::Tool`](extending.md#implementing-axo_agenttool) for routing identity). A missing target fails with `Tool <name> not found`; `call` is not an allowlist bypass. Dispatch is one hop, not recursive.

Promotion happens at the next request boundary, in documentation-request order, without removing the tool from the deferred catalog. [`Model::tool_support()`](configuration.md#tool-list-capabilities) governs cache-preserving declarations: `TranscriptToolSupport::Changes` permits promotion; `TranscriptToolSupport::Additions` permits it except for `yield`; `TranscriptToolSupport::None` leaves tools callable only through the deferred surface unless already declared. Promotions append tool declarations, not deferred guidelines to the system prompt. Projection changes reconstruct promotions from replayed system declarations intersected with the current catalog. Unmounting a tool removes its promotion; on addition-only models that removal can require resending the tool list rather than preserving the cached prefix.

### Host section validation

Host section names in `SessionOptions::host.sections` and `SessionOptions::layers` must start with an ASCII lowercase letter (`a-z`) and contain only `a-z`, `0-9`, `_`, or `-`; `axo::valid_section_name` applies this rule. Names in both are validated once at session start; invalid names emit a `Diagnostic` and are skipped, while `Session::set_section`, `Session::set_sections` and `Session::set_layer` reject them with `Error::InvalidInput` (`set_layer` rejecting the whole layer). Overriding an existing section name updates its value at its original position in `IndexMap` rather than moving it to the end.

## Prompt Overrides (`EffectiveConfig::prompts`)

axo discovers no prompt-override files of its own (agent definition bodies are separate, below). The host supplies overrides through `ConfigSource` as `ConfigLayer::prompts`, keyed by a `PROMPT_NAMES` entry (`SYSTEM`, `WORK`, `PROSE`, `SUMMARY`, `COMPACTION`, `COMPACTION_UPDATE`, `COMPACTION_SPLIT_TURN`, `SIDE`), each a `PromptOverride { origin, text }`:
- `EffectiveConfig::resolve` trims every text and applies the user layer's overrides, then the project layer's when project access is `Read` or `Trust` and the user's `project.files.config` is `true`; the project wins per name. Under `Ignore`, or with `project.files.config: false`, the project layer is never requested.
- A key outside `PROMPT_NAMES` fails session start with `Error::Config` naming that override's `origin`.
- A missing key means no override. An unreadable prompt is the host's error to report from `ConfigSource`; axo never sees a file.
- Overrides are a snapshot: they are sampled once per `create_session` or `open_session` and held for the session's lifetime (later rebuilds of the system prompt, such as a date rollover or a dev-shell note change, reuse that snapshot). A fork inherits its parent's snapshot.

### System-prompt overrides

| Name | Section | Bundled default | Empty / whitespace-only override |
| :--- | :--- | :--- | :--- |
| `SYSTEM` | `system` | `crates/axo/prompts/SYSTEM.md` | Omitted from the prompt |
| `WORK` | `work` | None | Omitted from the prompt |
| `PROSE` | `prose` | `crates/axo/prompts/PROSE.md` | Omitted from the prompt |

### Summarizer prompts (`SummaryPrompts::load`)

Taken from the session's override snapshot when a session starts (`crates/axo/src/compaction/summary.rs`):

| Name | Bundled default | Used for |
| :--- | :--- | :--- |
| `SUMMARY` | `crates/axo/prompts/SUMMARY.md` | System prompt for separate summary requests; prepended to the checkpoint instructions in the user message appended to the live conversation |
| `COMPACTION` | `crates/axo/prompts/COMPACTION.md` | First compaction checkpoint |
| `COMPACTION_UPDATE` | `crates/axo/prompts/COMPACTION_UPDATE.md` | Subsequent compaction checkpoints updating a previous summary |
| `COMPACTION_SPLIT_TURN` | `crates/axo/prompts/COMPACTION_SPLIT_TURN.md` | Summarizing the prefix of a split turn |

### Side-request rules (`SIDE`)

| Name | Bundled default | Used for |
| :--- | :--- | :--- |
| `SIDE` | `crates/axo/prompts/SIDE.md` | The rules every side request (`Session::side`) carries: the system prompt in separate mode, and inside `<side-request>` in live mode |

axo also appends a fixed instruction carrying the JSON Schema to a request with `output`, and, on a schema mismatch, a fixed repair message; neither is overridable. See [Side requests](extending.md#side-requests).

If a summarizer or `SIDE` override is empty or whitespace-only, the session records a `Diagnostic` whose `origin` is `DiagnosticOrigin::Host` with the override's origin label (`"empty summary prompt ignored; using the bundled prompt"`, or `"empty side prompt ignored; using the bundled prompt"`) and keeps the bundled prompt. Diagnostics about files axo read (context files, skills, the docs directory) carry `DiagnosticOrigin::Path` instead; `origin` is `None` when the problem has no location.

## Context Files (`crates/axo/src/context/files.rs`)

### Startup discovery (`load_context_files`)

1. **User files:** `~/.agents/AGENTS.md` (when `home_agents_dir` is `true`), then the host's `UserConfig::context_files` in order. Missing files are skipped.
2. **Project walk:** When `project` is `true` (`project_access != ProjectAccess::Ignore`), `axo` walks every directory from `project_root(cwd)` (the git root, or `cwd` outside a repository) down to `cwd`.
3. **File selection & ordering (`context_file_names`):**
   - Keys in `settings.context_files` must be non-empty relative paths with only `Component::Normal` segments; absolute paths or paths containing `..` or `.` emit a `Diagnostic` and are skipped.
   - Enabled keys (`true`) are ordered in map order, except any key matching `<stem>.<tag>.md` is placed immediately after `<stem>.md` when `<stem>.md` is also enabled (multi-tag chains such as `A.x.y.md` → `A.x.md` → `A.md` stay adjacent recursively).
4. **Deduplication:** Files are deduplicated by canonical path (`fs::canonicalize`) and by identical content (SHA-256 of the BOM-stripped text), so symlinks or identical copies of `AGENTS.md` and `CLAUDE.md` load only once. UTF-8 BOMs are stripped.

### On-demand nested context files (`NestedContext`)

When project access is not `Ignore`, `settings.nested_context_files` is `true`, and the selected agent's `contextFiles` is not `false`, successful `read`, `write`, and `edit` calls, and successful foreground `bash` calls for the files their view units name (`axo::classify_bash`; relative paths after `cd`, `pushd` or `popd`, globs, variables, URLs and `/proc/` paths are skipped), invoke `NestedContext::attach(&path)` on `SessionTools::context`:
- For a touched path inside `project_root`, `NestedContext` checks every directory from `project_root` down to the file's parent directory.
- Any enabled context file whose canonical path and content are not already present in the startup `context_files` or in the active projection's tool results is appended to that tool result as `<project_instructions path="…">\n{content}\n</project_instructions>`.
- With `contextFiles: "nested"` (the child default), no startup files load; instead the home `AGENTS.md`, the host's user files, and the enabled names in the `project_root` directory itself are pre-marked as seen by path, so they never attach. Directories below the root, including those between the root and `cwd`, attach on first touch.
- `NestedContext::restore(&messages)` reconstructs the seen set from the startup files, the pre-marked paths, and the current projected messages on session open, branch navigation, compaction, and `/shake`. If a tool result carrying a nested context file is elided or compacted away, the next file access in that directory reattaches it.
- Read errors encountered by `NestedContext` at runtime are only logged; they do not appear in `Session::diagnostics`.

## Agent definitions

Hosts supply directories through `ConfigLayer::agent_roots`, not a settings key. At session start, axo scans trusted project roots first, then user roots, each in supplied order. Project roots require `ProjectAccess::Trust`; non-empty roots returned at `Read` are ignored with a warning. At `Ignore`, or with `project.files.config: false`, the project layer is not requested. No agent directory under `.agents/` is discovered implicitly.

Roots are walked recursively in sorted file-name order for `*.md`, following symlinks and respecting the same hidden-file and ignore rules as skills. Missing roots and files without a leading `---` YAML frontmatter block are skipped silently; an empty block is allowed. A canonical file reached twice is loaded once. For collisions between files and code, see [live definitions](extending.md#live-definitions).

### Frontmatter and body

```markdown
---
name: reviewer
description: Read-only code review.
model: "@bard:low"
tools: [read, grep, find]
contextFiles:
  CLAUDE.md: false
sections:
  prose: false
---
Review the code for correctness and report actionable findings.
```

| Key | Meaning |
| :--- | :--- |
| `name` | Defaults to the file stem when omitted or empty. Uses the skill name rule: non-empty, at most 64 characters, only lowercase ASCII letters, digits, and hyphens; no leading, trailing, or consecutive hyphens. Unlike skills, violations drop the definition |
| `description` | Optional listing text, default empty |
| `runAs` | `root`, `subagent`, or `any` (default); controls whether the definition can be a root persona, a spawned agent, or both. Root-only agents are omitted from the spawn listing, rejected as team members, and have no [`agent://`](#agent) summary |
| `hidden` | `true` omits the agent from the spawn tool's listing; nothing else changes. Reading its summary, spawning it by bare name or [`agent://<name>`](#agent) reference, and team membership still work. A known reference is not a permission either: spawning still applies `runAs`, the child's effective tools, the depth limit and spawn policy. Default `false` |
| `model` | A [model selector](configuration.md#model-selectors); root sessions consider it after the explicit session selector and recorded model, before `defaultModel`. Children use the [child model cascade](configuration.md#child-sessions-subagents--axosubagentsettings) |
| `tools` | Optional allowlist over built-in **and host** direct/deferred/hidden tools, as a list or comma-separated string (CSV entries are trimmed and empty entries dropped; lists are retained as supplied). Entries match exact names or `*` wildcards (zero or more characters, for example `mcp__docs__*`). Omitted keeps all tools; an empty list removes ordinary tools. Unknown literal tool names produce diagnostics when the agent is selected. Lifecycle tools `kill` and `send` are retained according to the presence rules above, and required `yield` and `call` are added after filtering. `ask` is removed unless listed, and listing it does not enable it when `ask_enabled` is false |
| `contextFiles` | `false` disables all home, user, project, and nested context files, including their name/file diagnostics. `"nested"` loads no startup files and attaches context files from directories below the project root on first touch; files in the root directory and home/user files never attach. A name-to-boolean map overrides `settings.contextFiles`, preserving existing key positions and appending new keys. Omitted or `true` keeps settings for roots and uses `subagents.contextFiles` for children |
| `sections` | Section-name-to-boolean map: `false` removes that section; `true` changes nothing. Names follow the [host section rule](#host-section-validation); invalid names are diagnosed and removed. Host sections (`SessionOptions::host.sections` / `Session::set_section`, inherited by children) can restore removed sections (appended after core sections rather than returning to their original position); children's fixed `delegation` and `team` sections cannot be removed |
| `output` | JSON Schema, compiled for validity at load. Invalid schemas drop the definition. For children, defines the result returned through `yield`; ignored for root sessions |
| `maxTurns` | Model requests per child run before the wrap-up turn; omitted uses `subagents.maxTurns` (default 50). Ignored for root sessions. The tool list stays unchanged; budget enforcement blocks calls through an internal hook, except `yield` |
| `bash` | `full` (default) or `readOnly`. `readOnly` runs every `bash` command of a root persona or child using this definition under the [read-only bash](#read-only-bash) filesystem restriction |
| `writes` | List of scheme URL prefixes and directory paths (relative to the session cwd or absolute) that `write` and `edit` may write under. Omitted adds no restriction; `[]` permits nothing. Applies to a root persona or child using this definition and becomes a ceiling for its descendants; see [Write scope](#write-scope) |

The trimmed body becomes the `agent` section, placed right after `system`; the `system` section keeps the configured or bundled `SYSTEM` either way, and an empty body omits `agent`. Like any core section, `sections: { agent: false }` removes it. Agent bodies are used verbatim, without harness-name substitution, and do not change `SYSTEM`, `WORK`, `PROSE`, or summarizer prompt overrides. The `agent` tag belongs to the protected wrapper set escaped in deliveries.

Unreadable files, malformed frontmatter, invalid names or schemas, a null `writes` or an empty `writes` entry, and collisions produce `Diagnostic` entries and skip the affected definition. Unknown frontmatter keys produce diagnostics but keep an otherwise valid definition; the compatibility keys `blocking`, `spawns`, and `thinkingLevel` are silently ignored. Programmatic specs receive the same name, section, schema, `writes`, and collision checks, and their bodies are trimmed. File diagnostics carry `DiagnosticOrigin::Path`; programmatic diagnostics name the agent in the message and carry the spec's `path` as their origin when it has one, else none.

### Root selection and catalog

`SessionOptions::agent: Option<String>` selects a root persona by name. `None` keeps the session's recorded agent (none for a new session); `Some` selects it, recording a change on reopen. A missing name or a team name returns `Error::AgentNotFound`; an explicit subagent-only selection returns `Error::AgentNotRoot`. The journal stores the name in `agent_change`, not a frozen spec: reopening resolves the current definition again. If the recorded persona is missing or now subagent-only, axo retains a diagnostic and records that the session runs without it.

`Session::agents()` returns the current agent and team catalog. The public types live in `axo::context::agents`; `AgentSpec` and `RunAs` are also re-exported from `axo`.

`AgentSpec::parse(default_name, markdown) -> (Option<AgentSpec>, Vec<Diagnostic>)` parses an agent definition from markdown text through the same parser as agent files, so hosts can `include_str!` bundled definitions and pass them through `Definitions::agents` or `Axo::catalog`. `default_name` is used only when frontmatter has no `name` key; an explicit empty `name` is invalid (agent files instead treat it as absent and use the file stem). A team definition (frontmatter `members`) returns `None` with only the diagnostic `team definitions load only from agent roots`, checked before any other key or name validation. Otherwise validation happens during the `parse` call: missing frontmatter (`missing YAML frontmatter`; agent files without frontmatter are skipped silently instead), malformed YAML, non-mapping frontmatter, mistyped fields, invalid names and invalid output schemas return `None` with diagnostics; unknown keys and invalid section names produce diagnostics but keep the spec, minus the bad sections. The spec has no `path`, and diagnostics have no origin. Only name collisions are left to loading; because file roots load before programmatic specs and the first name wins, a user or project agent file with the same name overrides a bundled definition.

Use `Axo::catalog` to preview [live definitions](extending.md#live-definitions) without creating a session.

### Child prompts

`Session::spawn` and the model's `spawn` tool select a catalog agent or a plain delegate, optionally adding `instructions`, narrowing `tools`, or overriding `model` and `output`. A plain delegate inherits the spawning persona's `tools` allowlist (from the selected persona for `Session::spawn`, or the effective persona for tool-initiated spawns), still bounded by the parent's available tools and inherited `ToolLimits` excluding `ask`, `yield`, `call`, and `enter_mode`, and does not copy the parent's agent body or transcript: its `system` section is the inherited `SYSTEM` override or bundled default, and with empty instructions it has no `agent` section. Supplied tool lists must be subsets of the parent's available tools excluding those four tools (and of the catalog agent's allowlist when `agent` is set). Named agents use their own allowlists over built-in and host tools. The child's own surface adds required `yield` and `call` under the normal rules; it does not inherit the parent's dispatcher or mode-entry tool.

A named agent with `runAs: root` fails spawning with `Error::AgentNotSubagent`. Team definitions referencing one are dropped with a root-only-member diagnostic.

Children share the parent's resolved configuration and prompt overrides, agent catalog, host tool factories, `tool_group_loaders`, host sections, schemes, tool policies (`ToolPolicy`), and spawn hooks. Spawning samples host tools and sections from the parent's live prompt shape; `ask` is always disabled. Live children keep their spawn-time snapshot for root layer edits, except that reading an allowed `tool://<group>/` lazily loads and imports that group's permitted tools from the root session (persisted across park/revive). Context files default to `"nested"` through `subagents.contextFiles`: no startup files, and files below the project root attach when a tool first touches their area. An agent can supply its own map, `"nested"`, or `false`.

The fixed `delegation` section tells the child to work autonomously without asking questions and to report its outcome, evidence, and hand-off needs to the parent. It is inserted first after all section overrides, cannot be replaced or removed, and is not a `PROMPT_NAMES` override. The resolved spec, including spawn-hook replacements and child defaults, is persisted in `SpawnLink::spec`; revival reuses it rather than looking up an edited agent definition. See [Spawning child sessions](extending.md#spawning-child-sessions).

### Spawning and returning results

`spawn` starts children in the background and returns their `agent_N` ids immediately, not their final answers. Its description lists defined agents under `Listed agents:` (`Listed agents: none.` when empty; `runAs: root` and `hidden` agents are left out), teams with their roster names, and available model roles. Prefer a defined agent or team; use an ad-hoc roster when none fits. Omit `agent` and `members` for a plain delegate. Leave the model unset unless there is a reason to change it.

| Parameter | Meaning |
| :--- | :--- |
| `name` | Single agents only: short one-word display name (lowercase letters, digits, and `-`) |
| `agent` | Optional catalog agent or team, as a bare name (`reviewer`) or an [`agent://<name>`](#agent) reference (`agent://reviewer`); mutually exclusive with `members`. Only one leading `agent://` is stripped (scheme matched case-insensitively, name verbatim); nested prefixes, other schemes, empty names, job ids and extra path segments fail the normal name lookup and never fall back to a plain delegate. No prior `read` is needed. The bare name is the selected catalog identity: spawn hooks receive it as the separate `agent` field (`SpawnContext::agent`), and job metadata and stored names keep it. Do not use `spec.name` as that identity, since a hook may replace the resolved spec with a different or empty name. The call's original arguments keep the selector as written |
| `instructions` | Single agents only: optional role or standing instructions (appended to the catalog agent's instructions when `agent` is also set) |
| `tools` | Single agents only: optional subset of the parent's tools (narrows the catalog agent's allowlist when `agent` is set) |
| `task` | Required, non-blank assignment for a single agent. For teams, shared goal given to every member (combined with per-member `member.task` / `tasks[name]` when both are set); never a copy of the parent's conversation |
| `tasks` | Teams only (useful for defined teams): object mapping roster names to their initial assignments. Every member needs a non-blank task from `task`, `member.task`, or `tasks[name]`; unknown names fail |
| `members` | Ad-hoc team only: ordered array of objects with required `name`, and optional `agent`, `instructions`, `tools`, `model`, `output`, and `task` |
| `context` | Optional background appended to each assignment as `\n\nContext:\n{context}` when non-blank |
| `model` | Single agents only: optional model selector, including `@role` and a thinking suffix; overrides the spec's model |
| `output` | Single agents only: optional JSON Schema overriding the agent's own result schema before spawn hooks run |

Keep working after spawning: each finished run's result arrives automatically, or through `wait` when there is nothing else to do. Read [`proc://agent_N`](#proc) for status, results and conversations; use [send](#send) for messages. `spawn` is `Replay::Safe`: recovery adopts every existing child for a repeated call id instead of creating duplicates.

A child with `output` must call `yield` to return its final result; a text answer alone is not a result. With an explicit `"type": "object"` schema, the tool arguments are the result object. Other schemas are wrapped in an object with required `result`, so a string schema takes `{"result":"answer"}` and returns the string itself. Accepted strings are delivered as raw text; other values use compact JSON.

Result reconstruction matches a successful `yield` result to its assistant call by call id. For `call {"tool":"yield","args":{…}}`, it extracts the inner `args` before applying the output schema, not the outer dispatcher arguments.

Arguments are validated before tool hooks or execution. Rejected calls report validation errors for the child to fix. A turn ending without a valid yield gets one `yield_nudge` per run; ending again without yielding reports an error rather than accepting the text. Three rejected yield calls fail the run. Failure reports include the last rejected attempt, or the last text answer when there was none. The internal turn-budget hook always permits `yield`, and its wrap-up notice asks output children to call it with their best final result. `yield` is `Replay::Safe`; its state resets for each run.

### Teams

A file with a `members` key defines a team instead of an agent. Its keys are `name`, `description`, and `members`; its body is the charter. Each member has a required `agent` name, an optional `as` alias, and an optional `brief`. The roster name is the alias when present, otherwise the agent name. Teams must have at least one member, every reference must name a non-root-only agent in the merged catalog (not a team), and roster names must be valid and unique; `parent`, `team`, `all`, `main`, and `board` are reserved. Invalid teams are diagnosed and dropped at merge time. Teams are listed by `Session::agents()` and can be spawned by name, but cannot run as root agents.

For a defined team, call `spawn` with `{"agent":"review-team","task":"check the change"}` (or `"agent":"agent://review-team"`) or supply `tasks` by roster name. For an ad-hoc team, use the flat `members` schema: `{"members":[{"name":"a","agent":"agent://reviewer","task":"check the API"},{"name":"b","instructions":"Check correctness.","task":"check behavior"}]}` (each member takes required `name` and optional `agent`, `instructions`, `tools`, `model`, `output`, and `task`, plus an optional shared top-level `task` combined with per-member `task` or `tasks[name]`). Member `agent` fields accept the same bare name or `agent://<name>` reference as single spawns; roster names, `tasks` keys and team-file `members[].agent` entries stay bare names. Each member gets its explicit task (combined with any shared `task` when both are set), plus any non-blank context. Team calls reject call-level `model` and `output`; put these in agent files or per-member `members[]` fields instead. Nested teams are not supported.

The result identifies a per-parent team id and each member's child row in roster order, with details shaped as `{"team":"team_1","jobs":{"a":"agent_1","b":"agent_2"}}`. Each member has its own run and reports its own result to the parent. The fixed `team` section names the member and team, includes the charter and brief, lists the roster with agent descriptions and a “(you)” marker, and explains the shared `# <channel>` channel (`send(to: "team", ...)` with optional `wake`), `send(to: "parent", ...)`, and when to go Idle versus `wait`. Members coordinate on `# team` via [send](#send) and read channel history through [`board://`](#board); active-descendant broadcasts across the session tree use `send(to: "all", ...)` (or host `Session::broadcast`) on the session Board. See [wait](#wait) for waiting on teammates, and [Concurrent runs](sessions-and-compaction.md#budgets-and-lifecycle) for first-run slot reservation and team-size limits.

## Mode definitions

Modes add root-session instructions and call-time tool limits without replacing the root persona. Hosts select or end a mode with `Session::set_mode`; the selection is journaled and takes effect for instructions and limits at the next request boundary, or at once when no run is active. Hosts supply `ConfigLayer::mode_roots` and `Definitions::modes`; no `.agents/` mode directory is discovered implicitly. Trusted project roots precede user roots, each in supplied order. Project roots require `ProjectAccess::Trust`; at `Read` they are ignored with a warning, and at `Ignore` or with `project.files.config: false` the project layer is not requested.

`load_modes` recursively walks roots in sorted file-name order with the shared skill/agent hidden-file, ignore and symlink rules, loading `*.md` files. Missing roots and files without leading YAML frontmatter are skipped; an empty frontmatter block is valid. Canonical paths are deduplicated and the first mode name wins. Modes have their own namespace, separate from agents and teams. For collisions between files and code, see [live definitions](extending.md#live-definitions).

A mode file without a frontmatter `name` takes its path relative to its root, with directories joined by `:` and the `.md` extension dropped: `plan.md` is `plan`, and `plan/roadmap.md` is `plan:roadmap`. The derived name is selected and listed like any other, so `/plan:roadmap go` parses to `Command::Mode { name: "plan:roadmap", prompt: Some("go") }`.

```markdown
---
name: plan
description: Plan a change.
argument-hint: task
disable-model-invocation: true
model: "@planner"
tools:
  allow: [read, grep]
  deny: [write]
result:
  schema: {type: string}
  review: true
  then: Implement the approved plan.
bash: readOnly
---
Produce a concrete plan.
```

| Key | Stored meaning |
| :--- | :--- |
| `name` | Defaults to the name derived from the file's path (above) when omitted or empty. Mode names are namespaced: at most 64 characters in total, split on `:` into non-empty segments, each following the agent-definition character and hyphen rules (lowercase ASCII letters, digits, and hyphens; no leading, trailing, or consecutive hyphens). Violations drop the definition |
| `description` | Optional listing text, default empty |
| `argument-hint` | Optional string copied into command metadata |
| `disable-model-invocation` | Boolean, default false; true excludes the mode from `enter_mode`, without affecting host selection or command listing |
| `model` | Optional model selector, resolved on selection rather than during definition loading; mode-owned model/thinking changes can be restored on exit |
| `tools` | `ToolLimits`: optional `allow` list and `deny` list (default empty). Entries support exact names and `*` wildcards (for example `mcp__*` or `mcp__docs__*`). `ToolLimits::permits` requires matching `allow` when set, and always rejects names matching `deny`; omitted allow permits any name not denied, empty allow permits none |
| `result` | Optional `ModeResult`; when present, `schema` defaults to a string JSON Schema, `review` to false, and `then` to no continuation text. Mounts a deferred `yield` while the mode is effective; review waits for the host before acceptance ends the mode |
| `bash` | `full` (default) or `readOnly`. `readOnly` puts the root's `bash` under the [read-only bash](#read-only-bash) restriction while the mode is effective, from the next request boundary like tool limits, and becomes a sticky ceiling for children spawned under it |
| `writes` | As for agents: URL prefixes and directory paths that `write` and `edit` may write under, while the mode is effective (from the next request boundary like tool limits); becomes a sticky ceiling for children spawned under it. See [Write scope](#write-scope) |
| Other keys | Preserved in `ModeSpec::extra` as host policy data, without unknown-key diagnostics |

Bodies are trimmed and file definitions retain their path. Unreadable files, malformed frontmatter, invalid names, invalid result schemas, a null `writes` or an empty `writes` entry, built-in command names and duplicate mode names produce diagnostics and skip the definition. Programmatic specs receive the same validation and body trimming. File diagnostics have `DiagnosticOrigin::Path`; programmatic diagnostics identify the mode and carry the spec's `path` as their origin when it has one, else none. Result schemas are compiled for validity when a definition is parsed (file loading or `ModeSpec::parse`) and again when a programmatic spec is loaded.

`ModeSpec::parse(default_name, markdown) -> (Option<ModeSpec>, Vec<Diagnostic>)` parses a mode definition from markdown text through the same parser as mode files, for host-bundled `include_str!` definitions passed through `Definitions::modes` or `Axo::catalog`. `default_name` is used as-is only when frontmatter has no `name` key; no folder derivation applies, and an explicit empty `name` is invalid (mode files instead treat it as absent and derive the name). Validation happens during the `parse` call: missing frontmatter (`missing YAML frontmatter`; mode files without frontmatter are skipped silently instead), malformed YAML, mistyped fields, invalid names, built-in command names and invalid result schemas return `None` with diagnostics. Diagnostics have no origin and messages are prefixed `mode "<default_name>": `; the spec has no `path`. Only name collisions are left to loading; since mode files precede programmatic specs and the first name wins, a user or project mode file with the same name overrides the bundled definition.

`Session::modes()` and `Catalog::modes` expose shared mode definitions. `Session::commands()` lists built-ins first, modes second (`CommandKind::Mode` with `CommandPolicy::Alongside` and the argument hint), then host-registered commands, then skills not hidden by any of them. A skill with a mode's name still loads, but is omitted from that command catalog and gets a path diagnostic: `skill name "<name>" is hidden by the mode /<name>; the command catalog lists the mode`. Ordinary prompt skill expansion is unchanged. `Command::parse` / `Command::decode` handle built-ins only; use `Session::parse_command` for mode and registered commands.

### Model entry and results

Roots with at least one mode whose `disable_model_invocation` is false offer deferred `enter_mode`, subject to the root persona's tool allowlist and ordinary direct/deferred name-collision rules. Children never receive this built-in. Its description's first line is `Switch this session into a mode: instructions, and sometimes tool limits, for one kind of work.` (the deferred catalog's summary), followed by a `Modes:` line and one `- <name>: <description>` line per model-invocable mode. Its object schema requires `mode`, a string enum of those names, and rejects additional properties. Invoke it with `call {"tool":"enter_mode","args":{"mode":"plan"}}`; it is `Replay::Safe` and returns `Mode "<name>" starts with your next step; its instructions follow.`. Like host selection, the instructions and limits take effect at the next request boundary. The active mode's gate may block `enter_mode`; it is not a lifecycle exemption.

An effective mode with `result` mounts deferred `yield`, even when the root persona's allowlist omits it. It is also exempt from the mode allow/deny gate, but not host policies. Read `tool://yield` for its current schema and use `call {"tool":"yield","args":{…}}`. An explicit `"type":"object"` schema takes the result object directly; every other schema is wrapped in an object with required `result` and no additional properties. For the default string schema, use `{"result":"answer"}`. Validation happens before tool hooks and execution: invalid arguments leave the mode active for correction.

Execution requires that the yield's mode is both selected and effective. A host selection change invalidates the old yield immediately, even while the in-flight batch retains the old mode's ordinary tool limits. An unreviewed result clears the mode only if the same definition is still selected, so a concurrent replacement cannot be ended by an older result.

The description starts with `End the current mode by returning its result.` or, for review, `Submit this mode's result for the user's review and end your turn. Call it last.` (ends the run, not the mode). Both continue with `The arguments must match the result schema; if they are rejected, fix the listed errors and call yield again.`; wrapped schemas append ` Put the result in "result".`. Documentation reads promote this changing-schema tool to native declarations only on `TranscriptToolSupport::Changes`; on `Additions` or `None`, keep using `call`. Its deferred registration follows the effective mode at request boundaries and disappears when the effective mode ends. Unlike child output, mode results do not impose a missing-yield nudge or three-rejection run limit.

Mode tools stay reserved for a root that has loaded mode definitions or a selected or effective mode. While they are reserved, host direct or deferred tools named `yield` are ignored with diagnostic `host tool "yield" is reserved for modes; ignored`, and `call` is kept after persona filtering so mode results stay callable. This applies even if no loaded mode is model-invocable or a live definition update removes all loaded modes while one is still selected or effective. See [Model entry and result review](extending.md#model-entry-and-result-review) for host review decisions, continuation, and result texts, and [Mode result review](sessions-and-compaction.md#mode-result-review) for replay durability.

### Mode notices and call-time limits

`Session::mode()` returns the selected mode; `Session::setup()`, `LiveSnapshot::setup`, and `SessionEvent::Setup` also expose the boundary-effective mode (see [Request setup for hosts](extending.md#request-setup-for-hosts)). Selection alone does not start a run or change an in-flight tool batch's policies. At the next boundary, or at once when no run is active, it becomes effective for `ToolScope::mode` and model `spawn` through `SpawnContext::mode`. Host spawns apply the selected mode immediately.

Instructions enter context as a persisted `Entry::CustomMessage` of reserved type `mode_notice`, with `display: false` and `details: {"mode": "<name>"}` (null on exit), not as a replacement system section. Before each request, reconciliation compares the effective name with the most recent projected mode notice's name. It does not compare bodies or hashes. If compaction removes the notice, the next request reannounces an active mode; if the latest notice still names the effective mode, no duplicate is appended.

An entry notice contains the trimmed body exactly in this wrapper:

```xml
<mode name="<name>">
<body>
</mode>
```

When switching from an announced mode, it begins with `Mode "<previous>" has ended.` and a newline. An explicit allow list adds `Only these tools run while this mode is active: <comma-separated names>.`; a non-empty deny list adds `These tools do not run while this mode is active: <comma-separated names>.`, each on its own line. The final line is:

```text
This mode stays active until the user ends it.
```

For a definition with `result`, the final line instead reads:

```text
Finish this mode by calling yield with its result: call {"tool": "yield", "args": …}; read tool://yield for the arguments.
```

When an announced mode gives way to no mode, the notice is `Mode "<name>" has ended; its instructions and tool limits no longer apply.` If the latest mode change accepted a review, it instead reads `Mode "<name>" has ended: the user accepted its result. The accepted value is:` followed by compact JSON and `Its instructions and tool limits no longer apply.` on separate lines. An intervening selection can replace or suppress that notice. Hosts cannot post their own `mode_notice` messages. The `mode` tag belongs to the protected wrapper set: wherever `escape_wrappers` sanitizes untrusted wrapper text, opening and closing mode tags have their `<` changed to `&lt;`.

Mode allow/deny limits gate execution rather than removing ordinary tool declarations or guidelines, preserving the stable prompt/tool prefix for caching. Deny wins over allow, and an empty allow list permits no ordinary tools. The gate checks the routed target name, so deferred `call` dispatch does not bypass it. A blocked call reports `<tool> is unavailable in mode "<name>".` without terminating the run. `yield` is exempt from this gate; host policies may still reject calls. Mode extras remain host policy data, not built-in enforcement.

Children do not inherit the mode body or catalog and cannot select a root mode; instead, descendants inherit the active mode's tool limits as a persisted ceiling that also filters `kill` and `send` while keeping the child's own `yield` and `call` (see [Root-session modes](extending.md#root-session-modes)). A `bash: readOnly` mode likewise becomes the [read-only bash](#read-only-bash) ceiling of children spawned under it, and a mode's `writes` their [write scope](#write-scope) ceiling.

See [Root modes](sessions-and-compaction.md#root-modes) for branch/reopen behavior and model restoration.

## Keyword definitions

A keyword fires when its name appears as a standalone prose word in text the user typed to a root session. Its body joins that user message the way a `/skill` expansion does, and its optional `model` is applied as if the user had run `/model <selector>` when that message reaches the model.

Hosts supply directories through `ConfigLayer::keyword_roots` and programmatic `KeywordSpec` values through `Definitions::keywords`; no `.agents/` keyword directory is discovered implicitly. Trusted project roots precede user roots, each in supplied order. Project roots require `ProjectAccess::Trust`; at `Read` they are ignored with a warning, and at `Ignore` or with `project.files.config: false` the project layer is not requested.

Set `SessionOptions::keywords_enabled` to `false` for a host-driven session whose prompts the user did not type. No file or programmatic keyword definitions are loaded, even on live definition updates, so no keyword fires. Forks inherit this setting.

`load_keywords` recursively walks roots in sorted file-name order with the shared skill/agent/mode hidden-file, ignore and symlink rules, loading `*.md` files. Missing roots and files without leading YAML frontmatter are skipped; an empty frontmatter block is valid. Canonical paths are deduplicated. The first keyword name wins; later collisions produce diagnostics. Keywords have their own namespace, separate from agents, teams, modes and skills. For collisions between files and code, see [live definitions](extending.md#live-definitions).

```markdown
---
name: orchestrate
description: Delegate the work to subagents.
requiresTools: [spawn]
model: "@conduct"
---
Split the task into independent pieces and delegate each one with spawn.
```

| Key | Meaning |
| :--- | :--- |
| `name` | Defaults to the file stem when omitted or empty; directories add no namespace, so `team/orchestrate.md` is `orchestrate`. Uses the agent name rule: non-empty, at most 64 characters, only lowercase ASCII letters, digits, and hyphens; no leading, trailing, or consecutive hyphens. Violations drop the definition |
| `description` | Optional listing text for hosts, default empty |
| `requiresTools` | Optional list of tool names, default empty; the keyword is active only while every listed tool is available (see [Active keywords](#active-keywords)) |
| `model` | Optional [model selector](configuration.md#model-selectors), resolved when the keyword fires rather than during loading. It accepts a model or role with thinking and/or service-tier suffixes, or suffixes alone (for example, `@conduct:high:fast` or `:fast`). There are no separate keys for thinking or service tier |
| Other keys | Preserved in `KeywordSpec::extra` as host data, without unknown-key diagnostics |

Bodies are trimmed and file definitions retain their `path`. A definition whose body is empty and that has no `model` is skipped with diagnostic `keyword needs a body or a model`; a model-only keyword with an empty body is valid. Unreadable files, malformed frontmatter, mistyped fields, invalid names and duplicate names produce diagnostics and skip the definition. Unlike mode names, keyword names are not checked against built-in command names. Programmatic specs receive the same validation and body trimming. File diagnostics have `DiagnosticOrigin::Path`; programmatic diagnostics are prefixed `keyword "<name>":` and carry the spec's `path` as their origin when it has one, else none.

`KeywordSpec::parse(default_name, markdown) -> (Option<KeywordSpec>, Vec<Diagnostic>)` parses a keyword definition from markdown text through the same parser as keyword files, for host-bundled `include_str!` definitions passed through `Definitions::keywords` or `Axo::catalog`. `default_name` is used as-is only when frontmatter has no `name` key; an explicit empty `name` is invalid (keyword files instead treat it as absent and use the file stem). Validation happens during the `parse` call: missing frontmatter (`missing YAML frontmatter`; keyword files without frontmatter are skipped silently instead), malformed YAML, mistyped fields, invalid names, and a definition with neither body nor model return `None` with diagnostics. Diagnostics have no origin and the spec has no `path`. Because file roots load before programmatic specs and the first name wins, user and project files override bundled keywords by name.

### Active keywords

Only active keywords fire. A keyword is active when all of these hold:
- the session is a root; children never match keywords;
- [`keywords.enabled`](configuration.md#keywords-keywords--keywordsettings) is `true` and the name is not listed in `keywords.disabled`;
- every `requiresTools` name appears in `Session::tools()` (direct or deferred) with `allowed_in_mode`, so a mode whose limits block a required tool deactivates the keyword while it is effective. Host `ToolPolicy` decisions are not consulted.

### Matching

Keywords are matched in user-typed text only: `Session::prompt`, `Session::prompt_with`, `Session::steer`, and `Session::follow_up` on a root session, including the prompt `Session::run_command` passes to `steer` after selecting a mode (`/plan orchestrate the fix`). They are never matched in `Session::post` host messages of any delivery, teammate mail, a child's first task, or a child's steers and follow-ups, so the model's `send` tool never fires keywords.

Within a submission, each `PromptPart::Text` is matched on its own; `Paste`, `File`, `Content`, and `Saved` parts never fire. When the first part starts with `/`, its first whitespace-delimited token (the skill or command name) is skipped, so `/orchestrate` alone fires nothing, and an expanded skill body is never matched.

In each text:
1. **Masked regions** never match. Fenced code: a line whose trimmed start begins with three backticks or `~~~` opens a fence that runs through the next line starting with the same marker; an unclosed fence masks to the end. Inline code: outside fences, a run of N backticks through the next run of exactly N backticks; an unmatched run is literal text. Tags: `<`, an optional `/`, and an ASCII letter, through the next `>` on the same line.
2. **Candidates** are maximal runs of ASCII letters, digits, `_`, and `-`. A run matches only if it equals an active keyword name exactly. Matching is case-sensitive, and the run is never split, so `Orchestrate`, `foo_orchestrate`, and `--orchestrate` do not match `orchestrate`.
3. **Rejected** runs: the byte before is one of `/ \ : . @ # $ ~`; the byte after is one of `/ \ : (`; or the byte after is `.` followed by an ASCII letter, digit, or `_`. So `foo/orchestrate`, `foo::orchestrate`, `orchestrate()`, and `orchestrate.rs` stay plain text, while `please orchestrate this`, `orchestrate.` at a sentence end, and `(orchestrate)` match.

### Injection

Matched keywords are deduplicated by name in text order. Each one with a non-empty body adds a `Text` block to the rendered user message, right after the first text block and before any image blocks:

```xml
<keyword name="orchestrate">
Split the task into independent pieces and delegate each one with spawn.
</keyword>
```

The blocks belong to the user message itself rather than a separate message, so they stay with it through queued delivery and compaction. The `submission` entry stores the original parts unchanged: like `<skill>` expansions, keyword blocks exist only in the model's user message, and hosts that display submission parts never show them. Instead the entry's `keywords` field records the names that fired, deduplicated in first-occurrence order and including model-only keywords, so hosts can show them after reopen without matching again. The `keyword` tag belongs to the protected wrapper set escaped by `escape_wrappers` in deliveries. Recovery re-renders requeued root `Prompt`, `Steer`, and `FollowUp` submissions without host custom metadata from those recorded names and the current definitions: keyword settings and required tools are not consulted, a name with no definition is skipped, and entries written before names were recorded requeue without keyword blocks.

### Keyword models

The first matched keyword in text order that declares a `model` decides the selection; later keywords' models are ignored, though their bodies still join the message. The selector is resolved with `Settings::resolve_target` right after matching, before input preparation or any write (for `prompt_with`, after the duplicate `request_id` and `Error::Busy` checks): a resolution error (`Error::UnknownModelRole`, `Error::InvalidModelSelector`, `Error::ModelNotFound`, …) returns from the submitting call, as with `/model`, and nothing is saved, neither `Content` files nor journal entries. The model is applied when the message is delivered: at the request that carries it, by the same path as `Session::run_command(Command::Model …)`, journaled with `cause: Keyword { name, submission_id }`. Requests a run makes before a queued steer or follow-up arrives keep the earlier model. A selector that no longer resolves at delivery is logged and skipped. A suffix-only selector changes only the thinking level, service tier, or both.

The change is persistent: like `/model`, it journals `Entry::ModelChange` for a model selection. For suffixes alone, it journals `Entry::ThinkingLevelChange` when the thinking level changes (including any accompanying tier change), or `Entry::ServiceTierChange` when only the tier changes. The selection stays in effect for later messages and inside a mode behaves exactly as `/model` would there. Recovery never reapplies a journaled selection.

### Hosts

`Session::keywords()` returns every loaded definition, including disabled and inactive ones, so settings can render toggles. It is empty for children and for sessions started with `SessionOptions::keywords_enabled: false`. `Catalog::keywords` exposes the same definitions without a session. `Session::keyword_matches(text) -> Vec<KeywordMatch>` treats `text` as a message's first typed text part (a leading `/` token is skipped, as on submission), runs the matcher above against the current active set, and returns `KeywordMatch { name, range }` in text order, where `range` is a byte range into `text`, so a composer can highlight exactly the words that will fire. It is empty for children.

## Skills (`crates/axo/src/context/skills.rs`)

### Discovery (`load_skills`)

`load_skills` scans roots in this order:
1. `<dir>/.agents/skills` for each directory from `cwd` up to `project_root(cwd)` (when `project` is `true` and `project.files.skills` is `true`).
2. The host's `ConfigLayer::skill_roots`: allowed project roots first, then user roots, preserving each layer's order. Project roots require `Read` or `Trust`, the user's `project.files.skills`, and project-layer acquisition through `project.files.config`; user roots are unaffected by these gates.
3. `~/.agents/skills` (when `home_agents_dir` is `true`).

Within each root:
- Every `SKILL.md` under the root is a skill, visited in sorted file-name order. Dot-entries, `node_modules`, and `.gitignore`/`.ignore`/`.fdignore` matches are skipped, and symlinks are followed.
- Once a directory contains `SKILL.md`, that file defines the skill and `load_skills` does not recurse deeper into that directory: a `SKILL.md` below another skill's directory is never discovered, so namespaced skills such as `plan/roadmap/SKILL.md` must not sit beneath a `plan/SKILL.md`.
- The same `SKILL.md` reached twice (a symlink or overlapping roots) is skipped silently (compared by canonical path). Symlink loops are skipped by the walker.

Code-supplied skills from [live definitions](extending.md#live-definitions) (including virtual `SkillReader`-backed skills such as SEP-2640 MCP-bundled skills registered by `axo-mcp` under `<server>:<name>`) are added after file discovery. The same name and description validation applies to both sources, and the first skill name wins across all sources; later collisions are diagnosed and skipped.

### Frontmatter & validation

`SKILL.md` begins with YAML frontmatter delimited by `---`:

```markdown
---
name: my-skill
description: Short description shown to the model in <available_skills>.
argument-hint: <file>
disable-model-invocation: false
---

Skill body with optional $ARGUMENTS, $@, $1, ${@:2}, ${1:-default} placeholders.
```

- `description` is required (missing or empty descriptions skip the skill with a `Diagnostic`). An unreadable file or invalid YAML frontmatter also skips the skill with a `Diagnostic`.
- `name` defaults to the `SKILL.md`'s parent directory relative to its root, with directories joined by `:`: `review/SKILL.md` is `review`, and `plan/roadmap/SKILL.md` is `plan:roadmap`, invoked as `/plan:roadmap` and located at `skill://plan:roadmap`. Names follow the namespaced rule for [mode definitions](#mode-definitions): longer than 64 characters in total, an empty `:` segment, or a segment that is outside `[a-z0-9-]`, starts or ends with `-`, or contains `--` emits a `Diagnostic` but still loads, and so do descriptions longer than 1024 characters.
- `argument-hint` is optional placeholder text an app shows after `/name` until arguments are typed (`Skill::argument_hint`, trimmed; empty or non-string values become `None`). It is the only skill-argument metadata: a skill takes one free-text argument and has no typed parameters.
- `disable-model-invocation: true` omits the skill from the `<skills>` system-prompt section while keeping `/name` user expansion active.
- A skill named like a [built-in command](#user-commands-cratesaxosrccommandsrs) still loads, but session start logs the warning diagnostic `skill name "<name>" is reserved by the built-in /<name> command; the command catalog lists the built-in`, and the skill is left out of `Session::commands()`. Prompt text `/<name>` still expands the skill; a host that parses typed commands with `Command::parse` first runs the built-in instead.

### `/name` expansion (`expand_skill_command`)

`prompt`, `steer`, and `follow_up` treat a message the same way (`Session::prompt_with`, `Session::steer`, and `Session::follow_up` share one preparation and rendering path). They never run a [built-in command](#user-commands-cratesaxosrccommandsrs): `/model x` passed to them is prompt text like any other.

The parts are prepared and rendered into model blocks. Rendering flattens them to one text. Only when the first [prompt part](#prompt-parts-cratesaxosrcinputrs) is typed `Text` starting with `/<skill-name>` followed by whitespace or end-of-string does `expand_skill_command` turn it into the block below. A message that starts with pasted text (or an empty `Text`) is never a skill, even when its text starts with `/`; it reaches the model verbatim:

```xml
<skill name="my-skill" location="skill://my-skill">
References are relative to skill://my-skill/.

{substituted body}
</skill>
```

A `/word` that names no skill stays ordinary prompt text (so `/etc/hosts is broken` reaches the model unchanged).

If the skill body contains no `$` argument placeholders (`$ARGUMENTS`, `$@`, `$N` for any 1-based digit index, `${@:N}`, `${@:N:L}`, or `${N|@|ARGUMENTS:-default}`) and the user passed arguments after `/<skill-name>`, the arguments are appended after a blank line.

The submission stores the original parts, not the expansion; the expansion exists only in the user message. Recovery re-renders requeued submissions, so their skills are expanded from the current `SKILL.md` (see [Crash Recovery](sessions-and-compaction.md#crash-recovery-cratesaxosrcrecoveryrs)).

Host messages sent with `Session::post(HostMessage { custom_type, text, display, delivery })` are not user skill invocations: their text bypasses skill expansion, including when recovered from the journal. They enter the conversation without changing the system prompt or tools, preserving that stable request prefix for caching. `display` controls client presentation, not model visibility. See [Host messages](extending.md#host-messages) for `Steer`, `FollowUp`, and non-waking `Quiet` delivery.

## User Commands (`crates/axo/src/commands.rs`)

`Session::commands()` returns built-in commands (`compact`, `shake`, `model`, `thinking`, `tier`, `navigate`), loaded modes, [registered commands](extending.md#commands), and discovered skills not hidden by any of them, in that order. `Session::parse_command` tries built-ins first, then recognizes `/<mode-name> [prompt…]` as `Command::Mode { name, prompt }`, then `/<registered-name> [args…]` as `Command::Registered { name, args }`; the optional text is the trimmed remainder, not parsed positional arguments. Unknown names return no command. `Session::run_command` selects the mode, then sends a non-empty prompt through `Session::steer` (starting a run if idle). With no prompt it only selects the mode. Modes use `CommandPolicy::Alongside`, so selection is allowed during a turn; instructions and limits change at the next request boundary. `prompt`, `steer`, and `follow_up` do not parse mode commands themselves. The command catalog, built-in dispatch, registered commands, policies, JSON Schema argument schemas, and typed command text parsing are documented in [Commands](extending.md#commands).

## Prompt Parts (`crates/axo/src/input.rs`)

`prompt`, `steer`, and `follow_up` take `impl Into<PromptInput>` (`PromptInput { parts: Vec<PromptPart> }`; `&str`, `String`, and `&String` convert to one `Text` part, and `Vec<PromptPart>` converts directly); `prompt_with` takes `PromptRequest { input: PromptInput, request_id: Option<String> }`. In JSON, `PromptInput` accepts a string (one `Text` part) or an array of parts and serializes as the array. `PromptPart` serializes with a `type` tag and camelCase names:

| Part | JSON | Meaning | Model sees |
| :--- | :--- | :--- | :--- |
| `Text { text }` | `{"type":"text","text":"…"}` | Typed text | The text |
| `Paste { text }` | `{"type":"paste","text":"…"}` | Pasted text kept inline, marked so apps can redraw it collapsed | The text |
| `File { path }` | `{"type":"file","path":"src/main.rs"}` | A reference to an existing file or directory: relative to cwd, absolute, `~`, or a scheme URL | `@path` only |
| `Content { name, bytes }` | `{"type":"content","name":"shot.png","bytes":"<base64>"}` | Content the user hands over (a paste saved as a file, a file from outside the project, an image). Input only | Never stored; replaced by `Saved` |
| `Saved { url, image }` | `{"type":"saved","url":"local://shot.png","image":true}` | A file axo saved from `Content` | `@url`, plus pixels when `image` |

**`@` is reference only.** Files and saved content reach the model as `@path` (`@"path"` when it contains whitespace) inside the one text block; the model opens them itself with its tools, which strip the leading `@` and the quotes of `@"path"`. File contents are never inlined. Images are the one exception.

**Preparation** runs before anything is written to the log; a failure saves nothing and returns `Error::InvalidInput`. A prompt refused afterwards (`Error::Busy`, a duplicate `request_id`, or a failed write) removes the content it saved; `Busy` and duplicates are checked before any content is saved or rendered.
- `File`: plain paths and file-backed scheme URLs must exist (`File not found: {path}`). Virtual scheme URLs pass unchecked, and an unlocatable URL returns its locate error. The part is stored as typed.
- `Content`: `name` must not be empty, `.`, `..`, or contain `/`, `\`, or NUL (`Invalid content name: {name}`). The bytes are written to the session tree's shared `local://` root (`<root>/local/{name}`, shared by the root session and its descendants; isolated on fork), never overwriting: on collision axo tries `{stem}-2{.ext}`, `{stem}-3{.ext}`, … (split on the last `.`; dotfiles have no extension). The part becomes `Saved { url: "local://{final name}", image }`, where `image` is whether the bytes sniff as a supported image. IO failures are `Error::Io`.
- `Saved`: must still resolve to an existing `local://` file (`File not found: {url}`), so apps can resubmit parts returned by `Session::fork`. `image` is re-derived from the file's bytes; the value sent is ignored.
- `Text` / `Paste`: unchanged.

**Rendering** produces the user message: one `Text` block (all parts flattened, a skill command expanded when the message starts with typed `/` text), then one `<keyword>` `Text` block per matched [keyword](#injection) with a body, then for each `Saved { image: true }` in order a `Text` block with its URL (plus any resize hints, one per line) and an `Image` block, processed like `read` does for images. When an image cannot be read or processed, that pair becomes one `Text` block `"{url}\n{message}"` (for example `[image unavailable: …]`) and the message still sends. There is no model-capability check here: requests to text-only models turn images into placeholders.

The `submission` entry stores the prepared parts (with `Saved`, never `Content`), so apps can redraw chips after reload or fork; see [JSONL format](sessions-and-compaction.md#jsonl-format-format_version--1).

## Codemode

`codemode` runs plain JavaScript as the body of an async function in a fresh QuickJS-NG VM. It is a sequential tool and is never replayed after an interruption. Its description is:

```text
Run a JavaScript script that calls your tools and returns only what it prints or returns.

The script is the body of an async function in plain JavaScript: no TypeScript, imports, require, fetch, timers, Intl or filesystem access. Call any tool as `await tools.<name>(args)` with the arguments of a direct call. A tool with a typed result returns an object (shapes below); any other tool returns its text. A call rejects when the tool is blocked or fails without a result. A failing command still resolves: check `exitCode`.

- `print(...values)` or `return value` produces the output; objects print as JSON. Output over the budget is cut in the middle and saved to an `out://` file.
- `store(key, value)` and `load(key)` keep small JSON values for later scripts in this conversation; they are saved only if the script succeeds. Keep large data in files under local://.
- `await searchTools(query)` lists tools by name or description; `await describeTool(name)` returns a tool's argument and result schemas. Both are async.
- Each script starts fresh: no variables survive. Calls that completed are not undone when a script fails.
- A script still running after a while continues in the background as bg_N, like a long command. Inside a script, a command runs in the background only with `async: true`.

Result shapes:
- bash → { output, exitCode, exit, truncated, fullOutput, job, durationMs }
- read → { files: [{ path, kind, text, totalLines, lines, truncated, nextOffset, entries, bytes, error }] }
- grep → { matches: [{ path, line, text, context }], files, counts, truncated }
- find → { paths, truncated }
- wait → { reason, results: [{ job, message, label, text, isError, value }], running }
- spawn → { job } or { team, jobs }
```

### Calling the tool

JSON calls take required string `code`, optional `timeout` (wall-clock seconds, no default), and optional `async` (boolean, request immediate background promotion); no other properties are accepted. On OpenAI Responses models with `compat.supportsCustomTools` enabled (the default for provider `openai`), the tool takes raw JavaScript instead: only `code` can be sent. Timer, steer, and host promotion still work. Other models use JSON arguments.

Call a tool with `await tools.name(args)` or `await tools["name"](args)`. Arguments must be a plain object and default to `{}`. Calls use the session's normal routing, validation, mode limits, and hooks. The built-in `codemode`, `ask`, `yield`, and `enter_mode` cannot be called from a script, including through `call`. `searchTools(query)` searches direct and deferred nestable tools case-insensitively, returning up to 50 `{ name, summary }` matches with name matches first. Discovery does not filter by mode; calls can still be denied at execution. `describeTool(name)` returns `{ name, description, parameters, output }`, with `output: null` if no result schema is available. Unknown names reject.

### Nested results

A present `ToolOutput::structured_content` takes precedence over the error flag. Without it, success resolves to the text blocks joined with newlines (images are rendered as `[image]`), and an error rejects with that text. Built-in structured results are program-sized and never become model transcript messages. Tool schemas are available through `Tool::output_schema`.

| Tool | Result and limits |
| :--- | :--- |
| `bash` | `{ output, exitCode, exit, truncated, fullOutput, job, durationMs }`. Foreground `output` is the last 1 MiB of the spool as lossy UTF-8, with ANSI escapes removed and no per-line cuts. A truncated result points to the retained spool in `fullOutput`; `fullOutput` is `null` when the spool could not be captured, so `truncated: true` does not guarantee an `out://` file. `exitCode` is the process exit code, `128 + signal` for a signalled command, or `null` otherwise. A promoted command returns a snapshot, `job` and `fullOutput`, with `exitCode` and `exit` both `null` and `truncated: false`. |
| `read` | `{ files: [{ path, kind, … }] }`, in request order, even for one path. `text` entries have unnumbered `text` (never an outline), `totalLines`, `truncated`, and `lines: [[start, end], …]` when a selector was supplied. A [`lineBytes`](#built-in-tool-guidelines-tools) page read returns one `text` entry whose `text` is only the slice (no line number or header), with `totalLines`, `lines: [[N, N]]`, `truncated`, and numeric `nextOffset` while more of the line remains; it pages by the direct 50 KB budget, so scripted and direct pages agree. Ordinary reads keep their program budget and omit `nextOffset`. To rebuild a long line: `let offset = 0, line = ""; for (;;) { const [f] = (await tools.read({ path: "proc://agent_1/result", lineBytes: { line: 1, offset } })).files; line += f.text; if (f.nextOffset == null) break; offset = f.nextOffset; }`. `directory` entries have `entries` (names with `/` on directories) and `truncated`; `image` and `binary` have `bytes` only; `error` entries have `error`. Text and directory names share a 4 MiB budget, cutting at complete lines or entries. Once both that budget and the model-facing one are spent, later paths are not read and get the `error` entry `not read, output limit reached; read it in another call`. A scripted read never attaches nested project instructions, so the first direct read in that directory still delivers them. |
| `grep` | `{ matches: [{ path, line, text, context }], files: [path, …], counts: [{ path, count }], truncated }`. Only the array for the requested mode is populated. Defaults to 10,000 matches or files with no per-file cap; content is cut at 10,000 characters per line and a shared 4 MiB text budget. |
| `find` | `{ paths, truncated }`. Defaults to 100,000 paths, with a 4 MiB budget for the total bytes of the returned paths. Directory paths end in `/`. |
| `wait` | `{ reason, results: [{ job, message, label, text, isError, value }], running }`. `value` is the child's schema-validated result, or `null` when absent. See [wait](#wait). |
| `spawn`, `kill`, `send` | The existing [coordination receipts](extending.md#coordination-receipts). `write`, `edit`, and Bun extension tools instead return text. |

### Output, state, and limits

`print(...values)` joins values with a space, leaves strings as written, and pretty-prints JSON values. `console.log`, `info`, `warn`, `error`, and `debug` do the same. A return value other than `undefined` is one final output item. Foreground scripts stream throttled (`100 ms`) `ToolExecutionUpdate` snapshots as output arrives. The VM enforces 4 MiB and 10,000 output items. Separately, the tool's inline budget is `maxOutputTokens` × 4 bytes: a cut keeps the first 40% and last 60% on line boundaries and points to the full log. Success without output reads `(no output)`. Errors append `Script failed: <message>` with the script line if known and a count of completed calls by tool if any; this notice is not cut. Foreground `details` include `calls`, `failedCalls`, `peakInFlight`, `toolCounts` (per-tool completed counts), `cpuMs`, `exit`, `durationMs`, `files`, optional `fullOutput`, optional `errorLine` when a script fails with a known line number, and optional `failure` (the exact suffix axo appended after the script's own output: log I/O notice, script failure summary, and/or stop status; when `details.failure` is present, the result text ends with it).

After the script returns successfully, pending tool calls run to completion, including calls still queued behind `maxInFlight`. The engine does not settle their promises or run JavaScript continuations during this drain: `.then` handlers on those calls do not fire, and the script does not observe their failures. On failure, cancellation, or interruption, queued calls are not dispatched and active calls are cancelled and awaited. No tool side effects are rolled back.

`store(key, value)` accepts a string key and a JSON value, with a 256 KiB per-value and 1 MiB total limit. Passing `undefined` deletes a key; `load(key)` returns `undefined` if missing. Each script takes a snapshot of the current branch's store at startup and appends its changes only on success, as an `Entry::ScriptStore`. Overlapping scripts, including promoted scripts, do not see changes appended after their snapshots. For a key changed by both scripts on the same branch, the later append wins. The total limit is checked again at commit over the then-current branch store: if the merged store would grow past 1 MiB, nothing is saved and the call fails with `Script succeeded but its stored values could not be saved: store total limit exceeded`. A snapshot already over the limit still runs; its script may delete and shrink values, and only growth fails. If the store write fails, the call reports an error. Use `local://` files for bulk state.

By default each script has 30 seconds of VM CPU time, a 256 MiB heap, a 1 MiB VM stack, 1,000 requests (tool calls and lookups) and 16 tool calls in flight. At most four VMs execute at once across the host's sessions by default (`AxoBuilder::script_pool`); a script waiting on a tool call holds no slot. Waiting for tools or a VM slot does not spend CPU budget. A script awaiting a promise that nothing can settle (no tool call outstanding) fails at once with `Script is waiting on a promise that can never settle`; the optional wall-clock timeout remains armed after promotion. Native builtins that do not poll for interrupts can overrun the CPU limit and hold their slot until they return. There is no TypeScript, module loading, `require`, `fetch`, Intl, timers, or direct filesystem or network access. Only callable tools grant capabilities, so the script is only as restricted as those tools.

## Background Jobs (`crates/axo/src/jobs/mod.rs`, `crates/axo/src/jobs/command.rs`)

Every `bash` command and host command submitted through `SessionTools::run_command` runs in its own container under the session's `ProcessSupervisor`: a process group by default, or a cgroup v2 job directory when the host selects `Supervision::Cgroup` through `AxoBuilder::supervision` (see [Command supervision](configuration.md#command-supervision-axosupervision)). The shared command runner owns execution and output capture; the job registry owns admission and delivery. A command or `codemode` script can move to the background as job `bg_N`. A script is a task with a log output file, not an OS process. Each job result is consumed once: in a model-visible message or by a nested `wait`, whose own result never enters model context. See [Background Job Durability](sessions-and-compaction.md#background-job-durability).

Inline command output strips ANSI escapes and cuts long lines at 768 bytes before adding a truncation marker. The inline budget is up to 20 KiB and 800 lines from the start and 30 KiB and 1,200 lines from the end. When output is truncated and capture is complete, `out://<n>` holds the unshaped output.

### Promotion (`bash` and host commands)

A running command is promoted to a background job when the first of these happens:
- `async: true` is set in `bash` arguments, or a host's `CommandRequest` sets `run_async: true` (immediately);
- it is still running after `bash.promoteAfterMs` milliseconds (default `60000`, or 60 seconds; `0` disables timed promotion);
- a steer is pending: the user sent a message while it ran (`ToolContext::steer`);
- the host calls `Session::background(call_id)`.

Environment resolution (dev-shell capture) stays in the foreground; the promotion timer and steer promotion start only once the process runs. A command that already finished is never promoted, and promotion is attempted at most once per call. The tool result then returns at once with the output so far (or `(no output yet)`) followed by:

```text
Command is still running in the background as bg_N. Full output: out://<n>. Its result is delivered automatically when it finishes; call wait if you have nothing else to do. Inspect with read proc://bg_N; stop with kill.
```

Every completed foreground result (not aborted or unstartable calls, which fail as `ToolError`) has `details: {"exit": <typed exit or null>, "durationMs": <milliseconds>}`; if inline output was truncated and capture is complete, the truncation notice names `out://<n>` and details add `"fullOutput": "out://<n>"`. The immediate promotion response has `details: {"job": "bg_N", "fullOutput": "out://<n>"}`. Typed exits distinguish exit codes, signals, timeout seconds, model/host kills, foreground aborts and shutdown or reopen interruption (see [host job types](extending.md#background-jobs-for-hosts)). After promotion, Stop (`Session::abort`) and the call's cancellation no longer reach the job; only `kill {"id":"bg_N"}`, `Session::kill_job`, the call's own `timeout` (which keeps its original deadline and has no default), and session shutdown stop it. A model kill reads `Command was stopped (kill bg_N)`; a host kill reads `Command was stopped by the user`; a shutdown reads `Command was interrupted when the session closed`; all have `is_error: true`.

**Retained helpers.** A result is the root shell's: it returns when the root exits plus a drain of up to 100 ms. If processes the command started are still alive in its container (for example backgrounded `&` or `nohup` children, which stay in the process group; under cgroup supervision also `setsid` descendants, which leave the process group and are invisible to process-group mode), the result, foreground or background, ends with `Processes started by this command are still running as bg_N (read proc://bg_N; stop with kill).` If capture has not failed, the notice adds `Their output continues in out://<n>.` Helpers stay listed and killable as `bg_N` until they exit; no second result follows.

**Capture loss.** A spool or stream-index write error or a pipe read error does not stop the command. Capture also fails with `output drain deadline expired` if an output pipe is still open at the end of the post-exit drain and there are no retained helpers. The completion result shows bounded partial output with `[Output capture failed: {err}. Showing partial output only.]` and no `out://` URL or `fullOutput`. A promoted or retained job's partial raw log remains accessible through its job entry.

### Script promotion

Scripts promote on `async: true`, after `codemode.promoteAfterMs` (60 seconds by default, zero disables the timer), on a queued steer, or when the host calls `Session::background(call_id)`. The job label is the first nonblank line of the script, up to 80 characters. The response contains the latest output (up to 20 KiB, or `(no output yet)`) followed by:

```text
Script is still running in the background as bg_N. Output so far: out://<n>. Its result is delivered automatically when it finishes; call wait if you have nothing else to do. Inspect with read proc://bg_N; stop with kill.
```

Promotion detaches a script from foreground Stop; its timeout, `kill` (`Script was stopped (kill bg_N)`), `Session::kill_job`, and session shutdown still stop it. Promotion reports the job and log URL in `details` (`job` and `fullOutput`). File records collected by then go on that result; later records follow with the job's result. A completed foreground result carries the `details` listed under [Output, state, and limits](#output-state-and-limits). The log is retained on clipping or promotion.

A command called by a script (or another tool) promotes only on explicit `async: true`. Neither the timer nor a steer can promote it, and `Session::background(call_id)` returns `false` for its nested call id. Have the script await a foreground command or explicitly start a background command and collect its result with `wait`.

### Read-only bash

A mode or agent definition with top-level `bash: readOnly` restricts the filesystem writes of `bash` commands. A session's effective access is `ReadOnly` when any of these declares it: its root persona or, for a child, its own spec; its effective root mode; or its persisted child ceiling. The ceiling (`SpawnLink::bash`) is the spawning parent's effective access at spawn time: for a root parent its persona or the mode applied to that spawn, for a child parent its own ceiling or spec. Descendants inherit it at every depth, and it does not relax when the parent later leaves the mode or the definition changes.

A read-only command may read and execute anywhere but write only beneath `/tmp`, `/dev/null`, the session tree's shared `local://` directory (anchored at the root session's `local` directory, created on demand; isolated on fork), and the resolved environment's `TMPDIR` when that is an absolute path that exists. Every other write, including creating, deleting, renaming or truncating files, fails with “Permission denied”. The command also runs with `GIT_OPTIONAL_LOCKS=0`, so `git status` and similar read-only git commands do not need to write `.git/index.lock`. Foreground and background commands, retained helpers, and every descendant process inherit the restriction.

Enforcement uses Linux Landlock and fails closed: on a kernel without Landlock ABI 3 (Linux 6.2+), or where the ruleset cannot be fully enforced, the command does not start and the call fails with `read-only bash needs Linux Landlock ABI 3 (Linux 6.2+): <error>`. Only the command's process tree is restricted; axo applies the ruleset on a fresh thread per command that exits after spawning it, so the harness itself and dev-shell capture stay unrestricted. Writes made through axo's own `write` and `edit` tools are governed by tool allowlists, mode limits and the [write scope](#write-scope), not by this setting.

This is a filesystem write boundary, not a general sandbox: a read-only command can still read any file the user can, use the network, signal processes, and ask services reachable over sockets (a daemon, a remote host) to write on its behalf. Combine it with tool limits and host `ToolPolicy` checks when those matter.

### Write scope

A mode or agent definition with top-level `writes: [...]` limits where the built-in `write` and `edit` tools may write. Each entry is a registered scheme URL prefix (`local://`, `local://notes`) or a directory path, relative to the session cwd or absolute; an entry with an unknown scheme permits nothing. Omitting `writes` adds no layer, `writes: []` adds a layer that permits nothing, and an explicit null or an empty entry is a definition error.

```yaml
writes: [local://, plans]
bash: readOnly
```

The effective write scope keeps the root persona (or the child's own spec), the effective root mode, and any inherited ceiling as separate layers. A target must be permitted by at least one entry in every layer. With no layers, the write scope is unrestricted. The ceiling (`SpawnLink::writes`) holds the spawning parent's effective layers at spawn time; descendants inherit them at every depth, even if the parent later leaves the mode. Directory entries are stored as absolute paths, while `local://` entries stay symbolic and resolve to the session tree's shared `local://` directory (anchored at the root session; isolated on fork).

For file targets, axo compares the real path of the target with the real path of each candidate directory. A URL entry that resolves to a file-backed location is treated like its directory, so filesystem paths and file-backed URLs can satisfy the same layer. Symlinks are resolved in the target and in the roots, even when a link's destination does not yet exist. For a virtual target, only a URL entry of the same scheme can match, on path segment boundaries, and the target must not contain a `..` segment.

`write` and `edit` check before accessing the target's contents. The first layer that rejects the target produces `<target> is outside the write scope (<entries>)`, or `<target> is outside the write scope (no writes allowed)` if that layer is empty. This is a point-in-time check, not containment against another process replacing a path component while the call is in flight. Host file-mutating tools apply the same check through `SessionTools::check_write`.

`writes` does not confine `bash`; a definition that wants its shell writes contained too also sets `bash: readOnly`.

### `wait`

`wait` takes no arguments (`{"type":"object","properties":{}}`, `Replay::Safe`, `ExecutionMode::Sequential`). It blocks until a background command or script (`bg_N`), or subagent (`agent_N`), reports, then returns every pending row message, joined by blank lines with the labels described under [Results in context](#results-in-context). A steer interrupts it with a notice listing running row ids; Stop returns `Operation aborted` (error). It sleeps on registry and team changes rather than polling, and committed result receipts prevent redelivery. As a sequential barrier, `wait` starts only after every earlier call in its batch finishes, so an earlier promoted `bash` or `spawn` has committed admission before `wait` checks jobs.

Nested waits also return the [structured value](#nested-results), including any child's accepted `yield` value; they have no steering signal, and the calling script's own promoted job never counts as running. Successful waits serialize `WaitReceipt` into details: `{"reason":"results","jobs":["bg_1","agent_2/3",…]}` identifies consumed messages; `reason` is `mail`, `interrupted` (steer), or `idle` for other wake paths, with empty `jobs` omitted. Stop and mutual-wait errors remain errors. A nested wait consumes the results without sending them to the model; the script can surface them by printing or returning them. If the delivered results report file accesses, `details.files` carries those records.

Incoming teammate mail also wakes `wait`. When the session can steer mid-turn and has no row results to return, it responds `New messages arrived; they follow this result.` and the queued mail is delivered immediately after the tool batch. When the host cannot steer mid-turn, `wait` drains and records the queued mail and returns its text inline in the tool result. Outside a team, no running admitted jobs and no mail returns `No background jobs are running.` immediately.

In a team, `wait` wakes immediately on unread `# team` messages when teammates are idle or waiting (`TeamWaitOutcome::Catchup`, `WaitReason::Mail`), returning `Unread # <label> messages arrived while the team is waiting:` followed by the catch-up block. When every other teammate is idle or paused with nothing pending (`TeamWaitOutcome::AllIdle`), it returns immediately with `WaitReason::Idle` and appends any unread `# team` catch-up block instead of hanging forever. It fails waiting members with a mutual-wait error (`TeamWaitOutcome::MutualWait`) only when two or more running teammates are simultaneously waiting and nothing is pending (delivering unread `# team` catch-up first if present). Send the needed message or finish with a result rather than waiting in a cycle.

### `proc://`

The session's read-only `proc://` scheme (`Target::Virtual`) inspects background commands, scripts, and subagents without consuming results. List them with `read proc://`, inspect one with `read proc://bg_N` or `read proc://agent_N`, read a child's result or conversation under `proc://agent_N/…`, and stop one with [kill](#kill). It is the only URL surface for running jobs; [`agent://`](#agent) describes definitions, not children.

| Operation | Result |
| :--- | :--- |
| `read proc://` | One line per job: `bg_N  {status} ({elapsed}, {exit or promotion})  {command first line}` for commands, `bg_N  {status} ({elapsed}, {exit or promotion})  script: {label}` for scripts, or `agent_N  {status[ (details…)]}  {name}  {model}` for children (`name` is the agent name, “subagent”, or “<member> of team_N”). Failed children whose latest run was stopped/killed show `stopped`; compact child details include active tools (up to 2 with targets and `+N more`, or `wait`), `wrapping up`, elapsed time while active, `{N} unread mail`, queued steer/follow-up counts, and `{N} bg` active nested jobs. An empty registry returns `No background jobs.` |
| `read proc://bg_N` | `Job:`, `Command:` (with optional `Tool:` when not `bash`, and `Cwd:`) or `Script:`, `Status: {status} ({elapsed})`, optional `Started via:` (promotion cause), optional `Exit:`, `Output: out://<n>`, plus `Result:` once finished and until the result is delivered (the delivered text lives in the transcript, not the registry) |
| `read proc://agent_N` | `Job:`, `Agent:` (definition name or “subagent”), optional `Team: team_N (member)`, `Model:`, `Session:`, `Status:` (`stopped` when killed; includes elapsed time while active), optional `Active:` while active (up to 2 tool activities with targets and `+N more`, or `wait`), `Turns: {n} / {max}` (or `Turns: {n}` when `max_turns` is 0; plus `(wrapping up)` and `, {k} yield failure(s)` when present), optional `Queued:` (steer/follow-up counts), optional `Unread mail:`, optional `Background jobs:` (active nested job ids and labels). `Latest output:` shows the latest assistant text of the open run: only text written after the child's latest run start counts, so it is absent before a new run writes anything and once the run has ended, and an earlier run's answer never passes for live output. Otherwise `Result:` shows the last completed result, even after delivery (partial results label `paused at turn limit; context intact, use \`send\` to continue`). A distinct undelivered message appears as `Pending message:`; the same payload is never shown twice. If the child log cannot be loaded, the registry status and pending text are still shown with `Child log unavailable: {error}` |
| `read proc://agent_N/result` | Full latest completed-run result, even after delivery; errors if no result exists yet. A trailing slash is also accepted. A line over the 50 KB read budget pages with `read {"path":"proc://agent_N/result","lineBytes":{"line":1,"offset":0}}` (see [paging one long line](#built-in-tool-guidelines-tools)) |
| `read proc://agent_N/result/<json-pointer>` | Selects from a typed result value, in order: the job registry's value for the matching run, then the typed value persisted with the latest result; only when both are absent does it parse the result text as JSON (older or untyped results). The answer is the same before and after the parent receives the delivery. Adds the pointer's leading slash; for example `result/findings/0` selects the first finding. Strings return raw text, other values pretty-printed JSON. Missing pointers or non-JSON fallback text are errors. Typed string values remain strings, even if their text happens to look like JSON |
| `read proc://agent_N/transcript` | Projected conversation, including compaction summaries, not the raw journal. System messages are omitted; tool calls are abbreviated to 200 characters and tool results to their first line (up to 200 characters), with a count of additional lines. Read ranges with a line selector (`proc://agent_N/transcript:200-400`) |

Unknown or unlisted ids return `No job {id}`. Only child ids take the `result`, `result/<json-pointer>` and `transcript` suffixes; every other path, including `/kill`, a run suffix such as `agent_N/2`, and any `bg_N` subpath, fails with `Unsupported proc:// path: {path}. Use proc://, proc://<id>, proc://agent_N/result[/<json-pointer>] or proc://agent_N/transcript.` If the child log cannot be loaded, `result` and `transcript` reads fail with that error rather than substituting pending text.

Reads never consume or acknowledge pending deliveries; a finished job's delivery still follows. Promoted jobs, jobs retaining helpers, child sessions, and jobs rebuilt from the journal are listed; ordinary foreground commands leave no entry. Parent and teammate names are destinations for [send](#send), not URLs exposing their status or transcripts. `proc://` exists only in open sessions: `Axo::schemes` (outside an open session) has none of `proc://`, `agent://`, `tool://`, or `board://`.

### `kill`

`kill` takes a required string `id` and no other properties: `kill {"id":"bg_1"}`, `kill {"id":"agent_1"}`, or `kill {"id":"team_1"}`. It stops a listed command and retained helpers, stops a script, aborts a child's current run without removing the row or preventing later messages, or stops every running member of `team_N`. Single jobs return `Stopping <id>.` when stopped, otherwise `<id> is not running.` (including a valid but unknown id); teams return `Stopping <team_N> (<count> running).`, `<team_N> has no running members.`, or fail with `No team <team_N>`. Both results carry `details: {"id": "<id>", "stopping": <bool>}`, where `stopping` is true only when a running command, script, or busy child was signalled. Invalid ids fail with `<id> is not a job or team id; use bg_N, agent_N, or team_N`. The tool uses the default `Replay::Never` policy.

There are no proc action paths: reads of a `/kill` suffix are unsupported, and all proc writes fail with `<url> is read-only`.

### `agent://`

The session's read-only virtual `agent://` scheme gives each spawnable registered agent or team a direct address, so a mode, skill or other instruction can point at a definition without it being listed in every spawn description. Its prompt guidance reads: `agent://<name> identifies a registered agent or team. Read for a summary; if spawn is available, pass the reference directly as agent.` Reading first is optional; `spawn {"agent":"agent://<name>",…}` resolves the real definition either way.

| Operation | Result |
| :--- | :--- |
| `read agent://<name>` | A short summary: `# Agent: <name>` or `# Team: <name>`, the description when non-empty, for teams `Members:` with the comma-separated public roster names, and `Example if available: spawn {"agent":"agent://<name>","task":"…"}` |
| `read agent://` | Tool error `Use agent://<name> to inspect a registered agent or team.` |
| `read agent://agent_N[/…]` | Migration error pointing to `proc://agent_N[/…]`; child runtime reads moved to [`proc://`](#proc). Definition names cannot contain `_`, so job ids never collide with agent names |

The name must match exactly: no prefix search, suggestions, decoding or path segments. Unknown names, extra paths and `runAs: root` personas return `No spawnable agent or team named {path}`. Hidden, `runAs: subagent` and `runAs: any` definitions are all addressable, but the scheme never lists names. The summary omits the body, team charter and briefs, output schema, file paths and tool or model settings. A team lists only roster names: a member's alias when set, otherwise its agent name. It reads the session's live catalog on every call, so `Session::set_definitions` and `set_layer` replacements and removals are visible immediately. Like `proc://`, it exists only in open sessions.

The scheme grants nothing: a hidden agent was already spawnable by name, and `spawn` still applies the existing root-only, depth, tool-policy and spec checks. Every agent write fails with `<url> is read-only`. Spawning, messaging and stopping are tools, not scheme writes.

### `board://`

The session's read-only virtual `board://` scheme inspects the session Board and shared `# team` channel history without consuming messages. Its prompt guidance reads: `board://: session Board history; board://team (or board://<team_id>): shared # team channel history.` `board` is a reserved harness scheme name alongside `out`, `file`, `skill`, `local`, `proc`, `agent`, and `tool`, and exists only in open sessions.

| Operation | Result |
| :--- | :--- |
| `read board://` | `# board` header followed by session Board broadcasts (`[#<seq>] <sender> (<kind>): ...`), or `(no messages)` when empty |
| `read board://team` | Shared `# team` channel history for the caller's team (or the owner's sole team), with a `Members:` line giving each member's compact inline status shared with `proc://`. Errors with `This session is not in a team. Use board://<team_id>.` when none applies, or `Multiple teams exist (<ids>); specify board://<team_id>.` when an owner has several |
| `read board://<team_id>` | Shared `# team` channel history and `Members:` line for an owned team; unknown ids fail with `No team found for board://{team_id}.` |

Other paths fail with `Unsupported board:// path: <path>. Use board://, board://team, or board://<team_id>.`. Truncated entries append `(truncated; ref: <ref_id>)` (or `(truncated)`). All writes are rejected because `board://` is read-only.

### `send`

`send` takes required strings `to` and `message`, plus optional boolean `steer` (default false) and optional string array `wake`; no other properties are accepted. Destinations are bare ids/keywords (`agent_N`, a unique solo child label, `parent`, `team`, `team_N`, or `all`), never URLs.

| Destination | Behavior |
| :--- | :--- |
| `send {"to":"agent_1","message":"…"}` | Routes a durable child follow-up (or unique solo child label), reviving a parked child and waking an auto-paused child if needed, prefixed with any unread Board catch-up. Returns `Sent to agent_1.` (or `Queued for ...` / `Skipped ...`) |
| `send {"to":"agent_1","message":"…","steer":true}` | Routes a durable child steer, reviving a parked child if needed. Read after the current tool calls finish; an idle child starts a run |
| `send {"to":"parent","message":"…"}` | Sends a mid-run note without ending the child's run and records it on the Board as `MessageKind::Note`; returns `Sent to your parent.`. Delivery is at the parent's next turn boundary or through `wait`, never a steer |
| `send {"to":"team","message":"…"}` (or `team_N`) | Posts to the shared `# team` channel. Omit/empty `wake` logs an FYI (0 deliveries, delivered on catch-up). Pass `wake: ["name", ...]` to wake/revive specific teammates, or `wake: ["team"]` to wake all teammates. If a teammate sends while unread mail is already queued (and the host can steer mid-turn), the post is held back (`held: true`) instead of posted so queued mail arrives immediately below. Owners may pass `steer: true` |
| `send {"to":"all","message":"…"}` | Broadcasts to the session Board and delivers to all currently active descendants in the sender's subtree (optional `steer: true`) |

Every successful send serializes `SendReceipt`: `{"to":"<to>","scope":{"kind":"board"|"team",...},"messageId":"…","seq":<u64?>,"held":<bool?>,"deliveries":[…]}` (each delivery records `sessionId`, `label`, optional `submissionId`/`messageRef`, and tagged `status`). Hosts use 4-arg `Session::send(to, message, steer, wake)` with identical routing, or `Session::broadcast(text, wake)` for user Board posts. Child inputs, team messages, and Board broadcasts retain originating-session `SubmissionProvenance`; see [Coordination receipts](extending.md#coordination-receipts).

Blank text fails with `message must not be blank`. Steering a non-owned/non-steerable destination fails with `Only your subagents can be steered; send to <to> without steer.`. An unknown child id reports `No agent <id>`; an unknown team id reports `No team <id>`. Parent errors distinguish `This session has no parent.`, `Your parent session is not open; nothing was sent.`, and `Your parent no longer tracks this session; nothing was sent.`; roots and forks have no parent route. Self-mail fails with `You are <to>; send to team or to parent.`. Direct teammate DMs fail with `Direct teammate DMs are disabled. Use send(to: "team", wake: ["<to>"], message: ...) to reach <to> on the team channel.`. Other unknown destinations report `No agent named <to>. Your subagents are agent_N; teams are team_N; broadcast is all`, followed by the available parent and team channel routes.

`send` uses the default `Replay::Never` policy, so crash recovery does not repeat a potentially completed send. Board broadcasts to active descendants arrive as `[Board · <from>]` followed by the message content. `# team` deliveries arrive as `[#<seq> · # <label> · <from> -> @<recipient>]` followed by the content (preceded by any unread `[# <label> catch-up]` or `[Board]` catch-up blocks), with axo wrapper tags escaped.

### Results in context

A result not consumed by `wait` reaches the model as a `job_result` custom message, lowered to a user message:

```text
Background job results:

[bg_N] <command>
<result>
```

Script messages use the script label in place of the command. Child messages use the same envelope, with the child row in brackets followed by its catalog agent name (or “subagent”); team rows use “<member> of team_N”. Mid-run notes prefix that label with “message from”. Budget-limited results add “(partial: turn budget exhausted)”. A note does not change the child's run status. See [Child sessions](sessions-and-compaction.md#child-sessions) for durability.

Child result text is capped at 2000 lines or 50 KB before adding notices and escaping wrappers, with a `proc://agent_N/result` pointer for the full result. When the first line alone exceeds the limit (the result may have more lines), delivery is replaced by a notice saying so and pointing to `read {"path":"proc://agent_N/result","lineBytes":{"line":1,"offset":0}}`, or `proc://agent_N/result/<json-pointer>` for part of a JSON result; a multiline result adds that the later lines resume at `proc://agent_N/result:2-`. The pointer always names the latest result, even if the capped delivery was an older run. Command, script, and child deliveries escape axo's fixed wrapper tags (such as `<system>` and `<conversation>`) by changing their opening `<` to `&lt;`; arbitrary host section names are not covered. The journal's `job_end` retains the full, unescaped text.

During a run, automatic row-message delivery occurs at the next turn boundary after the current tool batch; it never counts as a steer or promotes `bash`. A pending row message satisfies `wait` through its result reservation instead. With the session idle, it starts a run of its own unless automatic continuation is latched off by a Stop or an unsuccessful run. A new `prompt` places pending results before the user's message.
