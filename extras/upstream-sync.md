# Upstream sync

The subscription providers copy wire details from other harnesses: client ids, endpoints, headers and request shapes that their vendors do not document. This file records where each one came from, the commit it was last reconciled at, every wire value that matters, and each deliberate difference with its reason, so drift can be checked without rereading the sources.

## How to check for drift

1. Clone or update pi (`https://github.com/earendil-works/pi`) and omp (`https://github.com/can1357/oh-my-pi`).
2. For each section below, run `git log <recorded commit>..HEAD -- <mirrored paths>` in each repository and read those diffs.
3. Compare the wire values listed here against the current upstream files, even when the log is empty: a value can move to a file not listed here.
4. Report per section: nothing changed, changed but cosmetic, or changed and needs a port, with commit links.

Never edit the recorded commits while checking; a person updates them after reconciling. Never run a login or a model request as part of a check.

## `axo-codex`

Reference: pi. Early warning: omp, which often picks up ChatGPT changes first.

**Mirrors**, reconciled at pi `2950b7420` and omp `5aef6af`:

| axo | pi | omp |
|---|---|---|
| `axo-codex/src/login.rs` | `packages/ai/src/auth/oauth/openai-codex.ts`, `device-code.ts` | |
| `axo-oauth/src/lib.rs` | `packages/ai/src/auth/oauth/pkce.ts`, `callback-server.ts` | |
| `axo-codex/src/transport.rs` | `packages/ai/src/api/openai-codex-responses.ts` (`buildRequestBody`, `parseErrorResponse`, headers) | `packages/ai/src/providers/openai-codex-responses.ts` |
| `axo-codex/src/models.rs` | | `packages/catalog/src/wire/codex.ts` |
| `crates/axo-ai/src/api/responses_socket.rs` (core WebSocket mode Codex runs on) | `packages/ai/src/api/openai-codex-responses.ts` (socket cache, continuation, fallback) | `packages/ai/src/providers/openai-responses-session.ts` |

**Wire values**

- Client id `app_EMoamEEZ73f0CkXaXp7hrann`; auth server `https://auth.openai.com`.
- Auth paths: `/oauth/authorize`, `/oauth/token`, `/api/accounts/deviceauth/usercode`, `/api/accounts/deviceauth/token`, `/codex/device` (shown to the user), `/deviceauth/callback` (the device flow's redirect URI).
- Browser redirect `http://localhost:1455/auth/callback`; scope `openid profile email offline_access`; authorize extras `id_token_add_organizations=true`, `codex_cli_simplified_flow=true`, `originator`.
- Device flow: polls at the server's interval (at least 1 s), `slow_down` adds 5 s, 403 and 404 mean pending, gives up after 15 minutes of polling (including pending headers and bodies, not the subsequent code exchange).
- Account id claim `https://api.openai.com/auth` → `chatgpt_account_id`, sent as `chatgpt-account-id`.
- Backend `https://chatgpt.com/backend-api`, path `/codex/responses`; model list `/codex/models?client_version=999.0.0`; usage `/wham/usage` and `x-codex-{primary,secondary}-*` response headers.
- `openai-beta`: `responses=experimental` over HTTP, `responses_websockets=2026-02-06` on the WebSocket handshake.
- Body defaults: `text.verbosity: "low"`, default `instructions`, no `max_output_tokens`.
- WebSocket: 15-second connect, 5-minute idle, 45-minute maximum age (the server closes at 60); error codes `previous_response_not_found` and `websocket_connection_limit_reached`.

**Deliberate differences**

- `originator: axo` (pi sends `pi`, omp `omp`).
- No zstd request compression.
- The system prompt goes out as axo's Responses adapter sends it (a leading developer item for reasoning models, system otherwise), not pi's Codex instructions.
- No app-caught redirect (pi `a777bd5ff`); the loopback races a pasted answer instead.
- Session headers come from axo's adapter; the Codex rewrite only cuts valid UTF-8 values to 64 characters. Opaque bytes pass through unchanged.
- The WebSocket lives in axo's core Responses adapter, not this crate, and drops `stream`, `stream_options` and `background` from `response.create` (omp; pi sends them).
- omp-only headers and scopes (`api.connectors.*`, `x-codex-*` request headers, `version`) are not sent.

## `axo-anthropic-auth`

Reference: pi. Early warning: omp.

**Origin**: written from `cb7337/agentuse-claude-code-provider` at `b3240daa` and `querymt/anthropic-auth` at `1ba0fa0a`; neither is watched.

**Mirrors**, reconciled at pi `2950b7420` and omp `5aef6af`:

| axo | pi | omp |
|---|---|---|
| `axo-anthropic-auth/src/login.rs` | `packages/ai/src/auth/oauth/anthropic.ts` | `packages/ai/src/registry/oauth/anthropic.ts` |
| `axo-anthropic-auth/src/transport.rs` | `packages/ai/src/api/anthropic-messages.ts` (OAuth headers) | `packages/ai/src/providers/claude-code-*.ts` |

**Wire values**

- Client id `9d1c250a-e61b-44d9-88ed-5944d1962f5e`.
- Authorize `https://claude.ai/oauth/authorize`; token `https://platform.claude.com/v1/oauth/token`; copy-code redirect `https://platform.claude.com/oauth/code/callback`.
- Browser callback `http://localhost:<port>/callback`, preferring port 53692, else any free port.
- Scopes: `org:create_api_key user:profile user:inference user:sessions:claude_code user:mcp_servers user:file_upload`.
- Requests: `anthropic-beta: oauth-2025-04-20`; first system block "You are Claude Code, Anthropic's official CLI for Claude."; destination `https://api.anthropic.com/v1/messages?beta=true`.

**Deliberate differences**

- Tool names are sent unchanged. pi maps them to Claude Code's names, omp prefixes `_`. Measured on 2026-12-15 on an account with extra usage disabled, where a request classified as third-party would fail: plain and `_`-prefixed names, with axo's full system prompt and all 16 of its tools, on Fable 5.2 and Opus 5.5, were all billed to the plan (`anthropic-ratelimit-unified-status: allowed`, `representative-claim: five_hour`). If plain names start failing, rename in this crate's transport and map names back leniently; never fail a response over a name.
- User-Agent `axo/<version>`, no `x-app: cli`, no `claude-code-20250219` beta, no omp fingerprint (billing header, `metadata.user_id`, attribution headers). The same measurement billed these requests to the plan.
- The OAuth state is separate from the PKCE verifier (pi reuses the verifier), and pasted input must carry the state.

**Not yet verified live**: a fresh six-scope login, and refreshing a token issued by the old console endpoint at `platform.claude.com`.

## `axo-pi`

Runs pi's own library, so it mirrors no wire values. It pins a commit of pi's main branch in `axo-pi/helper/flake.lock` and the pi.dev model catalog generated from main in `axo-pi/helper/model-catalog.json`; `axo-pi/helper/update.fish` moves both, and the review steps are in [its README](axo-pi/README.md#moving-pi).

**Reconciled at** pi `000e023a0` (main, 2026-12-21; npm `1.10.0` plus unreleased work), catalog `sha256-e5628199…`, reviewed against `v1.10.0` through the `Unreleased` changelogs and the diffs of the types the helper uses (`AuthPrompt`, `AuthInteraction`, `ClientIdentity`, `ModelRuntime`, `SettingsManager`, the bundled login loaders). All of it was additive. Adopted: a `select` login prompt's `default` goes to the host's `LoginSelect::default`, and requests carry the `pi-coding-agent` product token pi's agent sends.

**Deliberate differences**

- No `catchRedirect`: axo's login interaction has no seam for a host to catch a browser redirect, so pi's own loopback listener and a pasted redirect URL serve the sign-in.
- No `ModelRuntime.dispose()`: the helper keeps one runtime for its whole life and never retires it.

## `axo-agy`

Drives Google Antigravity (`agy acp`) over ACP + HTTP MCP + isolated `agy` plugin hooks, and fetches managed releases from the official ACP Registry.

**Reconciled at** `agy` `1.6.1` (live-verified 2026-12-21 on `gemini-helium:low`) and ACP Registry `v1/latest` (`antigravity-acp` `1.5.32`).

**Wire & CLI values**

- Launch command: `agy acp --stdio --disable-telemetry --include-default-customizations=false --gemini-dir <abs-dir> --agent <axo|axo-search|axo-complete>` (minimum supported version `MIN_AGY_VERSION = "1.5.29"`, checked for `PATH` binaries against `agy --version`, which prints the bare version, e.g. `1.6.1`).
- Isolation: `<data_dir>/gemini/config/plugins/axo-bridge/` holds `plugin.json`, `agents/axo.md` (`excludeDefaultComponents: true`, `inheritMcp: true`, `tools: []`), `agents/axo-search.md` (`excludeDefaultComponents: true`, `inheritMcp: false`, `tools: [search_web]`), `hooks.json` (`PreToolUse` with `matcher: "*"`, `PreInvocation`, `Stop`, each `timeout: 3`), and a regular-file copy (not symlink) of `axo-agy-hook`. ACP `session/new.cwd` points to `<data_dir>/empty-ws/` so repo `.agents/hooks.json` never runs inside `agy`.
- ACP `_meta.antigravity` extensions:
  - `session/new` / `session/resume`: `_meta.antigravity.systemPrompt.append` delivers `axo`'s guidance and `call_mcp_tool` catalog.
  - `session/new` / `session/resume` responses: `_meta.antigravity.tier.name` caches the account plan name.
  - `usage_update` `_meta.antigravity.turnUsage` (`inputTokens`, `outputTokens`, `cachedInputTokens` / `cachedReadTokens`, `reasoningTokens`, `totalTokens`) populates per-turn usage.
  - Config options (`session/set_config_option`): `"model"` and `"thought_level"` (`none`, `low`, `medium`, `high`, `xhigh`, `max`); re-applied after `session/resume` because `agy` resets the model to default on resume.
- Tool call wrapping: `agy` routes dynamic HTTP MCP tools through `call_mcp_tool` with `ServerName: "axo"`, `ToolName`, and `Arguments`, and reports titles like `MCP Tool <name>`; `AgyAdapter::unwrap_tool_call` unwraps both back to canonical `axo` tool names and arguments.
- MCP tool-call timeout: `agy` (`McpClientSessionInstance.callToolMCP`, verified on `1.6.4` and `1.6.7`) enforces a hardcoded 180 s (`3m`) per-call timeout that is not reset by `notifications/progress` and cannot be configured via ACP `session/new.mcpServers` (`cli/acp/mcp.FromConfig` leaves `TimeoutSeconds` unset). `AgyAdapter::mcp_tool_call_timeout` mirrors this as `MCP_TOOL_CALL_TIMEOUT = Duration::from_secs(180)` so `axo-acp` detaches long-running tools 30 s early and delivers their results via continuation prompt.
- Hook protocol (`axo-agy-hook`): `PreToolUse` reads `conversationId` and `toolCall { id | toolCallId, name, args | arguments }` and replies with `{"decision": "allow"}` or `{"decision": "deny", "reason": "..."}`; `PreInvocation` reads `conversationId` and `invocationNum` and replies with `{"injectSteps": [...]}` (`systemMessage`/`userMessage`) or `{"terminationBehavior": "terminate"}`; `Stop` reads `conversationId`, `terminationReason`, and `continuationActive` and replies with `{"decision": "continue", "reason": "..."}`. All hook events filter strictly by `conversationId` (`Main` vs `Side` vs unknown).
- Quota usage: `agy usage --json` outputs `{ "status": "success", "command": { "data": { "groups": [{ "name", "buckets": [{ "id", "name", "window", "remaining_fraction", "reset_time" }] }] } } }`.
- ACP Registry manifest: `https://cdn.agentclientprotocol.com/registry/v1/latest/registry.json`, entry `id == "antigravity-acp"`, `distribution.binary.<os>-<arch>` (`.tar.gz` with `cmd: "./antigravity"` on Linux/macOS, raw `.exe` with `cmd: "./cli_windows_x64.exe"` on Windows).

**Deliberate differences**

- Never runs `agy acp --login` without explicit host invocation (`Agy::login`) and never reads or modifies `~/.gemini/config/` or `~/.gemini/antigravity-cli/conversations/`.
- `agy usage --json` does not accept `--gemini-dir` on `1.6.1`, so usage refreshes open `agy`'s CLI log without creating conversations.
- Offline fallback catalog lists 8 Gemini/Antigravity models until the first live `session/new` returns live `configOptions`.
