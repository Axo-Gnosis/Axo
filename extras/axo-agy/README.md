# `axo-agy`

Google Antigravity (`agy acp`) for `axo`: an external session driver, sign-in, toolless completion, web search, account quota usage, conversation cleanup, and `agy` binary management, all owned by one `Agy` handle.

Built strictly on `axo` and `axo-acp`'s public APIs inside the `extras/` workspace.

## What it provides

- **One runtime owner (`Agy`):** `Agy::new` stages the isolated directories and never needs the `agy` binary or `axo-agy-hook`, so a host can create it and register the driver as soon as Antigravity is enabled. It holds the binary state, the plan name last seen on a session, a short-lived sign-in status cache, and the two warm workers. Clones share it; `Agy::shutdown` stops the workers.
- **External session driver (`Agy::driver_factory`):** a `SessionDriverFactory` for driver id `DRIVER_ID` (`"agy"`, model selectors `agy/<model>`). Sessions run `agy acp --stdio` under `ProcessSupervisor::spawn_piped`, expose `axo`'s session tools over an authenticated loopback `axo-mcp` server, and bridge `agy`'s plugin hooks (`PreToolUse`, `PreInvocation`, `PostInvocation`, `Stop`) through `AgyHookBridge` for mid-turn steering, exact `toolCallId` correlation, setup and mode sync, reviewed `yield`, late-input continuation, offloaded tool images or oversized text, and detached long-running tool continuations past `agy`'s 180 s MCP tool-call timeout. The factory's account hooks (`usage`, `complete`, `auth_status`, `login`, `logout`) answer from the same `Agy`.
- **Compaction and cleanup:** manual compaction swaps to a fresh `agy` conversation seeded with the compacted context in `_meta.antigravity.systemPrompt.append`. Conversations `axo` no longer uses (finished side forks, the conversation retired by compaction, `navigate` error cleanup via `discard_session`, deleted sessions via `SessionDriverFactory::delete_session`, and every warm-worker request) have their files removed from the isolated `home/.gemini/` directory.
- **Zero pollution of `~/.gemini/`:** stages an isolated `--gemini-dir` under `<data_dir>/home/.gemini/` (shared by both `Credentials::Shared` and `Credentials::Separate` so switching credential modes never splits conversations) with `config/plugins/axo-bridge/` (`plugin.json`, the `axo`, `axo-search`, and `axo-complete` agents, `hooks.json`, and a SHA-256-checked copy of `axo-agy-hook`) and passes an empty `<data_dir>/empty-ws/` as ACP `session_cwd`, so `agy` never discovers `.agents/hooks.json` in user workspaces while `axo`'s tools still run in the session's real `cwd`.
- **Credential mode (`AgyOptions::credentials`):** `Credentials::Shared` (default) reuses the system `agy` CLI's login (OS keyring and `~/.gemini/`) without touching `~/.gemini/config/` or `~/.gemini/antigravity-cli/conversations/`; signing in or out affects both. `Credentials::Separate` isolates `agy` inside `<data_dir>/home/` (`0700` on Unix) with isolated `HOME` / XDG directories and `AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1`, so `axo-agy` keeps its own file-backed login and never reads or writes the system `agy` CLI's credentials or the OS keyring.
- **Binary state (`Agy::ensure_binary`, `Agy::update_managed`, `Agy::binary_state`, `Agy::subscribe_binary`):** `BinaryPolicy::Auto` (default) uses a supported `agy` on `PATH`, else a managed install, downloading one when neither exists; `BinaryPolicy::PathOnly` uses only `PATH` and never downloads; `BinaryPolicy::Managed` always manages its own copy; `BinaryPolicy::System` takes an exact path with no version check. A `PATH` binary must report at least `MIN_AGY_VERSION` (`1.5.29`) from `agy --version`; under `Auto` an older one falls through to the managed copy. `PATH` is the one in `AgyOptions::env` over the host environment. Downloads read the official ACP Registry (agent id `antigravity-acp`), require a valid SHA-256, reject path traversal on extraction, and swap atomically. Every resolution, progress step, and failure is published on `subscribe_binary`; after `update_managed` the published binary is the one in effect (under `Auto` a `PATH` binary still wins). Dropping `ensure_binary`'s future cancels a download. Until `ensure_binary` runs, or another operation resolves the binary, the state is `BinaryState::Missing`.
- **Hook status (`Agy::hook_status`):** where `axo-agy-hook` resolves, or why it does not. Driver sessions need it; search and completion do not.
- **Sign-in (`Agy::auth_status`, `Agy::login`, `Agy::logout`):** `agy login --status` (answer cached for 30 seconds per binary, dropped after a successful login or logout), interactive `agy login --no-browser` through `LoginInteraction` (authorization URL, then the pasted code), and `agy logout`. Short commands run with stdin closed; dropping a future kills the process group.
- **Toolless completion (`Agy::complete`):** one-shot answers on a warm `agy acp --agent axo-complete` worker that rejects every tool request; used for cross-backend side answers, summaries, backend switches, and seeded forks through `SessionDriverFactory::complete`.
- **Web search (`Agy::search`, `Agy::search_tool`):** a warm `agy acp --agent axo-search` worker (`inheritMcp: false`, `tools: [search_web]`) granting only search, fetch, and think tools; defaults to `gemini-helium` at low thinking. `search_tool` wraps it as an `axo::HostTool` for any session. Both workers reuse one process per binary, open a fresh ACP session per request, and stop after 5 minutes idle.
- **Account quota usage (`Agy::usage`):** `agy usage --json` mapped into `axo_ai::AccountUsage` (`5h` and `weekly` windows, reset times, plan name from `_meta.antigravity.tier.name`); `Ok(None)` without a binary or in API-key mode. `agy usage` takes no `--gemini-dir`, so it touches `agy`'s CLI log but creates no conversations.

## Hook forwarder binary (`axo-agy-hook`)

`axo-agy` ships a pure-`std` `[[bin]]` named `axo-agy-hook` (no async runtime, ~1.7 ms per invocation) that `agy`'s plugin runner executes on `PreToolUse`, `PreInvocation`, `PostInvocation`, and `Stop`.

It resolves in order:
1. Explicit `AgyOptions::hook_binary`.
2. Next to `std::env::current_exe()` (and one level up for Cargo `deps/` and `examples/`).
3. `PATH`.

The binary is copied (never symlinked, matching `agy`'s plugin validation) into `<data_dir>/home/.gemini/config/plugins/axo-bridge/` when its SHA-256 stamp changes. Hosts packaging `axo-agy` ship `axo-agy-hook` beside their executable or pass `AgyOptions::hook_binary` (`cargo build -p axo-agy --bin axo-agy-hook`).

## Registering with `Axo`

```rust,no_run
use std::sync::Arc;
use axo::{Axo, JsonlStore, ProcessSupervisor, Supervision};
use axo_agy::{Agy, AgyOptions, SearchToolOptions};

# async fn example(models: Arc<axo_ai::Models>, state: std::path::PathBuf) -> Result<(), Box<dyn std::error::Error>> {
let supervisor = ProcessSupervisor::new(Supervision::ProcessGroup);
let agy = Agy::new(supervisor, reqwest::Client::new(), AgyOptions::new(state.join("agy")))?;

let axo = Axo::builder(models, Arc::new(JsonlStore::new(state.join("sessions"))))
    .driver(agy.driver_factory())?
    .build();

// Resolve or download the binary in the background; follow `agy.subscribe_binary()`.
let installer = agy.clone();
tokio::spawn(async move { installer.ensure_binary().await });

// Optional: expose Antigravity web search as a host tool on any session.
let web_search = agy.search_tool(SearchToolOptions::default());
# let _ = (axo, web_search);
# Ok(())
# }
```

## Checks & Live Smoke Suite

Run inside `nix develop`:

```sh
# Deterministic offline tests (binary state, plugin staging, hook binary, hook bridge, warm workers, sign-in and usage over fake scripts)
cargo clippy --manifest-path extras/Cargo.toml -p axo-agy --all-targets -- -D warnings
cargo nextest run --manifest-path extras/Cargo.toml -p axo-agy

# Build the hook forwarder and run the live smoke suite against a signed-in local `agy`
cargo build --manifest-path extras/Cargo.toml -p axo-agy --bin axo-agy-hook
cargo run --manifest-path extras/Cargo.toml -p axo-agy --example agy_smoke -- --model agy/gemini-helium:low
```
