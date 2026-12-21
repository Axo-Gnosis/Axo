# `axo-agy`

Google Antigravity (`agy acp`) external session driver, isolated `axo-bridge` plugin, binary resolver, warm web-search specialist, and account quota usage for `axo`.

Built strictly on `axo` and `axo-acp`'s public APIs inside the `extras/` workspace.

## What it provides

- **External session driver (`Agy::driver_factory`):** Registers driver id `"agy"` on `AxoBuilder::driver`. Runs `agy acp --stdio` under `axo::ProcessSupervisor::spawn_piped`, exposes `axo`'s session tools over an authenticated loopback HTTP `axo-mcp` server, and bridges `agy`'s plugin hooks (`PreToolUse`, `PreInvocation`, `Stop`) through a loopback `AgyHookBridge` for mid-turn steering, exact `toolCallId` correlation, setup/mode synchronization, reviewed `yield` termination, and late-input continuation.
- **Zero pollution of `~/.gemini/`:** Stages an isolated `--gemini-dir` under `<data_dir>/gemini/` (`config/plugins/axo-bridge/` with `plugin.json`, `agents/axo.md`, `agents/axo-search.md`, `hooks.json`, and a SHA-256-checked copy of `axo-agy-hook`) and passes an empty `<data_dir>/empty-ws/` as ACP `session_cwd` so `agy` never discovers untrusted `.agents/hooks.json` in user workspaces while `axo`'s MCP tools still operate on the session's real `cwd`. Reuses OS keyring OAuth without touching `~/.gemini/config/` or `~/.gemini/antigravity-cli/conversations/`.
- **System + Managed binary resolver (`binary` module):** Supports `BinaryPolicy::Auto`, `BinaryPolicy::System`, and `BinaryPolicy::Managed` (default is `Auto`), enforcing `MIN_AGY_VERSION` (`1.5.29`). Managed downloads fetch the official ACP Registry manifest (`https://cdn.agentclientprotocol.com/registry/v1/latest/registry.json`, agent id `antigravity-acp`), require a valid 64-hex `sha256` digest, reject path-traversal entries on extraction, and swap atomically.
- **Warm web-search specialist (`Agy::search` / `Agy::search_tool`):** Lazily starts a warm `agy acp --agent axo-search` worker (`excludeDefaultComponents: true`, `inheritMcp: false`, `tools: [search_web]`), reusing one process across queries and reaping it after 5 minutes of idle time. `Agy::search_tool(SearchToolOptions)` wraps it as an `axo::HostTool` usable on any native or external session.
- **Account quota usage (`Agy::usage` and `SessionDriverFactory::usage`):** Runs `agy usage --json` under `ProcessSupervisor`, maps quota pools into `axo_ai::AccountUsage` (`5h` and `weekly` windows, reset timestamps, plan name cached from ACP `_meta.antigravity.tier.name`), and returns `Ok(None)` in API-key no-quota mode. Note: `agy usage` does not accept `--gemini-dir`, so invoking it touches `agy`'s CLI log without creating conversations or touching `~/.gemini/config/`.

## Hook forwarder binary (`axo-agy-hook`)

`axo-agy` ships a pure-`std` `[[bin]]` named `axo-agy-hook` (zero async runtime, ~1.7 ms invocation latency) that `agy`'s plugin runner executes on `PreToolUse`, `PreInvocation`, and `Stop`.

`plugin::stage` resolves `axo-agy-hook` in order:
1. Explicit `AgyOptions::hook_binary`.
2. Next to `std::env::current_exe()` (and one level up for Cargo `deps/` and `examples/`).
3. `PATH`.

The binary is copied (never symlinked, matching `agy`'s plugin validation) into `<data_dir>/gemini/config/plugins/axo-bridge/` when its SHA-256 stamp changes. Hosts packaging `axo-agy` should ship `axo-agy-hook` beside their main executable or pass `AgyOptions::hook_binary`.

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

// Optional: expose AGY web search as a host tool on any session.
let web_search = agy.search_tool(SearchToolOptions::default());
# let _ = (axo, web_search);
# Ok(())
# }
```

## Checks & Live Smoke Suite

Run inside `nix develop`:

```sh
# Deterministic offline tests (binary manager, plugin staging, hook binary, hook bridge, search worker, usage parser)
cargo clippy --manifest-path extras/Cargo.toml -p axo-agy --all-targets -- -D warnings
cargo nextest run --manifest-path extras/Cargo.toml -p axo-agy

# Build hook forwarder and run live end-to-end smoke suite against a signed-in local `agy`
cargo build --manifest-path extras/Cargo.toml -p axo-agy --bin axo-agy-hook
cargo run --manifest-path extras/Cargo.toml -p axo-agy --example agy_smoke -- --model agy/gemini-helium:low
```
