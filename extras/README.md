# Axo-Extras

Optional capabilities for [axo](../README.md) hosts, kept out of axo's core in a separate Cargo workspace inside this repository. These are features worth having that not every host wants, or wants done this way. Each crate is built only on axo's public API, to axo's engineering standards, and assumes nothing about its host ([Axome](https://github.com/tophc7/Axome) is one consumer). A host embeds only the crates it wants.

| Crate | What it adds |
|---|---|
| `axo-agy` | Google Antigravity (`agy acp`) through one `Agy` handle: external session driver (`agy`) with isolated `axo-bridge` plugin and `axo-agy-hook`, compaction and conversation cleanup, sign-in, toolless completion, warm web search, `agy usage --json` quota, and binary state (`PATH` with a minimum version, `PATH` only, or ACP Registry managed installs) ([README](axo-agy/README.md)) |
| `axo-memory` | Long-term memory: linked Markdown notes in banks, hybrid keyword and vector search (bundled BGE-small embedder), a `memory://` scheme and `memory_search` tool, and capture of durable facts from sessions by a writer agent. AGPL-3.0-or-later ([README](axo-memory/README.md)) |
| `axo-models` | `ModelSpec::download` uses the host HTTP client and reports `ModelState` over a watch channel. New files are checked against size and SHA-256; `is_complete` and reuse check size only |
| `axo-oauth` | Login plumbing shared by the subscription providers: PKCE, `random_token` for independent 32-byte URL-safe draws, the loopback server a browser login redirects to, and its race with a pasted answer. A library for provider crates; hosts do not register it |
| `axo-pi` | [pi](https://github.com/earendil-works/pi) as model providers: one `pi-<name>` provider per account pi has on file, served by a private Bun helper running pi's own library, so pi's logins, token refresh, request shaping and HTTP calls serve axo's requests; typed sign-in and sign-out ([README](axo-pi/README.md)) |
| `axo-predict` | Local predictive text for prompt editors: word completion from a personal n-gram engine, plus next-word suggestion with an optional on-device language model ([README](axo-predict/README.md)) |
| `axo-steps` | Optional execution-checklist `HostTool` (`steps`) and default prompt guidance that validate a full ordered step list and record branch-scoped `Entry::Steps` snapshots through `SessionTools::set_steps` |

## Licences

Every crate is MIT (root [LICENSE](../LICENSE)) except `axo-memory`, which is AGPL-3.0-or-later because it ports [Basic Memory](https://github.com/basicmachines-co/basic-memory) (see its [LICENSE](axo-memory/LICENSE) and [NOTICE](axo-memory/NOTICE)).

## Subscription providers

axo speaks wire protocols; these crates sign in to a subscription and plug into axo's provider seam (`Provider::auth`, `Provider::transport`, `Provider::list_models`, `Provider::usage`, `Provider::rewrite`).

| Crate | Provider id | What it adds |
|---|---|---|
| `axo-codex` | `openai-codex` | ChatGPT OAuth (browser with a loopback on `127.0.0.1:1455`, or device code), the account's Codex model list priced from the catalog's `openai` rows (a fixed offline floor until the first listing), usage limits (`wham/usage`: plan, 5-hour and weekly windows, per-model meters, spend cap; `x-codex-*` headers on final HTTP responses and fresh upgrades passed to decoding, not socket reuse), and the Codex exchange over axo's OpenAI Responses adapter, on its per-session WebSocket (`compat.websocket`; HTTP when the socket is unusable) |
| `axo-anthropic-auth` | `anthropic-auth` | claude.ai OAuth (browser with a loopback on `127.0.0.1:53692` or any free port, or a pasted code), the account's Claude models (`/v1/models`, described by the catalog's first-party rows without API pricing; every first-party row while logged out), usage limits (`/api/oauth/usage` and `/api/oauth/profile`: plan, email, 5-hour, weekly and per-model weekly windows, extra usage; `anthropic-ratelimit-unified-*` headers on final HTTP responses, including errors), and the subscription exchange over axo's Anthropic Messages adapter |

## Registering

```rust
models.register("axo-extras", axo_codex::provider(http.clone()))?;
models.register("axo-extras", axo_anthropic_auth::provider()?)?;
```

`openai-codex` ("OpenAI Codex") declares only a login, whose requests carry the account id from the token as `chatgpt-account-id`; a stored or configured API key is not used. `anthropic-auth` ("Claude subscription") declares only a login, whose requests carry the access token as a bearer `authorization` header and never an `x-api-key`. Hosts render both from `Models::status(id)`. Both logins start with a `LoginSelect` between the browser login and a headless one (device code for Codex, a copied code for Claude) whose `default` is the browser; a host may pick it without asking.

The Codex client passed to `provider` serves login, model listing, usage and HTTP inference. WebSocket upgrades use a separate HTTP/1.1 client. Supply `ModelsOptions::websocket_client` too if proxy or TLS settings must apply to both. Codex device polling stops after 15 minutes, including pending response reads. Treat pasted browser codes as secrets.

Credentials live in the `registered/axo-extras/<id>` slots of the host's credential store; axo lists and caches each provider's models per slot.

Where each provider's wire details come from, and how to check them against pi and omp, is in [upstream-sync.md](upstream-sync.md).

Usage limits are read through axo: `Models::usage(id)` returns what is known without a request, `Models::refresh_usage(id)` asks the account at most once every five minutes, and `Models::subscribe_usage()` signals changes.

## pi bridge

`axo-pi` is not a `Provider` passed to `models.register`. `Pi::start` publishes one provider per account pi has on file, `pi-<pi provider id>` (for example `pi-openai-codex`), and needs only the host's Bun. Usage, credential modes, sign-in and the limits are in the [crate README](axo-pi/README.md).

## External harness drivers

`axo-agy` provides `Agy`, the single owner of everything Antigravity. `Agy::driver_factory` is an `axo::SessionDriverFactory` (built on `axo` and `axo-acp`) for driver `"agy"` (`DRIVER_ID`); register it on `AxoBuilder::driver` as soon as Antigravity is enabled, since `Agy::new` needs neither the binary nor `axo-agy-hook`. It pairs an isolated `--gemini-dir` plugin (`axo-bridge` + `axo-agy-hook`) with `axo-acp`'s loopback MCP server and answers the factory's account hooks (usage, sign-in, toolless completion) from `Agy`, with `Credentials::Shared` (default) or `Credentials::Separate` inside `data_dir`. Binary state is published on `Agy::subscribe_binary` and driven by `Agy::ensure_binary` / `Agy::update_managed`; `PATH` binaries must meet `MIN_AGY_VERSION`, and `BinaryPolicy::PathOnly` never downloads. `Agy::hook_status`, `Agy::search` / `Agy::search_tool`, and `Agy::usage` round it out. See the [crate README](axo-agy/README.md) and [upstream-sync.md](upstream-sync.md#axo-agy).

## Versioning

`extras/` lives in the `axo` repository and depends on `../crates/*` by path, so core and extras always match in the same commit. Hosts point both core and extras dependencies at the same `axo` git repository (branch or rev) and never need coordinated bumps. `axo-pi`'s helper pins a commit of pi's main branch and a pi.dev model catalog (`helper/flake.lock`, `helper/model-catalog.json`); the crate README says how to move them.

Two third-party pins still apply to downstream hosts:

- `axo-memory` depends on `rusqlite` with bundled SQLite; its version must equal the host's, because two bundled SQLite copies do not link.
- `candle-core` is temporarily patched to a fork carrying an unreleased fix (see `[patch.crates-io]` in `extras/Cargo.toml`). Patches do not propagate to dependents: a host that uses `axo-predict` or `axo-memory` must carry the same `[patch.crates-io]` line.

## Checks

Run inside the repository's `nix develop` shell (from the repo root, or drop `--manifest-path extras/Cargo.toml` when inside `extras/`):

```sh
nix develop -c cargo nextest run --manifest-path extras/Cargo.toml --workspace   # fast parallel runner (or `cargo test`)
nix develop -c cargo clippy --manifest-path extras/Cargo.toml --workspace --all-targets -- -D warnings
nix develop -c cargo fmt --manifest-path extras/Cargo.toml --all --check
nix develop -c bun test extras/axo-pi/helper                                     # axo-pi's TypeScript (after `bun run build.ts` there links pi)
AXO_TEST_BUN=<absolute bun> nix develop -c cargo test --manifest-path extras/Cargo.toml -p axo-pi --test bridge   # real Bun and pi, offline
cargo run --manifest-path extras/Cargo.toml -p axo-pi --example smoke -- <absolute bun> [list | logins | <provider>/<model>] [separate]   # live, with your pi logins
cargo build --manifest-path extras/Cargo.toml -p axo-agy --bin axo-agy-hook && cargo run --manifest-path extras/Cargo.toml -p axo-agy --example agy_smoke -- --model agy/gemini-helium:low   # live, with your local agy login
cargo run --manifest-path extras/Cargo.toml -p axo-codex --example login -- --dir <dir> openai-codex                 # login, then print usage
cargo run --manifest-path extras/Cargo.toml -p axo-codex --example login -- --dir <dir> anthropic-auth --usage       # usage only
cargo run --manifest-path extras/Cargo.toml -p axo-codex --example stream -- --auth <dir>/auth.json gpt-6.1-sol    # a two-turn tool loop over the socket; reads the token, never refreshes
```
