# Axo-Extras

Optional capabilities for [axo](../README.md) hosts, kept out of axo's core in a separate Cargo workspace inside this repository. These are features worth having that not every host wants, or wants done this way. Each crate is built only on axo's public API, to axo's engineering standards, and assumes nothing about its host ([Axome](https://github.com/tophc7/Axome) is one consumer). A host embeds only the crates it wants.

| Crate | What it adds |
|---|---|
| `axo-memory` | Long-term memory: linked Markdown notes in banks, hybrid keyword and vector search (bundled BGE-small embedder), a `memory://` scheme and `memory_search` tool, and capture of durable facts from sessions by a writer agent. AGPL-3.0-or-later ([README](axo-memory/README.md)) |
| `axo-models` | Pinned local model files: verified download onto disk and a typed state (missing, downloading, ready, failed) |
| `axo-pi` | [pi](https://github.com/earendil-works/pi) as a model provider: an axo Bun extension that loads pi's own library, so pi's logins, token refresh, request shaping and HTTP calls serve axo's requests ([README](axo-pi/README.md)) |
| `axo-predict` | Local predictive text for prompt editors: word completion from a personal n-gram engine, plus next-word suggestion with an optional on-device language model ([README](axo-predict/README.md)) |

## Licences

Every crate is MIT (root [LICENSE](../LICENSE)) except `axo-memory`, which is AGPL-3.0-or-later because it ports [Basic Memory](https://github.com/basicmachines-co/basic-memory) (see its [LICENSE](axo-memory/LICENSE) and [NOTICE](axo-memory/NOTICE)).

## Subscription providers

axo speaks wire protocols; these crates sign in to a subscription and plug into axo's provider seam (`Provider::login`, `Provider::transport`, `Provider::list_models`, `Provider::usage`, `compat.toolNamePrefix`).

| Crate | Provider id | What it adds |
|---|---|---|
| `axo-codex` | `openai-codex` | ChatGPT OAuth (browser + loopback on `127.0.0.1:1455`), the account's Codex model list priced from the catalog's `openai` rows (a fixed offline floor until the first listing), usage limits (`wham/usage`: plan, 5-hour and weekly windows, per-model meters, spend cap; `x-codex-*` headers on every response), and the Codex exchange over axo's OpenAI Responses adapter |
| `axo-anthropic-auth` | `anthropic-auth` | claude.ai OAuth (pasted code), the account's Claude models (`/v1/models`, described by the catalog's first-party rows without API pricing; every first-party row while logged out), usage limits (`/api/oauth/usage` and `/api/oauth/profile`: plan, email, 5-hour, weekly and per-model weekly windows, extra usage; `anthropic-ratelimit-unified-*` headers on every response), and the subscription exchange over axo's Anthropic Messages adapter |

## Registering

```rust
models.register("axo-extras", axo_codex::provider(http.clone()))?;
models.register("axo-extras", axo_anthropic_auth::provider()?)?;
```

Credentials live in the `registered/axo-extras/<id>` slots of the host's credential store; axo lists and caches each provider's models per slot.

Usage limits are read through axo: `Models::usage(id)` returns what is known without a request, `Models::refresh_usage(id)` asks the account at most once every five minutes, and `Models::subscribe_usage()` signals changes.

## pi bridge

`axo-pi` is not a `Provider` passed to `models.register`. It is an axo Bun extension, shipped inside the crate, that serves one provider, `pi`, whose models are named `pi/<pi provider>/<pi model>`. The host writes the package into one of its extension roots and enables it like any other extension:

```rust
let changed = axo_pi::write_extension(&extensions_root, &axo_pi::Options::default())?;
// with `axo_pi::EXTENSION_ID` among the enabled extensions:
extensions.configure(&enabled).await?;
```

It needs the host's Bun, and the network the first time: axo's extension manager installs the pinned pi release from npm. Credential modes, login, the runner environment and the limits are in the [crate README](axo-pi/README.md).

## Versioning

`extras/` lives in the `axo` repository and depends on `../crates/*` by path, so core and extras always match in the same commit. Hosts point both core and extras dependencies at the same `axo` git repository (branch or rev) and never need coordinated bumps. `axo-pi`'s extension is written against the in-repo extension SDK version (`sdk` in its `extension.json`).

Two third-party pins still apply to downstream hosts:

- `axo-memory` depends on `rusqlite` with bundled SQLite; its version must equal the host's, because two bundled SQLite copies do not link.
- `candle-core` is temporarily patched to a fork carrying an unreleased fix (see `[patch.crates-io]` in `extras/Cargo.toml`). Patches do not propagate to dependents: a host that uses `axo-predict` or `axo-memory` must carry the same `[patch.crates-io]` line.

## Checks

Run inside the repository's `nix develop` shell (from the repo root, or drop `--manifest-path extras/Cargo.toml` when inside `extras/`):

```sh
nix develop -c cargo nextest run --manifest-path extras/Cargo.toml --workspace   # fast parallel runner (or `cargo test`)
nix develop -c cargo clippy --manifest-path extras/Cargo.toml --workspace --all-targets -- -D warnings
nix develop -c cargo fmt --manifest-path extras/Cargo.toml --all --check
nix develop -c bun test extras/axo-pi/extension                                  # axo-pi's TypeScript
AXO_TEST_BUN=<absolute bun> nix develop -c cargo nextest run --manifest-path extras/Cargo.toml -E 'package(axo-pi)'  # real Bun and pi; installs pi from npm once
cargo run --manifest-path extras/Cargo.toml -p axo-pi --example smoke -- <absolute bun> [pi/<provider>/<model>]      # live, with your pi logins
cargo run --manifest-path extras/Cargo.toml -p axo-codex --example login -- --dir <dir> openai-codex                 # login, then print usage
cargo run --manifest-path extras/Cargo.toml -p axo-codex --example login -- --dir <dir> anthropic-auth --usage       # usage only
```
