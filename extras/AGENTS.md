# Axo-Extras

Optional, host-agnostic capabilities for axo hosts that stay out of axo's core: subscription providers, pi as a model provider, Google Antigravity (`agy acp`) external driver, local model files, predictive text, and long-term memory.

See [../AGENTS.md](../AGENTS.md) for the shared Axo Family layering rules and core code invariants. `extras/` is a separate Cargo workspace excluded from the root workspace so core builds and tests stay fast; its crates depend on `../crates/*` by path, and core crates must never depend on anything under `extras/`.

## What this means in Axo-Extras

- Design each crate as if it shipped inside axo, under axo's embedder-first rule: the crate owns its capability's correctness and efficient defaults; the host owns policy, presentation, and interpretation. Expose anything a host needs as typed data and typed methods.
- Stay host-agnostic. No Axome paths, settings keys, UI assumptions, or Axophyte conventions; the host supplies directories, HTTP clients, credentials, and configuration.
- Each crate is a separate opt-in. A crate depends on another only when its job requires it (`axo-predict` uses `axo-models` for model files); a host embeds only what it wants.
- Build only on axo's public API. If a crate needs a seam axo lacks, add the general seam to `crates/` first, never a workaround here.
- Hold axo's code invariants: no unsafe code (denied workspace-wide), never a std `MutexGuard` across an await, provider streams that report failures as a terminal error event rather than a `Result`, `camelCase` wire and config JSON, and offline deterministic tests (live smoke runs go in `examples/`).

## Living Documentation

- **extras/README.md**: the crate table, provider registration, versioning, and checks. Update it with every crate, API, or behavior change.
- **extras/<crate>/README.md**: the reference for a crate that needs more than a table row (currently `axo-agy`, `axo-predict`, `axo-memory`, and `axo-pi`).
- **extras/upstream-sync.md**: where the subscription providers' wire details came from, the upstream commits they were reconciled at, and every deliberate difference. Update it whenever a mirrored value or a deliberate difference changes.

## Versioning

`axo`, `axo-acp`, `axo-agent`, and `axo-ai` are local path dependencies into `../crates/*`. Two third-party pins still need to match downstream hosts: the `rusqlite` version and the `candle-core` patch (see `extras/README.md` "Versioning"). Keep shared third-party versions in `extras/Cargo.toml` aligned with root `Cargo.toml`.

## Development

Run inside the repository's `nix develop` shell (from repo root, or omit `--manifest-path extras/Cargo.toml` when inside `extras/`):

```bash
cargo clippy --manifest-path extras/Cargo.toml --workspace --all-targets -- -D warnings
cargo nextest run --manifest-path extras/Cargo.toml --workspace   # or `cargo test`
cargo fmt --manifest-path extras/Cargo.toml --all --check
(cd extras/axo-pi/helper && bun run build.ts)                     # links pi, rebuilds the bundle; after any change in helper/
bun test extras/axo-pi/helper                                     # the TypeScript half of axo-pi (needs the link above)
```

`axo-pi` runs a private Bun helper whose TypeScript lives in `extras/axo-pi/helper/`; the crate embeds the committed bundle `helper/dist/pi-helper.js` and pi's manifest `helper/dist/package.json`. The helper pins a commit of pi's main branch (`helper/flake.lock`) and a pi.dev model catalog (`helper/model-catalog.json`), built through pi's own Nix package; `helper/update.fish` moves both to the latest. Rebuild with the first Bun command after changing anything in `helper/` and commit `dist/` with the sources; the `bundle` test fails while it is stale. The acceptance test (`--test bridge`) runs only with `$AXO_TEST_BUN` set to an absolute Bun path and needs no network; without it nextest lists nothing and a direct run prints a skip.

The dev shell compiles workspace crates incrementally and takes dependencies from `sccache`. While iterating, run the clippy command instead of `cargo check`: clippy reports everything check does and the two share no work, so running both costs about twice as much.
