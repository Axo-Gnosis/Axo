# axo-pi

[pi](https://github.com/earendil-works/pi) as axo model providers. People who use pi and are signed in there get the same models in an axo host, and pi's own code does the work: it signs in, refreshes tokens, shapes each request and makes the HTTP call. Nothing is installed by hand, nothing is downloaded at run time, and no `pi` program is needed.

The crate runs pi's library (`@earendil-works/pi-coding-agent`, pinned to a commit of pi's main branch; see [Moving pi](#moving-pi)) in a private Bun helper process and publishes one axo provider per account pi has on file, for example `pi-openai-codex` ("OpenAI Codex"). Hosts treat those providers like any other: they appear in `Models::providers`, render from `Models::status`, and take requests through `Models`.

## Adding it to a host

```rust
let pi = axo_pi::Pi::start(
    &models,                        // the host's axo_ai::Models
    supervisor.clone(),             // Arc<axo::ProcessSupervisor>
    axo_pi::Options {
        bun: bun_path,              // the Bun that runs the helper
        dir: data_dir.join("pi"),   // a directory this crate owns
        env,                        // the helper's whole environment (axo::EnvMap)
        credentials: axo_pi::Credentials::Shared,
        ambient: false,
    },
)?;
```

`Pi::start` must run inside a Tokio runtime and returns at once; it fails only when `dir` cannot be prepared. It publishes the providers it saw last time (from `<dir>/accounts.json`), starts the helper in the background, and replaces them with the live set once pi has answered. Keep the `Pi` (clones share one helper) for sign-in and status; dropping every clone stops the helper, and `Pi::shutdown` stops it and removes the providers.

`dir` holds the helper bundle (`pi-helper.js`) and pi's package manifest beside it (`package.json`, from which pi reads its own version; both rewritten when the crate's copy differs), the accounts cache, pi's catalog cache (`models-store.json`), the helper's socket (in a private `run-*` directory while it starts) and, with `Credentials::Separate`, pi's login and model files. Keep its path short: the socket path must fit the Unix limit of 107 bytes.

**The helper's environment is the host's choice.** `Options::env` is all the helper gets, and pi reads it:

| Variable | Why |
|---|---|
| `HOME` | Where pi's agent directory (`~/.pi/agent`) is, for shared credentials |
| `PI_CODING_AGENT_DIR` | Overrides that directory |
| `PATH` | For helpers a pi provider may start |
| Provider key variables (`ANTHROPIC_API_KEY`, ...) | Used by pi for requests; they publish a provider only with `ambient` (below) |
| `HTTPS_PROXY`, `HTTP_PROXY`, `NO_PROXY` | Bun's HTTP calls honour them |
| `PI_OFFLINE` | Set to stop pi fetching model catalogs. Requests still go out |

## What appears, and when

One provider per pi provider **on file**, with id `pi-<pi provider id>` (`axo_pi::PREFIX` is `"pi-"`) and pi's display name. Its models keep pi's model ids (`pi-openai-codex/<pi model id>`), are `api: "provider-encoded"` (axo runs no adapter of its own; the helper hands the request to pi), and carry pi's prices. The ids never collide with axo's own `openai-codex` or `openrouter`.

On file means pi holds the credential in its own files:

| How pi has it | `Account::method` | `Models::status` actions |
|---|---|---|
| A subscription login pi stored | `Oauth` | login (sign in again), logout |
| An API key pi stored | `ApiKey` | login, logout |
| A key in pi's `models.json` | `Config` | neither |
| A key only in the environment, or another fallback pi knows | `Ambient`, only with `Options::ambient` | neither |

A provider pi can reach only through an environment variable is left out by default, because a host usually passes its whole environment and would otherwise show every key the user happens to have exported. `ambient: true` admits them. An account with no usable models is still published.

Every published provider reports `AuthState::SignedIn` with source `CredentialSource::External("pi")`; the credential owner is `"axo-pi"`. axo's own credential store never holds anything for these providers.

**The set follows pi's files.** The helper watches `auth.json` and `models.json` and the crate republishes on every change (debounced 300 ms), so a login made in an installed pi, or a key added to `models.json`, appears without a host call. After a start the crate lists twice: first from pi's files and catalog cache, then after fetching pi's model catalogs from pi.dev (skipped with `PI_OFFLINE`), so models newer than the pinned pi appear. pi.dev serves catalogs by pi's version, which pi reads from the `package.json` the crate writes beside the bundle; without it pi reports `0.0.0` and pi.dev refuses every catalog. `Pi::refresh` does the same on demand.

`Pi::accounts` lists what is published now, and `Pi::status` says whether pi is set up (its credential directory exists) and whether the helper is `Starting`, `Running`, `Failed` (the last start failed or the helper exited; only this state starts it again on the next call) or `Stopped` (after `Pi::shutdown`).

## Signing in and out

```rust
let options = pi.sign_in_options().await?;          // every provider pi can sign in to, with its methods
pi.sign_in("openai-codex", axo_pi::Method::Oauth, &interaction).await?;
pi.sign_out("pi-openai-codex").await?;
```

Provider arguments take pi's id with or without the `pi-` prefix. `sign_in` runs pi's own flow in the helper over the host's `LoginInteraction`: a URL to open, a device code, a prompt for a pasted code or key, a choice between methods, progress lines. It returns once the new provider is published; drop the future to cancel. A browser login that calls back to a local port needs the browser on the same machine; pi also accepts the pasted redirect URL, and a host that cannot ask for input (`Error::InputUnavailable`) leaves the browser to finish. Flows that identify the installation (OpenAI's "Sign in with ChatGPT") use pi's device ID from `settings.json` in the credential directory, created there on first use as pi's own login command does.

The usual host calls work on a published provider too: `Models::login("pi-x", ui)` signs in again with the same method, and `Models::logout("pi-x")` removes pi's stored login, then relists; the provider remains if an eligible config or ambient credential is still available. A `Config` or `Ambient` account cannot be signed out from here; edit `models.json` or the environment.

## Where logins live

`Options::credentials` chooses:

- **`Credentials::Shared`** (default). pi's own agent directory (`$PI_CODING_AGENT_DIR`, else `~/.pi/agent`): its `auth.json` and `models.json`. An installed pi and the host see the same logins, in both directions, under pi's file lock. When the directory does not exist the helper creates nothing: no providers, `Status::set_up` is `false`, and `sign_in_options` still works. The first `sign_in` creates it. A pi installed later while the host runs is noticed on `Pi::refresh` or the next start, since there is no directory to watch.
- **`Credentials::Separate`**. `auth.json` and an optional `models.json` live in `Options::dir`. It starts empty and pi's own files are neither read nor written.

There is no import from one to the other. A subscription login is a rotating refresh token: once one copy refreshes, the other stops working, so a copied login signs out whichever side refreshes second.

In both modes the catalog cache (`models-store.json`) is in `Options::dir`, so an installed pi of another version never reads a cache this release wrote.

## The helper process and the bundle

The helper is a single JavaScript file built from `helper/` (TypeScript) and committed as `helper/dist/pi-helper.js`, beside pi's manifest `helper/dist/package.json` and `helper/dist/pi-helper.inputs`, which records the hash of every source it was built from. The crate embeds both files and writes them to `Options::dir` at start, so a host needs only Bun.

- It runs as `bun run <dir>/pi-helper.js` through the host's `ProcessSupervisor`, in `Options::dir`, with `Options::env`. It connects back over a Unix socket and proves itself with a one-time nonce; frames are length-prefixed JSON (`src/wire.rs` and `helper/main.ts` are the two ends).
- Its stdout and stderr are logged at `debug` level. It never logs a credential.
- pi's own retries are off: pi makes one attempt per request and axo's retry decides.
- When the helper dies, every call in flight fails. A request in flight ends with an error event, "pi helper exited", marked retryable; the next call starts a new helper. `Pi::shutdown` stops it for good: later calls fail with "pi is shut down", and `accounts.json` stays, so the next `Pi::start` publishes the same providers at once.

**Rebuilding.** After changing anything in `helper/`:

```sh
cd extras/axo-pi/helper
bun run build.ts                # links node_modules to the pinned pi, writes the three dist/ files
```

Commit the `dist/` files with the sources. The `bundle` test fails with "helper bundle is stale" when a source or the pin no longer matches its recorded hash.

### Moving pi

The helper follows pi's main branch, not its npm releases: pi moves fast and its releases trail the features and models on main. The pin is two files in `helper/`, both covered by the stale-bundle check:

- `flake.lock`: the pi commit. `flake.nix` builds pi's own Nix package from it, and `node_modules` is a symlink to that package's runtime tree (every pi package and its dependencies, as pi installs them). The first build of a commit takes a minute or two; later builds reuse it.
- `model-catalog.json`: the pi.dev catalog revision baked in as pi's built-in model list. pi's Nix package bakes in its last release's catalog, which lacks models added on main since, so the flake supplies the catalog pi.dev generated from main.

`helper/update.fish` moves both to the latest and rebuilds. Then commit `flake.lock`, `model-catalog.json` and `dist/`, and run every check below. pi's library API is not stable between commits: read the `Unreleased` sections of `packages/ai/CHANGELOG.md` and `packages/coding-agent/CHANGELOG.md` for `ModelRuntime`, the login flows and the message and event types first, and run the smoke example's `logins` mode, which shows whether every bundled login flow still loads. Record the commit in [upstream-sync.md](../upstream-sync.md#axo-pi).

## What carries over, and limits

| | |
|---|---|
| Thinking levels, max tokens, temperature, tool choice, session ID, cache retention, extra headers | Passed to pi as they are |
| Reasoning data needed on the next turn | Stored on axo's thinking blocks as provider-owned replay data and handed back to pi for the same model |
| Tool changes during a conversation | pi resolves them for the model's API; each model reports what its API takes (`toolChanges`) |
| Retries | pi makes one attempt. A failure carries the HTTP status, `retry-after` and the provider's `x-should-retry`, so axo's retry decides |
| Idle timeout | The Rust bridge applies `SimpleStreamOptions::idle_timeout` while waiting for the first event and between events; zero disables it. A stall ends the request with a retryable error |
| Prices and usage | pi's prices; a model pi has no prices for has none in axo. A provider-billed total is passed on |
| Prompt-cache warming | pi's own one-token refresh, offered for models whose short cache lifetime pi knows. axo checks expected savings using [effective cache prices or fallback ratios](../../crates/axo/docs/configuration.md#prompt-caching-cachettl--cachewarming) |
| Service tiers (fast, flex) | Not sent: pi's provider-neutral call has no tier option. See below |
| Deferred responses | Not supported; one is reported as an error |
| Account usage limits | Supported for `google-ai-ultra` OAuth (fetches fresh auth through pi's runtime and queries `v1alpha:getUsagePerUserQuota`); other pi providers report none |
| Login redirects caught by the host | Not offered: pi's `catchRedirect` has no axo login seam, so pi's own loopback listener and a pasted redirect URL serve the browser sign-in |
| Tool-call namespaces on OpenAI Responses | Not kept across turns |
| Amazon Bedrock | Untested through the bundle |
| Several accounts per provider | One per pi provider, as pi stores them |

### Open work: service tiers

Not built. A service tier is the speed and price lane of a request: fast (OpenAI's `priority`) costs about double and answers sooner, flex costs half and may queue. The design below comes from reading pi 1.10.0 and axo; none of it has been run, so check it against the pinned commit first.

1. **List the tiers.** axo offers a tier only on a model whose `serviceTiers` lists it with a price multiplier. pi has no per-model tier data: two adapters hard-code flex ×0.5 and priority ×2 (×2.5 for `gpt-5.5`). Copy `serviceTiers` from the models.dev catalog row of the same model, which needs a small table from pi provider IDs to catalog provider IDs (pi's `openai-codex` is the catalog's `openai`).
2. **Send the tier.** pi's `onPayload` option lets the caller edit the request body before pi sends it, and the Chat Completions, Responses, Codex and Anthropic adapters all call it. Set `service_tier` to `priority` (axo's `fast`), `flex` or `ultrafast` there (`helper/stream.ts`), only for a tier the model lists.
3. **Report the tier served.** pi's reply has no such field. Read the provider's echo through pi's `onProviderStreamEvent` option, fall back to the tier requested, and set `serviceTier` on the reply.
4. **Price it once.** pi multiplies the cost only in the two Responses adapters, and only from the provider's echo. The bridge should apply the model's own multiplier exactly once, so the cost matches what axo shows for its own providers.

To check before relying on it: whether the Codex subscription endpoint honours `service_tier` sent this way, and Anthropic fast mode, which needs `speed: "fast"` and a beta header added without losing pi's own beta list.

## Tests

```sh
bun test extras/axo-pi/helper                                                    # the mapping, offline (after `bun run build.ts` links pi)
cargo nextest run --manifest-path extras/Cargo.toml -p axo-pi                    # unit tests and the bundle check
AXO_TEST_BUN=<absolute bun> cargo test --manifest-path extras/Cargo.toml -p axo-pi --test bridge   # real Bun and pi against a loopback provider
cargo run --manifest-path extras/Cargo.toml -p axo-pi --example smoke -- <absolute bun> [list] [separate]               # live: your accounts
cargo run --manifest-path extras/Cargo.toml -p axo-pi --example smoke -- <absolute bun> logins separate                 # live: every login flow loads
cargo run --manifest-path extras/Cargo.toml -p axo-pi --example smoke -- <absolute bun> <provider>/<model> [separate]   # live: two turns
```

The bridge test needs no network: the bundle is embedded, pi runs with `PI_OFFLINE`, and model traffic goes to a loopback server. Without `AXO_TEST_BUN` it lists no tests (so nextest runs none) and a direct run prints a skip. `logins` starts every subscription sign-in, prints its first request and cancels it; with `separate` it never touches pi's own files. For editor types, `helper/tsconfig.json` resolves this repository's `packages/axo-extension-sdk`.
