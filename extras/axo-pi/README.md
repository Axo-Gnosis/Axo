# axo-pi

[pi](https://github.com/earendil-works/pi) as an axo model provider. People who use pi and are signed in there get the same models in an axo host, and pi's own code does the work: it signs in, refreshes tokens, shapes each request and makes the HTTP call. Nothing is installed by hand and no `pi` program is needed.

## How it works

The crate ships an axo Bun extension (`extension/`). The extension loads pi as a library, `@earendil-works/pi-coding-agent`, pinned to one exact release (`1.10.0`, in `extension/package.json` and `bun.lock`), and serves one axo provider:

- **Provider `pi`.** Its models are whatever pi can use right now, named `pi/<pi provider>/<pi model>`, for example `pi/openai-codex/gpt-5.6-luna`. They never collide with axo's own `openai-codex` or `openrouter`.
- **Requests.** axo hands the provider the transcript and options; the extension passes them to pi's `ModelRuntime.streamSimple` and turns pi's events back into axo's. axo runs no adapter of its own for these models (`api: "provider-encoded"`).
- **Identity.** Providers see what they see from pi itself: pi's user agent and attribution headers, and pi's own client IDs for subscription logins.

The Rust side only writes the package to disk:

```rust
/// Writes the package to `<root>/pi`; true when a file changed.
axo_pi::write_extension(root: &Path, options: &axo_pi::Options) -> io::Result<bool>
axo_pi::EXTENSION_ID   // "pi": what the host enables and reloads
axo_pi::PROVIDER_ID    // "pi": the model provider
```

## Using it from a host

```rust
let changed = axo_pi::write_extension(&extensions_root, &axo_pi::Options::default())?;
// with `axo_pi::EXTENSION_ID` among the enabled extensions:
extensions.configure(&enabled).await?;
```

`extensions_root` is one of `ExtensionOptions::roots`. Call `write_extension` at every start: it rewrites only files whose bytes differ and never touches `node_modules`, so an unchanged package keeps its install. When it returns `true` on a host that is already running (a new crate version, or a changed option), call `Extensions::reload(EXTENSION_ID)` and then `Models::relist(PROVIDER_ID)`.

**First use needs the network.** With `ExtensionOptions::auto_install` on, axo runs `bun install` in the package the first time it is enabled: about 120 packages and 100 MB, a few seconds from a warm Bun cache. The extension shows `Installing` meanwhile and the models appear when it finishes. With `auto_install` off, call `ExtensionSet::install_dependencies`.

**The runner's environment is the host's choice.** `ExtensionOptions::env` is the runner's whole environment, and pi reads it:

| Variable | Why |
|---|---|
| `HOME` | Where pi's agent directory (`~/.pi/agent`) is, for shared credentials |
| `PI_CODING_AGENT_DIR` | Overrides that directory |
| `PATH` | For helpers a pi provider may start |
| Provider key variables (`ANTHROPIC_API_KEY`, ...) | pi counts a provider as available when its key is in the environment. Pass them only if those models should appear |
| `PI_OFFLINE` | Set to stop pi fetching model catalogs. Requests still go out |

## Where logins live

`Options::credentials` chooses, and can be changed later (write, reload, relist):

- **`Credentials::Shared`** (default). pi's own agent directory: its `auth.json` and `models.json`. An installed pi and the host see the same logins, in both directions, under pi's file lock. A host that has never run pi gets an empty `auth.json` created there.
- **`Credentials::Separate`**. `auth.json`, an optional `models.json` and the catalog cache all live in the extension's data directory (`ExtensionOptions::data_dir("pi")`). It starts empty and pi's own files are neither read nor written.

There is no import from one to the other. A subscription login is a rotating refresh token: once a copy refreshes, the original stops working, so a copied login signs out whichever side refreshes second.

In both modes the catalog cache (`models-store.json`) is the extension's own, so an installed pi of another version never reads a cache this release wrote.

## Signing in and out

`Models::login("pi", interaction)` opens a menu through the host's `LoginInteraction::select`:

- `Sign in: <provider> (<method>)` for every login pi offers: account logins and API keys pi can ask for. Option IDs are `in:<pi provider>:oauth` and `in:<pi provider>:api_key`.
- `Sign out: <provider>` for every login pi has stored. Option IDs are `out:<pi provider>`.

pi then runs its own flow over the host's login UI: a URL to open, a device code, a prompt for a pasted code or key, a choice between methods, progress lines. A browser login that calls back to a local port needs the browser on the same machine; pi also accepts the pasted redirect URL, and a host that cannot ask for input leaves the browser to finish.

Two things follow from axo knowing one login per provider while pi holds many:

- **axo stores a marker, not a secret**: `{ "type": "api_key", "key": "pi" }`. pi's file holds the real logins. A host that shows credential sources reports an API key for `pi` after the first login.
- **`Models::logout("pi")` signs out of nothing.** It removes the marker and lists again. Signing out of a pi provider is an entry in the login menu.

## Keeping the model list current

axo lists the provider when the extension is first enabled, after every login through the menu, after the dependency install, and on its periodic refresh (when the host gave `Models` a cache directory). Each listing rereads pi's files, so it reflects pi's logins and `models.json` at that moment. A listing made while a catalog fetch runs (up to 15 seconds after a start or a login) skips the reread, and the fetch ends in a new listing. On top of that:

- After each runner start the extension fetches pi's model catalogs once in the background (unless `PI_OFFLINE` is set) and has axo list again. Models newer than the pinned release appear this way. A failed or timed-out fetch is written to the runner's log.
- A login made in pi itself while the host runs is not noticed until the next listing. Call `Models::relist("pi")` to pick it up at once, for example when the host's model picker opens.

## What carries over, and what does not

| | |
|---|---|
| Thinking levels, max tokens, temperature, tool choice, session ID, cache retention, extra headers | Passed to pi as they are |
| Reasoning data needed on the next turn | Stored on axo's thinking blocks as provider-owned replay data and handed back to pi for the same model |
| Tool changes during a conversation | pi resolves them for the model's API; each model reports what its API takes (`toolChanges`), from the same flags pi's adapters read |
| Retries | pi makes one attempt. A failure carries the HTTP status, `retry-after` and the provider's `x-should-retry`, so axo's retry decides |
| Prices and usage | pi's prices; a model pi has no prices for has none in axo. A provider-billed total is passed on |
| Prompt-cache warming | pi's own one-token refresh, offered for models whose short cache lifetime pi knows. axo still warms only priced models |
| Service tiers (fast, flex) | Not sent yet: pi's provider-neutral call has no tier option. See [Open work](#open-work) |
| Deferred responses | Not supported; one is reported as an error |
| Account usage limits | Not reported (`Models::usage("pi")` has none) |
| Tool-call namespaces on OpenAI Responses | Not kept across turns |

## Open work

### Service tiers

Not built. A service tier is the speed and price lane of a request: fast (OpenAI's `priority`) costs about double and answers sooner, flex costs half and may queue. Today the bridge's models list no tiers, so axo never offers one, and `convert.ts` drops the option. The design below comes from reading pi 1.10.0 and axo; none of it has been run.

1. **List the tiers.** axo offers a tier only on a model whose `serviceTiers` lists it with a price multiplier. pi has no per-model tier data: two adapters hard-code flex ×0.5 and priority ×2 (×2.5 for `gpt-5.5`). axo derives tiers from the models.dev catalog, and `listModels` can read those rows through `request.catalog(provider)`. Copy `serviceTiers` from the catalog row of the same model, which needs a small table from pi provider IDs to catalog provider IDs (pi's `openai-codex` is the catalog's `openai`).
2. **Send the tier.** pi's `onPayload` option lets the caller edit the request body before pi sends it, and the Chat Completions, Responses, Codex and Anthropic adapters all call it. Set `service_tier` to `priority` (axo's `fast`), `flex` or `ultrafast` there, only for a tier the model lists.
3. **Report the tier served.** pi's reply has no such field. Read the provider's echo through pi's `onProviderStreamEvent` option, fall back to the tier requested, and set `serviceTier` on the reply.
4. **Price it once.** pi multiplies the cost only in the two Responses adapters, and only from the provider's echo, so a fast request would be priced right on Responses and at the standard rate on Chat Completions. The bridge should apply the model's own multiplier exactly once, so the cost matches what axo shows for its own providers.

To check before relying on it:

- Whether the Codex subscription endpoint honours `service_tier` sent this way. One live request, comparing the echoed tier.
- Anthropic fast mode needs `speed: "fast"` in the body and a beta header. pi replaces its own beta list when the caller passes `anthropic-beta`, so the header must be added without losing pi's. Treat it as a second step.

## Tests and the pinned release

```sh
bun test extras/axo-pi/extension                                                                 # the mapping, offline
AXO_TEST_BUN=<absolute bun> cargo nextest run --manifest-path extras/Cargo.toml -E 'package(axo-pi)'  # real Bun and pi against a loopback provider
cargo run --manifest-path extras/Cargo.toml -p axo-pi --example smoke -- <absolute bun>          # live: list models with your pi logins
cargo run --manifest-path extras/Cargo.toml -p axo-pi --example smoke -- <absolute bun> pi/<provider>/<model> [separate]   # live: two turns
```

The acceptance test installs pi from npm the first time and reuses Bun's cache afterwards; without `AXO_TEST_BUN` it prints a skip. For editor types, `extension/tsconfig.json` points at this repository's `packages/axo-extension-sdk`.

To move to another pi release: change both versions in `extension/package.json`, run `bun install` in `extension/`, commit `package.json` and `bun.lock`, then run all four commands above. pi's library API is not stable across releases, so read its changelog for `ModelRuntime` and the message and event types first.

## Building more on this crate

The package depends on the whole `@earendil-works/pi-coding-agent`, not only its model layer, so the same pinned install also has pi's session files (`SessionManager`, `parseSessionEntries`) and its agent (`createAgentSession`, which accepts an existing `ModelRuntime`). `extension/pi.ts` owns the one pi runtime of the runner; a new tool, command or scheme handler should receive that object from `extension/index.ts` rather than create a second runtime over the same login file. The extension and the provider have separate ID constants for the same reason.

Limits such a feature meets:

- The runner is not a durable process. axo restarts it on `Extensions::reload`, when dependencies change and after a crash; long-running pi work inside it must tolerate being cut off.
- Activation has a 15 second deadline, and every tool, command and scheme is declared in `extension.json`.
- The runner's working directory is a private runtime directory, and its environment is exactly what the host passes, shared with every extension in the same group.
