# Research behind axo

Initial pi/omp findings gathered on 2026-10-21, before any code was written; later studies and axo measurements below are dated individually.

- **Sources:** source reading and small measurements against pi 1.3.0 (`earendil-works/pi` at commit `02726086`) and omp 18.12.2. omp is oh-my-pi, a pi fork.
- **Labels:** claims marked [INFERENCE] were not verified directly.

Focused studies, made on 2026-10-22. Their line references into `core.md` point at the version of that day.

| File | Question |
|---|---|
| [`message-models.md`](message-models.md) | Why pi's message model rather than genai's, Rig's, the Vercel AI SDK's, or a raw wire format; which providers pi supports |
| [`edit-formats.md`](edit-formats.md) | How agents let models edit files, and what the evidence says about each format |
| [`pi-edit.md`](pi-edit.md) | omp's `pi-edit` crate: the hashline protocol, its dependencies, and the options for using it |
| [`durable.md`](durable.md) | What pi-durable is, and which of its ideas axo needs for an always-on agent |
| [`agents-dir.md`](agents-dir.md) | What lives in `.agents/` and its neighbors across tools, and what axo reads |
| [`shell-tool.md`](shell-tool.md) | pi's and omp's bash tools compared; whether the tool can run fish |
| [`nix-shell.md`](nix-shell.md) | Running agent commands inside Nix dev shells: techniques, timings, design |
| [`compaction.md`](compaction.md) | When agents compact, how much reply headroom they reserve, and what they keep verbatim; provider limits and context-rot evidence |
| [`compaction-methods.md`](compaction-methods.md) | How pi, omp, Claude Code, Codex, the Anthropic and OpenAI APIs and others actually compact; prompts, carried state, failure lessons, evaluation, ideas for axo |
| [`subagents.md`](subagents.md) | How omp, dsh, Codex, Claude Code, pi, OpenCode, Gemini, Amp and ACP spawn, observe, steer, persist and scope subagents; what embedding changes for axo; the decisions Track 2 must make |

**2026-11-03 follow-up:** [`track3-supervision.md`](track3-supervision.md) checks Track 3 against actual axo/omp code, session traces, kernel contracts and isolated process-failure probes. It supersedes the older shell study's supervision assumptions; its decisions are implemented; see Track 3 in [plan.md](../plan.md).

**2026-11-09 mode studies** (inputs to the session-modes plan): [`personas-and-modes.md`](personas-and-modes.md) surveys root personas and modes across harnesses; [`mode-lifecycle.md`](mode-lifecycle.md) covers how modes are exited and approved, whether children inherit them, model precedence on entry and exit, and how read-only modes restrict the shell; [`mode-reminders.md`](mode-reminders.md) works out the prompt-cache cost of each way to keep mode instructions in context, including after compaction; [`deferred-tools.md`](deferred-tools.md) dissects omp's `xd://` tool devices and compares deferred-tool mechanisms (Anthropic and OpenAI tool search, Claude Code, Codex, pi exposures, Cursor, Cloudflare Code Mode, MCP `list_changed`).

**2026-11-15 extension studies:** [`extensions.md`](extensions.md) compares OMP, pi, Octet, Claude Code Mods, Goose, OpenCode V2 and Zed (authoring, packaging, placement, transport, capabilities, lifetimes, conflicts and failures). [`bun-topology.md`](bun-topology.md) measures shared-loop versus Worker placement, with and without `smol`, on Bun 1.4.4. These dated observations remain historical baselines.

**2026-11-16 follow-up and decisions:** [provider research](extensions.md#provider-follow-up-2026-11-16) distinguishes pi/OMP host-owned refresh, OpenCode **v1** plugin-owned fetch/refresh, and Octet's unimplemented extension-login lifecycle. Source evidence is not live subscription qualification. [Process measurements](bun-topology.md#process-placement-follow-up-2026-11-16) add process-per-extension and two-process grouping on a different workload; raw probes were not retained. The [approved direction](extensions.md#approved-direction-2026-11-16) was one supervised Bun process per extension, optional user grouping, no Workers, and public Rust parity within contribution/session scope—not all host powers. Track 5 Phases 1–4 have since shipped; see [settled design](../design.md#extension-parity-and-authority) and the [Bun extensions runtime reference](../../crates/axo/docs/extending.md#4-bun-extensions-axo-extensions).

**2026-11-21 coordination specification:** [Swarm](swarm.md) defines shared boards, selective wakeups, independent members, lifecycle, permissions, and recovery without assuming a particular implementation. It was compared against shipped teams and not adopted; see [Deferred studies](../plan.md#deferred-studies).

**2026-11-26 efficiency study:** [`efficiency.md`](efficiency.md) vets an external token/context audit against code, 209 measured Axome sessions and a survey of omp, pi, Octet, Claude Code, Codex, OpenCode, Gemini CLI, Aider, SWE-agent, Cline and Roo; it holds the owner-sorted inventory (axo, Axome, personal) and the discussion queue for [Track 8](../plan.md#track-8-token-and-context-efficiency).

**2026-11-27 codemode engine spike:** [`codemode.md`](codemode.md) checks QuickJS-NG heap, deadline, and host-bridge behavior on Linux and measures runtime and binary cost for the two candidate releases.

**2026-12-21 clearing treadmill incident:** [`clearing-treadmill.md`](clearing-treadmill.md) documents session `01a294b7` (443 Claude turns, 8 warm automatic clearing passes causing 52.5% of cache writes), the measured Claude input-side ratios behind stored calibration, and why the 75% / 80% targets supersede A9's earlier headroom from [`efficiency.md`](efficiency.md).

## Why a new core

Axome needed an agent it could own: drive richly, extend freely, and keep light. The options examined, and where each fell short:

| Option | Shortfall |
|---|---|
| Any harness over ACP | ACP carries a fixed, minimal surface. No per-message history metadata, no forking from a message, no extension surface. |
| omp over its RPC | Heavy: ~220 MiB PSS per process even with an empty profile, plus any MCP servers from `mcp.json` running once per process. Its dialect changes often. Owned by someone else. |
| pi as a library (TypeScript SDK) | Feasible and light, but Axome's backend is Rust, so it needs a JS sidecar. Porting the omp features in use onto pi is roughly 8–14 weeks (see [Porting omp features onto pi](#porting-omp-features-onto-pi)). And it still means adapting to someone else's core. |
| An existing Rust harness | None is mature, minimal, embeddable and extensible at once. See [Rust harness landscape](#rust-harness-landscape). |

## pi

- **Interfaces:**
  - There is no native ACP. The third-party [`pi-acp`](https://github.com/svkozak/pi-acp) adapter wraps `pi --mode rpc`.
  - **RPC mode:** strict JSONL over stdio, a closed command set, and one active session per process. There is no version handshake, and a breaking wire change happened at 0.84.0.
  - **SDK (`createAgentSession`):** runs in Node or Bun. Hosts control tools (`tools`, `noTools`, `excludeTools`, `customTools`) and extensions (inline `extensionFactories`, or a custom `ResourceLoader`).
- **Extensions:**
  - Extensions can add tools, commands, flags, providers (`registerProvider`), MCP servers and virtual models.
  - They can hook lifecycle events. A `tool_call` hook can return `{ block, reason }`.
  - They can persist custom entries (`appendEntry`), which RPC clients receive as `entry_appended`.
  - They cannot add RPC commands. `pi.events` stays inside the process.
- **Packages:** extensions are distributed as npm or git packages (`pi install npm:…`).
- **Permissions:** none. The README says pi runs with the permissions of the user who launched it.
- **Sessions:** a JSONL tree (header version 3) under `~/.pi/agent/sessions/`. Each entry has `id`, `parentId` and a timestamp. Assistant messages store the model, usage, cost and an optional `durationMs`. RPC exposes `get_entries` and `get_tree`.
- **pi-durable and Chord** are a separate, experimental durable runtime and object protocol. The pi CLI doesn't use them, and pi 1.2.0 removed the Chord dependency. Not relevant to axo.
- **pi-web** ([agegr/pi-web](https://github.com/agegr/pi-web)):
  - It embeds the SDK in its Next.js server: one Node process holds every session, and idle sessions are evicted after 10 minutes.
  - It imports private pi files by path to get MCP working (`lib/pi-sdk-internals.ts`) and sets a private field. This is upgrade-fragile.

## omp

- **SDK:** Bun-only (`@oh-my-pi/pi-coding-agent`, Bun 1.3.14 or newer). Same shape as pi's, with a much wider surface.
- **RPC:** a dialect that is **not** wire-compatible with pi. It has a `ready` frame, version 1 and 2 negotiation, and chunked frames. It also has host tools (`set_host_tools` / `host_tool_call`), host URI schemes, and subagent subscriptions.
- **Clients:** official RPC clients in Rust, Go and Python (`sdk/rust/omp-rpc`, with wire types generated from a schema).
- **Rust code:** an N-API add-on (`crates/pi-*`, `pi-natives`) that provides shell, search, AST, diff, edit and VCS functions to the Bun process. The agent itself is TypeScript.
- **Reusable crates:** `pi-edit` (hashline, ~25k lines of Rust, with no TypeScript fallback in omp), `pi-shell`, `pi-walker`, `pi-diff`, `pi-ast` and `pi-vcs`. They are MIT-licensed and usable from Rust directly.

## Memory measurements

PSS, idle, with empty profiles and no model calls, so these are lower bounds:

| Setup | PSS (MiB) |
|---|---:|
| `omp acp`, idle / 1 session / 3 sessions | 174 / 330 / 355 |
| `omp --mode rpc`, empty profile, ×3 | ~660 |
| `omp --mode rpc` with a real `mcp.json` (`rea` + `context-mode`), ×3 | ~2,159 |
| `pi --mode rpc`, ×1 | 85–102 |
| `pi --mode rpc`, ×3 | 160–209 |
| pi SDK, 3 sessions in one Node process | 84–119 |

### axo

| Mode / sampling point | 1 session PSS (MiB) | 3 sessions PSS (MiB) |
|---|---:|---:|
| Scripted, idle | 13.7 | 15.6 |
| Scripted, mid-turn | 14.5 | 16.9 |
| Live, idle | 91.7 | 91.7 |
| Live, mid-turn | 92.1 | Unavailable |

Measured on 2026-10-22 with `cargo run --release -p axo --example memory`: PSS from `/proc/self/smaps_rollup`, one process per mode/session-count group, idle after 500 ms and mid-turn after every session's first text or thinking delta; the live model was `zebes/qwen3.8-27b`.

The live three-session run timed out after 120 seconds: the server reports `--parallel 1`, so it cannot supply three simultaneous mid-turn streams. Its idle reading is retained; the missing mid-turn value is not estimated.

All measured values are clearly under three `pi --mode rpc` processes (160–209 MiB), meeting the [core design's memory target](../design.md#goals) for the measured cases; three simultaneously streaming live sessions remain unmeasured.

## Porting omp features onto pi

Estimates from reading omp's source. Line counts exclude tests.

| Feature | omp source (lines) | To port (lines) | Coupling | Estimate |
|---|---:|---:|---|---|
| Subagents and `@roles` | 21.6k | 2–3k basic, 4–6k full | Deep | 2–3 weeks |
| Plan mode | 0.7k | 0.6–0.8k | Moderate | 2–3 days |
| `orchestrate` keyword | 0.2k | 0.2k | Self-contained; needs parallel subagents | < 1 day |
| Todo tool | 1.3k | 0.8–1.1k | Moderate | 2–3 days |
| URL schemes | 8.5k | ~2k core, 8.5k all 19 schemes | Moderate | 3–5 days core, 2–3 weeks all |
| GitHub tool, `issue://` and `pr://` | 6.3k | ~4.2k | Moderate | 4–6 days |
| Browser / CDP | 35.8k | ~18k without terminal-only backends | Moderate; lives inside eval | 1–2 weeks |
| Eval (persistent JS + Python) | 21k | ~12.5k core, +2.5k subagent helpers | Core clean; helpers deep | 1 week core, +1–2 weeks helpers |
| Hindsight memory | 3.7k | 1.5–2k | Self-contained HTTP client | 2–3 days |
| Hashline edit | 25k Rust + 1.6k TS | 1.6k TS + reuse the crate | `read`, `edit` and `grep` share state | 3–5 days |

Two takeaways for axo:
- In Rust, `pi-edit` and the other omp crates are plain dependencies.
- Subagents become simpler when sessions are in-process objects: a subagent is a child session, and nothing needs parking or reviving.

## Rust harness landscape

No candidate is mature, minimal, embeddable and extensible at once. Many Rust "ports of pi" appeared in 2026; most are young single-maintainer projects or very large.

| Candidate | What it offers | Size | Health | Verdict |
|---|---|---|---|---|
| [genai](https://github.com/jeremychone/rust-genai) | Provider clients only; no agent loop | ~35k lines | 914★, active, one main maintainer | Leading choice for the provider layer |
| [Rig](https://github.com/0xPlaygrounds/rig) (`rig-agent`) | Host-driven, step-by-step agent run; pluggable stores; ChatGPT OAuth | Core ~139k, agent ~38k | 8.9k★, several maintainers | Fallback provider/loop foundation; wide, fast-moving API |
| [goose-agent](https://github.com/aaif-goose/goose) + `goose-providers` | Small state-machine loop (~3.7k lines), mature providers | ~49k with providers | Goose has 55k★, but the crate is alpha (since August) | Worth a look for the provider layer |
| [bigfish1913/pi-rust](https://github.com/bigfish1913/pi-rust) (`rpi-*`) | Closest to pi's shape: async hooks, storage trait, native plugin ABI | Loop 4.8k, providers 16k | 130★, two months old, one developer | Reference only |
| [nwyin/tau](https://github.com/nwyin/tau) | Smallest pi-style loop (604-line loop file) | ~30k total | One developer, inactive since April | Good reading; incomplete lifecycle API |
| [c4pt0r/pie](https://github.com/c4pt0r/pie) | Native OAuth implementations (Anthropic, Copilot, Codex) | ~75k | Unpublished, dormant since August | OAuth reference only |
| codex-rs | Embeddable in-process | Very large | Mature | Built around OpenAI Responses; wrong shape |
| pi_agent_rust | Real SDK | ~1.3M lines | Active | Nonstandard license rider excluding OpenAI and Anthropic; rejected |

The conclusion behind axo: the loop itself is small (tau's is 604 lines, goose-agent's ~3.7k). The hard parts are provider quirks, and sessions with compaction. So axo owns the loop and sessions, and uses a library only for providers.

## Plugin mechanisms considered

Initial 2026-10-21 survey, corrected by the dated evidence and 2026-11-16 decisions in [`extensions.md`](extensions.md) and [`bun-topology.md`](bun-topology.md). Fault containment and recoverability are not security boundaries. Restricted guest imports can limit code's powers; a Bun process or Worker does not do that by itself. Capability columns describe potential API reach, not an implemented axo bridge.

| Mechanism | Tools | Hooks | State / spawn | Installable | Fault-isolated | Verdict |
|---|---|---|---|---|---|---|
| Compiled-in Rust | ✓ | ✓ | ✓ | ✗ | ✗ | Yes, for hosts and first-party features |
| Dynamic libraries (`.so`) | ✓ | ✓ | ✓ | ✓ | ✗ | No: no stable ABI, panics, crashes |
| Bun runtime (TS/JS), shared event loop | ✓ | ✓ | ✓ | ✓ | A blocking/exiting extension stops all extensions in that Bun process, **not the separate Rust host** | User opt-in grouping only; shared failure domain |
| Bun Workers, one per extension | ✓ | ✓ | ✓ | ✓ | JS fault containment observed; no hard kill for a Wasm loop; native-crash/OOM isolation not provided | Not selected |
| Separate Bun process per extension | ✓ | ✓ | ✓ | ✓ | Independent supervised kill/native-fault boundary; quotas separate, not a sandbox | Selected default; host supplies Bun; the study deferred transport choice to Phase 2 |
| MCP | ✓ | ✗ | ✗ | ✓ | Depends on transport (can run in process) | Deferred tool/resource/prompt interoperability adapter, not the definition of full axo extensions |
| WASM (wasmtime / Extism) | ✓ | Host-defined | ✓ | ✓ | Depends on host limits/imports; Zed source did not establish a per-call kill or memory cap | Not the selected extension environment |
| Embedded scripting (QuickJS, Boa, Lua, Rhai, `deno_core`) | ✓ | ✓ | ✓ | ✓ | ✗ | For codemode's sandboxed model-written scripts (Track 1), not as the full extension runtime |
| Declarative files | Partly | Shell hooks only | ✗ | ✓ | ✓ | Yes, through the `.agents/` convention |

Bun extension code runs outside axo's Rust process. A failed shared group makes its dependent operations unavailable, not the entire Rust event loop; failures still need explicit propagation. The default is one process per extension; grouping is user-selected, with no unique crash blame or exact individual memory attribution inside a group. Even dedicated-process RSS/PSS is process accounting, not exact allocation attribution. No memory cap is enabled by default. See [settled placement and failure policy](bun-topology.md#settled-direction).

The earlier sub-millisecond stdio estimate was an inference, not a bridge measurement. Turn/tool-level RPC may be amortized against model latency [INFERENCE], but callbacks and streaming still need bridge-specific assessment. The original probe measured in-process and Worker messaging; the follow-up used stdio calls, but neither measured the shipped axo bridge.
