# pi-ai sync ledger

`crates/axo-ai` is a port of pi's `packages/ai` that loosely tracks it: pi fixes provider quirks faster than one developer can find them, so axo re-reads pi from time to time and takes what applies. This file records how far that has gone. Update it in the same change as any reconcile.

## How to reconcile

1. Check out [earendil-works/pi](https://github.com/earendil-works/pi) and diff `packages/ai` between the commit below and its head (`packages/ai/CHANGELOG.md` is the index).
2. For each change, decide: port, already covered, or not applicable. Port behaviour, not structure, and add a fixture test for each ported item.
3. Record the new commit here, and any new deliberate difference or skipped item.

## Synced to

Every area below was reconciled with pi commit `2950b7420` (2026-12-14, after v1.10.0).

| Area | axo | pi | Notes |
|---|---|---|---|
| Retry classification | `crates/axo-ai/src/retry.rs` | `utils/retry.ts` | Same pattern set. Rust's regex has no lookaround, so pi's negative lookarounds are written as consuming delimiters |
| Overflow classification | `crates/axo-ai/src/overflow.rs` | `utils/overflow.ts` | Same pattern set |
| Chat Completions | `crates/axo-ai/src/api/completions.rs` | `api/openai-completions.ts`, `api/openai-completions-reasoning.ts`, `utils/openrouter-finish-reason.ts` | Tool-list, content, developer-role and cache-key flags; OpenRouter native finish reason; Copilot opaque reasoning; signature-only reasoning details |
| OpenAI Responses | `crates/axo-ai/src/api/openai_responses.rs`, `responses.rs` | `api/openai-responses.ts`, `api/openai-responses-shared.ts` | Session headers; effort as `configuration_update` items |
| Anthropic Messages | `crates/axo-ai/src/api/anthropic.rs` | `api/anthropic-messages.ts` | Fixed low top-level effort; tool-schema root keywords; held system updates |
| Google | `crates/axo-ai/src/api/google.rs` | `api/google-generative-ai.ts`, `api/google-shared.ts` | Finish-reason mapping, usage before finish errors, prompt-block details, URL-safe signatures |
| Cost | `crates/axo-ai/src/cost.rs` | `models.ts`, `utils/openrouter-cost.ts` | Provider-billed totals |
| Login prompts | `crates/axo-ai/src/auth/provider.rs` | `auth/types.ts` | Select default; device-code confirm flags |
| Model fields | `crates/axo-ai/src/model.rs` | `types.ts` | `promptCache`, `rank`, `label` |

## Deliberate differences

- **Reasoning replay is typed.** pi keeps provider replay data in loosely typed signature fields; axo has one `ReasoningReplay` variant per kind, plus `ProviderOwned` for data only a provider's own stream understands.
- **Cache lifetimes are derived for every Anthropic Messages model.** pi annotates first-party Anthropic and Copilot Claude rows; axo derives 300 and 3600 seconds for the whole wire unless a row sets `promptCache`, so a runtime-registered Anthropic-format provider keeps cache tracking and warming.
- **Native Anthropic warming is a zero-token request.** axo re-sends the prefix with `max_tokens: 0` and gates each warm on an expected saving of 12,500 input-token equivalents.
- **Retry classification combines structured failures and text.** Explicit `should_retry: false` or an exclusion in the message or code vetoes retry. Otherwise `should_retry: true`, a retryable status or a transient match in the message or code suffices.
- **Tool-change support is one typed capability.** `Model::tool_support()` derives it from compat flags for axo's adapters and takes it as declared (`toolChanges`) for provider-encoded models.
- **No diagnostics field.** pi records request transformations on the message (`openai_input_transformations`); axo has no such field.
- **A provider can own the model call.** `ProviderStream` and `ApiKind::ProviderEncoded` are axo's own seam for a provider that performs the exchange itself, for example in another process.

## Not ported

- **Anthropic message threads** (beta `message-threads-2026-08-12`): parked. The benefit is latency only (Anthropic reports about 35% lower time to first token at 500k to 1M tokens, nothing at ordinary sizes), while threads are not eligible for zero data retention, a gateway that drops the `thread` field loses context silently, and subscription-token support is untested. Revisit as an opt-in on verified first-party routes.
- Image generation and classifier APIs.
- pi's other wire adapters: Bedrock Converse, Mistral Conversations, Google Vertex and Interactions, Azure OpenAI Responses, Cloudflare Workers AI.
- Telemetry.
