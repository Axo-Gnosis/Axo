# axo-predict

Local predictive text for a prompt editor: completes the word being typed and, with the optional language model, suggests up to two following words.

- **N-gram engine** (always on): a personal model learned from the prompts the user submits, seeded with an English web prior. Ported from [oh-my-pi](https://github.com/can1357/oh-my-pi) (see `NOTICE`).
- **Language model** (opt-in): SmolLM2-135M, 8-bit GGUF, run on the CPU through candle. Fetch it with `axo_models` using `SMOLLM2`, then call `set_model(Some(&ModelFiles::smollm2(&SMOLLM2.path(models_root))))` (`None` unloads it). Its suggestions are blended with the n-gram's; only it suggests next words.

## Host contract

- `Predictor::open(Options::new(state_dir))` uses `Config` defaults. Read `config()` or tune live with `set_config`. `next_words` defaults to 1 (clamped to 0–2). Scores and weights clamp to 0–1: `ngram_threshold` 0.15, `blend_threshold` 0.05, `ngram_weight` 0.3 and `next_word_threshold` 0.25. Recent prompt memory trims to `memory_units` (750 UTF-16 units) above `memory_max_units` (1250, raised to at least the target).
- `complete(before, after)`: pass the one run of typed text holding the caret, split at the caret. Exclude text belonging to file chips, folded pastes and other non-typed parts. The crate applies the caret gate itself (code tokens, paths, command lines, mid-word carets, empty drafts all return `None`).
- `observe(text)` (or `observe_deferred` + `HeadUpdate::compute` + `apply_head` to run the model forward pass off the typing lock): call once per typed run of a submitted prompt, off the typing path. `set_model` is also slow (loads 145 MB, consumes the prompt memory); call it off the typing path.
- `persist()`: writes only when something was learned; call it periodically and at shutdown.
- `open` fails on a corrupt or unknown-version snapshot; recover with `reset_dir` and open again.
- candle-core is patched to a fork in this workspace (see `extras/README.md`); hosts must carry the same `[patch.crates-io]` line or the language model runs 3-4x slower.

## Privacy

Everything stays on the machine. Word counts (`ngram.snapshot`) and recent prompts (`memory.json`) are stored unencrypted under `state_dir`.

## Limits

English only. Standalone next-word suggestions require plain spaces at line end. A completion of the current word can also append following words without that restriction.

## Bench

`cargo run --manifest-path extras/Cargo.toml --release -p axo-predict --example replay -- <prompts.json> <models_root> [held=60]` replays held-out prompts keystroke by keystroke and prints latency and match rates.

Measured on Ryzen 9 7900X3D (`held=10`, 791 chars, patched candle, `RAYON_NUM_THREADS=4 CANDLE_NUM_THREADS=4`):

| `next_words` | p50 | p90 | p99 | Keystrokes saved |
|---|---|---|---|---|
| 0 | 13.8 ms | 47.5 ms | 120.8 ms | 23.3 % |
| 1 | 26.7 ms | 53.9 ms | 108.7 ms | 26.3 % |
| 2 | 34.6 ms | 54.1 ms | 85.2 ms | 26.4 % |

## Attribution

`src/ngram/`, `src/prose.rs`, `src/lm/search.rs` and `data/web-prior.bin.zst` derive from oh-my-pi (MIT) at commit `fbb8085ff432419132c6e3132f36ad857893b1a4`. SmolLM2 is Apache-2.0 by Hugging Face.
