# Clearing treadmill and token calibration

Incident analysis of 2026-12-21 from Axome session `01a294b7` (`2026-12-20T18-29-17-809Z_01a294b7-1b71-73de-b141-1c8ef0642edc.jsonl`). Supersedes the A9 clearing headroom (`min(20_000, trigger / 5)` / `trigger - headroom`) from [`efficiency.md`](efficiency.md).

## Incident summary

Session `01a294b7` ran 443 active-path assistant turns on Claude with a 400k `maxContext` cap (`clear_at` = 300k, `trigger` = 363k, old clearing target = 280k). It ran **8 warm-cache automatic clearing passes** and **0 automatic compactions** (the two compactions on the branch, at turns 74 and 442, were manual; there was also one manual `/shake` at turn 17 and one cold-cache clearing pass at turn 311 after a 1h 51m idle gap).

Total cache writes across the session were **3,075,365 tokens**. The 8 warm-cache automatic clearing passes wrote **1,613,218 cache tokens — 52.5% of all cache writes** in the session.

Two bugs in axo's clearing check caused the treadmill (alongside unbounded browser tool results in Axome):

1. **Uncalibrated post-edit evaluation.** `ContextEdit` invalidates earlier provider usage, so candidate validation fell back to the raw local heuristic (`utf16_units / 3.5`). On Claude, that heuristic undercounts real tokens by ~1.3x–1.6x at 200k–300k context, so a candidate that actually sat at 240k–305k provider tokens looked like 153k–210k locally and sailed under the 280k target.
2. **Target too close to `clear_at`.** Even with accurate counts, clearing at 300k to reach 280k leaves only 20k of runway before the next pass. Once non-clearable prose and protected tool outputs grow past ~225k, each clearing pass rewrites 209k–288k of prompt cache to save only 13k–69k tokens, and the small dips prevent the session from ever crossing `trigger` (363k) to compact.

## The 8 warm-cache automatic clearing passes

`Real before` is the provider input-side tokens (`input + cache_read + cache_write`) on the assistant turn before clearing; `Real after` and `Cache written` come from the next assistant reply after clearing. `Local before/after` are axo's `estimate_messages` counts right before and after the `ContextEdit` batch. `Calibrated after` applies the ratio observed at the preceding reply (`Real before / local prompt`).

| Pass | Turn | Edits | Real before | Real after | Real saved | Local before | Local after | Cache written | Pre-pass ratio | Calibrated after |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| B1 | 63 | 38 | 297,419 | 157,024 | 140,395 | 204,566 | 117,856 | 142,559 | 1.47x | 173,380 |
| B2 | 152 | 58 | 298,855 | 145,030 | 153,825 | 191,883 | 96,341 | 128,067 | 1.58x | 152,023 |
| B3 | 242 | 52 | 299,864 | 152,611 | 147,253 | 199,286 | 106,763 | 135,648 | 1.51x | 160,980 |
| B4 | 282 | 33 | 298,176 | 240,944 | 57,232 | 193,635 | 153,025 | 223,981 | 1.55x | 237,871 |
| B5 | 394 | 34 | 294,904 | 226,243 | 68,661 | 212,109 | 170,947 | 209,280 | 1.41x | 241,008 |
| B6 | 423 | 14 | 298,537 | 258,260 | 40,277 | 216,435 | 200,791 | 241,297 | 1.39x | 278,302 |
| B7 | 438 | 34 | 274,327 | 261,067 | 13,260 | 239,776 | 192,314 | 244,104 | 1.30x | 250,502 |
| B8 | 440 | 12 | 318,696 | 305,245 | 13,451 | 222,449 | 210,333 | 288,282 | 1.43x | 301,779 |

Notes on B7 and the excluded passes:
- At B7 (turn 438), the preceding reply reported 274,327 input tokens; tool results appended after that reply pushed the prompt over `clear_at` before the next request, so local dropped by 47k while real net savings against turn 438 were only 13,260 tokens.
- Pass at turn 311 (15 edits, 280,399 → 147,913, cache write 147,909) ran after a 1h 51m idle gap on an already-cold cache, so it paid no extra cache write.

## Measured input-side ratios

Comparing provider input-side tokens (`input + cache_read + cache_write`) against the local prompt estimate (`chars / 3.5`):

- **Short transcripts have fixed-overhead noise.** Provider framing and tool definitions add a fixed token overhead that dominates early turns: on turn 1, provider input was ~18.0k against ~7.8k of prose/system text (~2.29x without serialized tool JSON, or ~1.42x with serialized tool specs; right after turn-74 manual compaction when the compacted system snapshot dropped tool JSON, turn 75–82 measured 1.81x–1.88x at 32k–40k local, settling to ~1.55x around 39k–95k).
- **Large transcripts stabilize at 1.26x–1.55x on Claude.** Across passes B1–B8 (192k–240k local), the observed ratio stayed in **1.26x–1.58x** (mostly 1.38x–1.55x).
- **Input-side vs total tokens are nearly equal on Claude.** Output is typically a few hundred tokens on 150k–300k prompts, so `input + cache_read + cache_write` and `total_tokens` differ by less than 1%. Using input-side tokens directly avoids inflating the ratio on unusually long single replies.
- **Clamping to `[1.0, 2.0]`.** Clamping the lower bound to `1.0` keeps GPT-family models (which measure ~0.86x against `chars / 3.5`) from scaling down, erring slightly early rather than late. Clamping the upper bound to `2.0` absorbs turn-1 / post-compaction framing noise without distorting steady-state Claude ratios.

## Why 75% of `clear_at` and 80% of `trigger` separate B1–B3 from B4–B8

With a 400k window (`clear_at` = 300k, `trigger` = 363k):

- **Early target (`75% of clear_at` = 225,000):** leaves at least 25% of `clear_at` (75k) as runway before clearing can fire again.
  - **B1, B2, B3** all fall well below 225k (145k–157k real; 152k–173k calibrated), saving 140k–154k tokens for 128k–143k of cache writes — high-yield passes that genuinely buy runway.
  - **B4, B5, B6, B7, B8** all land above 225k (226k–305k real; 238k–302k calibrated), where every pass rewrote 209k–288k of cache for only 13k–69k of savings. Every one of them is declined cleanly without emitting maintenance events or rewriting the cache.
- **Trigger headroom (`trigger / 5`, target `80% of trigger` = 290,400):** once declined early passes let the session grow past `trigger` (363k), clearing may stand in for a summary only if it gets under 290.4k. B8 (305k real / 302k calibrated) still fails that bar and escalates to a single summary checkpoint instead of looping.
