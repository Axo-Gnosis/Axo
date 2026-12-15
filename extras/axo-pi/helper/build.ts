// `bun run build.ts` (after `bun install --frozen-lockfile`): bundles the helper into one file,
// `dist/pi-helper.js`, which the crate embeds, and records the hash of every input in
// `dist/pi-helper.inputs` so a Rust test can tell when the bundle is stale.

import { createHash } from "node:crypto";
import { readdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";

const here = import.meta.dir;
const dist = join(here, "dist");

let result: Awaited<ReturnType<typeof Bun.build>>;
try {
  result = await Bun.build({
    entrypoints: [join(here, "main.ts")],
    target: "bun",
    minify: true,
    outdir: dist,
    naming: "pi-helper.js",
  });
} catch (error) {
  console.error(error);
  process.exit(1);
}
for (const log of result.logs) console.error(log);
if (!result.success || result.logs.some((log) => log.level === "error")) process.exit(1);

const isInput = (name: string) =>
  name === "bun.lock" || name === "package.json" || (name.endsWith(".ts") && !name.endsWith(".test.ts") && name !== "build.ts");
const inputs = (await readdir(here)).filter(isInput).sort();
const lines = await Promise.all(
  inputs.map(async (name) => `${createHash("sha256").update(await readFile(join(here, name))).digest("hex")}  ${name}\n`),
);
await writeFile(join(dist, "pi-helper.inputs"), lines.join(""));
console.error(`wrote dist/pi-helper.js and dist/pi-helper.inputs (${inputs.length} inputs)`);
