// `bun run build.ts`: links `node_modules` to the pinned pi (`flake.nix`), bundles the helper into
// one file, `dist/pi-helper.js`, which the crate embeds, writes pi's package manifest beside it
// (`dist/package.json`, from which pi reads its own version), and records the hash of every input
// in `dist/pi-helper.inputs` so a Rust test can tell when the bundle is stale.

import { createHash } from "node:crypto";
import { readdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";

const here = import.meta.dir;
const dist = join(here, "dist");

const nix = Bun.spawnSync(["nix", "build", ".", "--out-link", "node_modules"], { cwd: here, stdio: ["inherit", "inherit", "inherit"] });
if (!nix.success) process.exit(1);

const pi = JSON.parse(await readFile(join(here, "node_modules/@earendil-works/pi-coding-agent/package.json"), "utf8"));
const commit: string = JSON.parse(await readFile(join(here, "flake.lock"), "utf8")).nodes.pi.locked.rev;

let result: Awaited<ReturnType<typeof Bun.build>>;
try {
  result = await Bun.build({
    entrypoints: [join(here, "main.ts")],
    target: "bun",
    minify: true,
    outdir: dist,
    naming: "pi-helper.js",
    define: { PI_BUILD: JSON.stringify(`${pi.version}+${commit.slice(0, 9)}`) },
  });
} catch (error) {
  console.error(error);
  process.exit(1);
}
for (const log of result.logs) console.error(log);
if (!result.success || result.logs.some((log) => log.level === "error")) process.exit(1);

// pi reads its version (sent to pi.dev, which serves model catalogs by version) from the nearest
// `package.json` above the running script. The crate writes this one beside the bundle.
const manifest = { name: pi.name, version: pi.version, ...(pi.piConfig ? { piConfig: pi.piConfig } : {}) };
await writeFile(join(dist, "package.json"), `${JSON.stringify(manifest, null, 2)}\n`);

const isInput = (name: string) =>
  ["flake.nix", "flake.lock", "model-catalog.json"].includes(name) ||
  (name.endsWith(".ts") && !name.endsWith(".test.ts") && name !== "build.ts");
const inputs = (await readdir(here)).filter(isInput).sort();
const lines = await Promise.all(
  inputs.map(async (name) => `${createHash("sha256").update(await readFile(join(here, name))).digest("hex")}  ${name}\n`),
);
await writeFile(join(dist, "pi-helper.inputs"), lines.join(""));
console.error(`wrote dist/pi-helper.js, dist/package.json and dist/pi-helper.inputs (pi ${pi.version} at ${commit}, ${inputs.length} inputs)`);
