// The one pi runtime of this runner: where it keeps logins and model files, its creation, and
// its refreshes. Every feature built on pi receives this object instead of creating a second
// runtime over the same login file.

import { mkdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import type { ExtensionContext } from "@axo/extension-sdk";
import { ModelRuntime } from "@earendil-works/pi-coding-agent";

/** Bound on a network catalog fetch: the 15 s pi's own background refresh and login command use. */
const CATALOG_TIMEOUT_MS = 15_000;

export type CredentialsMode = "shared" | "separate";

export interface Pi {
  runtime: ModelRuntime;
  credentials: CredentialsMode;
  /** Network catalog fetches in flight. */
  fetches: number;
}

const log = (message: string) => console.error(`pi: ${message}`);
const messageOf = (error: unknown) => (error instanceof Error ? error.message : String(error));

/** `config.json` beside the entry, written by the host. Keys this version does not know are ignored. */
async function readMode(): Promise<CredentialsMode> {
  const path = join(import.meta.dirname, "config.json");
  const config: unknown = JSON.parse(await readFile(path, "utf8"));
  const mode = (config as { credentials?: unknown } | null)?.credentials;
  if (mode !== "shared" && mode !== "separate") {
    throw new Error(`${path}: credentials must be "shared" or "separate", got ${JSON.stringify(mode)}`);
  }
  return mode;
}

/**
 * Creates the runtime without touching the network. Creation rereads pi's files once (pi's
 * default `refreshOnCreate`); the first listing relies on that, since it arrives while the
 * start-up catalog fetch runs and so skips its own reread.
 * - shared: pi's own agent directory holds `auth.json` and `models.json`, so an installed pi and
 *   this extension see the same logins. The catalog cache is ours either way, so a pi of another
 *   version never reads a cache this one wrote.
 * - separate: all three files live in the extension's data directory, which starts empty.
 */
export async function openPi(ctx: ExtensionContext): Promise<Pi> {
  const credentials = await readMode();
  await mkdir(ctx.dataDir, { recursive: true });
  const modelsStorePath = join(ctx.dataDir, "models-store.json");
  const runtime = await ModelRuntime.create(
    credentials === "shared"
      ? { modelsStorePath }
      : {
          authPath: join(ctx.dataDir, "auth.json"),
          modelsPath: join(ctx.dataDir, "models.json"),
          modelsStorePath,
        },
  );
  return { runtime, credentials, fetches: 0 };
}

/**
 * Fetches pi's model catalogs from the network (pi skips the network when `PI_OFFLINE` is set).
 * Never rejects: failures are logged and the models pi already has stay listed.
 */
export async function fetchCatalogs(pi: Pi, options: { providers?: string[]; signal?: AbortSignal } = {}): Promise<void> {
  pi.fetches++;
  try {
    const signal = AbortSignal.any([...(options.signal ? [options.signal] : []), AbortSignal.timeout(CATALOG_TIMEOUT_MS)]);
    const result = await pi.runtime.refresh({ ...(options.providers ? { providers: options.providers } : {}), signal });
    for (const [provider, error] of result.errors) log(`model catalog fetch failed for ${provider}: ${messageOf(error)}`);
    if (result.aborted) log("model catalog fetch timed out or was cancelled");
  } catch (error) {
    log(`model catalog fetch failed: ${messageOf(error)}`);
  } finally {
    pi.fetches--;
  }
}

/**
 * Rereads pi's files without the network, so a login or a `models.json` edit made outside this
 * process shows up. Does nothing, and returns false, while a catalog fetch is running: pi lets
 * a newer refresh cancel an older one, and the fetch read the same files when it started.
 */
export async function rereadFiles(pi: Pi): Promise<boolean> {
  if (pi.fetches > 0) return false;
  await pi.runtime.refresh({ allowNetwork: false });
  return true;
}
