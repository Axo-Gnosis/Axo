// The one pi runtime of this helper: where it keeps logins and model files, its creation, its
// refreshes, the accounts it reports, and the watch on its files. Every call receives this
// object instead of creating a second runtime over the same login file.

import { existsSync, watch } from "node:fs";
import { mkdir } from "node:fs/promises";
import { join } from "node:path";
import { InMemoryCredentialStore } from "@earendil-works/pi-ai";
import { getAgentDir, ModelRuntime } from "@earendil-works/pi-coding-agent";
import type { Model } from "../../../packages/axo-extension-sdk/bindings.ts";
import { axoModels } from "./convert.ts";

/** Bound on a catalog refresh: the 15 s pi's own background refresh and login command use. */
const CATALOG_TIMEOUT_MS = 15_000;
/** pi writes a file in several steps; one change event per burst. */
const DEBOUNCE_MS = 300;
/** The files whose changes alter the account list. */
const WATCHED = new Set(["auth.json", "models.json"]);

export interface OpenArgs {
  credentials: "shared" | "separate";
  /** The host's directory for this helper; holds the catalog cache, and every file when separate. */
  dir: string;
  /** Also report providers pi reaches through the environment or another fallback. */
  ambient: boolean;
}

export interface Account {
  provider: string;
  name: string;
  method: "oauth" | "api_key" | "config" | "ambient";
  canSignOut: boolean;
  models: Model[];
}

export interface Pi {
  readonly args: OpenArgs;
  /** The directory holding `auth.json` and `models.json`. */
  readonly files: string;
  /** Absent while shared credentials are not set up: pi's directory does not exist yet. */
  runtime?: Promise<ModelRuntime>;
  /** Called, debounced, when pi's files change outside this helper's own sign-ins. */
  readonly changed: () => void;
  /** Sign-ins and sign-outs in progress; their own writes are not reported. */
  quiet: number;
  timer?: ReturnType<typeof setTimeout>;
}

/** The helper's one log line format; stderr only, never a credential. */
export const log = (message: string) => console.error(`pi helper: ${message}`);
export const messageOf = (error: unknown) => (error instanceof Error ? error.message : String(error));

/**
 * Opens pi without touching the network. Creation rereads pi's files once (pi's default
 * `refreshOnCreate`).
 * - shared: pi's own agent directory holds `auth.json` and `models.json`, so an installed pi and
 *   this helper see the same logins. When it does not exist nothing is created until a sign-in.
 * - separate: both live in `dir`, which starts empty.
 * The catalog cache is ours either way, so a pi of another version never reads a cache this one
 * wrote.
 */
export async function open(args: OpenArgs, changed: () => void): Promise<{ pi: Pi; setUp: boolean }> {
  await mkdir(args.dir, { recursive: true });
  const files = args.credentials === "shared" ? getAgentDir() : args.dir;
  const pi: Pi = { args, files, changed, quiet: 0 };
  if (existsSync(files)) await create(pi);
  return { pi, setUp: pi.runtime !== undefined };
}

function create(pi: Pi): Promise<ModelRuntime> {
  pi.runtime ??= ModelRuntime.create({
    authPath: join(pi.files, "auth.json"),
    modelsPath: join(pi.files, "models.json"),
    modelsStorePath: join(pi.args.dir, "models-store.json"),
  }).then(
    (runtime) => {
      watchFiles(pi);
      return runtime;
    },
    (error) => {
      pi.runtime = undefined;
      throw error;
    },
  );
  return pi.runtime;
}

/** The runtime, creating pi's directory first when shared credentials are not set up yet. */
export async function ensure(pi: Pi): Promise<ModelRuntime> {
  if (!pi.runtime) await mkdir(pi.files, { recursive: true, mode: 0o700 });
  return create(pi);
}

/**
 * A runtime for reading pi's provider list. Before set-up it holds no credentials and reads no
 * files: pi's credential file creates its directory on first read.
 */
export function catalog(pi: Pi): Promise<ModelRuntime> {
  return (
    pi.runtime ??
    ModelRuntime.create({ credentials: new InMemoryCredentialStore(), modelsPath: null, refreshOnCreate: false })
  );
}

/** Runs one of this helper's own credential writes without reporting it as a change. */
export async function quietly<T>(pi: Pi, task: () => Promise<T>): Promise<T> {
  pi.quiet++;
  clearTimeout(pi.timer);
  try {
    return await task();
  } finally {
    pi.quiet--;
  }
}

/** Runs once per runtime: only from `create`'s success. */
function watchFiles(pi: Pi): void {
  try {
    const watcher = watch(pi.files, (_, name) => {
      if ((name && !WATCHED.has(name)) || pi.quiet > 0) return;
      clearTimeout(pi.timer);
      pi.timer = setTimeout(() => {
        if (pi.quiet === 0) pi.changed();
      }, DEBOUNCE_MS);
    });
    watcher.on("error", (error) => log(`watching ${pi.files} failed: ${messageOf(error)}`));
  } catch (error) {
    log(`watching ${pi.files} failed: ${messageOf(error)}`);
  }
}

/** The last queued catalog refresh; never rejects, so the chain cannot break. */
let refreshing: Promise<void> = Promise.resolve();

/**
 * Refreshes pi's model catalogs: rereads its files, and fetches over the network when allowed
 * (pi skips the network when `PI_OFFLINE` is set). Never rejects: failures are logged and the
 * models pi already has stay listed.
 *
 * Refreshes run one after another, so a later offline listing cannot cancel an in-flight catalog
 * fetch. The timeout starts when a refresh runs, not while it waits; one whose signal aborted
 * while queued still runs and returns early.
 */
export function fetchCatalogs(
  runtime: ModelRuntime,
  options: { providers?: string[]; allowNetwork?: boolean; signal: AbortSignal },
): Promise<void> {
  const run = refreshing.then(async () => {
    try {
      const result = await runtime.refresh({
        ...(options.providers ? { providers: options.providers } : {}),
        ...(options.allowNetwork !== undefined ? { allowNetwork: options.allowNetwork } : {}),
        signal: AbortSignal.any([options.signal, AbortSignal.timeout(CATALOG_TIMEOUT_MS)]),
      });
      for (const [provider, error] of result.errors) log(`model catalog fetch failed for ${provider}: ${messageOf(error)}`);
      if (result.aborted) log("model catalog fetch timed out or was cancelled");
    } catch (error) {
      log(`model catalog fetch failed: ${messageOf(error)}`);
    }
  });
  refreshing = run;
  return run;
}

const CONFIG_SOURCES = new Set(["models_json_key", "models_json_command"]);
const AMBIENT_SOURCES = new Set(["environment", "fallback", "runtime"]);

/**
 * One account per pi provider on file (and per provider pi reaches ambiently, when asked), with
 * its available models. An account with no available model is still listed.
 */
export async function accounts(
  pi: Pi,
  network: boolean,
  signal: AbortSignal,
): Promise<{ setUp: boolean; accounts: Account[] }> {
  if (!pi.runtime && !existsSync(pi.files)) return { setUp: false, accounts: [] };
  const runtime = await create(pi);
  await fetchCatalogs(runtime, { allowNetwork: network, signal });
  const error = runtime.getError();
  if (error) log(error);
  const available = await runtime.getAvailable(undefined, { signal });
  const stored = new Map((await runtime.listCredentials({ signal })).map((info) => [info.providerId, info.type]));
  const list: Account[] = [];
  for (const { id, name } of runtime.getProviders()) {
    const { configured, source } = runtime.getProviderAuthStatus(id);
    if (!configured || !source) continue;
    let method: Account["method"];
    if (source === "stored") method = stored.get(id) ?? "api_key";
    else if (CONFIG_SOURCES.has(source)) method = "config";
    else if (AMBIENT_SOURCES.has(source) && pi.args.ambient) method = "ambient";
    else continue;
    list.push({
      provider: id,
      name,
      method,
      canSignOut: method === "oauth" || method === "api_key",
      models: axoModels(available.filter((model) => model.provider === id)),
    });
  }
  return { setUp: true, accounts: list };
}

export interface ResolvedAuth {
  apiKey?: string;
  headers?: Record<string, string>;
  baseUrl?: string;
}

/**
 * Resolves fresh request auth for `provider` through pi's runtime, refreshing expiring OAuth
 * tokens under pi's own credential lock. Returns `null` when pi is not set up or has no auth.
 */
export async function auth(pi: Pi, provider: string, signal: AbortSignal): Promise<ResolvedAuth | null> {
  if (!pi.runtime && !existsSync(pi.files)) return null;
  const runtime = await create(pi);
  const result = await runtime.getAuth(provider, { signal });
  if (!result) return null;
  const { apiKey, headers, baseUrl } = result.auth;
  return {
    ...(apiKey !== undefined && { apiKey }),
    ...(headers !== undefined && { headers }),
    ...(baseUrl !== undefined && { baseUrl }),
  };
}
