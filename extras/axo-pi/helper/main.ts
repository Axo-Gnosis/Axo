// The helper process: one Unix socket to the host, length-prefixed JSON frames, one task per
// call. The Rust side of the same wire is `src/wire.rs`. Logs go to stderr only and never
// carry a credential.

import { registerBunOAuthFlows } from "@earendil-works/pi-ai/bun-oauth";
import type { AuthType } from "@earendil-works/pi-ai";
import { createConnection } from "node:net";
import type { AssistantEventInput } from "../../../packages/axo-extension-sdk/bindings.ts";
import { signIn, signInOptions, signOut } from "./login.ts";
import { accounts, auth, catalog, log, messageOf, open, type OpenArgs, type Pi } from "./pi.ts";
import { stream, type StreamArgs } from "./stream.ts";

// pi loads its subscription logins by computed path, which a bundle cannot follow; this
// registers the copies bundled in.
registerBunOAuthFlows();

const MAX_FRAME = 64 * 1024 * 1024;
/** pi's version and commit (`1.10.0+000e023a0`), set by `build.ts`. */
declare const PI_BUILD: string;

const socketPath = process.env.AXO_PI_SOCKET;
const nonce = process.env.AXO_PI_NONCE;
delete process.env.AXO_PI_SOCKET;
delete process.env.AXO_PI_NONCE;
if (!socketPath || !nonce) {
  log("AXO_PI_SOCKET and AXO_PI_NONCE must be set");
  process.exit(2);
}

// ---- Frames ----

const socket = createConnection(socketPath);

function send(frame: object): void {
  const body = Buffer.from(JSON.stringify(frame), "utf8");
  const head = Buffer.alloc(4);
  head.writeUInt32BE(body.length);
  socket.write(Buffer.concat([head, body]));
}

let chunks: Buffer[] = [];
let buffered = 0;

/** Splits the byte stream into frames; a frame over the limit or not JSON ends the process. */
function receive(chunk: Buffer): void {
  chunks.push(chunk);
  buffered += chunk.length;
  while (buffered >= 4) {
    if (chunks[0]!.length < 4) chunks = [Buffer.concat(chunks)];
    const length = chunks[0]!.readUInt32BE(0);
    if (length > MAX_FRAME) fail(`frame of ${length} bytes exceeds the limit`);
    if (buffered < 4 + length) return;
    // Joined once the whole frame is here, so a large frame is not copied per chunk.
    let data = chunks.length === 1 ? chunks[0]! : Buffer.concat(chunks);
    const body = data.subarray(4, 4 + length).toString("utf8");
    data = data.subarray(4 + length);
    chunks = data.length > 0 ? [data] : [];
    buffered = data.length;
    let frame: unknown;
    try {
      frame = JSON.parse(body);
    } catch (error) {
      fail(`a frame is not JSON: ${messageOf(error)}`);
    }
    dispatch(frame as Record<string, unknown>);
  }
}

function fail(message: string): never {
  log(message);
  process.exit(1);
}

socket.on("connect", () => send({ hello: nonce, pi: PI_BUILD }));
socket.on("data", receive);
socket.on("error", (error) => fail(`socket: ${error.message}`));
socket.on("close", () => process.exit(0));

// ---- Calls ----

interface Call {
  id: number;
  signal: AbortSignal;
  /** Sends a frame for this call, unless the host cancelled it. */
  emit(frame: object): void;
}

const calls = new Map<number, AbortController>();

interface PendingAsk {
  /** The call it asks for. */
  call: number;
  resolve(value: unknown): void;
  reject(error: Error): void;
  /** Stops listening for the ask's abort. */
  dispose(): void;
}

const asks = new Map<number, PendingAsk>();
let lastAsk = 0;

let pi: Pi | undefined;

function dispatch(frame: Record<string, unknown>): void {
  if (typeof frame.cancel === "number") {
    calls.get(frame.cancel)?.abort();
  } else if (typeof frame.answer === "number") {
    const pending = asks.get(frame.answer);
    if (!pending) return; // withdrawn, or its call ended
    asks.delete(frame.answer);
    pending.dispose();
    const error = frame.error as { code?: unknown; message?: unknown } | undefined;
    if (error) pending.reject(Object.assign(new Error(String(error.message)), { code: error.code }));
    else pending.resolve(frame.ok ?? null);
  } else if (typeof frame.id === "number" && typeof frame.call === "string") {
    start(frame.id, frame.call, (frame.args ?? {}) as Record<string, unknown>);
  } else {
    log(`ignored a frame of unknown shape with keys ${Object.keys(frame).join(", ")}`);
  }
}

function start(id: number, name: string, args: Record<string, unknown>): void {
  const controller = new AbortController();
  calls.set(id, controller);
  const call: Call = {
    id,
    signal: controller.signal,
    emit: (frame) => {
      if (!controller.signal.aborted) send({ id, ...frame });
    },
  };
  run(call, name, args)
    .then((reply) => {
      if (reply) call.emit({ ok: reply.ok ?? null });
    })
    .catch((error) => call.emit({ error: { message: messageOf(error) } }))
    .finally(() => {
      calls.delete(id);
      // An ask still open when its call ends (a display ask nobody waits for) is dropped
      // unsettled; a late answer then finds nothing.
      for (const [askId, pending] of asks) {
        if (pending.call !== id) continue;
        asks.delete(askId);
        pending.dispose();
      }
    });
}

const METHODS = new Set<unknown>(["oauth", "api_key"]);

/** Runs one call; resolves with its `ok` value, or with nothing for a stream, which ends itself. */
async function run(call: Call, name: string, args: Record<string, unknown>): Promise<{ ok: unknown } | undefined> {
  if (name === "open") {
    if (pi) throw new Error("open was already called");
    if (args.credentials !== "shared" && args.credentials !== "separate") {
      throw new Error(`credentials must be "shared" or "separate", got ${JSON.stringify(args.credentials)}`);
    }
    if (typeof args.dir !== "string") throw new Error("dir must be a string");
    const opened = await open(
      { credentials: args.credentials, dir: args.dir, ambient: args.ambient === true } satisfies OpenArgs,
      () => send({ changed: true }),
    );
    pi = opened.pi;
    return { ok: { setUp: opened.setUp } };
  }
  if (!pi) throw new Error(`${name} before open`);
  switch (name) {
    case "accounts":
      return { ok: await accounts(pi, args.network === true, call.signal) };
    case "signInOptions":
      return { ok: signInOptions(await catalog(pi)) };
    case "signIn": {
      if (typeof args.provider !== "string" || !METHODS.has(args.method)) throw new Error("signIn needs a provider and a method");
      await signIn(pi, args.provider, args.method as AuthType, (ui, input, signal) => ask(call, ui, input, signal), call.signal);
      return { ok: null };
    }
    case "signOut":
      if (typeof args.provider !== "string") throw new Error("signOut needs a provider");
      await signOut(pi, args.provider, call.signal);
      return { ok: null };
    case "auth":
      if (typeof args.provider !== "string") throw new Error("auth needs a provider");
      return { ok: await auth(pi, args.provider, call.signal) };
    case "stream": {
      const emit = (event: AssistantEventInput) => call.emit({ event });
      await stream(pi.runtime && (await pi.runtime), args as unknown as StreamArgs, emit, call.signal);
      return undefined;
    }
    default:
      throw new Error(`unknown call ${name}`);
  }
}

// ---- Login asks ----

/**
 * Asks the host on behalf of `call`. `signal` withdraws this one question: the host is told,
 * unless the call itself was cancelled, which the host already knows.
 */
function ask(call: Call, ui: string, args: object, signal?: AbortSignal): Promise<unknown> {
  const stop = signal ? AbortSignal.any([call.signal, signal]) : call.signal;
  return new Promise((resolve, reject) => {
    if (stop.aborted) return reject(stop.reason);
    const id = ++lastAsk;
    const onStop = () => {
      if (!asks.delete(id)) return;
      call.emit({ withdraw: id });
      reject(stop.reason);
    };
    stop.addEventListener("abort", onStop, { once: true });
    asks.set(id, { call: call.id, resolve, reject, dispose: () => stop.removeEventListener("abort", onStop) });
    send({ ask: id, for: call.id, ui, args });
  });
}
