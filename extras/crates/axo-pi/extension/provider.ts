// The `pi` model provider: pi's available models, and each request performed by pi itself.

import type {
  AssistantEventInput, CredentialInput, ExtensionContext, Model, ProviderHandlers, ProviderStreamRequest,
} from "@axo/extension-sdk";
import {
  getCacheWarmingRequestOptions, getPromptCacheTtlMs, isCacheWarmingReplayable, PI_ATTRIBUTION,
} from "@earendil-works/pi-ai";
import type { Api, ClientIdentity, Model as PiModel, ProviderResponse } from "@earendil-works/pi-ai";
import type { ModelRuntime } from "@earendil-works/pi-coding-agent";
import {
  axoEvent, axoId, axoModels, errorEvent, failureOf, piMessages, piOptions, PROVIDER, splitId,
} from "./convert.ts";
import { login } from "./login.ts";
import { fetchCatalogs, type Pi, rereadFiles } from "./pi.ts";

/** Requests identify themselves exactly as pi's own agent does. */
const IDENTITY: ClientIdentity = { userAgent: "detailed", attribution: PI_ATTRIBUTION };

const report = (what: string) => (error: unknown) =>
  console.error(`pi: ${what}: ${error instanceof Error ? error.message : String(error)}`);

/** The pi model an axo model ID names. A provider ID containing `/` is found by the scan. */
function find(runtime: ModelRuntime, id: string): PiModel<Api> | undefined {
  const [provider, model] = splitId(id);
  return runtime.getModel(provider, model) ?? runtime.getModels().find((candidate) => axoId(candidate) === id);
}

/** pi's available models, after rereading its files unless a catalog fetch is doing that. */
async function listModels(pi: Pi): Promise<Model[]> {
  const reread = await rereadFiles(pi);
  const error = pi.runtime.getError();
  if (error) console.error(`pi: ${error}`);
  // A reread ends with pi's availability pass; without one, run the pass here.
  return axoModels(reread ? pi.runtime.getAvailableSnapshot() : await pi.runtime.getAvailable());
}

async function* stream(
  runtime: ModelRuntime,
  model: Readonly<Model>,
  request: ProviderStreamRequest,
  signal: AbortSignal,
): AsyncGenerator<AssistantEventInput> {
  const piModel = find(runtime, model.id);
  if (!piModel) {
    yield errorEvent(model, `pi no longer offers ${model.id}`, { shouldRetry: false });
    return;
  }
  let response: ProviderResponse | undefined;
  let options = {
    ...piOptions(request.options),
    signal,
    identity: IDENTITY,
    onResponse: (received: ProviderResponse) => {
      response = received;
    },
  };
  if (request.options.warm) {
    // A 400 tells axo this model cannot be warmed, which ends warming for the session.
    if (getPromptCacheTtlMs(piModel, options) === undefined || !isCacheWarmingReplayable(piModel, options)) {
      yield errorEvent(model, `pi cannot refresh the prompt cache of ${model.id}`, { status: 400, shouldRetry: false });
      return;
    }
    options = getCacheWarmingRequestOptions(options, signal);
  }
  const identities = new Map<string, PiModel<Api> | undefined>();
  const identity = (id: string) => {
    if (!identities.has(id)) identities.set(id, find(runtime, id));
    return identities.get(id);
  };
  try {
    // `request.auth` holds only this provider's marker credential; pi resolves the real one.
    const events = runtime.streamSimple(piModel, { messages: piMessages(request.messages, identity) }, options);
    for await (const event of events) yield axoEvent(event, model, response);
  } catch (error) {
    yield errorEvent(model, error instanceof Error ? error.message : String(error), failureOf(response));
  }
}

export function providerHandlers(pi: Pi, ctx: ExtensionContext): ProviderHandlers {
  const { runtime } = pi;
  // After a start: one catalog fetch, then axo lists again, which also replaces a list axo
  // cached before this start.
  void fetchCatalogs(pi)
    .then(() => ctx.models.relist(PROVIDER))
    .catch(report("model listing was not refreshed"));
  return {
    listModels: () => listModels(pi),
    stream: (model, request, signal) => stream(runtime, model, request, signal),
    login: (ui, signal) => login(pi, ui, signal),
    // axo refreshes OAuth credentials only; this provider stores a marker, and pi refreshes its own.
    refresh: async (credential) => credential as CredentialInput,
  };
}
