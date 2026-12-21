// One model request, performed by pi itself; each reply event goes to the host as it arrives.

import {
  getCacheWarmingRequestOptions, getPromptCacheTtlMs, isCacheWarmingReplayable, PI_ATTRIBUTION,
} from "@earendil-works/pi-ai";
import type { Api, ClientIdentity, Model as PiModel, ProviderResponse } from "@earendil-works/pi-ai";
import type { ModelRuntime } from "@earendil-works/pi-coding-agent";
import type {
  AssistantEventInput, Message_Serialize, Model, SimpleStreamOptions_Serialize,
} from "../../../packages/axo-extension-sdk/bindings.ts";
import { axoEvent, errorEvent, failureOf, piMessages, piOptions } from "./convert.ts";

/** Requests identify themselves exactly as pi's own agent does. */
const IDENTITY: ClientIdentity = { userAgent: "detailed", client: "pi-coding-agent", attribution: PI_ATTRIBUTION };

export interface StreamArgs {
  /** pi's provider ID, without the `pi-` prefix. */
  provider: string;
  model: Model;
  messages: Message_Serialize[];
  options: SimpleStreamOptions_Serialize;
}

/**
 * Streams one request through `emit`. Always ends with exactly one terminal event (`done` or
 * `error`); failures are terminal events, never a rejection.
 */
export async function stream(
  runtime: ModelRuntime | undefined,
  { provider, model, messages, options: request }: StreamArgs,
  emit: (event: AssistantEventInput) => void,
  signal: AbortSignal,
): Promise<void> {
  const piModel = runtime?.getModel(provider, model.id);
  if (!runtime || !piModel) {
    emit(errorEvent(model, `pi no longer offers ${provider}/${model.id}`, { shouldRetry: false }));
    return;
  }
  let response: ProviderResponse | undefined;
  let options = {
    ...piOptions(request),
    signal,
    identity: IDENTITY,
    onResponse: (received: ProviderResponse) => {
      response = received;
    },
  };
  if (request.warm) {
    // A 400 tells axo this model cannot be warmed, which ends warming for the session.
    if (getPromptCacheTtlMs(piModel, options) === undefined || !isCacheWarmingReplayable(piModel, options)) {
      emit(errorEvent(model, `pi cannot refresh the prompt cache of ${model.id}`, { status: 400, shouldRetry: false }));
      return;
    }
    options = getCacheWarmingRequestOptions(options, signal);
  }
  const identities = new Map<string, PiModel<Api> | undefined>();
  const identity = (owner: string, id: string) => {
    const key = `${owner}\n${id}`;
    if (!identities.has(key)) identities.set(key, runtime.getModel(owner, id));
    return identities.get(key);
  };
  let ended = false;
  try {
    // pi resolves the credential from its own file.
    const events = runtime.streamSimple(piModel, { messages: piMessages(messages, identity) }, options);
    for await (const event of events) {
      const converted = axoEvent(event, model, response);
      ended ||= converted.type === "done" || converted.type === "error";
      emit(converted);
    }
    if (!ended) emit(errorEvent(model, "pi ended the reply without a final event"));
  } catch (error) {
    if (!ended) emit(errorEvent(model, error instanceof Error ? error.message : String(error), failureOf(response)));
  }
}
