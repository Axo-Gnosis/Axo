// Test-only provider extension that performs its own exchange, for the `bun_provider`
// acceptance target: `stream` answers a provider-encoded model with events of its own
// making and never opens a connection.

import type {
  AssistantEventInput, Extension, Model, ProviderStreamRequest,
} from "../../../../../packages/axo-extension-sdk/index.ts";

const activate: Extension = ({ id }) => {
  async function* stream(model: Readonly<Model>, request: ProviderStreamRequest): AsyncIterable<AssistantEventInput> {
    const text = `${request.messages.length} for ${model.id}`;
    const message = {
      content: [] as { type: "text"; text: string }[],
      api: model.api,
      provider: id,
      model: model.id,
      serviceTier: request.options.serviceTier,
      usage: { input: 2, output: 1, cacheRead: 0, cacheWrite: 0, totalTokens: 3 },
      stopReason: "stop" as const,
      timestamp: Date.now(),
    };
    yield { type: "start", partial: message };
    yield { type: "text_start", contentIndex: 0 };
    yield { type: "text_delta", contentIndex: 0, delta: text };
    const block = { type: "text" as const, text };
    yield { type: "text_end", contentIndex: 0, block };
    yield { type: "done", reason: "stop", message: { ...message, content: [block] } };
  }

  return { providers: { [id]: { stream } } };
};

export default activate;
