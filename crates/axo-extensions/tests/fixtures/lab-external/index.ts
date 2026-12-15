// Test-only provider extension that holds its own sign-in, for the `bun_provider`
// acceptance target: an in-memory flag stands in for another tool's login. `auth` reports
// and resolves it, signs in through the host UI and out on request; `stream` answers with
// the key it was resolved with and never opens a connection.

import type {
  AssistantEventInput, Extension, ExternalAuthHandlers, Model, ProviderStreamRequest,
} from "../../../../../packages/axo-extension-sdk/index.ts";

const activate: Extension = ({ id }) => {
  let signedIn = false;

  const auth: ExternalAuthHandlers = {
    async status() {
      return { signedIn, label: "lab" };
    },
    async resolve() {
      return signedIn ? { apiKey: "lab-token", headers: {} } : null;
    },
    async login(ui) {
      await ui.progress("Signing in to lab");
      signedIn = true;
    },
    async logout() {
      signedIn = false;
    },
  };

  async function* stream(model: Readonly<Model>, request: ProviderStreamRequest): AsyncIterable<AssistantEventInput> {
    const text = `${request.auth.apiKey} for ${model.id}`;
    const message = {
      content: [] as { type: "text"; text: string }[],
      api: model.api,
      provider: id,
      model: model.id,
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

  return { providers: { [id]: { auth, stream } } };
};

export default activate;
