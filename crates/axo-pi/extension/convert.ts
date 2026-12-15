// Mapping between axo's and pi's shapes: models, transcripts, request options and reply
// events. Types only: nothing here imports pi at runtime, so it runs without pi installed.

import type {
  AssistantBlock_Deserialize, AssistantBlock_Serialize, AssistantEventInput, AssistantMessage_Deserialize,
  AssistantMessage_Serialize, Message_Serialize, Model, ProviderFailure_Deserialize, SimpleStreamOptions_Serialize,
  StopReason, TranscriptToolSupport, Usage_Deserialize, Usage_Serialize, Value,
} from "@axo/extension-sdk";
import type {
  Api, AssistantMessage as PiAssistantMessage, AssistantMessageEvent, JsonObject, Message as PiMessage,
  Model as PiModel, ProviderResponse, SimpleStreamOptions as PiOptions, Usage as PiUsage,
} from "@earendil-works/pi-ai";

/** The axo provider this extension serves; its models are `<pi provider>/<pi model>`. */
export const PROVIDER = "pi";
const API = "provider-encoded";

type PiBlock = PiAssistantMessage["content"][number];

// ---- Models ----

/** axo's ID of a pi model: `<pi provider>/<pi model>`. */
export function axoId(model: { provider: string; id: string }): string {
  return `${model.provider}/${model.id}`;
}

/** The pi provider and model an axo ID names; the model ID may itself contain `/`. */
export function splitId(id: string): [provider: string, model: string] {
  const at = id.indexOf("/");
  return at < 0 ? ["", id] : [id.slice(0, at), id.slice(at + 1)];
}

/**
 * How pi's adapter for this model takes tool-list changes, read from the same row flags the
 * adapter reads. Reporting less than the adapter supports is safe: pi resolves the system
 * messages it receives either way.
 */
export function toolChanges(model: PiModel<Api>): TranscriptToolSupport {
  const compat = (model.compat ?? {}) as Record<string, unknown>;
  const on = (flag: string) => compat[flag] === true;
  const inPlace = on("supportsMidConvoSystemMessages");
  switch (model.api) {
    case "anthropic-messages":
      return inPlace && on("supportsMidConvoToolChanges") ? "changes" : "none";
    case "openai-responses":
    case "azure-openai-responses":
    case "openai-codex-responses":
      if (inPlace && on("supportsAdditionalTools")) return "changes";
      return on("supportsToolSearch") ? "additions" : "none";
    case "openai-completions":
      return inPlace && on("supportsMidConvoToolAdditions") ? "additions" : "none";
    default:
      return "none";
  }
}

const positive = (seconds: number | undefined) => (seconds !== undefined && seconds > 0 ? seconds : undefined);

/**
 * A pi model as an axo model of provider `pi`. Prices that are all zero mean pi does not know
 * them (a subscription, a local server), which axo expresses by having no price at all.
 */
export function axoModel(model: PiModel<Api>): Model {
  const { input, output, cacheRead, cacheWrite, tiers } = model.cost;
  const priced = input !== 0 || output !== 0 || cacheRead !== 0 || cacheWrite !== 0;
  const short = positive(model.promptCache?.short);
  const long = positive(model.promptCache?.long);
  return {
    id: axoId(model),
    name: model.name,
    api: API,
    provider: PROVIDER,
    baseUrl: model.baseUrl ?? "",
    reasoning: model.reasoning,
    ...(model.thinkingLevelMap ? { thinkingLevelMap: model.thinkingLevelMap } : {}),
    input: model.input,
    ...(priced ? { cost: { input, output, cacheRead, cacheWrite, ...(tiers ? { tiers } : {}) } } : {}),
    // axo takes whole numbers and rejects a whole list over one bad row; pi accepts any number.
    contextWindow: Math.trunc(model.contextWindow),
    maxTokens: Math.trunc(model.maxTokens),
    // Warming replays the request through pi's own one-token refresh; see `provider.ts`.
    ...(short !== undefined || long !== undefined ? { promptCache: { short, long, warm: short !== undefined } } : {}),
    toolChanges: toolChanges(model),
    ...(model.rank !== undefined ? { rank: Math.trunc(model.rank) } : {}),
    ...(model.label !== undefined ? { label: model.label } : {}),
  };
}

/** Every model once, in order: axo rejects a whole list over one repeated ID. */
export function axoModels(models: readonly PiModel<Api>[]): Model[] {
  const seen = new Set<string>();
  return models.map(axoModel).filter((model) => !seen.has(model.id) && seen.add(model.id));
}

// ---- Transcript: axo to pi ----

/** The pi identity (`provider`, `id`, `api`) behind an axo model ID of provider `pi`, if pi still has it. */
export type PiIdentity = (axoModelId: string) => { provider: string; id: string; api: string } | undefined;

function piUsage(usage: Usage_Serialize): PiUsage {
  const cost = usage.cost;
  return {
    input: usage.input,
    output: usage.output,
    cacheRead: usage.cacheRead,
    cacheWrite: usage.cacheWrite,
    ...(usage.cacheWrite1h !== undefined ? { cacheWrite1h: usage.cacheWrite1h } : {}),
    ...(usage.reasoning !== undefined ? { reasoning: usage.reasoning } : {}),
    totalTokens: usage.totalTokens,
    cost: {
      input: cost?.input ?? 0,
      output: cost?.output ?? 0,
      cacheRead: cost?.cacheRead ?? 0,
      cacheWrite: cost?.cacheWrite ?? 0,
      total: cost?.total ?? 0,
      ...(cost?.totalFromProvider ? { totalFromProvider: true } : {}),
    },
  };
}

function piBlock(block: AssistantBlock_Serialize): PiBlock {
  switch (block.type) {
    case "text":
      return { type: "text", text: block.text, ...(block.textSignature ? { textSignature: block.textSignature } : {}) };
    case "thinking": {
      // Only replay data this bridge stored is pi's; axo drops other models' thinking before us.
      const value = block.replay?.type === "providerOwned" ? block.replay.value : undefined;
      const signature = (value as { signature?: unknown } | null | undefined)?.signature;
      return {
        type: "thinking",
        thinking: block.thinking,
        ...(typeof signature === "string" ? { thinkingSignature: signature } : {}),
        ...(block.redacted ? { redacted: true } : {}),
      };
    }
    case "toolCall":
      return {
        type: "toolCall",
        id: block.id,
        name: block.name,
        arguments: block.arguments as JsonObject,
        ...(block.thoughtSignature ? { thoughtSignature: block.thoughtSignature } : {}),
        ...(block.argumentsError ? { argumentsError: block.argumentsError } : {}),
      };
  }
}

/**
 * An assistant message as pi stored it. A reply this bridge produced gets its pi identity back,
 * so pi recognises its own model's signatures; any other reply keeps axo's identity, which pi
 * treats as another model's history.
 */
function piAssistant(message: AssistantMessage_Serialize, identity: PiIdentity): PiAssistantMessage {
  const own = message.provider === PROVIDER ? identity(message.model) : undefined;
  return {
    role: "assistant",
    content: message.content.map(piBlock),
    api: own?.api ?? message.api,
    provider: own?.provider ?? message.provider,
    model: own?.id ?? message.model,
    ...(message.responseModel !== undefined ? { responseModel: message.responseModel } : {}),
    ...(message.responseId !== undefined ? { responseId: message.responseId } : {}),
    ...(message.providerThinkingLevel !== undefined ? { providerThinkingLevel: message.providerThinkingLevel } : {}),
    ...(message.thinkingLevel !== undefined ? { thinkingLevel: message.thinkingLevel } : {}),
    usage: piUsage(message.usage),
    stopReason: message.stopReason,
    ...(message.errorMessage !== undefined ? { errorMessage: message.errorMessage } : {}),
    ...(message.rawStopReason !== undefined ? { rawStopReason: message.rawStopReason } : {}),
    timestamp: message.timestamp,
    ...(message.durationMs !== undefined ? { durationMs: message.durationMs } : {}),
  };
}

/** axo's transcript as pi's. The two share a design, so most messages pass through. */
export function piMessages(messages: readonly Message_Serialize[], identity: PiIdentity): PiMessage[] {
  return messages.map((message): PiMessage => {
    switch (message.role) {
      case "system":
        return {
          role: "system",
          content: message.content,
          ...(message.sections ? { sections: message.sections } : {}),
          ...(message.toolsAdded
            ? {
                toolsAdded: message.toolsAdded.map(({ name, description, parameters }) => ({
                  name,
                  description,
                  parameters: parameters as object,
                })),
              }
            : {}),
          ...(message.toolsRemoved ? { toolsRemoved: message.toolsRemoved.map((name) => ({ name })) } : {}),
          timestamp: message.timestamp,
        };
      case "user":
        return { role: "user", content: message.content, timestamp: message.timestamp };
      case "assistant":
        return piAssistant(message, identity);
      case "toolResult":
        return {
          role: "toolResult",
          toolCallId: message.toolCallId,
          toolName: message.toolName,
          content: message.content,
          isError: message.isError,
          timestamp: message.timestamp,
        };
    }
  });
}

// ---- Options: axo to pi ----

/**
 * The request options pi understands. axo owns retries, so pi makes one attempt and a failure
 * carries what axo's retry decision reads (`failureOf`). axo's service
 * tier has no counterpart in pi's simple call and is not sent.
 */
export function piOptions(options: SimpleStreamOptions_Serialize): PiOptions {
  return {
    ...(options.thinking !== "off" ? { reasoning: options.thinking } : {}),
    ...(options.maxTokens !== null ? { maxTokens: options.maxTokens } : {}),
    ...(options.temperature !== null ? { temperature: options.temperature } : {}),
    ...(options.toolChoice !== null ? { toolChoice: options.toolChoice } : {}),
    ...(options.sessionId !== null ? { sessionId: options.sessionId } : {}),
    cacheRetention: options.cacheRetention,
    ...(Object.keys(options.headers).length > 0 ? { headers: options.headers } : {}),
    maxRetries: 0,
  };
}

// ---- Reply: pi to axo ----

/** The last HTTP response pi reported for a request, as an axo failure when it was an error. */
export function failureOf(response: ProviderResponse | undefined, now = Date.now()): ProviderFailure_Deserialize | undefined {
  if (!response || response.status < 400) return undefined;
  const header = (name: string) =>
    Object.entries(response.headers).find(([key]) => key.toLowerCase() === name)?.[1]?.trim();
  let retryAfterMs: number | undefined;
  const millis = Number(header("retry-after-ms") || NaN);
  const after = header("retry-after");
  if (Number.isFinite(millis)) retryAfterMs = millis;
  else if (after && Number.isFinite(Number(after))) retryAfterMs = Number(after) * 1000;
  else if (after && Number.isFinite(Date.parse(after))) retryAfterMs = Date.parse(after) - now;
  const retry = header("x-should-retry");
  return {
    status: response.status,
    ...(retryAfterMs !== undefined ? { retryAfterMs: Math.max(0, Math.round(retryAfterMs)) } : {}),
    ...(retry === "true" || retry === "false" ? { shouldRetry: retry === "true" } : {}),
  };
}

function axoBlock(block: PiBlock): AssistantBlock_Deserialize {
  switch (block.type) {
    case "text":
      return { type: "text", text: block.text, ...(block.textSignature ? { textSignature: block.textSignature } : {}) };
    case "thinking":
      return {
        type: "thinking",
        thinking: block.thinking,
        ...(block.thinkingSignature
          ? { replay: { type: "providerOwned", value: { signature: block.thinkingSignature } } }
          : {}),
        ...(block.redacted ? { redacted: true } : {}),
      };
    case "toolCall":
      return {
        type: "toolCall",
        id: block.id,
        name: block.name,
        // pi's JSON arrays are read-only; axo's are not.
        arguments: block.arguments as { [key: string]: Value },
        ...(block.argumentsError ? { argumentsError: block.argumentsError } : {}),
        ...(block.thoughtSignature ? { thoughtSignature: block.thoughtSignature } : {}),
      };
  }
}

/** pi always fills a cost; it means something only for a priced model or a billed total. */
function axoUsage(usage: PiUsage, model: Readonly<Model>): Usage_Deserialize {
  const { input, output, cacheRead, cacheWrite, total, totalFromProvider } = usage.cost;
  return {
    input: usage.input,
    output: usage.output,
    cacheRead: usage.cacheRead,
    cacheWrite: usage.cacheWrite,
    ...(usage.cacheWrite1h !== undefined ? { cacheWrite1h: usage.cacheWrite1h } : {}),
    ...(usage.reasoning !== undefined ? { reasoning: usage.reasoning } : {}),
    totalTokens: usage.totalTokens,
    ...(model.cost || totalFromProvider
      ? { cost: { input, output, cacheRead, cacheWrite, total, ...(totalFromProvider ? { totalFromProvider: true } : {}) } }
      : {}),
  };
}

interface Terminal {
  stopReason: StopReason;
  errorMessage?: string;
  failure?: ProviderFailure_Deserialize;
}

/** A pi message as axo's, with `content` chosen by the caller and the terminal fields overridden. */
function axoMessage(
  message: PiAssistantMessage,
  model: Readonly<Model>,
  content: AssistantBlock_Deserialize[],
  terminal: Terminal,
): AssistantMessage_Deserialize {
  return {
    content,
    api: API,
    provider: PROVIDER,
    model: model.id,
    ...(message.responseModel !== undefined ? { responseModel: message.responseModel } : {}),
    ...(message.responseId !== undefined ? { responseId: message.responseId } : {}),
    ...(message.providerThinkingLevel !== undefined ? { providerThinkingLevel: message.providerThinkingLevel } : {}),
    ...(message.thinkingLevel !== undefined ? { thinkingLevel: message.thinkingLevel } : {}),
    usage: axoUsage(message.usage, model),
    stopReason: terminal.stopReason,
    ...(terminal.errorMessage !== undefined ? { errorMessage: terminal.errorMessage } : {}),
    ...(terminal.failure ? { failure: terminal.failure } : {}),
    ...(message.rawStopReason !== undefined ? { rawStopReason: message.rawStopReason } : {}),
    timestamp: message.timestamp,
    ...(message.durationMs !== undefined ? { durationMs: message.durationMs } : {}),
  };
}

/** A terminal error axo can show, for a failure that produced no pi message. */
export function errorEvent(model: Readonly<Model>, errorMessage: string, failure?: ProviderFailure_Deserialize): AssistantEventInput {
  return {
    type: "error",
    reason: "error",
    message: {
      content: [],
      api: API,
      provider: PROVIDER,
      model: model.id,
      usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0 },
      stopReason: "error",
      errorMessage,
      ...(failure ? { failure } : {}),
      timestamp: Date.now(),
    },
  };
}

const DEFERRED = "pi returned a deferred response, which this bridge does not support";

/**
 * One pi event as axo's. `response` is the last HTTP response pi reported for this request.
 *
 * pi's `partial` is the live reply, not a snapshot of the event's moment: by the time `start`
 * is read it may already hold blocks whose own events follow, so `start` carries no content.
 * A block's end event reads the finished text from the event and the signatures from the block.
 */
export function axoEvent(
  event: AssistantMessageEvent,
  model: Readonly<Model>,
  response?: ProviderResponse,
): AssistantEventInput {
  const { type } = event;
  switch (type) {
    case "start":
      return { type, partial: axoMessage(event.partial, model, [], { stopReason: "stop" }) };
    case "text_start":
    case "thinking_start":
      return { type, contentIndex: event.contentIndex };
    case "text_delta":
    case "thinking_delta":
      return { type, contentIndex: event.contentIndex, delta: event.delta };
    case "text_end": {
      const block = event.partial.content[event.contentIndex];
      const signature = block?.type === "text" ? block.textSignature : undefined;
      return {
        type,
        contentIndex: event.contentIndex,
        block: axoBlock({ type: "text", text: event.content, ...(signature ? { textSignature: signature } : {}) }),
      };
    }
    case "thinking_end": {
      const block = event.partial.content[event.contentIndex];
      const live = block?.type === "thinking" ? block : undefined;
      return {
        type,
        contentIndex: event.contentIndex,
        block: axoBlock({ ...live, type: "thinking", thinking: event.content }),
      };
    }
    case "toolcall_start": {
      const block = event.partial.content[event.contentIndex];
      const call = block?.type === "toolCall" ? block : undefined;
      return { type: "tool_call_start", contentIndex: event.contentIndex, id: call?.id ?? "", name: call?.name ?? "" };
    }
    case "toolcall_delta":
      return { type: "tool_call_delta", contentIndex: event.contentIndex, delta: event.delta };
    case "toolcall_end":
      return { type: "tool_call_end", contentIndex: event.contentIndex, block: axoBlock(event.toolCall) };
    case "done": {
      const content = event.message.content.map(axoBlock);
      if (event.reason === "deferred") {
        return {
          type: "error",
          reason: "error",
          message: axoMessage(event.message, model, content, {
            stopReason: "error",
            errorMessage: DEFERRED,
            failure: { shouldRetry: false },
          }),
        };
      }
      return { type, reason: event.reason, message: axoMessage(event.message, model, content, { stopReason: event.reason }) };
    }
    case "error":
      return {
        type,
        reason: event.reason,
        message: axoMessage(event.error, model, event.error.content.map(axoBlock), {
          stopReason: event.reason,
          errorMessage: event.error.errorMessage || "pi request failed",
          failure: failureOf(response),
        }),
      };
  }
}
