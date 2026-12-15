// `bun test extras/axo-pi/helper`: the mapping in `convert.ts`, which needs neither pi nor axo.

import { expect, test } from "bun:test";
import type { Message_Serialize, Model, SimpleStreamOptions_Serialize } from "../../../packages/axo-extension-sdk/bindings.ts";
import type { Api, AssistantMessage, AssistantMessageEvent, Model as PiModel } from "@earendil-works/pi-ai";
import {
  axoEvent, axoModel, axoModels, failureOf, piMessages, piOptions, toolChanges,
} from "./convert.ts";

const piModel = (over: Partial<PiModel<Api>> = {}): PiModel<Api> => ({
  id: "gpt",
  name: "GPT",
  api: "openai-codex-responses",
  provider: "openai-codex",
  baseUrl: "https://example.invalid",
  input: ["text", "image"],
  cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
  reasoning: true,
  contextWindow: 1000,
  maxTokens: 100,
  ...over,
});

const usage = { input: 3, output: 2, cacheRead: 1, cacheWrite: 0, totalTokens: 6 };
const piUsage = { ...usage, cost: { input: 0.3, output: 0.2, cacheRead: 0.1, cacheWrite: 0, total: 0.6 } };

const piReply = (over: Partial<AssistantMessage> = {}): AssistantMessage => ({
  role: "assistant",
  content: [],
  api: "openai-codex-responses",
  provider: "openai-codex",
  model: "gpt",
  usage: piUsage,
  stopReason: "stop",
  timestamp: 7,
  ...over,
});

test("a pi model becomes a provider-encoded model of provider pi-<pi provider>", () => {
  const model = axoModel(piModel({ rank: 2, label: "preset", thinkingLevelMap: { off: null, high: "hi" } }));
  expect(model).toEqual({
    id: "gpt",
    name: "GPT",
    api: "provider-encoded",
    provider: "pi-openai-codex",
    baseUrl: "https://example.invalid",
    reasoning: true,
    thinkingLevelMap: { off: null, high: "hi" },
    input: ["text", "image"],
    contextWindow: 1000,
    maxTokens: 100,
    toolChanges: "none",
    rank: 2,
    label: "preset",
  });
  // A model ID may contain `/`; it stays pi's.
  expect(axoModel(piModel({ provider: "openrouter", id: "anthropic/claude" }))).toMatchObject({ id: "anthropic/claude", provider: "pi-openrouter" });
  // axo takes whole token counts.
  expect(axoModel(piModel({ contextWindow: 1000.5, maxTokens: 99.9, rank: 1.5 }))).toMatchObject({ contextWindow: 1000, maxTokens: 99, rank: 1 });
});

test("prices, cache lifetimes and repeated models", () => {
  const cost = { input: 1, output: 2, cacheRead: 0.1, cacheWrite: 1.25, imageOutput: 9, tiers: [] };
  const priced = axoModel(piModel({ cost, promptCache: { short: 300, long: 3600 } }));
  expect(priced.cost).toEqual({ input: 1, output: 2, cacheRead: 0.1, cacheWrite: 1.25, tiers: [] });
  expect(priced.promptCache).toEqual({ short: 300, long: 3600, warm: true });
  // No short lifetime means nothing to keep warm; a zero lifetime would make axo reject the list.
  expect(axoModel(piModel({ promptCache: { long: 3600, short: 0 } })).promptCache).toEqual({ long: 3600, warm: false });
  expect(axoModel(piModel({ promptCache: {} })).promptCache).toBeUndefined();
  const models = [piModel(), piModel({ name: "again" }), piModel({ id: "other", name: "Other" }), piModel({ provider: "openai", name: "Elsewhere" })];
  expect(axoModels(models).map((model) => model.name)).toEqual(["GPT", "Other", "Elsewhere"]);
});

test("tool-change support follows the flags pi's adapters read", () => {
  const support = (api: string, compat: Record<string, boolean>) => toolChanges(piModel({ api, compat } as never));
  const inPlace = { supportsMidConvoSystemMessages: true };
  expect(support("anthropic-messages", { ...inPlace, supportsMidConvoToolChanges: true })).toBe("changes");
  expect(support("anthropic-messages", { supportsMidConvoToolChanges: true })).toBe("none");
  expect(support("openai-responses", { ...inPlace, supportsAdditionalTools: true })).toBe("changes");
  expect(support("openai-codex-responses", { supportsToolSearch: true })).toBe("additions");
  expect(support("azure-openai-responses", inPlace)).toBe("none");
  expect(support("openai-completions", { ...inPlace, supportsMidConvoToolAdditions: true })).toBe("additions");
  expect(support("google-generative-ai", { ...inPlace, supportsMidConvoToolChanges: true })).toBe("none");
});

test("the transcript reaches pi with its own replies restored", () => {
  const assistant = (provider: string, model: string): Message_Serialize => ({
    role: "assistant",
    content: [
      { type: "thinking", thinking: "t", replay: { type: "providerOwned", value: { signature: "sig" } } },
      { type: "thinking", thinking: "u", replay: { type: "anthropicSignature", value: "foreign" }, redacted: true },
      { type: "text", text: "hi", textSignature: "ts" },
      { type: "toolCall", id: "c1", name: "read", arguments: { path: "a" }, thoughtSignature: "th" },
    ],
    api: provider.startsWith("pi-") ? "provider-encoded" : "anthropic-messages",
    provider,
    model,
    usage,
    stopReason: "toolUse",
    timestamp: 5,
  });
  const messages: Message_Serialize[] = [
    {
      role: "system",
      content: [{ type: "text", text: "prompt" }],
      sections: { env: "linux" },
      toolsAdded: [{ name: "read", description: "Reads", parameters: { type: "object" }, rawInput: "path" }],
      toolsRemoved: ["write"],
      timestamp: 1,
    },
    { role: "user", content: [{ type: "text", text: "go" }], timestamp: 2 },
    assistant("pi-openai-codex", "gpt"),
    { role: "toolResult", toolCallId: "c1", toolName: "read", content: [{ type: "text", text: "ok" }], details: { big: 1 }, isError: false, timestamp: 6 },
    assistant("pi-gone", "model"),
    assistant("anthropic", "claude"),
  ];
  const identity = (provider: string, id: string) => (provider === "openai-codex" && id === "gpt" ? piModel() : undefined);
  const [system, user, own, result, gone, foreign] = piMessages(messages, identity);

  expect(system).toEqual({
    role: "system",
    content: [{ type: "text", text: "prompt" }],
    sections: { env: "linux" },
    toolsAdded: [{ name: "read", description: "Reads", parameters: { type: "object" } }],
    toolsRemoved: [{ name: "write" }],
    timestamp: 1,
  });
  expect(user).toEqual({ role: "user", content: [{ type: "text", text: "go" }], timestamp: 2 });
  expect(own).toEqual({
    role: "assistant",
    content: [
      { type: "thinking", thinking: "t", thinkingSignature: "sig" },
      { type: "thinking", thinking: "u", redacted: true },
      { type: "text", text: "hi", textSignature: "ts" },
      { type: "toolCall", id: "c1", name: "read", arguments: { path: "a" }, thoughtSignature: "th" },
    ],
    api: "openai-codex-responses",
    provider: "openai-codex",
    model: "gpt",
    usage: { ...usage, cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } },
    stopReason: "toolUse",
    timestamp: 5,
  });
  expect(result).toEqual({
    role: "toolResult",
    toolCallId: "c1",
    toolName: "read",
    content: [{ type: "text", text: "ok" }],
    isError: false,
    timestamp: 6,
  });
  // A reply of a model pi no longer has, and one of another axo provider, stay foreign to pi.
  expect(gone).toMatchObject({ api: "provider-encoded", provider: "pi-gone", model: "model" });
  expect(foreign).toMatchObject({ api: "anthropic-messages", provider: "anthropic", model: "claude" });
});

test("request options", () => {
  const options: SimpleStreamOptions_Serialize = {
    thinking: "off",
    serviceTier: "standard",
    maxTokens: null,
    temperature: null,
    toolChoice: null,
    sessionId: null,
    headers: {},
    cacheRetention: "short",
    warm: false,
  };
  expect(piOptions(options)).toEqual({ cacheRetention: "short", maxRetries: 0 });
  expect(
    piOptions({
      ...options,
      thinking: "xhigh",
      serviceTier: "fast",
      maxTokens: 9,
      temperature: 0.5,
      toolChoice: "none",
      sessionId: "s",
      headers: { "x-a": "1", "x-b": null },
      cacheRetention: "long",
    }),
  ).toEqual({
    reasoning: "xhigh",
    maxTokens: 9,
    temperature: 0.5,
    toolChoice: "none",
    sessionId: "s",
    cacheRetention: "long",
    headers: { "x-a": "1", "x-b": null },
    maxRetries: 0,
  });
});

test("reply events", () => {
  const model = axoModel(piModel());
  const priced: Model = { ...model, cost: { input: 1, output: 1, cacheRead: 1, cacheWrite: 1 } };
  const thinking = { type: "thinking" as const, thinking: "why", thinkingSignature: "sig" };
  const text = { type: "text" as const, text: "hi", textSignature: "ts" };
  const call = { type: "toolCall" as const, id: "c1", name: "read", arguments: { path: "a" }, namespace: "ns" };
  // pi hands out one live message: every block is already there when `start` is read.
  const partial = piReply({ content: [thinking, text, call], stopReason: "pending" });
  const events: AssistantMessageEvent[] = [
    { type: "start", partial },
    { type: "thinking_start", contentIndex: 0, partial },
    { type: "thinking_delta", contentIndex: 0, delta: "why", partial },
    { type: "thinking_end", contentIndex: 0, content: "why", partial },
    { type: "text_start", contentIndex: 1, partial },
    { type: "text_delta", contentIndex: 1, delta: "hi", partial },
    { type: "text_end", contentIndex: 1, content: "hi", partial },
    { type: "toolcall_start", contentIndex: 2, partial },
    { type: "toolcall_delta", contentIndex: 2, delta: "{}", partial },
    { type: "toolcall_end", contentIndex: 2, toolCall: call, partial },
  ];
  const blocks = [
    { type: "thinking", thinking: "why", replay: { type: "providerOwned", value: { signature: "sig" } } },
    { type: "text", text: "hi", textSignature: "ts" },
    { type: "toolCall", id: "c1", name: "read", arguments: { path: "a" } },
  ];
  const stamped = { api: "provider-encoded", provider: "pi-openai-codex", model: "gpt", usage, timestamp: 7 };
  expect(events.map((event) => axoEvent(event, model))).toEqual([
    { type: "start", partial: { ...stamped, content: [], stopReason: "stop" } },
    { type: "thinking_start", contentIndex: 0 },
    { type: "thinking_delta", contentIndex: 0, delta: "why" },
    { type: "thinking_end", contentIndex: 0, block: blocks[0] },
    { type: "text_start", contentIndex: 1 },
    { type: "text_delta", contentIndex: 1, delta: "hi" },
    { type: "text_end", contentIndex: 1, block: blocks[1] },
    { type: "tool_call_start", contentIndex: 2, id: "c1", name: "read" },
    { type: "tool_call_delta", contentIndex: 2, delta: "{}" },
    { type: "tool_call_end", contentIndex: 2, block: blocks[2] },
  ]);

  const message = piReply({ content: [thinking, text, call], stopReason: "toolUse", responseId: "r", durationMs: 4 });
  const done = { ...stamped, content: blocks, stopReason: "toolUse", responseId: "r", durationMs: 4 };
  expect(axoEvent({ type: "done", reason: "toolUse", message }, model)).toEqual({ type: "done", reason: "toolUse", message: done });
  // A cost is reported for a priced model, or when the provider billed it.
  expect(axoEvent({ type: "done", reason: "toolUse", message }, priced)).toMatchObject({
    message: { usage: { cost: { input: 0.3, total: 0.6 } } },
  });
  const billed = piReply({ usage: { ...piUsage, cost: { ...piUsage.cost, totalFromProvider: true } } });
  expect(axoEvent({ type: "done", reason: "stop", message: billed }, model)).toMatchObject({
    message: { usage: { cost: { total: 0.6, totalFromProvider: true } } },
  });

  expect(axoEvent({ type: "done", reason: "deferred", message: piReply({ stopReason: "deferred" }) }, model)).toMatchObject({
    type: "error",
    reason: "error",
    message: { stopReason: "error", errorMessage: expect.stringContaining("deferred"), failure: { shouldRetry: false } },
  });
  const error = piReply({ content: [text], stopReason: "error", errorMessage: "Too many requests" });
  const limited = { status: 429, headers: { "Retry-After": "7" } };
  expect(axoEvent({ type: "error", reason: "error", error }, model, limited)).toEqual({
    type: "error",
    reason: "error",
    message: {
      ...stamped,
      content: [blocks[1]],
      stopReason: "error",
      errorMessage: "Too many requests",
      failure: { status: 429, retryAfterMs: 7000 },
    },
  });
  // A failure after a successful response has no HTTP status to report.
  expect(axoEvent({ type: "error", reason: "aborted", error: piReply({ stopReason: "aborted" }) }, model, { status: 200, headers: {} })).toEqual({
    type: "error",
    reason: "aborted",
    message: { ...stamped, content: [], stopReason: "aborted", errorMessage: "pi request failed" },
  });
});

test("retry-after in each form", () => {
  const now = Date.parse("2026-01-01T00:00:00Z");
  const after = (headers: Record<string, string>) => failureOf({ status: 503, headers }, now);
  expect(after({})).toEqual({ status: 503 });
  expect(after({ "retry-after-ms": "250", "retry-after": "9" })).toEqual({ status: 503, retryAfterMs: 250 });
  expect(after({ "retry-after": "1.5" })).toEqual({ status: 503, retryAfterMs: 1500 });
  expect(after({ "retry-after": "Thu, 01 Jan 2026 00:00:10 GMT" })).toEqual({ status: 503, retryAfterMs: 10_000 });
  expect(after({ "retry-after": "Wed, 31 Dec 2025 00:00:00 GMT" })).toEqual({ status: 503, retryAfterMs: 0 });
  expect(after({ "retry-after": "soon" })).toEqual({ status: 503 });
  expect(failureOf(undefined)).toBeUndefined();
});

test("the provider's retry decision", () => {
  const retry = (value: string) => failureOf({ status: 429, headers: { "X-Should-Retry": value } });
  expect(retry("false")).toEqual({ status: 429, shouldRetry: false });
  expect(retry("true")).toEqual({ status: 429, shouldRetry: true });
  expect(retry("maybe")).toEqual({ status: 429 });
});
