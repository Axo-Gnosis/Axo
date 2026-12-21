// Signing in to and out of pi's providers for the host. pi runs its own flow and keeps the
// tokens in its own file; the host only shows what the flow asks for.

import type { AuthInteraction, AuthPrompt, AuthType } from "@earendil-works/pi-ai";
import { type ModelRuntime, SettingsManager } from "@earendil-works/pi-coding-agent";
import type {
  DeviceCodeInput, LoginPromptInput, LoginSelectInput,
} from "../../../packages/axo-extension-sdk/bindings.ts";
import { ensure, fetchCatalogs, type Pi, quietly } from "./pi.ts";

/** The kinds of ask the host's login UI answers, with their arguments. */
export interface Asks {
  openUrl: { url: string; instructions?: string };
  deviceCode: DeviceCodeInput;
  progress: { message: string };
  prompt: LoginPromptInput;
  select: LoginSelectInput;
}

/**
 * Asks the host's login UI. A display ask resolves once the host has shown it; `prompt` and
 * `select` resolve with the answer, and `signal` withdraws that one question. An ask rejects with
 * code `input_unavailable` when the host can collect no input at all; any other rejection means
 * stop.
 */
export type Ask = <K extends keyof Asks>(ui: K, args: Asks[K], signal?: AbortSignal) => Promise<unknown>;

export interface SignInOption {
  provider: string;
  name: string;
  methods: { method: AuthType; label: string }[];
}

const isUnavailable = (error: unknown) => (error as { code?: unknown } | null)?.code === "input_unavailable";

/** Rejects once `signal` aborts. */
function untilAborted(signal: AbortSignal): Promise<never> {
  return new Promise((_, reject) => {
    if (signal.aborted) reject(signal.reason);
    else signal.addEventListener("abort", () => reject(signal.reason), { once: true });
  });
}

/** pi's login interaction over axo's login UI. */
function interaction(ask: Ask, signal: AbortSignal): AuthInteraction {
  // pi's `notify` returns nothing, so a display call the host refuses ends the login here.
  const refused = new AbortController();
  const show = (shown: Promise<unknown>) => void shown.catch((error) => refused.abort(error));
  return {
    signal: AbortSignal.any([signal, refused.signal]),
    async prompt(prompt: AuthPrompt): Promise<string> {
      const withdrawn = AbortSignal.any([refused.signal, ...(prompt.signal ? [prompt.signal] : [])]);
      if (prompt.type === "select") {
        const options = prompt.options.map(({ id, label, description }) => ({
          id,
          label: description ? `${label}: ${description}` : label,
        }));
        const select = { message: prompt.message, options, ...(prompt.default ? { default: prompt.default } : {}) };
        return String(await ask("select", select, withdrawn));
      }
      const answer = ask(
        "prompt",
        { message: prompt.message, placeholder: prompt.placeholder ?? null, secret: prompt.type === "secret" },
        withdrawn,
      ).then(String);
      if (prompt.type !== "manual_code") return answer;
      // pi asks for a pasted code while it also waits for the browser callback, and fails the
      // login when the question fails. A host that cannot ask leaves the browser to finish.
      return answer.catch((error) => {
        if (!isUnavailable(error)) throw error;
        return untilAborted(AbortSignal.any([signal, withdrawn]));
      });
    },
    notify(event) {
      switch (event.type) {
        case "auth_url":
          return show(ask("openUrl", { url: event.url, ...(event.instructions ? { instructions: event.instructions } : {}) }));
        case "device_code":
          return show(
            ask("deviceCode", {
              userCode: event.userCode,
              verificationUrl: event.verificationUri,
              expiresInSeconds: event.expiresInSeconds,
              openBrowserOnConfirm: event.openBrowserOnConfirm,
              copyCodeOnConfirm: event.copyCodeOnConfirm,
            }),
          );
        case "info": {
          const links = (event.links ?? []).map((link) => ` ${link.label ? `${link.label}: ` : ""}${link.url}`);
          return show(ask("progress", { message: event.message + links.join("") }));
        }
        case "progress":
          return show(ask("progress", { message: event.message }));
      }
    },
  };
}

/** Every way to sign in that pi's own login command offers: an account login, and an API key pi can ask for. */
export function signInOptions(runtime: ModelRuntime): SignInOption[] {
  const providers = [...runtime.getProviders()].sort((a, b) => a.name.localeCompare(b.name));
  const options: SignInOption[] = [];
  for (const { id, name, auth } of providers) {
    const methods: SignInOption["methods"] = [];
    if (auth.oauth) methods.push({ method: "oauth", label: auth.oauth.loginLabel ?? auth.oauth.name });
    if (auth.apiKey?.login) methods.push({ method: "api_key", label: auth.apiKey.name });
    if (methods.length > 0) options.push({ provider: id, name, methods });
  }
  return options;
}

export function signIn(pi: Pi, provider: string, method: AuthType, ask: Ask, signal: AbortSignal): Promise<void> {
  return quietly(pi, async () => {
    const runtime = await ensure(pi);
    // Flows that identify the installation (OpenAI's "Sign in with ChatGPT") get pi's own
    // device ID, kept in `settings.json` beside the login file as pi's login command does.
    const getDeviceId = () => SettingsManager.create(pi.args.dir, pi.files, { projectTrusted: false }).getOrCreateDeviceId();
    await runtime.login(provider, method, interaction(ask, signal), { getDeviceId });
    await runtime.settleCredentialWrites();
    // Some providers list models only for a signed-in account. A failure here leaves the login
    // in place; the catalog is fetched again on the next listing that allows the network.
    await fetchCatalogs(runtime, { providers: [provider], signal });
  });
}

/** Removes pi's stored login. Without pi's directory there is none to remove. */
export function signOut(pi: Pi, provider: string, signal: AbortSignal): Promise<void> {
  return quietly(pi, async () => {
    if (!pi.runtime) return;
    await (await pi.runtime).logout(provider, { signal });
  });
}
