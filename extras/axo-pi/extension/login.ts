// Signing in to and out of pi's providers from the host. axo knows one login per provider and
// pi holds many, so a login on provider `pi` opens a menu: sign in to one pi provider, or sign
// out of one. pi runs its own flow and keeps the tokens; axo gets a marker.

import type { CredentialInput, LoginInteraction } from "@axo/extension-sdk";
import type { AuthInteraction, AuthPrompt, AuthType } from "@earendil-works/pi-ai";
import type { ModelRuntime } from "@earendil-works/pi-coding-agent";
import { fetchCatalogs, type Pi } from "./pi.ts";

/** What axo stores for provider `pi`. Not a secret and never sent: pi's file holds the logins. */
const MARKER: CredentialInput = { type: "api_key", key: "pi" };

type Action = { sign: "in"; provider: string; type: AuthType } | { sign: "out"; provider: string };

const isUnavailable = (error: unknown) => (error as { code?: unknown } | null)?.code === "input_unavailable";

/** Rejects once `signal` aborts. */
function untilAborted(signal: AbortSignal): Promise<never> {
  return new Promise((_, reject) => {
    if (signal.aborted) reject(signal.reason);
    else signal.addEventListener("abort", () => reject(signal.reason), { once: true });
  });
}

/** pi's login interaction over axo's login UI. */
function interaction(ui: LoginInteraction, signal: AbortSignal): AuthInteraction {
  // pi's `notify` returns nothing, so a display call the host refuses ends the login here.
  const refused = new AbortController();
  const show = (shown: Promise<void>) => void shown.catch((error) => refused.abort(error));
  return {
    signal: AbortSignal.any([signal, refused.signal]),
    async prompt(prompt: AuthPrompt): Promise<string> {
      const withdrawn = AbortSignal.any([refused.signal, ...(prompt.signal ? [prompt.signal] : [])]);
      if (prompt.type === "select") {
        const options = prompt.options.map(({ id, label, description }) => ({
          id,
          label: description ? `${label}: ${description}` : label,
        }));
        return ui.select({ message: prompt.message, options }, withdrawn);
      }
      const answer = ui.prompt(
        { message: prompt.message, placeholder: prompt.placeholder ?? null, secret: prompt.type === "secret" },
        withdrawn,
      );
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
          return show(ui.openUrl(event.url, event.instructions));
        case "device_code":
          return show(
            ui.deviceCode({
              userCode: event.userCode,
              verificationUrl: event.verificationUri,
              expiresInSeconds: event.expiresInSeconds,
              openBrowserOnConfirm: event.openBrowserOnConfirm,
              copyCodeOnConfirm: event.copyCodeOnConfirm,
            }),
          );
        case "info": {
          const links = (event.links ?? []).map((link) => ` ${link.label ? `${link.label}: ` : ""}${link.url}`);
          return show(ui.progress(event.message + links.join("")));
        }
        case "progress":
          return show(ui.progress(event.message));
      }
    },
  };
}

/** The menu: every way to sign in that pi offers, then a sign-out for every stored login. */
async function menu(runtime: ModelRuntime, signal: AbortSignal) {
  const providers = [...runtime.getProviders()].sort((a, b) => a.name.localeCompare(b.name));
  const names = new Map(providers.map((provider) => [provider.id, provider.name]));
  const actions = new Map<string, Action>();
  const options: { id: string; label: string }[] = [];
  const add = (id: string, label: string, action: Action) => {
    actions.set(id, action);
    options.push({ id, label });
  };
  // The methods pi's own login command offers: an account login, and an API key pi can ask for.
  for (const { id, name, auth } of providers) {
    if (auth.oauth) {
      add(`in:${id}:oauth`, `Sign in: ${name} (${auth.oauth.loginLabel ?? auth.oauth.name})`, { sign: "in", provider: id, type: "oauth" });
    }
    if (auth.apiKey?.login) {
      add(`in:${id}:api_key`, `Sign in: ${name} (${auth.apiKey.name})`, { sign: "in", provider: id, type: "api_key" });
    }
  }
  for (const { providerId } of await runtime.listCredentials({ signal })) {
    add(`out:${providerId}`, `Sign out: ${names.get(providerId) ?? providerId}`, { sign: "out", provider: providerId });
  }
  return { actions, options };
}

export async function login(pi: Pi, ui: LoginInteraction, signal: AbortSignal): Promise<CredentialInput> {
  const { runtime } = pi;
  const { actions, options } = await menu(runtime, signal);
  const action = actions.get(await ui.select({ message: "pi accounts", options }));
  if (!action) throw new Error("pi: the host answered with an option that was not offered");
  if (action.sign === "out") {
    await runtime.logout(action.provider, { signal });
    return MARKER;
  }
  await runtime.login(action.provider, action.type, interaction(ui, signal));
  await runtime.settleCredentialWrites();
  // Some providers list models only for a signed-in account. A failure here leaves the login
  // in place; the catalog is fetched again on the next start.
  await fetchCatalogs(pi, { providers: [action.provider], signal });
  return MARKER;
}
