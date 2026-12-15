// pi as an axo model provider. This entry only composes: one pi runtime, opened once, handed
// to every handler set that needs it.

import type { Extension } from "@axo/extension-sdk";
import { PROVIDER } from "./convert.ts";
import { openPi } from "./pi.ts";
import { providerHandlers } from "./provider.ts";

const activate: Extension = async (ctx) => {
  const pi = await openPi(ctx);
  return { providers: { [PROVIDER]: providerHandlers(pi, ctx) } };
};

export default activate;
