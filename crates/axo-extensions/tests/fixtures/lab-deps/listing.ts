// Second entry of the `lab-deps` package, for the listing-after-install case: provider `<id>`
// lists one model named by the dependency's `value` and appends a line to
// `<dataDir>/listings` for every `listModels` call.

import { appendFileSync } from "node:fs";
import { join } from "node:path";
import { value } from "lab-dep";
import type { Extension, Model } from "../../../../../packages/axo-extension-sdk/index.ts";

const activate: Extension = ({ id, dataDir }) => ({
  providers: {
    [id]: {
      async listModels(): Promise<Model[]> {
        appendFileSync(join(dataDir, "listings"), "listed\n");
        return [
          {
            id: value,
            name: value,
            api: "openai-completions",
            provider: id,
            baseUrl: "http://127.0.0.1:9/v1",
            reasoning: false,
            input: ["text"],
            cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
            contextWindow: 200000,
            maxTokens: 4096,
          },
        ] as Model[];
      },
    },
  },
});

export default activate;
