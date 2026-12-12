import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { Phases } from "../src/constants";
import { fetchSingleNode } from "../src/request";

let mockServer: Server;
let mockPort: number;
const recordedPaths: string[] = [];

describe(Phases.SINGLE_FRESH, () => {
  beforeAll(async () => {
    mockServer = createServer((req, res) => {
      const reqUrl = req.url ?? "";
      recordedPaths.push(reqUrl);

      // Mimic Ollama's behavior: reject double-slash paths with 307 redirect.
      if (reqUrl !== "/v1/embeddings") {
        res.writeHead(307, { Location: "/v1/embeddings" });
        res.end();
        return;
      }

      let rawBody = "";
      req.on("data", (chunk) => {
        rawBody += chunk;
      });
      req.on("end", () => {
        const parsed = JSON.parse(rawBody || "{}");
        const inputs = Array.isArray(parsed.input) ? parsed.input : [parsed.input];
        const data = inputs.map((_: unknown, index: number) => ({
          object: "embedding",
          index,
          embedding: [0.1, 0.2, 0.3, 0.4],
        }));

        res.writeHead(200, { "content-type": "application/json" });
        res.end(
          JSON.stringify({
            object: "list",
            data,
            model: parsed.model ?? "qwen3-embedding:0.6b",
          }),
        );
      });
    });

    await new Promise<void>((resolve) => mockServer.listen(0, "127.0.0.1", resolve));
    mockPort = (mockServer.address() as AddressInfo).port;
  });

  afterAll(async () => {
    if (mockServer) {
      await new Promise<void>((resolve, reject) => {
        mockServer.close((error) => (error ? reject(error) : resolve()));
      });
    }
  });

  it("creates collections when custom OpenAI-compatible url has trailing slashes", async () => {
    const cases = [
      { name: "ollama_v1_trailing_slash", suffix: "/v1/" },
      { name: "ollama_embeddings_trailing_slash", suffix: "/v1/embeddings/" },
      { name: "ollama_base_trailing_slash", suffix: "/" },
    ];

    for (const [index, testCase] of cases.entries()) {
      const beforeCount = recordedPaths.length;
      const res = await fetchSingleNode("/collections", {
        method: "POST",
        body: JSON.stringify({
          name: testCase.name,
          fields: [
            { name: "title", type: "string" },
            {
              name: "embedding",
              type: "float[]",
              embed: {
                from: ["title"],
                model_config: {
                  model_name: "openai/qwen3-embedding:0.6b",
                  api_key: `ollama-${index}`,
                  url: `http://127.0.0.1:${mockPort}${testCase.suffix}`,
                },
              },
            },
          ],
        }),
      });

      expect(res.status).toBe(201);
      expect(recordedPaths.slice(beforeCount)).toEqual(["/v1/embeddings"]);

      const docRes = await fetchSingleNode(`/collections/${testCase.name}/documents`, {
        method: "POST",
        body: JSON.stringify({ id: "1", title: `hello world ${index}` }),
      });
      expect(docRes.status).toBe(201);
      expect(recordedPaths.slice(beforeCount)).toEqual(["/v1/embeddings", "/v1/embeddings"]);
    }
  });
});
