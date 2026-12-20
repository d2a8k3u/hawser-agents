import type { ModelCall } from "../src/core.ts";
import { Providers, type ModelResult } from "../src/providers.ts";

const CONNECT_TIMEOUT_S = 0.2;
const TOTAL_TIMEOUT_S = 3;

const [baseUrl, apiKey, calls] = process.argv.slice(2);

const effect: ModelCall = {
  type: "model_call",
  seq: 1,
  key: "run/1",
  request: '{"messages":[],"model":"m"}',
  attempt: 0,
  http: { headers: { "content-type": "application/json" }, path: "/chat/completions" },
  model: "m",
  provider: "openai",
};

function outcome(result: ModelResult): number | string {
  if ("failure" in result) {
    return result.failure;
  }
  return "http" in result ? result.http.status : result.stream_end.status;
}

const providers = new Providers({
  openai: { baseUrl, apiKey, connectTimeoutS: CONNECT_TIMEOUT_S, timeoutS: TOTAL_TIMEOUT_S },
});
const endpoints = providers.check(["openai"]);
const outcomes: (number | string)[] = [];
for (let call = 0; call < Number(calls); call += 1) {
  outcomes.push(outcome(await providers.call(endpoints, effect)));
}
console.log(JSON.stringify(outcomes));
