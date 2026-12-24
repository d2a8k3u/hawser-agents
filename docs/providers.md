# Providers and models

The agent's `model` decides which provider a run calls. Keys and addresses come from environment variables unless you pass a `Providers` object.

## Choose a model

`model` selects the provider:

- `openai:NAME`, `anthropic:NAME`, `gemini:NAME` and `local:NAME` name the provider explicitly.
- `gpt-...` and names starting with `o` and a digit go to OpenAI.
- `claude-...` goes to Anthropic.
- `gemini-...` goes to Gemini.
- Anything else raises `StartError`. Use the prefix form.

`fallback` lists further models. After a model exhausts its retries, or refuses, the next one is tried.

| Model | Context window | Max output |
| --- | --- | --- |
| `claude-fable-5`, `claude-opus-5`, `claude-sonnet-5`, `claude-haiku-5`, `claude-opus-4-6`, `claude-opus-4-7`, `claude-opus-4-8`, `claude-sonnet-4-6` | 1,000,000 | 128,000 |
| `claude-opus-4-5`, `claude-sonnet-4-5`, `claude-haiku-4-5` | 200,000 | 64,000 |
| `gpt-5.5`, `gpt-6-luna`, `gpt-6-astra`, `gpt-6.1-sol`, `gpt-6.1-terra`, `gpt-6.2-astra`, `gpt-6.2-sol` | 1,050,000 | 128,000 |
| `gemini-4-carbon`, `gemini-4-neon`, `gemini-4-hydrogen`, `gemini-3.8-flash`, `gemini-3.5-flash`, `gemini-3.1-pro-preview` | 1,048,576 | 65,536 |

Claude names also match with a suffix after a hyphen. OpenAI names match exactly or with a `-YYYY-MM-DD` suffix, so `gpt-5.5-pro` is not `gpt-5.5`. Gemini names match exactly. The SDK requests `min(8192, max output)` tokens unless the model's settings say otherwise.

OpenAI models are called through Chat Completions, with one exception: `gpt-6-astra`, `gpt-6.1-sol`, `gpt-6.1-terra`, `gpt-6.2-astra` and `gpt-6.2-sol` use the Responses API when the agent has any tool, including MCP tools, agents as tools, handoffs and memory. A custom OpenAI `base_url` has to serve `/responses` for them. On `gpt-5.5` and `gpt-6-luna` tools work over Chat Completions, and the SDK sends `reasoning_effort: "none"` for them.

On the Responses API the SDK sends `store: false` and keeps the conversation in its own journal. It journals the reasoning items a model returns and sends them back only to the model that wrote them (see [Model reasoning](journal.md#model-reasoning)). Reasoning counts against the output limit, so when a run stops with `output_truncated`, raise `max_output_tokens` for that model in `models`.

Gemini ids are 1 to 64 characters of `a-z 0-9 . -`. `gemini-4-live...` models raise `StartError`: they are available on the Live API only, which is a realtime audio session, and the SDK calls models one request at a time.

## Describe other models

A model that is not in the table raises `StartError` unless you describe it in `models`. That is always the case for `local:` models.

```python
from hawser_agents import Agent, ModelSettings

agent = Agent(
    "Assistant",
    "openai:my-fine-tune",
    models={
        "my-fine-tune": ModelSettings(context_window=128_000, max_output_tokens=4_096)
    },
)
```

```ts
import { Agent } from "hawser-agents";

const agent = new Agent({
  name: "Assistant",
  model: "openai:my-fine-tune",
  models: { "my-fine-tune": { contextWindow: 128_000, maxOutputTokens: 4_096 } },
});
```

`ModelSettings` also takes `timeout_s` (`timeoutS`), which overrides the provider timeout for that model.

## Use a local model server

`local:NAME` talks to a server that implements the OpenAI Chat Completions API. It has no environment default for its address, so set one:

```python
from hawser_agents import Agent, ModelSettings, ProviderConfig, Providers

providers = Providers(local=ProviderConfig(base_url="http://127.0.0.1:8080/v1"))
agent = Agent(
    "Local Agent",
    "local:llama",
    models={"llama": ModelSettings(context_window=32_768, max_output_tokens=2_048)},
    providers=providers,
)
```

```ts
import { Agent, Providers } from "hawser-agents";

const providers = new Providers({ local: { baseUrl: "http://127.0.0.1:8080/v1" } });
const agent = new Agent({
  name: "Local Agent",
  model: "local:llama",
  models: { llama: { contextWindow: 32_768, maxOutputTokens: 2_048 } },
  providers,
});
```

A missing base URL raises `StartError`. The API key is optional when the address is on loopback or when you set `auth` to `"none"`; off loopback without either, a missing key raises `MissingApiKey`. `auth` is an `Auth` (`ProviderAuth` in TypeScript), `"bearer"` by default, and `"none"` is accepted for `local` only. A key you do pass must be at least 8 bytes (see [Journal](journal.md#secrets)), so leave it out instead of passing a placeholder.

## Configure providers

```text
Providers(*, openai, anthropic, gemini, local, max_in_flight=64, clock)
ProviderConfig(base_url=None, api_key=None, timeout_s=180, connect_timeout_s=5, auth="bearer")

new Providers({ openai, anthropic, gemini, local, maxInFlight: 64, clock })
provider options: { baseUrl, apiKey, timeoutS, connectTimeoutS: 5, auth }
```

Python's `Providers` takes keyword arguments only. Without a provider's configuration the SDK reads `OPENAI_API_KEY`, `ANTHROPIC_API_KEY` and `GEMINI_API_KEY`, and the optional `OPENAI_BASE_URL`, `ANTHROPIC_BASE_URL` and `GEMINI_BASE_URL`. The default addresses are `https://api.openai.com/v1`, `https://api.anthropic.com` and `https://generativelanguage.googleapis.com`. A missing key raises `MissingApiKey` before anything is stored. A provider argument that is not a `ProviderConfig` (`None` in Python, anything but an object in TypeScript) raises `TypeError` naming the argument.

A base URL must use `https`. Plain `http` is accepted only for `localhost`, `127.0.0.0/8` and `[::1]`, so a key is never sent in clear text to another host. Anything else, and any URL with credentials, raises `StartError`. Redirects are not followed: a 3xx reply suspends the run with `provider_rejected`.

`timeout_s` (`timeoutS`, default 180) limits one request including reading the body, and a timeout is retried. `connect_timeout_s` (`connectTimeoutS`, default 5) limits opening the connection; raise it on networks where connecting is slow. In TypeScript it is one budget for the DNS lookup, the TCP connection, a proxy tunnel and the TLS handshake. In Python it applies to the TCP connection and to the TLS handshake separately, so opening a connection can take up to twice that. A reply body larger than 16 MiB, or a streamed event larger than 1 MiB, suspends the run with `provider_response_invalid`. TypeScript caps each timeout at 2147483 s (about 24.8 days) and raises `RangeError` above it; Python has no cap.

## Throughput

`max_in_flight` (`maxInFlight`, default 64) caps concurrent model calls; further calls wait in order. Throughput is about `max_in_flight / model latency`: 64 calls in flight at 0.5 s per call is about 128 calls per second.

The cap belongs to one `Providers` instance, so create one per process and pass it to every `Agent`; two instances each allow their own 64. In Python the cap applies per running event loop. `await providers.aclose()` (`await providers.close()` in TypeScript) closes the HTTP connections of a `Providers` you created yourself; call it before the loop ends. A `Providers` the SDK created for an agent or workflow is closed by `Agent.close()` and `Workflow.close()` (`aclose()` in Python).

## Proxies

TypeScript sends `https` provider calls through the proxy named by `HTTPS_PROXY` or `https_proxy`, unless the host matches `NO_PROXY` or `no_proxy`. It reads no other proxy variable, and Node's `NODE_USE_ENV_PROXY` is not needed. As in Python, a set lowercase variable wins over its uppercase twin, and an empty one means none: `https_proxy=""` turns the proxy off even when `HTTPS_PROXY` is set. `NO_PROXY` matches exact hosts, IP addresses and ranges, not CIDR blocks, so list loopback as `localhost,127.0.0.1,::1`. Python also reads `ALL_PROXY` and the operating system's proxy settings.

Both SDKs accept only `http://` and `https://` proxies; a proxy without a scheme is an `http` proxy. Any other scheme, such as `socks5://`, fails `Providers` construction with `StartError`, so calls never bypass the proxy you set.

Neither SDK sends a plain `http` call (allowed on loopback only) through a proxy, so a key is never sent to a proxy in clear text.

## Retries

A model call that fails with a rate limit, an overload, a server error, a timeout, a connection error, a conflict or a context overflow is retried up to `max_retries` times (default 3). The delay is random between 0 and `min(cap_ms, base_ms * 2**attempt)` (defaults 500 ms and 30,000 ms), or the provider's `Retry-After` when it sends one. A `Retry-After` above `cap_ms` skips the remaining retries.

## Control time in tests

`Providers(clock=Clock(now_ms, sleep, random_u32))` in Python and `new Providers({ clock: { nowMs, sleep, randomU32 } })` in TypeScript replace the wall clock, sleeping and randomness, for deterministic tests of retries and timeouts.
