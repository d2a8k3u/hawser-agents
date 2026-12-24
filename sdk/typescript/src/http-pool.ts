import {
  Agent as HttpAgent,
  request as httpRequest,
  validateHeaderValue,
  type ClientRequest,
  type IncomingMessage,
  type ProxyEnv,
} from "node:http";
import { Agent as HttpsAgent, request as httpsRequest } from "node:https";
import type { Socket } from "node:net";

import { StartError } from "./errors.ts";

const IDLE_SOCKET_TIMEOUT_MS = 5_000;
const ENCRYPTED_PROTOCOL = "https:";
const SCHEME_SEPARATOR = "://";
const SCHEMELESS_PROXY_SCHEME = "http://";
const INVALID_PROXY_CONFIG = "ERR_PROXY_INVALID_CONFIG";
const SUPPORTED_PROXY_SCHEMES: ReadonlySet<string> = new Set(["http", "https"]);

function lowercaseFirst(lowercase: string | undefined, uppercase: string | undefined): string | undefined {
  return (lowercase ?? uppercase) || undefined;
}

function withLowercaseScheme(configured: string): string {
  const separator = configured.indexOf(SCHEME_SEPARATOR);
  if (separator === -1) {
    return `${SCHEMELESS_PROXY_SCHEME}${configured}`;
  }
  return `${configured.slice(0, separator).toLowerCase()}${configured.slice(separator)}`;
}

function isSupportedProxyScheme(proxy: string): boolean {
  return SUPPORTED_PROXY_SCHEMES.has(proxy.slice(0, proxy.indexOf(SCHEME_SEPARATOR)));
}

function httpsProxyEnv(env: ProxyEnv): ProxyEnv {
  const configured = lowercaseFirst(env.https_proxy, env.HTTPS_PROXY);
  const proxy = configured === undefined ? undefined : withLowercaseScheme(configured);
  if (proxy !== undefined && !isSupportedProxyScheme(proxy)) {
    throw new StartError("HTTPS_PROXY / https_proxy: unsupported proxy scheme, use http:// or https://");
  }
  return { https_proxy: proxy, no_proxy: lowercaseFirst(env.no_proxy, env.NO_PROXY) };
}

function isInvalidProxyConfig(error: unknown): boolean {
  return error instanceof Error && "code" in error && error.code === INVALID_PROXY_CONFIG;
}

function proxiedHttpsAgent(maxSockets: number, env: ProxyEnv): HttpsAgent {
  const proxyEnv = httpsProxyEnv(env);
  try {
    return new HttpsAgent({
      keepAlive: true,
      maxSockets,
      timeout: IDLE_SOCKET_TIMEOUT_MS,
      proxyEnv,
    });
  } catch (error) {
    if (isInvalidProxyConfig(error)) {
      throw new StartError("HTTPS_PROXY / https_proxy: not a valid proxy URL");
    }
    throw error;
  }
}

export class ConnectionLost extends Error {
  static {
    this.prototype.name = "ConnectionLost";
  }

  constructor(cause: unknown) {
    super("connection lost", { cause });
  }
}

export class ConnectFailed extends ConnectionLost {
  static {
    this.prototype.name = "ConnectFailed";
  }
}

export class ConnectTimedOut extends Error {
  static {
    this.prototype.name = "ConnectTimedOut";
  }

  constructor(timeoutMs: number) {
    super(`no connection within ${timeoutMs} ms`);
  }
}

export type PostRequest = {
  readonly headers: Readonly<Record<string, string>>;
  readonly body: string;
  readonly signal: AbortSignal;
  readonly connectTimeoutMs: number;
};

export type HttpMethod = "POST" | "DELETE";

type ConnectedEvent = "connect" | "secureConnect";

function replyOrConnectionLost(
  outgoing: ClientRequest,
  connectedEvent: ConnectedEvent,
  { signal, connectTimeoutMs }: PostRequest,
): Promise<IncomingMessage> {
  const { promise, resolve, reject } = Promise.withResolvers<IncomingMessage>();
  let connecting: Socket | undefined;
  let connected = false;
  const markConnected = (): void => {
    connected = true;
    stopConnectLimit();
  };
  const stopConnectLimit = (): void => {
    clearTimeout(connectLimit);
    connecting?.off(connectedEvent, markConnected);
  };
  const lose = (cause: unknown): void => {
    release();
    reject(connected ? new ConnectionLost(cause) : new ConnectFailed(cause));
  };
  const loseToAbort = (): void => lose(signal.reason);
  const release = (): void => {
    stopConnectLimit();
    signal.removeEventListener("abort", loseToAbort);
  };
  const connectLimit = setTimeout(() => {
    const timedOut = new ConnectTimedOut(connectTimeoutMs);
    outgoing.destroy(timedOut);
    lose(timedOut);
  }, connectTimeoutMs);
  signal.addEventListener("abort", loseToAbort, { once: true });
  outgoing.on("error", lose);
  outgoing.once("close", stopConnectLimit);
  outgoing.once("socket", (socket) => {
    if (!socket.connecting) {
      markConnected();
      return;
    }
    connecting = socket;
    socket.once(connectedEvent, markConnected);
  });
  outgoing.once("response", (response) => {
    release();
    resolve(response);
  });
  return promise;
}

export class HttpPool {
  readonly #http: HttpAgent;
  readonly #https: HttpsAgent;

  constructor(maxSockets: number, proxyEnv: ProxyEnv) {
    this.#http = new HttpAgent({ keepAlive: true, maxSockets, timeout: IDLE_SOCKET_TIMEOUT_MS });
    this.#https = proxiedHttpsAgent(maxSockets, proxyEnv);
  }

  post(url: URL, request: PostRequest): Promise<IncomingMessage> {
    return this.send("POST", url, request);
  }

  async send(method: HttpMethod, url: URL, request: PostRequest): Promise<IncomingMessage> {
    request.signal.throwIfAborted();
    const encrypted = url.protocol === ENCRYPTED_PROTOCOL;
    const outgoing = (encrypted ? httpsRequest : httpRequest)(url, {
      method,
      agent: encrypted ? this.#https : this.#http,
      headers: { ...request.headers, "content-length": String(Buffer.byteLength(request.body)) },
      signal: request.signal,
      timeout: request.connectTimeoutMs,
    });
    const reply = replyOrConnectionLost(outgoing, encrypted ? "secureConnect" : "connect", request);
    outgoing.end(request.body);
    return await reply;
  }

  close(): void {
    this.#http.destroy();
    this.#https.destroy();
  }
}

export async function* responseChunks(response: IncomingMessage): AsyncGenerator<Buffer> {
  try {
    yield* response as AsyncIterable<Buffer>;
  } catch (error) {
    throw new ConnectionLost(error);
  }
}

export function isSendableHeader(name: string, value: string): boolean {
  try {
    validateHeaderValue(name, value);
  } catch (error) {
    if (error instanceof TypeError) {
      return false;
    }
    throw error;
  }
  return true;
}
