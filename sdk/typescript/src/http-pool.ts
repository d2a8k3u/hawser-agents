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

const IDLE_SOCKET_TIMEOUT_MS = 5_000;
const ENCRYPTED_PROTOCOL = "https:";

export class ConnectionLost extends Error {
  static {
    this.prototype.name = "ConnectionLost";
  }

  constructor(cause: unknown) {
    super("connection lost", { cause });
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

type ConnectedEvent = "connect" | "secureConnect";

function replyOrConnectionLost(
  outgoing: ClientRequest,
  connectedEvent: ConnectedEvent,
  { signal, connectTimeoutMs }: PostRequest,
): Promise<IncomingMessage> {
  const { promise, resolve, reject } = Promise.withResolvers<IncomingMessage>();
  let connecting: Socket | undefined;
  const stopConnectLimit = (): void => {
    clearTimeout(connectLimit);
    connecting?.off(connectedEvent, stopConnectLimit);
  };
  const lose = (cause: unknown): void => {
    release();
    reject(new ConnectionLost(cause));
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
      stopConnectLimit();
      return;
    }
    connecting = socket;
    socket.once(connectedEvent, stopConnectLimit);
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
    this.#https = new HttpsAgent({ keepAlive: true, maxSockets, timeout: IDLE_SOCKET_TIMEOUT_MS, proxyEnv });
  }

  async post(url: URL, request: PostRequest): Promise<IncomingMessage> {
    request.signal.throwIfAborted();
    const encrypted = url.protocol === ENCRYPTED_PROTOCOL;
    const outgoing = (encrypted ? httpsRequest : httpRequest)(url, {
      method: "POST",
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
