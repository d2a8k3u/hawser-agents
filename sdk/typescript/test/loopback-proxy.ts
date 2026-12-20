import { connect, createServer, type AddressInfo, type Socket } from "node:net";

export type LoopbackProxy = {
  readonly url: string;
  readonly port: number;
  readonly connections: number;
  readonly connectTargets: readonly string[];
  close(): Promise<void>;
};

const LOOPBACK_HOST = "127.0.0.1";
const HEAD_END = "\r\n\r\n";
const TUNNEL_ESTABLISHED = "HTTP/1.1 200 Connection Established\r\n\r\n";

function connectTarget(head: string): string {
  const [method, target] = head.split("\r\n", 1)[0].split(" ");
  if (method !== "CONNECT" || target === undefined) {
    throw new TypeError(`loopback proxy only tunnels CONNECT, got: ${method}`);
  }
  return target;
}

function tunnel(client: Socket, target: string): Socket {
  const separator = target.lastIndexOf(":");
  const upstream = connect(Number(target.slice(separator + 1)), target.slice(0, separator), () => {
    client.write(TUNNEL_ESTABLISHED);
    upstream.pipe(client);
    client.pipe(upstream);
  });
  upstream.on("error", () => client.destroy());
  upstream.on("close", () => client.destroy());
  client.on("close", () => upstream.destroy());
  return upstream;
}

function tunnelOnConnect(client: Socket, connectTargets: string[]): void {
  let head = "";
  const onData = (chunk: Buffer): void => {
    head += chunk.toString("latin1");
    if (!head.includes(HEAD_END)) {
      return;
    }
    client.off("data", onData);
    const target = connectTarget(head);
    connectTargets.push(target);
    tunnel(client, target);
  };
  client.on("data", onData);
}

export async function startProxy(mode: "tunnel" | "silent"): Promise<LoopbackProxy> {
  const clients = new Set<Socket>();
  const connectTargets: string[] = [];
  let connections = 0;
  const server = createServer((client) => {
    connections += 1;
    clients.add(client);
    client.on("error", () => client.destroy());
    client.on("close", () => clients.delete(client));
    if (mode === "tunnel") {
      tunnelOnConnect(client, connectTargets);
    }
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, LOOPBACK_HOST, () => resolve());
  });
  const { port } = server.address() as AddressInfo;
  return {
    url: `http://${LOOPBACK_HOST}:${port}`,
    port,
    get connections() {
      return connections;
    },
    connectTargets,
    close: async () => {
      for (const client of clients) {
        client.destroy();
      }
      await new Promise<void>((resolve, reject) => server.close((error) => (error ? reject(error) : resolve())));
    },
  };
}
