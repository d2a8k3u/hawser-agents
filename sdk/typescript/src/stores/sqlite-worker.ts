import { parentPort, workerData } from "node:worker_threads";

import { failureOf, SqliteJournal } from "./sqlite-journal.ts";
import { isRequestEnvelope, isWorkerSettings, type Reply, type Request } from "./sqlite-protocol.ts";

if (parentPort === null || !isWorkerSettings(workerData)) {
  throw new Error("sqlite-worker runs only as the worker of a SqliteStore");
}

const port = parentPort;
const journal = new SqliteJournal(workerData);

function replyTo(request: Request): Reply {
  try {
    return journal.perform(request);
  } catch (error) {
    return { kind: "failed", failure: failureOf(error) };
  }
}

port.on("message", (message: unknown) => {
  if (!isRequestEnvelope(message)) {
    throw new TypeError("sqlite-worker received a message that is not a request");
  }
  port.postMessage({ id: message.id, reply: replyTo(message.request) });
});
