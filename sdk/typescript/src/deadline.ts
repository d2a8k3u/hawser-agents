import { untilAborted } from "./cancel.ts";

export class Countdown {
  readonly #controller = new AbortController();
  readonly #reason: string;
  #remainingMs: number;
  #runningSince: number | undefined;
  #timer: NodeJS.Timeout | undefined;

  constructor(totalMs: number, reason: string) {
    this.#remainingMs = totalMs;
    this.#reason = reason;
  }

  get signal(): AbortSignal {
    return this.#controller.signal;
  }

  start(): void {
    if (this.#runningSince !== undefined || this.#controller.signal.aborted) {
      return;
    }
    this.#runningSince = performance.now();
    this.#timer = setTimeout(() => this.#expire(), Math.max(0, this.#remainingMs));
  }

  stop(): void {
    if (this.#runningSince === undefined) {
      return;
    }
    clearTimeout(this.#timer);
    this.#remainingMs -= performance.now() - this.#runningSince;
    this.#runningSince = undefined;
    this.#timer = undefined;
  }

  #expire(): void {
    this.#runningSince = undefined;
    this.#timer = undefined;
    this.#remainingMs = 0;
    this.#controller.abort(new DOMException(this.#reason, "TimeoutError"));
  }
}

function untilSettledOrAborted(pending: Promise<void>, signal: AbortSignal): Promise<void> {
  if (signal.aborted) {
    return Promise.resolve();
  }
  return new Promise<void>((resolve, reject) => {
    const onAbort = (): void => resolve();
    signal.addEventListener("abort", onAbort, { once: true });
    pending.then(
      () => {
        signal.removeEventListener("abort", onAbort);
        resolve();
      },
      (error: unknown) => {
        signal.removeEventListener("abort", onAbort);
        reject(error);
      },
    );
  });
}

export class StreamPauses {
  readonly #deadline: Countdown;
  readonly #budget: Countdown;

  constructor(deadline: Countdown, budget: Countdown) {
    this.#deadline = deadline;
    this.#budget = budget;
  }

  get spent(): boolean {
    return this.#budget.signal.aborted;
  }

  async wait(room: Promise<void>, cancel: AbortSignal): Promise<void> {
    this.#deadline.stop();
    this.#budget.start();
    try {
      await untilAborted(untilSettledOrAborted(room, this.#budget.signal), cancel);
    } finally {
      this.#budget.stop();
      this.#deadline.start();
    }
  }
}
