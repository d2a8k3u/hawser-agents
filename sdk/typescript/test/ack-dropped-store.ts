import { StoreUnavailable } from "../src/errors.ts";
import type { Journal, Store } from "../src/stores/store.ts";

export type AfterDroppedAck = (runId: string, epoch: number, length: number) => Promise<void>;

export class FirstAppendAckDroppedStore implements Store {
  readonly #inner: Store;
  readonly #afterDroppedAck: AfterDroppedAck;
  #dropped = false;

  constructor(inner: Store, afterDroppedAck: AfterDroppedAck) {
    this.#inner = inner;
    this.#afterDroppedAck = afterDroppedAck;
  }

  create(...args: Parameters<Store["create"]>): Promise<number> {
    return this.#inner.create(...args);
  }

  load(...args: Parameters<Store["load"]>): Promise<Journal | undefined> {
    return this.#inner.load(...args);
  }

  claim(...args: Parameters<Store["claim"]>): Promise<number> {
    return this.#inner.claim(...args);
  }

  async append(...args: Parameters<Store["append"]>): Promise<void> {
    const [, runId, epoch, seq, entries] = args;
    await this.#inner.append(...args);
    if (this.#dropped) {
      return;
    }
    this.#dropped = true;
    await this.#afterDroppedAck(runId, epoch, seq + entries.length);
    throw new StoreUnavailable("acknowledgement lost after commit");
  }
}
