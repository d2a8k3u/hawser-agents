import type { CoreInput } from "./core.ts";
import type { HandoffTarget } from "./child-runs.ts";
import type { ToolOutcome } from "./tool.ts";

export type Completion =
  | { readonly kind: "input"; readonly input: CoreInput }
  | { readonly kind: "tool"; readonly effect: number; readonly outcome: ToolOutcome }
  | { readonly kind: "failed"; readonly error: unknown }
  | { readonly kind: "handoff"; readonly effect: number; readonly target: HandoffTarget }
  | { readonly kind: "unchanged" };

export const UNCHANGED: Completion = { kind: "unchanged" };

export class Completions {
  readonly #arrived: Completion[] = [];
  #waiter: ((completion: Completion) => void) | undefined;

  push(completion: Completion): void {
    const waiter = this.#waiter;
    if (waiter === undefined) {
      this.#arrived.push(completion);
      return;
    }
    this.#waiter = undefined;
    waiter(completion);
  }

  next(): Promise<Completion> {
    const arrived = this.#arrived.shift();
    if (arrived !== undefined) {
      return Promise.resolve(arrived);
    }
    return new Promise((resolve) => {
      this.#waiter = resolve;
    });
  }
}
