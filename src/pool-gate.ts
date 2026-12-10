// Holds back a worker's activity tasks while none of its channel pool's connections is up.
//
// Temporal hands an activity task to whichever worker polls for it first. A worker whose pool can't reach Ably fails
// the task at once, which uses up an attempt, and it is free to poll again straight away, so it can use up every
// attempt at a reply while the other worker sits idle. A worker reserves a slot before each poll, so this slot supplier
// stops the worker polling for activity tasks until one of its pool's connections is connected again, and Temporal
// gives the retry to the other worker instead.
//
// A slot reserved before the pool went down is kept, so the worker can still take one more task, which fails at once.

import type { ActivitySlotInfo, CustomSlotSupplier, SlotPermit } from '@temporalio/worker';

/** The number of activity slots, as Temporal's default `maxConcurrentActivityTaskExecutions`. */
const ACTIVITY_SLOTS = 100;

export class PoolGate implements CustomSlotSupplier<ActivitySlotInfo> {
  readonly type = 'custom';
  private used = 0;
  private readonly waiters = new Set<() => void>();

  /** @param open - Whether the pool can take writes: at least one of its connections is connected. */
  constructor(private readonly open: () => boolean) {}

  /** Re-checks the pool, and lets waiting polls through if it can take writes again. Call it on every connection change. */
  update() {
    if (!this.open()) return;
    for (const wake of this.waiters) wake();
  }

  async reserveSlot(_ctx: unknown, abortSignal: AbortSignal): Promise<SlotPermit> {
    while (!this.available()) {
      await new Promise<void>((resolve, reject) => {
        const done = () => {
          this.waiters.delete(done);
          abortSignal.removeEventListener('abort', abort);
          resolve();
        };
        const abort = () => {
          this.waiters.delete(done);
          reject(abortSignal.reason);
        };
        this.waiters.add(done);
        abortSignal.addEventListener('abort', abort, { once: true });
      });
    }
    this.used++;
    return {};
  }

  tryReserveSlot(): SlotPermit | null {
    if (!this.available()) return null;
    this.used++;
    return {};
  }

  markSlotUsed() {}

  releaseSlot() {
    this.used--;
    this.update();
  }

  private available(): boolean {
    return this.open() && this.used < ACTIVITY_SLOTS;
  }
}
