// The IPC messages between the supervisor (main.ts) and its worker processes (worker.ts).

import type { ConnectionAction, ConnectionStatus } from './pool-connections.js';

/** From a worker to the supervisor. */
export type WorkerMessage =
  /** The worker has created its Temporal worker and is about to poll. */
  | { type: 'ready' }
  /** The worker's channel pool has opened or closed. */
  | { type: 'pool'; state: 'open' | 'closed'; size: number }
  /** The state of every connection in the worker's channel pool, sent whenever one changes. */
  | { type: 'connections'; connections: ConnectionStatus[] };

/** From the supervisor to a worker. */
export type SupervisorMessage =
  /** Every workflow ID whose plugin writes should lose their first response, replacing the worker's set. */
  | { type: 'lose-first-response'; workflowIds: string[] }
  /** Drop, stall or fail one of the worker's pool connections. */
  | { type: 'break-connection'; index: number; action: ConnectionAction };
