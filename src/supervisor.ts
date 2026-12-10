// Runs the worker processes, and kills or restarts one on request. Killing is a SIGKILL, so the worker gets no chance
// to finish or hand back its activities: Temporal only notices when the streaming activity's heartbeat times out.

import { fork, type ChildProcess } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { WORKER_NAMES, type WorkerName } from './config.js';
import type { ConnectionAction, ConnectionStatus } from './pool-connections.js';
import type { SupervisorMessage, WorkerMessage } from './supervisor-messages.js';

const WORKER_PATH = fileURLToPath(new URL('./worker.ts', import.meta.url));
/** How long a worker gets to shut down gracefully before it is killed. */
const STOP_TIMEOUT_MS = 10_000;

export type ProcessState = 'starting' | 'running' | 'killed' | 'exited';

/** What the supervisor knows about one worker process. */
export interface WorkerStatus {
  name: WorkerName;
  /** The worker's Temporal identity, as each activity attempt it runs records. */
  identity: string;
  state: ProcessState;
  pid?: number;
  /** The number of realtime connections in the worker's channel pool. */
  poolSize?: number;
  /** Whether the worker's channel pool is open. A killed worker's connections drop with its process. */
  poolOpen: boolean;
  /** The pool's connections, while the worker is running. */
  connections: ConnectionStatus[];
}

interface WorkerProcess {
  status: WorkerStatus;
  child?: ChildProcess;
}

export class Supervisor {
  private readonly workers = new Map<WorkerName, WorkerProcess>();
  /** The turns whose plugin writes lose their first response. Sent to every worker, and to a worker when it starts. */
  private readonly loseFirstResponse = new Set<string>();

  constructor() {
    for (const name of WORKER_NAMES) {
      this.workers.set(name, {
        status: { name, identity: `worker-${name}`, state: 'exited', poolOpen: false, connections: [] },
      });
    }
  }

  /** Starts every worker that is not running. */
  startAll() {
    for (const name of WORKER_NAMES) this.start(name);
  }

  list(): WorkerStatus[] {
    return [...this.workers.values()].map(({ status }) => ({ ...status, connections: [...status.connections] }));
  }

  has(name: string): name is WorkerName {
    return this.workers.has(name as WorkerName);
  }

  /** Starts the worker if it is not running. */
  start(name: WorkerName) {
    const worker = this.workers.get(name)!;
    if (worker.child) return;

    const child = fork(WORKER_PATH, {
      env: { ...process.env, WORKER_NAME: name },
      execArgv: ['--import', 'tsx'],
    });
    worker.child = child;
    worker.status = { ...worker.status, state: 'starting', pid: child.pid, poolOpen: false, connections: [] };

    child.on('message', (message: WorkerMessage) => {
      if (worker.child !== child) return;
      if (message.type === 'ready') {
        worker.status.state = 'running';
        this.send(child, this.loseFirstResponseMessage());
      } else if (message.type === 'pool') {
        worker.status.poolOpen = message.state === 'open';
        worker.status.poolSize = message.size;
      } else if (message.type === 'connections') {
        worker.status.connections = message.connections;
      }
    });
    child.on('exit', (code, signal) => {
      if (worker.child !== child) return;
      worker.child = undefined;
      worker.status = {
        ...worker.status,
        state: worker.status.state === 'killed' ? 'killed' : 'exited',
        pid: undefined,
        poolOpen: false,
        connections: [],
      };
      console.log(`[supervisor] worker ${name} exited (${signal ?? `code ${code}`})`);
    });
  }

  /** Makes the turn's plugin writes lose their first response, on whichever worker runs them. */
  addLoseFirstResponse(workflowId: string) {
    this.loseFirstResponse.add(workflowId);
    const message = this.loseFirstResponseMessage();
    for (const { child } of this.workers.values()) {
      if (child) this.send(child, message);
    }
  }

  private loseFirstResponseMessage(): SupervisorMessage {
    return { type: 'lose-first-response', workflowIds: [...this.loseFirstResponse] };
  }

  private send(child: ChildProcess, message: SupervisorMessage) {
    if (child.connected) child.send(message);
  }

  /**
   * Drops, stalls or fails one of the worker's pool connections. Returns false if the worker isn't running or has no such
   * connection.
   */
  breakConnection(name: WorkerName, index: number, action: ConnectionAction): boolean {
    const worker = this.workers.get(name)!;
    if (!worker.child || !worker.status.connections.some((connection) => connection.index === index)) return false;
    this.send(worker.child, { type: 'break-connection', index, action });
    console.log(`[supervisor] ${action === 'drop' ? 'dropping' : `${action}ing`} connection ${index} of worker ${name}`);
    return true;
  }

  /** Kills the worker at once, as a crash would. */
  kill(name: WorkerName) {
    const worker = this.workers.get(name)!;
    if (!worker.child) return;
    worker.status.state = 'killed';
    worker.child.kill('SIGKILL');
    console.log(`[supervisor] killed worker ${name}`);
  }

  /**
   * Stops every worker gracefully, and resolves once they have exited. A worker that hasn't exited after a few seconds
   * is killed: a worker whose Ably app has gone may not be able to close its pool.
   */
  async stopAll() {
    await Promise.all(
      [...this.workers.values()].map(({ child }) => {
        if (!child || child.exitCode !== null) return;
        return new Promise<void>((resolve) => {
          const timeout = setTimeout(() => child.kill('SIGKILL'), STOP_TIMEOUT_MS);
          child.once('exit', () => {
            clearTimeout(timeout);
            resolve();
          });
          child.kill('SIGTERM');
        });
      }),
    );
  }
}
