// A worker's view of its channel pool's connections, and the means to break one, so the demo can show a single pool
// connection dropping or failing while the reply streams on.
//
// The pool has no API that lists its clients or their connections, so this reaches past it: it captures each client as
// the pool opens it, and breaks a connection through ably-js internals. Only the trigger is fake. Once a connection is
// broken, ably-js and the pool recover it through their real code.

import { createRealtimeClient, ErrorInfo, type ClientOptions, type RealtimeChannelPool } from '@ably/pubsub-server';

type RealtimeClient = ReturnType<typeof createRealtimeClient>;

/** What the page shows for one of the pool's connections. */
export interface ConnectionStatus {
  /** 1-based, in the order the pool opened its clients. */
  index: number;
  /** The connection's ID, which changes when a failed connection is replaced. */
  id?: string;
  /** The ably-js connection state. */
  state: string;
  /** When the pool will reconnect the connection, while it has failed (ms since the epoch). */
  retryAt?: number;
  /** The last time the demo broke this connection, and how it recovered. */
  incident?: Incident;
}

export interface Incident {
  kind: 'drop' | 'fail';
  at: number;
  /** When the connection was next connected. */
  recoveredAt?: number;
  /** Whether it recovered with the same connection ID, as a resumed connection does. */
  sameId?: boolean;
}

export type ConnectionAction = Incident['kind'];

/**
 * Opens the pool, and returns its clients in the order it opened them. The pool calls the public `connect()` on each
 * client it opens, so `connect()` is wrapped on the clients' prototype, which the pool shares with this module, for as
 * long as the pool takes to open.
 */
export async function openPool(pool: RealtimeChannelPool, options: ClientOptions): Promise<RealtimeClient[]> {
  const probe = createRealtimeClient({ ...options, autoConnect: false });
  let owner = Object.getPrototypeOf(probe);
  while (owner && !Object.prototype.hasOwnProperty.call(owner, 'connect')) owner = Object.getPrototypeOf(owner);
  probe.close();
  if (!owner) throw new Error('Cannot find connect() on the realtime client');

  const clients: RealtimeClient[] = [];
  const connect = owner.connect;
  owner.connect = function (this: RealtimeClient) {
    if (!clients.includes(this)) clients.push(this);
    return connect.call(this);
  };
  try {
    await pool.open();
  } finally {
    owner.connect = connect;
  }
  return clients;
}

/**
 * Keeps a channel name on its client while operations on it are in flight and the client is only reconnecting.
 *
 * Without this, the pool moves the name to another client as soon as its client is no longer connected. The appends
 * that follow then race the ones the reconnecting client sends again once it resumes, and the reply's text arrives out
 * of order. This should be fixed in the pool itself, after which this patch goes.
 */
export function keepChannelsOnReconnectingClients(pool: RealtimeChannelPool) {
  interface PoolClient {
    underlyingClient: RealtimeClient;
  }
  interface Binding {
    client: PoolClient | null;
    inFlight: number;
  }
  const internal = pool as unknown as { resolve(binding: Binding): PoolClient };
  const resolve = internal.resolve.bind(pool);
  internal.resolve = (binding) => {
    const state = binding.client?.underlyingClient.connection.state;
    if (binding.client && binding.inFlight > 0 && (state === 'connecting' || state === 'disconnected')) {
      return binding.client;
    }
    return resolve(binding);
  };
}

/** The ably-js internals that break a connection. */
interface Transport {
  wsConnection?: { terminate?(): void };
  onProtocolMessage(message: { action: number; error: ErrorInfo }): void;
}
function transportOf(client: RealtimeClient): Transport | undefined {
  const manager = (client.connection as unknown as { connectionManager?: { activeProtocol?: { getTransport(): Transport } } })
    .connectionManager;
  return manager?.activeProtocol?.getTransport();
}

/** The protocol message action that ably-js treats as a fatal connection error when it names no channel. */
const ERROR_ACTION = 9;

/**
 * Tracks the pool's connections, reports their state on every change, and drops or fails one on request.
 */
export class PoolConnections {
  /** The last incident per connection, with the connection ID it broke, to tell a resume from a new connection. */
  private readonly incidents = new Map<number, Incident & { previousId?: string }>();
  private readonly retryAt = new Map<number, number>();

  constructor(
    private readonly clients: RealtimeClient[],
    private readonly failedRetryTimeout: number,
    private readonly onChange: (connections: ConnectionStatus[]) => void,
  ) {
    clients.forEach((client, i) => {
      const index = i + 1;
      client.connection.on((change) => {
        if (change.current === 'failed') this.retryAt.set(index, Date.now() + this.failedRetryTimeout);
        else this.retryAt.delete(index);
        const incident = this.incidents.get(index);
        if (change.current === 'connected' && incident && incident.recoveredAt === undefined) {
          incident.recoveredAt = Date.now();
          incident.sameId = client.connection.id === incident.previousId;
        }
        this.report();
      });
    });
  }

  list(): ConnectionStatus[] {
    return this.clients.map((client, i) => {
      const index = i + 1;
      const incident = this.incidents.get(index);
      return {
        index,
        id: client.connection.id ?? undefined,
        state: client.connection.state,
        retryAt: this.retryAt.get(index),
        incident: incident && { kind: incident.kind, at: incident.at, recoveredAt: incident.recoveredAt, sameId: incident.sameId },
      };
    });
  }

  report() {
    this.onChange(this.list());
  }

  /**
   * Breaks one connection. A drop kills its socket, as a network failure would: ably-js reconnects and resumes the
   * connection, and sends its unacknowledged messages again. A fail hands ably-js the connection-level error that Ably
   * sends when it ends a connection for good: ably-js rejects the connection's pending messages, and the pool
   * reconnects the client after `failedRetryTimeout`, with a new connection ID.
   */
  break(index: number, action: ConnectionAction) {
    const client = this.clients[index - 1];
    if (!client) throw new Error(`No connection ${index}`);
    const transport = transportOf(client);
    if (client.connection.state !== 'connected' || !transport) {
      throw new Error(`Connection ${index} is ${client.connection.state}, not connected`);
    }
    this.incidents.set(index, { kind: action, at: Date.now(), previousId: client.connection.id ?? undefined });
    if (action === 'drop') {
      if (!transport.wsConnection?.terminate) throw new Error(`Connection ${index} has no WebSocket to drop`);
      transport.wsConnection.terminate();
    } else {
      transport.onProtocolMessage({
        action: ERROR_ACTION,
        error: new ErrorInfo('Connection failed, injected by the demo', 80000, 400),
      });
    }
    this.report();
  }
}
