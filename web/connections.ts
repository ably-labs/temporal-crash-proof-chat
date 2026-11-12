// Which worker's pool connection published a message. Each worker reports its pool's connections, numbered in the order
// the pool opened them. A failed connection comes back with a new ID under the same number, so the map keeps every ID
// it has seen, and messages published under an earlier ID keep their label.

export class ConnectionMap {
  private readonly byId = new Map<string, { worker: string; index: number }>();
  private readonly listeners = new Set<() => void>();

  /** Records a worker's connections, as it reports them. */
  update(worker: string, connections: { index: number; id?: string }[]) {
    let changed = false;
    for (const { index, id } of connections) {
      if (!id || this.byId.has(id)) continue;
      this.byId.set(id, { worker, index });
      changed = true;
    }
    if (changed) for (const listener of this.listeners) listener();
  }

  /** Forgets a worker's connections, for when its process has restarted with a new pool. */
  reset(worker: string) {
    for (const [id, found] of this.byId) if (found.worker === worker) this.byId.delete(id);
  }

  /** The worker and 1-based connection number of a connection ID. */
  find(connectionId: string | undefined): { worker: string; index: number } | undefined {
    return connectionId ? this.byId.get(connectionId) : undefined;
  }

  /** A short label such as `B·2`, for the log. */
  label(connectionId: string | undefined): string | undefined {
    const found = this.find(connectionId);
    return found && `${found.worker}·${found.index}`;
  }

  /**
   * The connection that published a message. An append, update or delete carries the `connectionId` of the message it
   * changes, not its own, so the publisher is read from the message ID, which a realtime client starts with its
   * connection ID. A message whose ID doesn't start with a known connection falls back to its `connectionId`.
   */
  publisherOf(message: { id?: string; connectionId?: string }): string | undefined {
    const prefix = message.id?.split(':')[0];
    return prefix && this.byId.has(prefix) ? prefix : message.connectionId;
  }

  onChange(listener: () => void) {
    this.listeners.add(listener);
  }
}
