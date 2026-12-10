// The worker cards. Each shows the worker process's state and its channel pool, one dot per connection coloured by its
// state, with a ring on the connection carrying the current reply. A button kills the worker, as a crash would, or
// starts it again. Selecting a connection's dot offers to drop it (a network blip), stall it (a network that silently
// stops delivering) or fail it (a fatal error), to show the pool carrying the reply on without Temporal noticing.

import type { ConnectionAction, ConnectionStatus } from '../src/pool-connections.js';
import type { WorkerStatus } from '../src/supervisor.js';
import { STATUS_MESSAGE, type TurnStatus } from '../src/protocol.js';
import type { ConnectionMap } from './connections.js';
import { badge, byId, el, getJson, postJson } from './dom.js';
import { isSummary, replyHeadersOf, type Session } from './session.js';

const POLL_MS = 500;
/** How long a recovered connection stays marked, so that a resume that takes a few milliseconds can still be seen. */
const RECOVERED_MARK_MS = 2500;
/** How long the last incident on a pool stays described under it, once the connection has recovered. */
const INCIDENT_SHOWN_MS = 30_000;
/**
 * Roughly how long ably-js takes to notice a stalled connection: the server's `maxIdleInterval` (15 seconds) plus the
 * client's `realtimeRequestTimeout` (10 seconds), from the last frame it received.
 */
const STALL_NOTICED_S = 25;

/**
 * One worker's card. Its elements are updated in place on every poll rather than rebuilt, so a click or keyboard focus
 * on a connection's dot or its controls isn't lost when the next poll lands.
 */
interface Card {
  root: HTMLElement;
  badges: HTMLElement;
  pool: HTMLElement;
  dots: HTMLElement[];
  poolText: HTMLElement;
  controls: HTMLElement;
  detail: HTMLElement;
  drop: HTMLButtonElement;
  stall: HTMLButtonElement;
  fail: HTMLButtonElement;
  incident: HTMLElement;
  button: HTMLButtonElement;
  pid?: number;
  /** The connection whose controls are showing. */
  selected?: number;
}

const STATE_BADGES: Record<WorkerStatus['state'], [string, string]> = {
  starting: ['Starting', 'grey'],
  running: ['Running', 'green'],
  killed: ['Killed', 'orange'],
  exited: ['Stopped', 'grey'],
};

/** Whether the connection is stalled and ably-js hasn't noticed yet, so it still reads as connected. */
function unnoticedStall(connection: ConnectionStatus): boolean {
  return connection.incident?.kind === 'stall' && connection.incident.detectedAt === undefined;
}

const BROKE: Record<ConnectionAction, string> = { drop: 'dropped', stall: 'stalled', fail: 'failed' };

/** The dot's class for a connection state. */
function stateClass(connection: ConnectionStatus): string {
  if (unnoticedStall(connection)) return 'stalled';
  const recovering = connection.incident?.recoveredAt === undefined && connection.incident !== undefined;
  const justRecovered = connection.incident?.recoveredAt !== undefined && Date.now() - connection.incident.recoveredAt < RECOVERED_MARK_MS;
  switch (connection.state) {
    case 'connected':
      return recovering || justRecovered ? 'open recovered' : 'open';
    case 'connecting':
    case 'disconnected':
      return 'reconnecting';
    case 'suspended':
    case 'failed':
      return 'failed';
    default:
      return '';
  }
}

const seconds = (ms: number) => `${Math.max(0, Math.ceil(ms / 1000))}s`;
const duration = (ms: number) => (ms < 1000 ? `${ms} ms` : `${(ms / 1000).toFixed(1)} s`);

/** What happened to the connection the demo last broke, in a sentence. */
function describeIncident(connection: ConnectionStatus): string | undefined {
  const { incident, index } = connection;
  if (!incident || Date.now() - (incident.recoveredAt ?? incident.at) > INCIDENT_SHOWN_MS) return undefined;
  const what = `Conn ${index} ${BROKE[incident.kind]}`;
  if (unnoticedStall(connection)) {
    return `${what} ${seconds(Date.now() - incident.at)} ago. ably-js still sees it as connected, until the server's heartbeat is overdue (up to ${STALL_NOTICED_S}s).`;
  }
  // For a stall, how long ably-js took to notice it.
  const noticed = incident.detectedAt === undefined ? '' : ` ably-js noticed after ${duration(incident.detectedAt - incident.at)}.`;
  if (incident.recoveredAt !== undefined) {
    const took = duration(incident.recoveredAt - incident.at);
    return incident.sameId
      ? `${what}.${noticed} It resumed after ${took} with the same connection ID.`
      : `${what}.${noticed} It reconnected after ${took} with a new connection ID.`;
  }
  if (connection.state === 'failed' && connection.retryAt) {
    return `${what}. The pool reconnects it in ${seconds(connection.retryAt - Date.now())}.`;
  }
  return `${what}.${noticed} It is ${connection.state}…`;
}

export function createWorkers(session: Session, connections: ConnectionMap) {
  const container = byId('workers');
  const cards = new Map<string, Card>();
  let statuses: WorkerStatus[] = [];

  /**
   * The worker streaming the current reply, and the connection it streams on, while the reply is in progress. If the
   * reply has moved to another of the worker's connections, `movedFrom` is the connection it moved from.
   */
  let streaming: { worker: string; connectionId?: string; movedFrom?: number } | undefined;
  /** The highest attempt seen for each reply, so a late message from an earlier attempt does not move the ring. */
  const attempts = new Map<string, number>();

  session.decoder.onEvent(({ event, message }) => {
    const headers = replyHeadersOf(message);
    if (!event || !headers || isSummary(message)) return;
    if (headers.attempt < (attempts.get(headers.replyId) ?? 0)) return;
    const newAttempt = headers.attempt > (attempts.get(headers.replyId) ?? 0);
    attempts.set(headers.replyId, headers.attempt);
    const connectionId = connections.publisherOf(message);
    if (streaming?.worker !== headers.worker || streaming.connectionId !== connectionId) {
      const from = !newAttempt && streaming?.worker === headers.worker ? connections.find(streaming.connectionId) : undefined;
      streaming = { worker: headers.worker, connectionId, movedFrom: from?.index };
      render();
    }
  });

  void session.channel.subscribe(STATUS_MESSAGE, (message) => {
    const { state } = message.data as TurnStatus;
    if (state !== 'thinking' && streaming) {
      streaming = undefined;
      render();
    }
  });

  function card(name: string): Card {
    let card = cards.get(name);
    if (!card) {
      const badges = el('div', { class: 'worker-badges' });
      const poolText = el('span', { class: 'pool-text' });
      const pool = el('div', { class: 'pool' }, el('span', { class: 'pool-label', text: 'Pool' }), poolText);
      const detail = el('span', { class: 'conn-detail' });
      const action = (label: string, kind: ConnectionAction, title: string) => {
        const button = el('button', { class: 'button small', text: label, attrs: { type: 'button', title } });
        button.addEventListener('click', () => {
          const view = cards.get(name)!;
          if (view.selected !== undefined) void breakConnection(name, view.selected, kind);
        });
        return button;
      };
      const drop = action('Drop', 'drop', 'Kill its socket, as a network blip would. ably-js resumes the connection.');
      const stall = action(
        'Stall',
        'stall',
        `Stop its traffic without closing its socket, as a network that silently stops delivering would. ably-js notices when the server's heartbeat is overdue, after up to ${STALL_NOTICED_S} seconds, then resumes the connection.`,
      );
      const fail = action('Fail', 'fail', 'Give it a fatal connection error. The pool reconnects it after 10 seconds.');
      const controls = el('div', { class: 'conn-controls', attrs: { hidden: '' } }, detail, drop, stall, fail);
      const incident = el('p', { class: 'pool-incident', attrs: { 'aria-live': 'polite' } });
      const button = el('button', { class: 'button', attrs: { type: 'button' } });
      const root = el(
        'div',
        { class: 'card worker' },
        el('div', { class: 'worker-head' }, el('h3', { text: `Worker ${name}` }), badges),
        pool,
        controls,
        incident,
        button,
      );
      button.addEventListener('click', () => void act(name, button));
      card = { root, badges, pool, dots: [], poolText, controls, detail, drop, stall, fail, incident, button };
      cards.set(name, card);
      container.append(root);
    }
    return card;
  }

  async function act(name: string, button: HTMLButtonElement) {
    const status = statuses.find((worker) => worker.name === name);
    const running = status?.state === 'running' || status?.state === 'starting';
    button.disabled = true;
    try {
      statuses = await postJson<WorkerStatus[]>(`/api/workers/${name}/${running ? 'kill' : 'restart'}`);
      render();
    } finally {
      button.disabled = false;
    }
  }

  async function breakConnection(name: string, index: number, action: ConnectionAction) {
    try {
      statuses = await postJson<WorkerStatus[]>(`/api/workers/${name}/connections/${index}/${action}`);
      render();
    } catch (err) {
      console.error('[workers]', err);
    }
  }

  function renderControls(status: WorkerStatus, view: Card) {
    const connection = status.connections.find((c) => c.index === view.selected);
    if (!connection || status.state !== 'running') {
      view.selected = undefined;
      view.controls.hidden = true;
      return;
    }
    view.controls.hidden = false;
    const stalled = unnoticedStall(connection);
    view.detail.textContent = `Conn ${connection.index} · ${connection.id ?? 'no ID'} · ${stalled ? 'stalled' : connection.state}`;
    view.drop.disabled = view.stall.disabled = view.fail.disabled = connection.state !== 'connected' || stalled;
  }

  /** Makes the card show `count` dots, as buttons once the worker has reported its connections. */
  function setDots(view: Card, count: number, selectable: boolean) {
    const isButton = view.dots[0]?.tagName === 'BUTTON';
    if (view.dots.length === count && (count === 0 || isButton === selectable)) return;
    for (const dot of view.dots) dot.remove();
    view.dots = Array.from({ length: count }, (_, i) => {
      if (!selectable) return el('span', { class: 'conn', attrs: { 'aria-hidden': 'true' } });
      const dot = el('button', { class: 'conn', attrs: { type: 'button' } });
      dot.addEventListener('click', () => {
        view.selected = view.selected === i + 1 ? undefined : i + 1;
        render();
      });
      return dot;
    });
    view.poolText.before(...view.dots);
  }

  function render() {
    for (const status of statuses) {
      const view = card(status.name);
      if (status.pid !== undefined && status.pid !== view.pid) {
        // A new process has a new pool, with new connections. A killed worker's connections are kept until then, so
        // its messages keep their labels in the log.
        if (view.pid !== undefined) connections.reset(status.name);
        view.pid = status.pid;
      }
      connections.update(status.name, status.connections);

      const [label, tone] = STATE_BADGES[status.state];
      const streamingHere = streaming?.worker === status.name && status.state === 'running';
      view.badges.replaceChildren(
        ...(streamingHere ? [badge('Streaming here', 'violet', true)] : []),
        badge(label, tone, status.state === 'running'),
      );
      view.root.classList.toggle('killed', status.state === 'killed');
      view.root.classList.toggle('streaming', streamingHere);

      const size = status.poolSize ?? 0;
      const carrying = streamingHere ? connections.find(streaming?.connectionId) : undefined;
      const known = status.connections.length > 0;
      setDots(view, known ? status.connections.length : size, known);
      if (known) {
        status.connections.forEach((connection, i) => {
          const dot = view.dots[i];
          dot.className = `conn ${stateClass(connection)}${carrying?.index === connection.index ? ' carrying' : ''}${
            view.selected === connection.index ? ' selected' : ''
          }`;
          const state = unnoticedStall(connection) ? 'stalled' : connection.state;
          dot.title = `Conn ${connection.index}: ${state}`;
          dot.setAttribute('aria-label', `Connection ${connection.index}, ${state}. Select to drop, stall or fail it.`);
          dot.setAttribute('aria-pressed', String(view.selected === connection.index));
        });
      } else {
        for (const dot of view.dots) dot.className = `conn${status.poolOpen ? ' open' : ''}`;
      }

      const connectedCount = status.connections.filter((c) => c.state === 'connected').length;
      const where = carrying
        ? streaming?.movedFrom !== undefined && streaming.movedFrom !== carrying.index
          ? ` · this chat moved conn ${streaming.movedFrom} → conn ${carrying.index}`
          : ` · this chat on conn ${carrying.index}`
        : '';
      const summary = status.poolOpen && known ? `${connectedCount} of ${size} connected${where}` : `0 of ${size || '?'} open`;
      view.poolText.textContent = summary;
      view.pool.setAttribute('aria-label', `Pool: ${summary}`);

      renderControls(status, view);
      const latest = status.connections
        .filter((connection) => connection.incident)
        .sort((a, b) => b.incident!.at - a.incident!.at)[0];
      const incident = status.state === 'running' && latest ? describeIncident(latest) : undefined;
      view.incident.textContent = incident ?? '';
      view.incident.hidden = !incident;

      const running = status.state === 'running' || status.state === 'starting';
      view.button.textContent = `${running ? 'Kill' : 'Restart'} worker ${status.name}`;
    }
  }

  async function poll() {
    try {
      statuses = await getJson<WorkerStatus[]>('/api/workers');
      render();
    } catch (err) {
      console.error('[workers]', err);
    }
    setTimeout(poll, POLL_MS);
  }
  connections.onChange(render);
  void poll();
}
