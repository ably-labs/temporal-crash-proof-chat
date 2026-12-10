# Crash-proof chat

A chat agent that runs as a [Temporal](https://temporal.io) workflow and streams its reply to the browser over Ably. Kill the worker that's streaming the reply, and the reply carries on from the other worker. The user sees one reply bubble that clears and refills, with no duplicated text and no repeated status messages.

It shows three Ably libraries working together:

- **[AI Transport](https://github.com/ably/ably-ai-transport-js)'s Vercel adaptor and decoder**, new in 1.0.0 ([#366](https://github.com/ably/ably-ai-transport-js/pull/366)). The worker pipes the AI SDK's UI message stream through `vercelAdaptor`, and the browser decodes it with `vercelDecoder` and folds it with the AI SDK's `readUIMessageStream`. The browser sends the user's message the same way.
- **The realtime channel pool**, new in ably-js 3.1.0 ([ably-pubsub-js#2340](https://github.com/ably/ably-pubsub-js/pull/2340)). Each worker opens one pool of a few realtime connections when it starts and injects it into its activities. The streaming activity publishes through a pool handle, and opens each streamed message's `MessageStream` from it.
- **`MessageStream`**, new in ably-js 3.4.0 ([ably-pubsub-js#2367](https://github.com/ably/ably-pubsub-js/pull/2367)). The reply's streamed messages are written through a `MessageStream`, which numbers each append with `version.sequence`, so Ably never applies one twice or out of order, and repairs the message when one fails. AI Transport doesn't use it yet, so `src/message-streams.ts` gives `vercelAdaptor` a channel writer that does.
- **The Temporal plugin**, new in ably-js 3.1.0 ([ably-pubsub-js#2325](https://github.com/ably/ably-pubsub-js/pull/2325)). The workflow's discrete Ably calls go through `TemporalAblyHttpClient`: the presence check, the `agent.status` messages and the "retried" annotation. Each runs as an `ably.*` activity, recorded in the workflow history and retried with an idempotency key.

## How a turn works

```
browser ── vercelAdaptor.send(user-message) ──▶ Ably channel ai:chat-<id>
browser ── POST /api/turns ──▶ server ──▶ Temporal: start chatTurn

chatTurn (workflow, on either worker)
  1. ably.channel.presence.get      is the user still here?  (no: publish user-offline, stop)
  2. ably.channel.publish           agent.status: thinking
  3. streamReply (activity)         model → toUIMessageStream → vercelAdaptor(pool.get(channel)).pipeEach
                                    headers { replyId, attempt, worker }, heartbeat after each event
  4. ably.channel.annotations.publish   "retried" on the reply, if it took more than one attempt
  5. ably.channel.publish           agent.status: complete  (or failed, if every attempt failed)
```

When the worker running `streamReply` dies, its heartbeats stop, and after the 5 second heartbeat timeout Temporal retries the activity on the other worker. The model won't regenerate the same text, so the retry doesn't continue the dead attempt's messages:

1. It reads the serials of the messages the dead attempt published from that attempt's last heartbeat, and deletes them.
2. It streams the reply again as new messages, with `attempt: 2` in their headers.
3. The browser sees the higher attempt, drops what it had folded, clears the bubble and refills it.

The workflow's status publishes don't repeat, because each was recorded in the workflow history before the worker died. A plugin call that's retried carries the same message ID, so Ably discards the copy.

## Setup

You need Node.js 22 or later, pnpm, the [Temporal CLI](https://docs.temporal.io/cli) and an Anthropic API key.

```sh
pnpm install
echo 'ANTHROPIC_API_KEY=sk-ant-...' >> .env
```

With no `ABLY_KEY` in `.env`, the demo runs on an Ably sandbox app. `pnpm start` creates one and writes `ABLY_KEY` and `ABLY_ENDPOINT` to `.env`, keeping your other settings. A sandbox app expires after about an hour, so while the demo runs it checks every 30 seconds, and when the app has gone it creates a new one and restarts the workers. An open page then shows "reload the page" on its Ably badge. `pnpm setup:sandbox` creates a new app by hand.

To use your own Ably app instead, which doesn't expire, copy `.env.example` to `.env` and set `ABLY_KEY`. It needs an `ai` namespace with mutable messages enabled, for appends, deletes and annotations. An app created in the dashboard with AI Transport as its use case has one already. `.env.example` lists the other settings, such as `MODEL` (default `claude-sonnet-5-5`) and `POOL_SIZE` (default 3).

The demo uses ably-js 3.4.0 (`@ably/pubsub-core`, `-server` and `-device`) and AI Transport 1.0.0, from npm. If your pnpm config sets `minimumReleaseAge`, `pnpm-workspace.yaml` lets the 3.4.0 packages through, and nothing else.

## Running it

```sh
temporal server start-dev   # in another terminal, if it isn't running; its UI is on http://localhost:8233
pnpm start                  # forks workers A and B, and serves the UI on http://localhost:4300
```

## What to look at

1. Send the suggested message. The reply streams into one bubble, and the worker that's streaming it gets a "Streaming here" badge, with a ring on the pool connection carrying it.
2. While it streams, press **Kill worker** on that worker. Its card turns red and its pool goes dark. The bubble stops.
3. About 5 seconds later the bubble clears and refills from the other worker, with a caption naming both workers.
4. **What Temporal recorded** shows `streamReply` attempt 1 failing with a heartbeat timeout on the killed worker, and attempt 2 running on the other one. The turn's ID links to the run in the Temporal UI.
5. **What Ably sees** shows attempt 1's messages greyed out, the retry's deletes highlighted, and still one `thinking` and one `complete` status.
6. Press **Restart worker** to bring the killed worker back.

### Breaking one pool connection

Killing a worker shows Temporal recovering the reply. Breaking one of a worker's pool connections shows the pool recovering it, without Temporal noticing. Select a connection's dot on the streaming worker's card, then:

- **Fail** gives the connection a fatal error. Its dot turns red, and the pool reconnects it 10 seconds later with a new connection ID. The appends it hadn't sent are rejected, and the message's `MessageStream`, which stays on the client it was opened on, stops. The demo's writer reads the message back, adopts it from another of the worker's connections, and sends one `message.update` with the whole text so far, then carries on appending. So the ring moves, and the log shows the publisher change and the repair. **What Temporal recorded** still shows a single `streamReply` attempt. If the failure hits a write that isn't an append, such as `finish-step`, AI Transport can't repair it, the activity fails, and Temporal retries it as it would after a crash.
- **Stall** stops the connection's traffic both ways but leaves its socket open, as a network that silently stops delivering would. Nothing tells ably-js, so its dot stays hollow and the reply freezes while ably-js still sees the connection as connected. It only notices when the server's heartbeat is overdue: the server's `maxIdleInterval` (15 seconds) plus ably-js's `realtimeRequestTimeout` (10 seconds), so up to 25 seconds. Then it reconnects on a new socket, resumes the connection with the same ID, and sends the appends it had queued, as after a drop, and the reply carries on where it froze. Temporal doesn't notice: the worker's heartbeats to Temporal don't go through Ably. A stall that outlasts `connectionStateTtl` (2 minutes) would suspend the connection instead, failing its queued writes, and the reply would move to another connection as after a fail. The demo's stall only affects the stalled socket, so the reconnect always works.
- **Drop** kills the connection's socket, as a network blip would. ably-js resumes it, usually within a few hundred milliseconds and with the same connection ID, and sends its unacknowledged appends again. Their sequence numbers stop Ably applying any of them twice or out of order. The reply stays on the same connection. When Ably refuses a resent append, the stream repairs the message with one `message.update` holding the whole text.

Fail all three of the streaming worker's connections, and the pool has nowhere to move the reply, so the attempt fails, within about a quarter of a second: the writer gives up on the message as soon as no connection can take it, and stops the model call and the pipe. While none of its connections is up, the worker stops taking activity tasks (a custom Temporal slot supplier, in `src/pool-gate.ts`), so Temporal gives the retry to the other worker, and the reply starts again there, as after a crash. The worker comes back into use once the pool reconnects one of its connections, 10 seconds after it failed. Each worker polls for one activity task at a time, so it can take at most one task it had already polled for before its pool went down; that attempt fails at once with "Worker A has no connected Ably connection". The **Reply attempts** setting (default 5) is the `streamReply` activity's `maximumAttempts` for the next turn. Set it to 1 to see the turn fail instead.

The worker reaches the pool's clients and breaks a connection through ably-js internals, in `src/pool-connections.ts`. Only the trigger is fake: the recovery runs through ably-js's and the pool's own code.

The **Failure injection** row applies to the workflow's plugin calls rather than the stream. With **Lose the first REST response** on, the first attempt at each status publish and the annotation reaches Ably, then fails as if its response was lost, so Temporal retries it. With idempotent publishing on, Ably discards the retry, so each status still arrives once. Turn off **Idempotent publishing** as well, and the statuses arrive twice.

## Checking it without a browser

With the demo running:

```sh
pnpm verify                                         # the crash case
pnpm verify --no-kill                               # a turn with no failure
pnpm verify --lose-first-response                   # each status still arrives once
pnpm verify --lose-first-response --no-idempotency  # each status arrives twice
pnpm verify --fail-connection                       # fail the stream's pool connection instead
pnpm verify --drop-connection                       # drop it instead
pnpm verify --stall-connection                      # stall it instead (takes about 25 s longer)
pnpm verify --fail-all-connections                  # fail every connection in the streaming worker's pool
pnpm verify --attempts 2                            # with any of the above: give the reply 2 attempts
```

With `--fail-connection`, `--drop-connection` or `--stall-connection`, it checks that the reply stayed one attempt, and that both the decoded text and the message Ably stores match the model's text.

The crash case starts a turn, kills the worker running the stream once 15 text deltas have arrived, and checks the following:

- Ably didn't drop messages on the way to the check (no continuity loss on the channel)
- the reply decoded from the last attempt matches the activity's text
- the killed attempt's heartbeated messages read back as deleted
- `thinking` and `complete` each arrive once
- the reply has the "retried" annotation

The model's text differs between runs, so it checks structure and equality, not content.

## Code

| Path | What it is |
| --- | --- |
| `src/workflows.ts` | The `chatTurn` workflow. It imports nothing from AI Transport or the AI SDK at runtime. |
| `src/activities.ts` | `streamReply`, which pipes the model through `vercelAdaptor` on a pool handle, and deletes a failed attempt's messages. |
| `src/message-streams.ts` | The channel writer that sends each streamed message through a `MessageStream`, and adopts it on another connection when its stream stops. |
| `src/model.ts` | The model call, through the AI SDK's Anthropic provider. |
| `src/worker.ts` | One worker process: the channel pool, `AblyHttpPlugin` and the activities. |
| `src/supervisor.ts`, `src/main.ts` | Forks workers A and B, and kills or restarts one on request. |
| `src/server.ts` | The web server: tokens, turns, a turn's activity attempts, and the workers. |
| `src/failure-injection.ts` | The "lose the first REST response" interceptor. |
| `src/pool-gate.ts` | The slot supplier that stops a worker taking activity tasks while its pool has no connection. |
| `src/pool-connections.ts` | Reports each pool connection's state, and drops or fails one. |
| `web/` | The browser app. |
| `src/sandbox.ts` | Creates a sandbox app, and replaces it when it expires. |
| `scripts/verify.ts` | The headless check. |

## Known gaps

- **AI Transport doesn't use `MessageStream`.** `src/message-streams.ts` puts it under `vercelAdaptor` by recognising the fields AI Transport stamps under `extras.ai`. AI Transport's own repair is then never needed for a streamed message. The writer's move to another connection after a fail (read the message back, adopt it, set the whole text) is what the SDK's docs for `adoptMessageStream` tell callers to do. It belongs in AI Transport or the SDK.
- **AI Transport only reports a failed write at the end of a part of the reply.** Its pipe doesn't wait for each append, so after a write fails it carries on reading the model's stream until the text part ends, and only then throws. The activity therefore stops the pipe itself, through the signal it passes to the pipe and the model call, as soon as the writer gives up. Otherwise a failed attempt would run until the model had finished the part.
- **Ably refuses some resent appends after a drop rather than acknowledging them.** After a resume, ably-js sends the unacknowledged appends again. Realtime refuses some of them with 40901 instead of acknowledging them as already applied, even one whose sequence the message has reached ("sequence 85 does not follow the message's current sequence 85"). The stream repairs the message, so the reply is right, but most drops cost a full-content update. This looks like a realtime issue, possibly with rolled-up appends.
- **A message the adopted stream reads back may be behind.** After a fail, the writer waits 250 ms for the stopped stream's writes to apply before reading the message. If one applied later, realtime would acknowledge the adopted stream's update without applying it, and the text would be short. The SDK's docs for `adoptMessageStream` describe this, but give no way to tell when the stopped stream's writes have all applied.
- **The pool has no API for its connections.** The demo captures the pool's clients as it opens them, and breaks them through ably-js internals, which can change in any release.
- **AI Transport's repair can arrive as a second copy of the text.** When appends failed partway through, the repair `message.update` doesn't extend the text the page has, and `vercelDecoder` hands it on as a delta holding the whole text. The page and `pnpm verify` treat that delta as a replacement. This should be handled in AI Transport.
- **A message published after the last heartbeat isn't deleted.** Temporal throttles heartbeats (the worker sets the throttle to 500 ms), so a killed attempt's newest message may be missing from its last heartbeat. That message stays in the channel's history. The browser still ignores it by its `attempt` header, and `pnpm verify` reports how many there were.
- **AI Transport's decoder decodes annotation summaries as content.** When the workflow annotates a retried reply, Ably delivers a `message.summary` carrying the whole message, and `vercelDecoder` hands it on as a text delta holding the whole text again (its core passes any action it doesn't know through). The demo ignores `message.summary` deliveries. This should be fixed in AI Transport.
- **The retry pattern is demo code.** The attempt headers, deleting the earlier attempt and replacing the bubble aren't part of AI Transport. The AI Transport team should check that this matches where supersedence is heading (AITRFC-029).
- **No history on reload.** A reload starts a new conversation on a new channel. Rewinding or reading history isn't implemented.
- **One conversation per page**, and one turn at a time.
