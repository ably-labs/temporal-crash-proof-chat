# Crash-proof chat

A chat agent that runs as a [Temporal](https://temporal.io) workflow and streams its reply to the browser over Ably. Kill the worker that's streaming the reply, and the reply carries on from the other worker. The user sees one reply bubble that clears and refills, with no duplicated text and no repeated status messages.

It shows three Ably libraries working together:

- **[AI Transport](https://github.com/ably/ably-ai-transport-js)'s Vercel adaptor and decoder**, new in 1.0.0 ([#366](https://github.com/ably/ably-ai-transport-js/pull/366)). The worker pipes the AI SDK's UI message stream through `vercelAdaptor`, and the browser decodes it with `vercelDecoder` and folds it with the AI SDK's `readUIMessageStream`. The browser sends the user's message the same way.
- **The realtime channel pool**, new in ably-js 3.1.0 ([ably-pubsub-js#2340](https://github.com/ably/ably-pubsub-js/pull/2340)). Each worker opens one pool of a few realtime connections when it starts and injects it into its activities. The streaming activity publishes through a pool handle, which satisfies AI Transport's `ChannelWriter` as it is.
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

The Ably releases the demo needs are newer than a week. If your pnpm config sets `minimumReleaseAge`, `pnpm-workspace.yaml` lets those exact versions through, and nothing else.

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

- **Fail** gives the connection a fatal error. Its dot turns red, and the pool reconnects it 10 seconds later with a new connection ID. The appends it hadn't sent are rejected, and the reply carries on from another of the worker's connections, so the ring moves and the log shows the publisher change. When the text ends, AI Transport repairs it with one `message.update` holding the whole text. **What Temporal recorded** still shows a single `streamReply` attempt. If the failure hits a write that isn't an append, such as `finish-step`, AI Transport can't repair it, the activity fails, and Temporal retries it as it would after a crash.
- **Drop** kills the connection's socket, as a network blip would. ably-js resumes it, usually within a few hundred milliseconds and with the same connection ID, and sends its unacknowledged appends again. **This currently corrupts the reply** (see Known gaps), which is why this branch waits for AITDR-040.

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
pnpm verify --drop-connection                       # drop it instead (fails until AITDR-040)
```

With `--fail-connection` or `--drop-connection`, it checks that the reply stayed one attempt, and that both the decoded text and the message Ably stores match the model's text.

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
| `src/model.ts` | The model call, through the AI SDK's Anthropic provider. |
| `src/worker.ts` | One worker process: the channel pool, `AblyHttpPlugin` and the activities. |
| `src/supervisor.ts`, `src/main.ts` | Forks workers A and B, and kills or restarts one on request. |
| `src/server.ts` | The web server: tokens, turns, a turn's activity attempts, and the workers. |
| `src/failure-injection.ts` | The "lose the first REST response" interceptor. |
| `src/pool-connections.ts` | Reports each pool connection's state, drops or fails one, and keeps a channel on a reconnecting connection. |
| `web/` | The browser app. |
| `src/sandbox.ts` | Creates a sandbox app, and replaces it when it expires. |
| `scripts/verify.ts` | The headless check. |

## Known gaps

- **Dropping a connection corrupts the reply.** After a drop, ably-js sends the appends Ably hadn't acknowledged again, and Ably applies some of them a second time, so text is repeated in the stored message and for every subscriber. One run lost text instead. This is a server-side problem, written up in "Streamed appends after a dropped connection"; the append precondition in AITDR-040 is meant to fix it. `pnpm verify --drop-connection` fails until then.
- **The pool moves a channel off a reconnecting connection.** Then the appends that follow race the ones sent again after the resume, and the text arrives out of order. `src/pool-connections.ts` patches the pool to keep a channel on its connection while operations are in flight and the connection is only reconnecting. The fix belongs in the pool (ably-pubsub-js), after which the patch goes.
- **The pool has no API for its connections.** The demo captures the pool's clients as it opens them, and breaks them through ably-js internals, which can change in any release.
- **AI Transport's repair can arrive as a second copy of the text.** When appends failed partway through, the repair `message.update` doesn't extend the text the page has, and `vercelDecoder` hands it on as a delta holding the whole text. The page and `pnpm verify` treat that delta as a replacement. This should be handled in AI Transport.
- **A message published after the last heartbeat isn't deleted.** Temporal throttles heartbeats (the worker sets the throttle to 500 ms), so a killed attempt's newest message may be missing from its last heartbeat. That message stays in the channel's history. The browser still ignores it by its `attempt` header, and `pnpm verify` reports how many there were.
- **AI Transport's decoder decodes annotation summaries as content.** When the workflow annotates a retried reply, Ably delivers a `message.summary` carrying the whole message, and `vercelDecoder` hands it on as a text delta holding the whole text again (its core passes any action it doesn't know through). The demo ignores `message.summary` deliveries. This should be fixed in AI Transport.
- **The retry pattern is demo code.** The attempt headers, deleting the earlier attempt and replacing the bubble aren't part of AI Transport. The AI Transport team should check that this matches where supersedence is heading (AITRFC-029).
- **No history on reload.** A reload starts a new conversation on a new channel. Rewinding or reading history isn't implemented.
- **One conversation per page**, and one turn at a time.
