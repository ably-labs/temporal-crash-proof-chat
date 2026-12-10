// The channel writer the reply is published through. AI Transport's Vercel adaptor opens a message for each streamed
// part of the reply (its text, its reasoning), appends each delta to it, and ends it with a message of its own. This
// writer sends a streamed message's appends and updates through an Ably `MessageStream` (new in ably-js 3.4.0), which
// numbers each write with `version.sequence`. Realtime applies a numbered write only when it follows on from the
// message's last one, so a write that ably-js sends again after resuming a dropped connection is not applied twice,
// and a write that would land out of order is refused, and the stream repairs the message with one full-content update.
//
// A stream writes through the pool client it was opened on for its whole life. If that client's connection fails, the
// stream stops. This writer then reads the message back, adopts it from another of the pool's clients, and sets the
// whole content it has written so far, so the reply carries on streaming on another connection. If the pool has no
// connection left to move to, the writer gives up at once and says so, so the caller can stop the reply rather than
// generate the rest of it into a writer that can no longer publish.

import type { ChannelWriter } from '@ably/ai-transport';
import type * as Ably from '@ably/pubsub-core/types';
import type { RealtimePublisherChannel } from '@ably/pubsub-server';

/**
 * How long to wait after a stream stops before reading its message back. The writes the stopped stream had sent may
 * still be held in Ably's append rollup window (40ms by default) when its connection fails. They are applied once the
 * window closes, and reading the message before that would adopt it from a sequence it is about to pass, which would
 * make realtime acknowledge the adopted stream's first write without applying it.
 */
const SETTLE_MS = 250;
/** How many times in a row a message is adopted on another connection before its writes give up. */
const MAX_ADOPTS = 3;
const NO_CONNECTION = 'none of the pool\'s connections can take it';

/** One field the AI Transport writer stamps under `extras.ai`. */
function aiField(message: Ably.Message, field: 'stream' | 'ends'): unknown {
  const extras = message.extras as { ai?: Record<string, unknown> } | undefined;
  return extras?.ai?.[field];
}

/** What the writer needs from the code that runs it. */
export interface MessageStreamWriterOptions {
  /** Whether the pool has a connection a stopped stream can move to. */
  canMove: () => boolean;
  /** Called when a streamed message moves to another connection because its stream stopped. */
  onMove?: (serial: string) => void;
  /** Called once, when a streamed message's writes give up. Every later write to it rejects with the same error. */
  onGiveUp?: (error: Error) => void;
}

/** What a stream's message holds: the name, data and extras that its writes add up to. */
interface Content {
  name?: string;
  data: string;
  extras?: unknown;
}

/** One streamed message, written through a `MessageStream` that is replaced if its connection fails. */
class StreamedMessage {
  private content: Content;
  /** While set, a replacement stream is being adopted, and the update it sends will carry every write made until then. */
  private adopting?: Promise<void>;
  /** Settles once the latest replacement stream has applied its update. */
  private adopted: Promise<void> = Promise.resolve();
  private adopts = 0;
  /** Set once the writes give up. */
  private failure?: Error;

  constructor(
    private readonly channel: RealtimePublisherChannel,
    private stream: Ably.MessageStream,
    first: Ably.Message,
    private readonly options: MessageStreamWriterOptions,
  ) {
    this.content = { name: first.name, data: String(first.data ?? ''), extras: first.extras };
  }

  get serial(): string {
    return this.stream.serial;
  }

  /** Appends to or updates the message, and resolves once the message holds the write. */
  write(kind: 'append' | 'update', message: Ably.Message): Promise<void> {
    if (this.failure) return Promise.reject(this.failure);
    const { name, data, extras } = message;
    this.content = {
      name: name ?? this.content.name,
      data: kind === 'append' ? this.content.data + String(data ?? '') : String(data ?? ''),
      extras: extras ?? this.content.extras,
    };
    // The update the replacement stream sends carries this write.
    if (this.adopting) return this.adopted;
    const stream = this.stream;
    try {
      stream[kind]({ name, data, extras });
    } catch {
      return this.adopt(stream); // The stream has stopped.
    }
    return this.settle(stream);
  }

  /** Waits for every write to apply, then ends the stream. */
  async close(): Promise<void> {
    await this.adopted;
    for (;;) {
      const stream = this.stream;
      try {
        await stream.close();
        return;
      } catch {
        await this.adopt(stream);
      }
    }
  }

  /** Ends the stream without waiting, as when the reply has failed. */
  abort() {
    this.stream.abort();
  }

  /** Resolves once the stream has applied the writes made so far, adopting the message on another connection if the stream stops. */
  private settle(stream: Ably.MessageStream): Promise<void> {
    return stream.flush().then(
      () => {
        if (stream === this.stream) this.adopts = 0;
      },
      () => this.adopt(stream),
    );
  }

  /**
   * Replaces a stream that has stopped: reads the message back, adopts it from whichever pool client the handle picks
   * (a connected one), and sets the whole content written so far, which includes the writes the stopped stream lost.
   */
  private adopt(stopped: Ably.MessageStream): Promise<void> {
    if (this.failure) return Promise.reject(this.failure);
    // A newer stream already carries every write made through the stopped one.
    if (stopped !== this.stream || this.adopting) return this.adopted;
    if (++this.adopts > MAX_ADOPTS) {
      return Promise.reject(this.giveUp(`it moved to another connection ${MAX_ADOPTS} times in a row`));
    }
    if (!this.options.canMove()) return Promise.reject(this.giveUp(NO_CONNECTION));
    this.adopting = (async () => {
      try {
        await new Promise((resolve) => setTimeout(resolve, SETTLE_MS));
        if (!this.options.canMove()) throw this.giveUp(NO_CONNECTION);
        const stored = await this.channel.getMessage(stopped.serial);
        const next = await this.channel.adoptMessageStream(stored);
        // Sent and switched to in one step, so a write made from here on goes to the new stream, and every write made
        // before is in this update.
        next.update({ ...this.content });
        this.stream = next;
        this.options.onMove?.(stopped.serial);
      } catch (err) {
        // The pool's last connection went while the message was being read back or adopted.
        if (!this.failure && !this.options.canMove()) throw this.giveUp(NO_CONNECTION);
        throw err;
      } finally {
        this.adopting = undefined;
      }
    })();
    this.adopted = this.adopting.then(() => this.settle(this.stream));
    return this.adopted;
  }

  /** Stops every later write to the message, and reports why. */
  private giveUp(reason: string): Error {
    if (!this.failure) {
      this.failure = new Error(`Gave up writing message ${this.stream.serial}: ${reason}`);
      this.options.onGiveUp?.(this.failure);
    }
    return this.failure;
  }
}

export interface MessageStreamWriter extends ChannelWriter {
  /** Ends the streams still open: closes them, or aborts them if the reply failed. */
  end(failed: boolean): Promise<void>;
}

/**
 * A channel writer for AI Transport's adaptor that writes each streamed message through a `MessageStream`, and every
 * other message through the pool handle as before.
 */
export function messageStreamWriter(
  channel: RealtimePublisherChannel,
  options: MessageStreamWriterOptions,
): MessageStreamWriter {
  const streams = new Map<string, StreamedMessage>();

  /** Ends the stream a message ends, if it is one this writer opened. AI Transport has already settled its writes. */
  async function closeEnded(message: Ably.Message, except?: string) {
    const ends = aiField(message, 'ends');
    const streamed = typeof ends === 'string' && ends !== except ? streams.get(ends) : undefined;
    if (!streamed) return;
    streams.delete(streamed.serial);
    await streamed.close();
  }

  /** An append or update. One that ends no stream is handed to its stream at once, so the writes keep their order. */
  function write(kind: 'append' | 'update', message: Ably.Message): Promise<Ably.UpdateDeleteResult> {
    const streamed = message.serial ? streams.get(message.serial) : undefined;
    if (!streamed) {
      return kind === 'append' ? channel.appendMessage(message) : channel.updateMessage(message);
    }
    const done = { versionSerial: null };
    if (aiField(message, 'ends') === undefined) return streamed.write(kind, message).then(() => done);
    return (async () => {
      await closeEnded(message, streamed.serial);
      await streamed.write(kind, message);
      if (aiField(message, 'ends') === streamed.serial) {
        streams.delete(streamed.serial);
        await streamed.close();
      }
      return done;
    })();
  }

  return {
    async publish(message) {
      await closeEnded(message);
      if (aiField(message, 'stream') !== true) return channel.publish(message);
      const stream = await channel.newMessageStream(message);
      streams.set(stream.serial, new StreamedMessage(channel, stream, message, options));
      return { serials: [stream.serial] };
    },
    appendMessage: (message) => write('append', message),
    updateMessage: (message) => write('update', message),
    async end(failed) {
      const open = [...streams.values()];
      streams.clear();
      if (failed) for (const streamed of open) streamed.abort();
      else await Promise.all(open.map((streamed) => streamed.close()));
    },
  };
}
