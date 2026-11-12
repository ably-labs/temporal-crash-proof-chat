// What the turn publishes on the conversation's channel besides the reply itself, shared by the workflow, the browser
// and the verify script. No runtime dependencies, so workflow code and browser code can both import it.

/** The agent's `clientId` on the channel. */
export const AGENT_CLIENT_ID = 'agent';
/** The name of the status messages the turn publishes. */
export const STATUS_MESSAGE = 'agent.status';
/** The annotation type the turn adds to a reply that took more than one attempt. */
export const RETRIED_ANNOTATION = 'retried:flag.v1';

export type TurnState = 'thinking' | 'complete' | 'failed' | 'user-offline';

/** The `data` of an `agent.status` message. */
export interface TurnStatus {
  replyId: string;
  state: TurnState;
  /** For `complete`: the number of attempts the reply took. */
  attempts?: number;
}

/** The `data` of the "retried" annotation. */
export interface RetriedAnnotation {
  attempts: number;
  worker: string;
}

/**
 * Whether a decoded delta replaces its part's text rather than adding to it. AI Transport repairs a streamed message
 * whose appends failed with one update carrying the whole text. Its decoder hands that update on as a delta holding only
 * the new text when the update extends what was delivered, but as a delta holding the whole text when it doesn't, as
 * when appends that failed are missing from the middle. Folded as a delta, that would repeat the text.
 */
export function replacesContent(
  event: { type: string; delta?: unknown },
  message: { action?: string; data?: unknown },
): boolean {
  return message.action === 'message.update' && 'delta' in event && event.delta === message.data;
}
