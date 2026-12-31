// Progressive-disclosure SimpleAgent helper built over @yanshi/client's DeciderApp.

import { DeciderApp, ProposalBuilder, outputIntent, type DecideContext, type DraftStream } from "./decider.js";

/** Extracts the latest accepted user text input from DecideContext.newFacts. */
export function latestUserText(ctx: DecideContext): string {
  let last = "";
  for (const fact of ctx.newFacts) {
    const accepted = fact.inputAccepted as { input?: Array<{ text?: { text?: string } }> } | undefined;
    if (!accepted?.input) continue;
    let joined = "";
    for (const blk of accepted.input) {
      if (typeof blk?.text?.text === "string") joined += blk.text.text;
    }
    if (joined) last = joined;
  }
  return last;
}

export type SimpleMessageHandler = (text: string, draft: DraftStream, ctx: DecideContext) => Promise<string> | string;

/**
 * High-level Fetch-compatible Decider wrapper for concise streaming agents.
 * Callers can drop down to DeciderApp whenever they need custom intents or barriers.
 */
export class SimpleAgent {
  readonly #app: DeciderApp;

  constructor(handler: SimpleMessageHandler, opts?: { guaranteeTier?: string }) {
    this.#app = new DeciderApp({
      guaranteeTier: opts?.guaranteeTier,
      decide: async (ctx, draft) => {
        const text = latestUserText(ctx);
        const reply = await handler(text, draft, ctx);
        const intent = await outputIntent("out-1", "end_user", reply);
        return new ProposalBuilder(ctx).addIntent(intent).done();
      },
    });
  }

  /** Standard Fetch entrypoint compatible with Node, Deno, Bun, and edge workers. */
  fetch = (request: Request): Promise<Response> => this.#app.fetch(request);
}
