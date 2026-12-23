// TypeScript Web/Node assistant built strictly on @yanshi/client (pure yanshi.v2).
// Connects over /v2/connect, streams live drafts, and handles approvals & interactions.

import { Client, Draft, PendingTracker, replyText } from "@yanshi/client";

const url = process.env.YANSHI_WS_URL ?? "ws://127.0.0.1:8080/v2/connect";
const targetId = process.env.YANSHI_TARGET_ID ?? "dev";
const token = process.env.YANSHI_TOKEN ?? "";

const client = new Client({
  url,
  deviceId: "ts-web-assistant",
  token,
  label: "TypeScript Assistant",
  kind: "browser",
  onConnected: async () => {
    const sid = await client.createSession(targetId);
    const draft = new Draft();
    const tracker = new PendingTracker(client, sid, {
      onChange: (items) => {
        for (const item of items) {
          if (item.kind === "approval") {
            console.log(`Pending approval: ${item.effectId} (${item.summary})`);
          } else {
            console.log(`Open interaction: ${item.interactionId}`);
          }
        }
      },
    });
    client.subscribe(sid, 0n, {
      onDelta: (d) => {
        if (draft.onDelta(d)) process.stdout.write(d.text);
      },
      onEvent: (e) => {
        draft.onEvent(e);
        tracker.onEvent(e);
        const reply = replyText(e);
        if (reply !== undefined) {
          console.log(`\n[committed] ${reply}`);
          client.stop();
        }
      },
    });
    await client.submitText(sid, process.argv[2] ?? "Hello from TypeScript!");
  },
});

client.start();
