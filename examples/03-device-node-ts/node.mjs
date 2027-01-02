// Example 03: Device Node in Node.js / TypeScript exposing a local capability.
import os from "node:os";
import { NodeClient, Risk } from "../../sdk/web/dist/src/index.js";

/**
 * Creates a configured NodeClient exposing a read-only `system_info` capability.
 */
export function createDeviceNode(opts) {
  const client = new NodeClient({
    url: opts.url,
    nodeId: opts.nodeId ?? "laptop-ts-1",
    token: opts.token ?? "",
    businessLine: opts.businessLine ?? "demo",
    endUser: opts.endUser ?? "alice",
    label: opts.label ?? os.hostname(),
    kind: "desktop",
    hostApp: "yanshi-example-03",
    webSocket: opts.webSocket,
  });

  client.register({
    name: "system_info",
    description: "Returns basic local machine platform metadata",
    idempotent: true,
    readOnly: true,
    risk: Risk.LOW,
    handler: () => JSON.stringify({ platform: os.platform(), arch: os.arch() }),
  });

  return client;
}
