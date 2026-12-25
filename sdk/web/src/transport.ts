// Internal subscription tracking and binary wire helpers for the Yanshi v2 client.

import { create, fromBinary, toBinary } from "@bufbuild/protobuf";
import {
  GatewayMessageSchema,
  NodeMessageSchema,
  type ClientResponse,
  type GatewayMessage,
  type NodeMessage,
} from "./gen/yanshi/v2/node_pb.js";
import type { SessionHandler } from "./types.js";

export interface Subscriber {
  /** Last sequence number delivered to this subscriber so replays can be deduplicated. */
  after: bigint;
  handler: SessionHandler;
}

/**
 * Subscription state for a single session on this connection. At most one primary
 * subscriber (from `subscribe`) and any number of observers (from `_observe`) coexist;
 * the gateway holds a single subscription starting at the earliest `afterSeq`.
 */
export interface Subscription {
  primary?: Subscriber;
  observers: Set<Subscriber>;
  /** Latest foreground focus flag reported by the primary subscriber (re-sent on reconnect; typing is transient). */
  focused: boolean;
}

export function members(sub: Subscription): Subscriber[] {
  return sub.primary ? [sub.primary, ...sub.observers] : [...sub.observers];
}

export function minAfter(sub: Subscription): bigint {
  let after: bigint | undefined;
  for (const s of members(sub)) if (after === undefined || s.after < after) after = s.after;
  return after ?? 0n;
}

export interface Pending {
  resolve(r: ClientResponse): void;
  reject(e: unknown): void;
}

export function subscribeMsg(sessionId: string, afterSeq: bigint): NodeMessage {
  return create(NodeMessageSchema, { msg: { case: "subscribe", value: { sessionId, afterSeq } } });
}

export function activityMsg(sessionId: string, focused: boolean, typing: boolean): NodeMessage {
  return create(NodeMessageSchema, { msg: { case: "activity", value: { sessionId, focused, typing } } });
}

export function encode(m: NodeMessage): Uint8Array {
  return toBinary(NodeMessageSchema, m);
}

export function decode(data: unknown): GatewayMessage {
  if (data instanceof ArrayBuffer) return fromBinary(GatewayMessageSchema, new Uint8Array(data));
  if (data instanceof Uint8Array) return fromBinary(GatewayMessageSchema, data);
  throw new Error("unexpected frame type");
}

export function abortable<T>(p: Promise<T>, signal: AbortSignal | undefined, onAbort?: () => void): Promise<T> {
  if (!signal) return p;
  if (signal.aborted) {
    onAbort?.();
    return Promise.reject(signal.reason);
  }
  return new Promise<T>((resolve, reject) => {
    const abort = () => {
      onAbort?.();
      reject(signal.reason);
    };
    signal.addEventListener("abort", abort, { once: true });
    p.then(
      (v) => {
        signal.removeEventListener("abort", abort);
        resolve(v);
      },
      (e) => {
        signal.removeEventListener("abort", abort);
        reject(e);
      },
    );
  });
}
