// Binary wire helpers for the Yanshi v1 Device Node WebSocket protocol (/v1/connect).

import { fromBinary, toBinary } from "@bufbuild/protobuf";
import { GatewayMessageSchema, NodeMessageSchema, type GatewayMessage, type NodeMessage } from "./gen/yanshi/v1/node_pb.js";

export function encode(m: NodeMessage): Uint8Array {
  return toBinary(NodeMessageSchema, m);
}

export function decode(data: unknown): GatewayMessage {
  if (data instanceof ArrayBuffer) return fromBinary(GatewayMessageSchema, new Uint8Array(data));
  if (data instanceof Uint8Array) return fromBinary(GatewayMessageSchema, data);
  throw new Error("unexpected frame type");
}
