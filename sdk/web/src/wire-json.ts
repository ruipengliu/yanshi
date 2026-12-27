// JSON wire helpers use standard ProtoJSON camelCase field names to match the gateway format.
import { fromJson, toJson, type JsonValue } from "@bufbuild/protobuf";
import { GatewayMessageSchema, NodeMessageSchema, type GatewayMessage, type NodeMessage } from "./gen/yanshi/v2/node_pb.js";

/** Parses a JSON gateway frame using standard ProtoJSON camelCase field names. */
export function gatewayFromJSON(value: JsonValue): GatewayMessage {
  return fromJson(GatewayMessageSchema, value, { ignoreUnknownFields: true });
}

/** Serializes a client/node frame to standard ProtoJSON camelCase field names. */
export function nodeToJSON(message: NodeMessage): JsonValue {
  return toJson(NodeMessageSchema, message);
}
