// JSON wire helpers preserve protobuf field names to match the gateway protojson format.
import { fromJson, toJson, type JsonValue } from "@bufbuild/protobuf";
import { GatewayMessageSchema, NodeMessageSchema, type GatewayMessage, type NodeMessage } from "./gen/yanshi/v2/node_pb.js";

/** Parses a JSON gateway frame using protobuf field names. */
export function gatewayFromJSON(value: JsonValue): GatewayMessage {
  return fromJson(GatewayMessageSchema, value, { ignoreUnknownFields: true });
}

/** Serializes a client/node frame to JSON using protobuf field names. */
export function nodeToJSON(message: NodeMessage): JsonValue {
  return toJson(NodeMessageSchema, message, { useProtoFieldName: true });
}
