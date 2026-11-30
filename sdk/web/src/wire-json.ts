// 文本帧仍使用 protobuf 字段名，与网关的 protojson 格式一致。
import { fromJson, toJson, type JsonValue } from "@bufbuild/protobuf";
import { GatewayMessageSchema, NodeMessageSchema, type GatewayMessage, type NodeMessage } from "./gen/yanshi/v1/node_pb.js";

export function gatewayFromJSON(value: JsonValue): GatewayMessage {
  return fromJson(GatewayMessageSchema, value, { ignoreUnknownFields: true });
}

export function nodeToJSON(message: NodeMessage): JsonValue {
  return toJson(NodeMessageSchema, message, { useProtoFieldName: true });
}
