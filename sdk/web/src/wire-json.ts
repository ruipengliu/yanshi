// JSON wire helpers use standard ProtoJSON camelCase field names to match the gateway format.
import { fromJson, toJson, type DescMessage, type JsonValue, type MessageShape } from "@bufbuild/protobuf";
import { GatewayMessageSchema, NodeMessageSchema, type GatewayMessage, type NodeMessage } from "./gen/yanshi/v1/node_pb.js";
import { parseJsonRejectingDuplicateKeys } from "./jcs.js";

function isPlainObject(v: unknown): v is Record<string, unknown> {
  return v !== null && typeof v === "object" && !Array.isArray(v);
}

/**
 * Verifies a raw JSON value has no camelCase/snake_case alias collisions,
 * conflicting oneof members, or malformed non-array list containers before
 * strict ProtoJSON decoding via @bufbuild/protobuf.
 */
export function assertStrictProtoJSONObject(desc: DescMessage, value: unknown): void {
  if (!isPlainObject(value)) {
    throw new Error(`expected JSON object for ${desc.typeName}`);
  }
  const seenOneofs = new Set<string>();
  for (const field of desc.fields) {
    const hasJson = Object.prototype.hasOwnProperty.call(value, field.jsonName);
    const hasProto = field.name !== field.jsonName && Object.prototype.hasOwnProperty.call(value, field.name);
    if (hasJson && hasProto) {
      throw new Error(`duplicate field alias for ${desc.typeName}.${field.name}`);
    }
    if (!hasJson && !hasProto) continue;
    const raw = hasJson ? value[field.jsonName] : value[field.name];
    if (raw === null || raw === undefined) continue;

    if (field.oneof) {
      if (seenOneofs.has(field.oneof.name)) {
        throw new Error(`multiple oneof fields set for ${desc.typeName}.${field.oneof.name}`);
      }
      seenOneofs.add(field.oneof.name);
    }

    if (field.fieldKind === "message") {
      // Well-known wrappers/timestamps/durations serialize as primitives; only validate regular message descriptors.
      if (!field.message.typeName.startsWith("google.protobuf.")) {
        assertStrictProtoJSONObject(field.message, raw);
      }
    } else if (field.fieldKind === "list") {
      if (!Array.isArray(raw)) {
        throw new Error(`expected JSON array for ${desc.typeName}.${field.name}`);
      }
      if (field.listKind === "message" && !field.message.typeName.startsWith("google.protobuf.")) {
        for (const item of raw) {
          assertStrictProtoJSONObject(field.message, item);
        }
      }
    } else if (field.fieldKind === "map") {
      if (!isPlainObject(raw)) {
        throw new Error(`expected JSON object for map ${desc.typeName}.${field.name}`);
      }
      if (field.mapKind === "message" && !field.message.typeName.startsWith("google.protobuf.")) {
        for (const item of Object.values(raw)) {
          assertStrictProtoJSONObject(field.message, item);
        }
      }
    }
  }
}

/** Parses strict JSON (rejecting duplicate keys and unknown fields) into a typed Protobuf message. */
export function strictFromJsonString<T extends DescMessage>(schema: T, raw: string): MessageShape<T> {
  const parsed = parseJsonRejectingDuplicateKeys(raw);
  assertStrictProtoJSONObject(schema, parsed);
  return fromJson(schema, parsed as JsonValue, { ignoreUnknownFields: false });
}

/** Parses a JSON gateway frame using standard ProtoJSON camelCase field names. */
export function gatewayFromJSON(value: JsonValue): GatewayMessage {
  assertStrictProtoJSONObject(GatewayMessageSchema, value);
  return fromJson(GatewayMessageSchema, value, { ignoreUnknownFields: false });
}

/** Serializes a client/node frame to standard ProtoJSON camelCase field names. */
export function nodeToJSON(message: NodeMessage): JsonValue {
  return toJson(NodeMessageSchema, message);
}
