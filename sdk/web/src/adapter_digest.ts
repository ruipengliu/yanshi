// Digest binding and canonical safety-projection hashing for Yanshi v1 controlled adapters.

import {
  AdapterAuthError,
  SURROGATE_RE,
  bytesOf,
  textDecoder,
  textEncoder,
  validText,
  type DigestBindingContext,
} from "./adapter_common.js";
import { canonicalizeJSON } from "./jcs.js";

const DIGEST_RE = /^[0-9a-f]{64}$/;
const RESERVED_TLDS = new Set(["local", "localhost", "internal", "lan"]);

function validDigest(value: unknown): value is string {
  return typeof value === "string" && DIGEST_RE.test(value);
}

function b64Decode(raw: string): Uint8Array<ArrayBuffer> {
  if (!raw) throw new AdapterAuthError("missing base64 payload");
  const bin = globalThis.atob(raw);
  const out = new Uint8Array(new ArrayBuffer(bin.length));
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

export async function sha256Hex(bytes: Uint8Array<ArrayBuffer>): Promise<string> {
  const digest = new Uint8Array(await globalThis.crypto.subtle.digest("SHA-256", bytes));
  return Array.from(digest, (b) => b.toString(16).padStart(2, "0")).join("");
}

function bytesEqual(a: Uint8Array, b: Uint8Array): boolean {
  if (a.byteLength !== b.byteLength) return false;
  for (let i = 0; i < a.byteLength; i++) {
    if (a[i] !== b[i]) return false;
  }
  return true;
}

function compareUtf8(a: string, b: string): number {
  const ab = textEncoder.encode(a);
  const bb = textEncoder.encode(b);
  const len = Math.min(ab.length, bb.length);
  for (let i = 0; i < len; i++) {
    if (ab[i]! !== bb[i]!) return ab[i]! - bb[i]!;
  }
  return ab.length - bb.length;
}

function validExternalUrl(raw: unknown): boolean {
  if (typeof raw !== "string" || SURROGATE_RE.test(raw) || /[\\\r\n\t]/.test(raw)) return false;
  let u: URL;
  try {
    u = new URL(raw);
  } catch {
    return false;
  }
  if (u.protocol !== "https:" || u.username || u.password) return false;
  if (!/^https:\/\//i.test(raw)) return false;
  const afterScheme = raw.slice(8);
  const authEnd = afterScheme.search(/[/?#]/);
  const authority = authEnd === -1 ? afterScheme : afterScheme.slice(0, authEnd);
  if (!authority || authority.includes("@")) return false;
  if (u.port !== "" && u.port !== "443") return false;
  const labels = u.hostname.toLowerCase().split(".");
  if (labels.length < 2) return false;
  const tld = labels[labels.length - 1] ?? "";
  if (!tld || tld[0]! < "a" || tld[0]! > "z" || RESERVED_TLDS.has(tld)) return false;
  for (const label of labels) {
    if (!label || label.length > 63 || label.startsWith("-") || label.endsWith("-")) return false;
    if (!/^[a-z0-9-]+$/.test(label)) return false;
  }
  return true;
}

export async function computeDataLabelsSha256(labels?: string[]): Promise<string> {
  if (labels === undefined) {
    return sha256Hex(bytesOf("[]"));
  }
  if (!Array.isArray(labels)) {
    throw new AdapterAuthError("dataLabels must be an array of strings");
  }
  let prev = "";
  for (let i = 0; i < labels.length; i++) {
    const label = labels[i];
    if (typeof label !== "string" || !label || SURROGATE_RE.test(label) || (i > 0 && compareUtf8(prev, label) >= 0)) {
      throw new AdapterAuthError("dataLabels must be non-empty unique strings in strictly increasing order");
    }
    prev = label;
  }
  return sha256Hex(bytesOf(canonicalizeJSON(JSON.stringify(labels))));
}

async function hashSafetyProjection(recipient: string, payloadSha: string, projection: unknown): Promise<string> {
  if (!projection || typeof projection !== "object" || Array.isArray(projection)) {
    throw new AdapterAuthError("missing safetyProjection");
  }
  const p = projection as Record<string, unknown>;
  const projRecipient = p.recipient;
  const projPayloadSha = "payloadSha256" in p ? p.payloadSha256 : p.payload_sha256;
  if (!validText(recipient) || projRecipient !== recipient || !validDigest(payloadSha) || projPayloadSha !== payloadSha) {
    throw new AdapterAuthError("safetyProjection recipient or payloadSha256 mismatch");
  }

  const rawTexts = p.texts ?? [];
  if (!Array.isArray(rawTexts) || !rawTexts.every((t) => typeof t === "string" && !SURROGATE_RE.test(t))) {
    throw new AdapterAuthError("invalid safetyProjection texts");
  }
  const rawArtifacts = ("artifactRefs" in p ? p.artifactRefs : p.artifact_refs) ?? [];
  if (!Array.isArray(rawArtifacts) || !rawArtifacts.every((a) => typeof a === "string" && !SURROGATE_RE.test(a))) {
    throw new AdapterAuthError("invalid safetyProjection artifact_refs");
  }
  const rawUrls = ("externalUrls" in p ? p.externalUrls : p.external_urls) ?? [];
  if (!Array.isArray(rawUrls) || !rawUrls.every((u) => validExternalUrl(u))) {
    throw new AdapterAuthError("invalid safetyProjection external_urls");
  }

  const projected: Record<string, unknown> = {};
  if (rawTexts.length > 0) projected.texts = rawTexts;
  if (rawArtifacts.length > 0) projected.artifact_refs = rawArtifacts;
  if (rawUrls.length > 0) projected.external_urls = rawUrls;
  projected.recipient = projRecipient;
  projected.payload_sha256 = projPayloadSha;
  return sha256Hex(bytesOf(canonicalizeJSON(JSON.stringify(projected))));
}

export async function computeDigestBinding(
  command: Record<string, unknown>,
  requiresPrepare: boolean,
  binding?: DigestBindingContext,
): Promise<{ paramsSha256: string; projectionSha256: string }> {
  const sessionId = binding?.sessionId ?? (command.sessionId as string | undefined);
  const effectId = binding?.effectId;
  const capabilityId = binding?.capabilityId;
  const recipient = binding?.recipient ?? (command.recipient as string | undefined);
  if (!validText(sessionId, effectId, capabilityId, recipient)) {
    throw new AdapterAuthError("sessionId, effectId, capabilityId, and recipient are required");
  }

  let paramsSha256: string;
  let payloadSha: string;
  let projection: unknown;

  if (requiresPrepare) {
    const prepared = command.prepared as Record<string, unknown> | undefined;
    if (!prepared || command.json !== undefined) {
      throw new AdapterAuthError("missing prepared payload or unexpected json payload");
    }
    const rejectionCode = String(prepared.rejectionCode ?? prepared.rejection_code ?? "");
    const resourceVersion = String(prepared.resourceVersion ?? prepared.resource_version ?? "");
    if (rejectionCode !== "" || !resourceVersion || SURROGATE_RE.test(resourceVersion)) {
      throw new AdapterAuthError("invalid prepared command metadata");
    }
    const immutableBytes = b64Decode(String(prepared.immutableCommand ?? prepared.immutable_command ?? ""));
    const manifestBytes = b64Decode(String(prepared.displayManifestJcs ?? prepared.display_manifest_jcs ?? ""));
    const manifestText = textDecoder.decode(manifestBytes);
    const canonicalManifest = canonicalizeJSON(manifestText);
    if (!bytesEqual(bytesOf(canonicalManifest), manifestBytes)) {
      throw new AdapterAuthError("displayManifestJcs is not canonically encoded");
    }
    payloadSha = await sha256Hex(immutableBytes);
    const manifestSha = await sha256Hex(manifestBytes);
    paramsSha256 = await sha256Hex(bytesOf(`yanshi.prepare.v1\0${payloadSha}${manifestSha}${resourceVersion}`));
    projection = prepared.safetyProjection ?? prepared.safety_projection;
  } else {
    if (command.prepared !== undefined && command.prepared !== null) {
      throw new AdapterAuthError("unexpected prepared payload when requiresPrepare is false");
    }
    const jsonCmd = command.json as Record<string, unknown> | undefined;
    if (!jsonCmd) throw new AdapterAuthError("missing json command payload");
    const paramsText = textDecoder.decode(b64Decode(String(jsonCmd.paramsJson ?? jsonCmd.params_json ?? "")));
    paramsSha256 = await sha256Hex(bytesOf(canonicalizeJSON(paramsText)));
    payloadSha = paramsSha256;
    projection = jsonCmd.safetyProjection ?? jsonCmd.safety_projection;
  }

  const projInner = await hashSafetyProjection(recipient!, payloadSha, projection);
  const projectionSha256 = await sha256Hex(bytesOf(`yanshi.approval-projection.v1\0${projInner}${sessionId!}\0${capabilityId!}`));
  return { paramsSha256, projectionSha256 };
}
