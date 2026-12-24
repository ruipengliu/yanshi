// Pure-ESM ADR-0082 controlled dispatch verification (JCS + Ed25519 JWKS + online check)
// shared by both the /console L0 Inspector UI and Node.js automated scenarios.

const TEXT_ENCODER = new TextEncoder();
const TEXT_DECODER = new TextDecoder("utf-8", { fatal: true });
const SURROGATE_RE = /\p{Surrogate}/u;
const RFC3339_RE = /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2})$/;
const UINT64_RE = /^(?:0|[1-9]\d*)$/;
const HEX64_RE = /^[0-9a-f]{64}$/;
const B64URL_RE = /^[A-Za-z0-9_-]+$/;
const MAX_UINT64 = (1n << 64n) - 1n;
const CLOCK_SKEW_MS = 30_000;
const APPROVAL_MAX_TTL_S = 300;
const EXECUTION_MAX_TTL_S = 60;

const JWK_KEYS = new Set(["kty", "crv", "alg", "use", "kid", "x", "yanshi_purpose", "yanshi_domain"]);
const VALID_PURPOSES = new Set(["step_token", "approval_proof", "execution_proof"]);

function fromB64Standard(str) {
  if (!str) return new Uint8Array();
  const bin = globalThis.atob(str);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

function toB64Url(bytes) {
  let s = "";
  for (let i = 0; i < bytes.length; i++) s += String.fromCharCode(bytes[i]);
  return globalThis.btoa(s).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

function fromB64UrlStrict(str) {
  if (typeof str !== "string" || !str || str.length % 4 === 1 || !B64URL_RE.test(str)) {
    throw new Error("invalid base64url");
  }
  const padded = str.replace(/-/g, "+").replace(/_/g, "/") + "=".repeat((4 - (str.length % 4)) % 4);
  const bytes = fromB64Standard(padded);
  if (toB64Url(bytes) !== str) throw new Error("non-canonical base64url");
  return bytes;
}

function decimalParts(token) {
  const [mantissa = "", exponent = "0"] = token.toLowerCase().split("e");
  const negative = mantissa.startsWith("-");
  const [whole = "", fraction = ""] = (negative ? mantissa.slice(1) : mantissa).split(".");
  const digits = (whole + fraction).replace(/^0+/, "");
  if (!digits) return ["", 0];
  const trimmed = digits.replace(/0+$/, "");
  return [(negative ? "-" : "") + trimmed, Number(exponent) + digits.length - trimmed.length - fraction.length];
}

function normalizeNumber(raw) {
  const val = Number(raw);
  if (!Number.isFinite(val) || Math.abs(val) > Number.MAX_SAFE_INTEGER) {
    throw new SyntaxError("number outside safe range");
  }
  const canonical = JSON.stringify(val);
  const [digits, scale] = decimalParts(raw);
  const [cDigits, cScale] = decimalParts(canonical);
  if (digits !== cDigits || scale !== cScale) throw new SyntaxError("number loses decimal precision");
  return canonical;
}

export function canonicalizeJSON(raw) {
  if (typeof raw !== "string" || SURROGATE_RE.test(raw)) throw new SyntaxError("invalid JSON text");
  const scalar = /"(?:[^"\\\u0000-\u001f]|\\(?:["\\/bfnrt]|u[\da-fA-F]{4}))*"|true|false|null|-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/y;
  const space = /[ \t\n\r]*/y;
  let offset = 0;

  const peek = () => {
    space.lastIndex = offset;
    space.exec(raw);
    offset = space.lastIndex;
    return raw[offset];
  };
  const take = (ch) => {
    if (peek() !== ch) return false;
    offset++;
    return true;
  };
  const expect = (ch) => {
    if (!take(ch)) throw new SyntaxError("invalid JSON structure");
  };
  const token = () => {
    peek();
    scalar.lastIndex = offset;
    const m = scalar.exec(raw);
    if (!m) throw new SyntaxError("invalid JSON token");
    offset = scalar.lastIndex;
    return m[0];
  };
  const decodeString = (tok) => {
    const s = JSON.parse(tok);
    if (SURROGATE_RE.test(s)) throw new SyntaxError("unpaired Unicode surrogate");
    return s;
  };
  const value = () => {
    if (take("{")) {
      const entries = new Map();
      if (take("}")) return "{}";
      do {
        if (peek() !== '"') throw new SyntaxError("invalid object key");
        const k = decodeString(token());
        if (entries.has(k)) throw new SyntaxError("duplicate object key");
        expect(":");
        entries.set(k, value());
      } while (take(","));
      expect("}");
      return (
        "{" +
        [...entries.keys()]
          .sort()
          .map((k) => JSON.stringify(k) + ":" + entries.get(k))
          .join(",") +
        "}"
      );
    }
    if (take("[")) {
      const elems = [];
      if (take("]")) return "[]";
      do {
        elems.push(value());
      } while (take(","));
      expect("]");
      return "[" + elems.join(",") + "]";
    }
    const rawScalar = token();
    if (rawScalar.startsWith('"')) return JSON.stringify(decodeString(rawScalar));
    if (rawScalar === "true" || rawScalar === "false" || rawScalar === "null") return rawScalar;
    return normalizeNumber(rawScalar);
  };

  const out = value();
  if (peek() !== undefined) throw new SyntaxError("trailing JSON data");
  return out;
}

async function sha256Hex(input) {
  const bytes = typeof input === "string" ? TEXT_ENCODER.encode(input) : input;
  const digest = await globalThis.crypto.subtle.digest("SHA-256", bytes);
  return Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, "0")).join("");
}

export async function paramsSHA256(raw) {
  return sha256Hex(canonicalizeJSON(raw));
}

function parseStrictObject(bytes) {
  const text = TEXT_DECODER.decode(bytes);
  canonicalizeJSON(text); // rejects duplicate keys, trailing tokens, surrogates
  const obj = JSON.parse(text);
  if (!obj || typeof obj !== "object" || Array.isArray(obj)) throw new Error("expected json object");
  for (const [k, v] of Object.entries(obj)) {
    if (!/^[a-z0-9_]+$/.test(k) || v === null) throw new Error(`invalid claim ${k}`);
  }
  return obj;
}

function validText(...vals) {
  return vals.every((v) => typeof v === "string" && v.trim() !== "");
}

function parseUint64(v) {
  if (typeof v === "bigint") {
    if (v < 0n || v > MAX_UINT64) throw new Error("uint64 out of range");
    return v;
  }
  if (typeof v === "number") {
    if (!Number.isSafeInteger(v) || v < 0) throw new Error("invalid uint64 number");
    return BigInt(v);
  }
  if (typeof v === "string" && UINT64_RE.test(v)) {
    const n = BigInt(v);
    if (n <= MAX_UINT64) return n;
  }
  throw new Error("invalid uint64");
}

function parseTimestamp(ts) {
  if (typeof ts !== "string") throw new Error("missing timestamp");
  const m = RFC3339_RE.exec(ts);
  if (!m) throw new Error("invalid rfc3339 timestamp");
  const baseMs = Date.parse(m[1] + m[3]);
  if (!Number.isFinite(baseMs)) throw new Error("invalid timestamp value");
  const nanos = m[2] ? Number(m[2].padEnd(9, "0")) : 0;
  return { seconds: BigInt(Math.trunc(baseMs / 1000)), nanos, ms: baseMs + Math.floor(nanos / 1_000_000) };
}

function parseAudience(aud) {
  if (typeof aud === "string" && validText(aud)) return [aud];
  if (Array.isArray(aud) && aud.length > 0 && aud.every((s) => typeof s === "string" && validText(s))) return aud;
  throw new Error("invalid audience");
}

export async function parseJWKS(doc) {
  if (!doc || typeof doc !== "object" || Array.isArray(doc) || !Array.isArray(doc.keys)) {
    throw new Error("invalid jwks document");
  }
  const byKid = new Map();
  const seenX = new Set();
  const normalized = [];
  for (const k of doc.keys) {
    if (!k || typeof k !== "object" || Array.isArray(k)) throw new Error("invalid jwk entry");
    const keys = Object.keys(k);
    if (keys.length !== JWK_KEYS.size || keys.some((name) => !JWK_KEYS.has(name))) {
      throw new Error("unexpected jwk fields");
    }
    if (k.kty !== "OKP" || k.crv !== "Ed25519" || k.alg !== "EdDSA" || k.use !== "sig") {
      throw new Error(`unsupported jwk ${k.kid}`);
    }
    if (!VALID_PURPOSES.has(k.yanshi_purpose) || !validText(k.yanshi_domain, k.kid)) {
      throw new Error("invalid jwk metadata");
    }
    const rawPub = fromB64UrlStrict(k.x);
    if (rawPub.length !== 32) throw new Error("invalid ed25519 public key length");
    if (byKid.has(k.kid) || seenX.has(k.x)) throw new Error("duplicate jwk key");
    seenX.add(k.x);
    const cryptoKey = await globalThis.crypto.subtle.importKey(
      "jwk",
      { kty: "OKP", crv: "Ed25519", x: k.x },
      "Ed25519",
      false,
      ["verify"],
    );
    byKid.set(k.kid, {
      kid: k.kid,
      purpose: k.yanshi_purpose,
      domain: k.yanshi_domain,
      cryptoKey,
    });
    normalized.push({
      kty: "OKP",
      crv: "Ed25519",
      alg: "EdDSA",
      use: "sig",
      kid: k.kid,
      x: k.x,
      yanshi_purpose: k.yanshi_purpose,
      yanshi_domain: k.yanshi_domain,
    });
  }
  normalized.sort((a, b) => (a.kid < b.kid ? -1 : a.kid > b.kid ? 1 : 0));
  const fingerprint = await paramsSHA256(JSON.stringify({ keys: normalized }));
  const hasExecutionKeys = [...byKid.values()].some((k) => k.purpose === "execution_proof");
  return { byKid, fingerprint, hasExecutionKeys };
}

export async function fetchJWKS(url) {
  const res = await fetch(url);
  if (res.status === 404) return null;
  if (!res.ok) throw new Error(`jwks http ${res.status}`);
  return parseJWKS(await res.json());
}

async function verifyProofSignature(token, jwks, domain, purpose) {
  if (typeof token !== "string") throw new Error("missing proof token");
  const parts = token.split(".");
  if (parts.length !== 3) throw new Error("malformed jwt");
  const hdr = parseStrictObject(fromB64UrlStrict(parts[0]));
  const allowedHdr = new Set(["alg", "typ", "kid"]);
  if (Object.keys(hdr).some((k) => !allowedHdr.has(k)) || hdr.alg !== "EdDSA" || (hdr.typ && hdr.typ !== "JWT") || !validText(hdr.kid)) {
    throw new Error("invalid jwt header");
  }
  const key = jwks.byKid.get(hdr.kid);
  if (!key || key.purpose !== purpose || key.domain !== domain) {
    throw new Error(`untrusted key ${hdr.kid} for ${purpose}/${domain}`);
  }
  const payloadBytes = fromB64UrlStrict(parts[1]);
  const sig = fromB64UrlStrict(parts[2]);
  if (sig.length !== 64) throw new Error("invalid ed25519 signature length");
  const ok = await globalThis.crypto.subtle.verify("Ed25519", key.cryptoKey, sig, TEXT_ENCODER.encode(`${parts[0]}.${parts[1]}`));
  if (!ok) throw new Error("invalid proof signature");
  return parseStrictObject(payloadBytes);
}

async function computeDigests({ sessionId, capabilityId, recipient, paramsText, safetyProjection }) {
  const paramsSha = await paramsSHA256(paramsText);
  if (
    !safetyProjection ||
    typeof safetyProjection !== "object" ||
    safetyProjection.recipient !== recipient ||
    safetyProjection.payload_sha256 !== paramsSha
  ) {
    throw new Error("safety projection mismatch");
  }
  const projected = {};
  if (Array.isArray(safetyProjection.texts) && safetyProjection.texts.length > 0) projected.texts = safetyProjection.texts;
  if (Array.isArray(safetyProjection.artifact_refs) && safetyProjection.artifact_refs.length > 0) {
    projected.artifact_refs = safetyProjection.artifact_refs;
  }
  if (Array.isArray(safetyProjection.external_urls) && safetyProjection.external_urls.length > 0) {
    projected.external_urls = safetyProjection.external_urls;
  }
  projected.recipient = safetyProjection.recipient;
  projected.payload_sha256 = safetyProjection.payload_sha256;
  const projInner = await paramsSHA256(JSON.stringify(projected));
  const projSha = await sha256Hex(`yanshi.approval-projection.v1\0${projInner}${sessionId}\0${capabilityId}`);
  return { paramsSha, projSha };
}

async function computeDataLabelsSHA256(labels) {
  const list = labels ?? [];
  if (!Array.isArray(list)) throw new Error("invalid data_labels");
  for (let i = 0; i < list.length; i++) {
    if (typeof list[i] !== "string" || !list[i] || (i > 0 && list[i - 1] >= list[i])) {
      throw new Error("unsorted or empty data_labels");
    }
  }
  return paramsSHA256(JSON.stringify(list));
}

function checkAllowedKeys(obj, allowed) {
  for (const k of Object.keys(obj)) {
    if (!allowed.has(k)) throw new Error(`unexpected claim ${k}`);
  }
}

const APPROVAL_CLAIMS = new Set([
  "purpose",
  "domain",
  "iat",
  "exp",
  "jti",
  "aud",
  "iss",
  "sub",
  "effect_id",
  "capability_version",
  "resource",
  "params_sha256",
  "projection_sha256",
  "approver",
  "revocation_epoch",
]);

const EXECUTION_CLAIMS = new Set([
  "purpose",
  "domain",
  "iat",
  "exp",
  "jti",
  "aud",
  "protocol_version",
  "business_line",
  "end_user",
  "session_id",
  "exec_id",
  "effect_id",
  "adapter_id",
  "receiver_id",
  "recipient",
  "resource",
  "operation",
  "capability_id",
  "capability_version",
  "canonicalizer_version",
  "params_sha256",
  "projection_sha256",
  "policy_version",
  "data_labels_sha256",
  "dispatch_epoch",
  "delivery_no",
  "session_seq",
  "revocation_epoch",
  "deadline_seconds",
  "deadline_nanos",
  "approval_required",
  "approval_jti",
]);

export async function authorizeControlled({ dispatch, capabilities, deviceId, businessLine, jwks, checkExecution, nowMs = Date.now() }) {
  if (!jwks) throw new Error("trusted jwks not loaded");
  if (!dispatch || dispatch.protocol_version !== 1 || !dispatch.request || !dispatch.command || !dispatch.authorization) {
    throw new Error("invalid controlled dispatch envelope");
  }
  const { request: req, command: cmd, authorization: auth } = dispatch;
  if (!cmd.json || typeof cmd.json.params_json !== "string") throw new Error("missing json command payload");
  if (cmd.adapter_id !== "node" || cmd.receiver_id !== deviceId) throw new Error("receiver identity mismatch");

  const localCap = (capabilities ?? []).find((c) => c.name === cmd.operation);
  if (!localCap) throw new Error(`undeclared capability ${cmd.operation}`);
  if (businessLine && cmd.business_line !== businessLine) throw new Error("business_line mismatch");
  const domain = businessLine || cmd.business_line;
  if (!validText(domain, cmd.end_user, cmd.session_id, cmd.exec_id, req.effect_id, cmd.recipient, cmd.resource, cmd.operation)) {
    throw new Error("missing required command fields");
  }
  if (!validText(req.capability_id, req.capability_version, cmd.canonicalizer_version, cmd.policy_version)) {
    throw new Error("missing capability or policy metadata");
  }
  if (!HEX64_RE.test(req.params_sha256 ?? "") || !HEX64_RE.test(cmd.projection_sha256 ?? "")) {
    throw new Error("invalid digest format");
  }

  const dispatchEpoch = parseUint64(req.dispatch_epoch);
  const deliveryNo = parseUint64(req.delivery_no);
  const sessionSeq = parseUint64(cmd.session_seq ?? 0);
  const revocationEpoch = parseUint64(auth.revocation_epoch ?? 0);
  if (dispatchEpoch === 0n || deliveryNo === 0n) throw new Error("zero dispatch_epoch or delivery_no");

  const deadline = parseTimestamp(req.deadline);
  if (nowMs >= deadline.ms) throw new Error("dispatch deadline passed");

  const paramsText = TEXT_DECODER.decode(fromB64Standard(cmd.json.params_json));
  const { paramsSha, projSha } = await computeDigests({
    sessionId: cmd.session_id,
    capabilityId: req.capability_id,
    recipient: cmd.recipient,
    paramsText,
    safetyProjection: cmd.json.safety_projection,
  });
  if (paramsSha !== req.params_sha256 || projSha !== cmd.projection_sha256) {
    throw new Error("command digest binding mismatch");
  }
  const dataLabelsSha = await computeDataLabelsSHA256(cmd.data_labels);

  const hasApproved = !!auth.approved;
  const hasExempt = !!auth.exempt;
  if (hasApproved === hasExempt) throw new Error("authorization must specify exactly one of approved or exempt");
  if (localCap.risk !== "RISK_LOW" && !hasApproved) throw new Error("high-risk capability requires approval proof");

  let approvalJti = "";
  let approvalExp = 0;
  if (hasApproved) {
    const ap = auth.approved;
    if (!validText(ap.approval_proof, ap.approver)) throw new Error("missing approval proof fields");
    const claims = await verifyProofSignature(ap.approval_proof, jwks, domain, "approval_proof");
    checkAllowedKeys(claims, APPROVAL_CLAIMS);
    const aud = parseAudience(claims.aud);
    if (aud.length !== 1 || aud[0] !== "node") throw new Error("approval audience mismatch");
    if (
      claims.purpose !== "approval_proof" ||
      claims.domain !== domain ||
      !validText(claims.jti) ||
      claims.iss ||
      claims.sub ||
      claims.effect_id !== req.effect_id ||
      claims.capability_version !== req.capability_version ||
      claims.resource !== cmd.resource ||
      claims.params_sha256 !== paramsSha ||
      claims.projection_sha256 !== projSha ||
      claims.approver !== ap.approver ||
      parseUint64(claims.revocation_epoch) !== revocationEpoch
    ) {
      throw new Error("approval proof claim mismatch");
    }
    if (!Number.isSafeInteger(claims.iat) || !Number.isSafeInteger(claims.exp)) throw new Error("invalid approval lifetime");
    if (claims.exp <= claims.iat || claims.exp - claims.iat > APPROVAL_MAX_TTL_S) throw new Error("approval ttl exceeded");
    if (nowMs + CLOCK_SKEW_MS < claims.iat * 1000 || nowMs >= claims.exp * 1000) throw new Error("approval expired");
    approvalJti = claims.jti;
    approvalExp = claims.exp;
  }

  const execClaims = await verifyProofSignature(auth.execution_proof, jwks, domain, "execution_proof");
  checkAllowedKeys(execClaims, EXECUTION_CLAIMS);
  const execAud = parseAudience(execClaims.aud);
  if (execAud.length !== 1 || execAud[0] !== "node") throw new Error("execution audience mismatch");
  if (
    execClaims.purpose !== "execution_proof" ||
    execClaims.domain !== domain ||
    !validText(execClaims.jti) ||
    execClaims.protocol_version !== 1 ||
    execClaims.business_line !== cmd.business_line ||
    execClaims.end_user !== cmd.end_user ||
    execClaims.session_id !== cmd.session_id ||
    execClaims.exec_id !== cmd.exec_id ||
    execClaims.effect_id !== req.effect_id ||
    execClaims.adapter_id !== cmd.adapter_id ||
    execClaims.receiver_id !== cmd.receiver_id ||
    execClaims.recipient !== cmd.recipient ||
    execClaims.resource !== cmd.resource ||
    execClaims.operation !== cmd.operation ||
    execClaims.capability_id !== req.capability_id ||
    execClaims.capability_version !== req.capability_version ||
    execClaims.canonicalizer_version !== cmd.canonicalizer_version ||
    execClaims.params_sha256 !== paramsSha ||
    execClaims.projection_sha256 !== projSha ||
    execClaims.policy_version !== cmd.policy_version ||
    execClaims.data_labels_sha256 !== dataLabelsSha ||
    parseUint64(execClaims.dispatch_epoch) !== dispatchEpoch ||
    parseUint64(execClaims.delivery_no) !== deliveryNo ||
    parseUint64(execClaims.session_seq) !== sessionSeq ||
    parseUint64(execClaims.revocation_epoch) !== revocationEpoch ||
    BigInt(execClaims.deadline_seconds) !== deadline.seconds ||
    execClaims.deadline_nanos !== deadline.nanos ||
    execClaims.approval_required !== hasApproved ||
    execClaims.approval_jti !== approvalJti
  ) {
    throw new Error("execution proof claim mismatch");
  }
  if (!Number.isSafeInteger(execClaims.iat) || !Number.isSafeInteger(execClaims.exp)) throw new Error("invalid execution lifetime");
  if (
    execClaims.exp <= execClaims.iat ||
    execClaims.exp - execClaims.iat > EXECUTION_MAX_TTL_S ||
    BigInt(execClaims.exp) > deadline.seconds ||
    (hasApproved && execClaims.exp > approvalExp)
  ) {
    throw new Error("execution proof ttl invalid");
  }
  if (nowMs < execClaims.iat * 1000 || nowMs >= execClaims.exp * 1000) throw new Error("execution proof expired");

  const reqId = `chk:${req.effect_id}:${deliveryNo.toString()}:${Math.random().toString(16).slice(2, 10)}`;
  const checkResp = await checkExecution({
    request_id: reqId,
    session_id: cmd.session_id,
    effect_id: req.effect_id,
    dispatch_epoch: dispatchEpoch.toString(),
    delivery_no: deliveryNo.toString(),
    execution_proof: auth.execution_proof,
  });
  const checkedNow = Date.now();
  if (
    !checkResp ||
    checkResp.request_id !== reqId ||
    checkResp.authorized !== true ||
    checkResp.rejection_code ||
    parseUint64(checkResp.revocation_epoch ?? 0) !== revocationEpoch
  ) {
    throw new Error(`online execution check denied: ${checkResp?.rejection_code || "unauthorized"}`);
  }
  const validUntil = parseTimestamp(checkResp.valid_until);
  if (checkedNow >= validUntil.ms || checkedNow >= execClaims.exp * 1000 || checkedNow >= deadline.ms) {
    throw new Error("execution authorization window expired");
  }

  return {
    paramsText,
    executionJti: execClaims.jti,
    approvalJti,
    binding: {
      effect_id: req.effect_id,
      dispatch_epoch: dispatchEpoch.toString(),
      delivery_no: deliveryNo.toString(),
      params_sha256: paramsSha,
      execution_jti: execClaims.jti,
    },
  };
}
