import { sha256Hex, textEncoder } from "./_bytes.js";

const SURROGATE_RE = /\p{Surrogate}/u;
const JSON_SCALAR_RE =
  /"(?:[^"\\\u0000-\u001f]|\\(?:["\\/bfnrt]|u[\da-fA-F]{4}))*"|true|false|null|-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/y;
const JSON_SPACE_RE = /[ \t\n\r]*/y;
const MAX_JSON_DEPTH = 128;

function scanJSON<T>(raw: string, onObject: (entries: Map<string, T>) => T, onArray: (items: T[]) => T, onScalar: (token: string) => T): T {
  if (SURROGATE_RE.test(raw)) throw new SyntaxError("unpaired Unicode surrogate");
  let offset = 0;

  function peek(): string | undefined {
    JSON_SPACE_RE.lastIndex = offset;
    JSON_SPACE_RE.exec(raw);
    offset = JSON_SPACE_RE.lastIndex;
    return raw[offset];
  }

  function take(char: string): boolean {
    if (peek() !== char) return false;
    offset++;
    return true;
  }

  function expect(char: string): void {
    if (!take(char)) throw new SyntaxError("invalid JSON structure");
  }

  function token(): string {
    peek();
    JSON_SCALAR_RE.lastIndex = offset;
    const match = JSON_SCALAR_RE.exec(raw);
    if (!match) throw new SyntaxError("invalid JSON token");
    offset = JSON_SCALAR_RE.lastIndex;
    return match[0];
  }

  function value(depth: number): T {
    if (depth > MAX_JSON_DEPTH) throw new SyntaxError("JSON depth limit exceeded");
    if (take("{")) {
      const entries = new Map<string, T>();
      if (take("}")) return onObject(entries);
      do {
        if (peek() !== '"') throw new SyntaxError("invalid object key");
        const key = decodeStringToken(token());
        if (entries.has(key)) throw new SyntaxError("duplicate json object key");
        expect(":");
        entries.set(key, value(depth + 1));
      } while (take(","));
      expect("}");
      return onObject(entries);
    }
    if (take("[")) {
      const elements: T[] = [];
      if (take("]")) return onArray(elements);
      do {
        elements.push(value(depth + 1));
      } while (take(","));
      expect("]");
      return onArray(elements);
    }
    return onScalar(token());
  }

  const result = value(0);
  if (peek() !== undefined) throw new SyntaxError("trailing JSON data");
  return result;
}

function decodeStringToken(token: string): string {
  const decoded = JSON.parse(token) as string;
  if (SURROGATE_RE.test(decoded)) throw new SyntaxError("unpaired Unicode surrogate");
  return decoded;
}

/** Parses strict RFC 8259 JSON, rejecting duplicate object keys at any depth, unpaired surrogates, and trailing tokens. */
export function parseJsonRejectingDuplicateKeys(raw: string): unknown {
  scanJSON<void>(
    raw,
    () => undefined,
    () => undefined,
    (tok) => {
      if (tok.startsWith('"')) decodeStringToken(tok);
    },
  );
  return JSON.parse(raw);
}

// Validate from raw text so JSON.parse does not silently drop duplicate keys or round numbers.
export function canonicalizeJSON(raw: string): string {
  return scanJSON<string>(
    raw,
    (entries) =>
      "{" +
      [...entries.keys()]
        .sort()
        .map((key) => JSON.stringify(key) + ":" + entries.get(key))
        .join(",") +
      "}",
    (elements) => "[" + elements.join(",") + "]",
    (rawScalar) => {
      if (rawScalar.startsWith('"')) return JSON.stringify(decodeStringToken(rawScalar));
      if (rawScalar === "true" || rawScalar === "false" || rawScalar === "null") return rawScalar;
      return normalizeNumber(rawScalar);
    },
  );
}

// Compute lowercase hex SHA-256 over the RFC 8785 canonicalized UTF-8 payload.
export async function paramsSHA256(raw: string): Promise<string> {
  return sha256Hex(textEncoder.encode(canonicalizeJSON(raw)));
}

function normalizeNumber(raw: string): string {
  const value = Number(raw);
  if (!Number.isFinite(value) || Math.abs(value) > Number.MAX_SAFE_INTEGER) {
    throw new SyntaxError("number outside safe range");
  }
  const canonical = JSON.stringify(value);
  const [digits, scale] = decimalParts(raw);
  const [canonicalDigits, canonicalScale] = decimalParts(canonical);
  if (digits !== canonicalDigits || scale !== canonicalScale) {
    throw new SyntaxError("number loses decimal precision");
  }
  return canonical;
}

function decimalParts(token: string): [string, number] {
  const [mantissa = "", exponent = "0"] = token.toLowerCase().split("e");
  const negative = mantissa.startsWith("-");
  const [whole = "", fraction = ""] = (negative ? mantissa.slice(1) : mantissa).split(".");
  const digits = (whole + fraction).replace(/^0+/, "");
  if (!digits) return ["", 0];
  const trimmed = digits.replace(/0+$/, "");
  return [(negative ? "-" : "") + trimmed, Number(exponent) + digits.length - trimmed.length - fraction.length];
}
