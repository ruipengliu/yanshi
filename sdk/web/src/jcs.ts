// Validate from raw text so JSON.parse does not silently drop duplicate keys or round numbers.
export function canonicalizeJSON(raw: string): string {
  const surrogate = /\p{Surrogate}/u;
  if (surrogate.test(raw)) throw new SyntaxError("unpaired Unicode surrogate");
  const scalar = /"(?:[^"\\\u0000-\u001f]|\\(?:["\\/bfnrt]|u[\da-fA-F]{4}))*"|true|false|null|-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/y;
  const space = /[ \t\n\r]*/y;
  let offset = 0;

  function peek(): string | undefined {
    space.lastIndex = offset;
    space.exec(raw);
    offset = space.lastIndex;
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
    scalar.lastIndex = offset;
    const match = scalar.exec(raw);
    if (!match) throw new SyntaxError("invalid JSON token");
    offset = scalar.lastIndex;
    return match[0];
  }

  function decodeString(token: string): string {
    const decoded = JSON.parse(token) as string;
    if (surrogate.test(decoded)) throw new SyntaxError("unpaired Unicode surrogate");
    return decoded;
  }

  function value(): string {
    if (take("{")) {
      const entries = new Map<string, string>();
      if (take("}")) return "{}";
      do {
        if (peek() !== '"') throw new SyntaxError("invalid object key");
        const key = decodeString(token());
        if (entries.has(key)) throw new SyntaxError("duplicate object key");
        expect(":");
        entries.set(key, value());
      } while (take(","));
      expect("}");
      return (
        "{" +
        [...entries.keys()]
          .sort()
          .map((key) => JSON.stringify(key) + ":" + entries.get(key))
          .join(",") +
        "}"
      );
    }
    if (take("[")) {
      const elements: string[] = [];
      if (take("]")) return "[]";
      do {
        elements.push(value());
      } while (take(","));
      expect("]");
      return "[" + elements.join(",") + "]";
    }
    const rawScalar = token();
    if (rawScalar.startsWith('"')) return JSON.stringify(decodeString(rawScalar));
    if (rawScalar === "true" || rawScalar === "false" || rawScalar === "null") return rawScalar;
    return normalizeNumber(rawScalar);
  }

  const canonical = value();
  if (peek() !== undefined) throw new SyntaxError("trailing JSON data");
  return canonical;
}

// Compute lowercase hex SHA-256 over the RFC 8785 canonicalized UTF-8 payload.
export async function paramsSHA256(raw: string): Promise<string> {
  const bytes = new TextEncoder().encode(canonicalizeJSON(raw));
  const digest = await globalThis.crypto.subtle.digest("SHA-256", bytes);
  return Array.from(new Uint8Array(digest), (byte) => byte.toString(16).padStart(2, "0")).join("");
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
