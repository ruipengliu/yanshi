import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { canonicalizeJSON, paramsSHA256 } from "../src/jcs.js";

type Vector = { name: string; input: string; reject: true } | { name: string; input: string; canonical: string; params_sha256: string };

const vectors = JSON.parse(readFileSync(new URL("../../../../testdata/jcs/vectors.json", import.meta.url), "utf8")) as Vector[];

test("JCS 黄金向量", async (t) => {
  for (const vector of vectors) {
    await t.test(vector.name, async () => {
      if ("reject" in vector) {
        assert.throws(() => canonicalizeJSON(vector.input), SyntaxError);
        await assert.rejects(paramsSHA256(vector.input), SyntaxError);
      } else {
        assert.deepEqual(Buffer.from(canonicalizeJSON(vector.input)), Buffer.from(vector.canonical));
        assert.equal(await paramsSHA256(vector.input), vector.params_sha256);
      }
    });
  }
});

test("JCS 拒绝原始文本中未配对的代理码元", () => {
  assert.throws(() => canonicalizeJSON('"\\uD800\uDC00"'), SyntaxError);
});
