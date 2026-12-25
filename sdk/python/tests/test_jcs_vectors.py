import base64
import json
import unittest
from pathlib import Path

from yanshi import canonicalize_json, capability_intent, jcs_sha256
from yanshi.jcs import params_sha256


class JCSVectorsTest(unittest.TestCase):
    def test_tool_parameters(self):
        raw = '  {"b":1.0e-7, "a":"中文"}'
        raw_bytes, digest = jcs_sha256(raw)
        self.assertEqual(raw_bytes, raw.encode("utf-8"))
        self.assertEqual(digest, params_sha256(raw))

        intent = capability_intent("i1", "read", {"b": 1.0e-7, "a": "中文"}, recipient="a", resource="b")
        decoded = base64.b64decode(intent["paramsJson"]).decode("utf-8")
        self.assertEqual(intent["safetyProjection"]["payloadSha256"], params_sha256(decoded))

        for invalid in ('{"a":1,"a":2}', "[]", "null", '{"a":9007199254740992}', '{"a":NaN}'):
            with self.subTest(raw=invalid), self.assertRaises(ValueError):
                jcs_sha256(invalid)

    def test_golden_vectors(self):
        path = Path(__file__).resolve().parents[3] / "testdata/jcs/vectors.json"
        vectors = json.loads(path.read_text(encoding="utf-8"))
        for vector in vectors:
            with self.subTest(name=vector["name"]):
                raw = vector["input"]
                if vector.get("reject"):
                    with self.assertRaises(ValueError):
                        canonicalize_json(raw)
                    with self.assertRaises(ValueError):
                        params_sha256(raw)
                else:
                    self.assertEqual(canonicalize_json(raw), vector["canonical"].encode("utf-8"))
                    self.assertEqual(params_sha256(raw), vector["params_sha256"])


if __name__ == "__main__":
    unittest.main()
