import base64
import json
import unittest
from pathlib import Path

from sdk.python.src.yanshi_loop.jcs import canonicalize_json, params_sha256
from sdk.python.src.yanshi_loop.v2 import encode_proposal
from sdk.python.src.yanshi_loop.wire import Reply


class JCSVectorsTest(unittest.TestCase):
    def test_tool_parameters(self):
        req = {"execId": "e", "execEpoch": 1, "optionalMeta": {"recipient.read": "a", "resource.read": "b"},
               "capabilities": [{"capabilityId": "read", "capabilityVersion": "1"}]}

        def intent(raw):
            reply = Reply(tool_calls=[("read", raw)])
            return encode_proposal(req, reply, [])["intents"][0]

        raw = '  {"b":1.0e-7, "a":"中文"}'
        result = intent(raw)
        self.assertEqual(base64.b64decode(result["paramsJson"]), raw.encode())
        self.assertEqual(result["safetyProjection"]["payloadSha256"], params_sha256(raw))
        for invalid in ('{"a":1,"a":2}', '[]', 'null', '{"a":9007199254740992}', '{"a":NaN}'):
            with self.subTest(raw=invalid), self.assertRaises(ValueError):
                intent(invalid)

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
