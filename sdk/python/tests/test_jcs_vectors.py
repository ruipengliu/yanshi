import json
import unittest
from pathlib import Path

from sdk.python.src.yanshi_loop.jcs import canonicalize_json, params_sha256


class JCSVectorsTest(unittest.TestCase):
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
