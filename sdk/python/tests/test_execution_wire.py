import json
import unittest

from sdk.python.src.yanshi_loop.v2 import decode_step


def request():
    return {
        "sessionId": "s", "execId": "e", "execEpoch": "1", "bizVersion": "v1",
        "allowedModels": ["echo"], "stepToken": "test", "factsThrough": "5",
        "supersededFacts": [{"fromSeq": "1", "throughSeq": "3"}],
        "newFacts": [
            {"sessionId": "s", "seq": "4", "runRequested": {
                "runId": "r", "input": [{"text": {"text": "重答"}}],
            }},
            {"sessionId": "s", "seq": "5", "executionStarted": {
                "execId": "e", "startSeq": "4", "callBudget": {"version": 1, "limit": "0"},
            }},
        ],
    }


def decode(data):
    return decode_step(json.dumps(data).encode())


class ExecutionWireTest(unittest.TestCase):
    def test_kernel_facts_and_control_metadata(self):
        data = request()
        data["factsThrough"] = "8"
        data["newFacts"].extend([
            {"sessionId": "s", "seq": "6", "callTranscript": {"playback": "PLAYBACK_UNVERIFIED"}},
            {"sessionId": "s", "seq": "7", "effectEvidenceRecorded": {
                "effectId": "f", "evidenceRef": "artifact://a", "evidenceSha256": "a" * 64,
                "evidenceMediaType": "application/vnd.yanshi.effect-result+json",
            }},
            {"sessionId": "s", "seq": "8", "outputDelivered": {"effectId": "f"}},
        ])
        data["effectResults"] = [{"effectId": "f", "evidenceRef": "artifact://a", "inlineOmitted": True}]
        req, step, _ = decode(data)
        self.assertEqual(req["newFacts"][1]["executionStarted"]["callBudget"]["limit"], 0)
        self.assertEqual([m.text() for m in step.messages], ["重答"])

    def test_integer_bounds_and_unknown_fields(self):
        for value in (True, "1e0", 1.0, 2**63, str(-(2**63) - 1)):
            data = request()
            data["newFacts"][1]["executionStarted"]["callBudget"]["limit"] = value
            with self.subTest(value=value), self.assertRaises(ValueError):
                decode(data)
        for extra in ({"futureOption": True}, {"start_seq": "4"}, {"callBudget": {"futureOption": True}}):
            data = request()
            data["newFacts"][1]["executionStarted"].update(extra)
            with self.subTest(extra=extra), self.assertRaises(ValueError):
                decode(data)

    def test_hidden_window(self):
        for start, end in [(0, 3), (1, 2), (1, 4), (2, 1), (1, 6), (2, 3)]:
            data = request()
            data["supersededFacts"] = [{"fromSeq": start, "throughSeq": end}]
            with self.subTest(start=start, end=end), self.assertRaises(ValueError):
                decode(data)
        data = request()
        data["factsThrough"] = str(2**64 - 1)
        data["supersededFacts"].append({"from_seq": 6, "through_seq": data["factsThrough"]})
        self.assertEqual(decode(data)[0]["factsThrough"], 2**64 - 1)
