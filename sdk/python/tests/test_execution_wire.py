import base64
import json
import unittest

from yanshi import decode_message, load_json


def request():
    return {
        "sessionId": "s",
        "execId": "e",
        "execEpoch": "1",
        "bizVersion": "v1",
        "stepToken": "test",
        "factsThrough": "5",
        "supersededFacts": [{"fromSeq": "1", "throughSeq": "3"}],
        "newFacts": [
            {
                "sessionId": "s",
                "seq": "4",
                "inputAccepted": {
                    "execId": "e",
                    "input": [{"text": {"text": "重答"}}],
                },
            },
            {
                "sessionId": "s",
                "seq": "5",
                "executionStarted": {
                    "execId": "e",
                    "startSeq": "4",
                    "callBudget": {"version": 1, "limit": "0"},
                },
            },
        ],
    }


def decode(data, name="DecideRequest"):
    return decode_message(load_json(json.dumps(data).encode("utf-8")), name)


def decode_raw(raw, name="DecideRequest"):
    return decode_message(load_json(raw), name)


class ExecutionWireTest(unittest.TestCase):
    def test_kernel_facts_and_control_metadata(self):
        data = request()
        data["factsThrough"] = "7"
        data["newFacts"].extend([
            {
                "sessionId": "s",
                "seq": "6",
                "effectEvidenceRecorded": {
                    "effectId": "f",
                    "evidenceRef": "artifact://a",
                    "evidenceSha256": "a" * 64,
                    "evidenceMediaType": "application/vnd.yanshi.effect-result+json",
                },
            },
            {"sessionId": "s", "seq": "7", "effectDispatched": {"effectId": "f", "kind": "EFFECT_KIND_OUTPUT", "output": {"execId": "r"}}},
        ])
        data["effectResults"] = [{"effectId": "f", "evidenceRef": "artifact://a", "inlineOmitted": True}]
        req = decode(data)
        self.assertEqual(req["factsThrough"], 7)
        self.assertEqual(req["newFacts"][1]["executionStarted"]["callBudget"]["limit"], 0)
        self.assertEqual(req["newFacts"][0]["inputAccepted"]["input"][0]["text"]["text"], "重答")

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

    def test_superseded_facts_and_uint64_bounds(self):
        data = request()
        data["factsThrough"] = str(2**64 - 1)
        data["supersededFacts"].append({"from_seq": 6, "through_seq": data["factsThrough"]})
        decoded = decode(data)
        self.assertEqual(decoded["factsThrough"], 2**64 - 1)
        self.assertEqual(decoded["supersededFacts"][1], {"fromSeq": 6, "throughSeq": 2**64 - 1})

        for invalid in (-1, 2**64, str(2**64), True, "1e0", 1.5):
            bad = request()
            bad["factsThrough"] = invalid
            with self.subTest(factsThrough=invalid), self.assertRaises(ValueError):
                decode(bad)

    def test_duplicate_keys_and_non_finite_numbers(self):
        for raw in (
            b'{"execId":"a","execId":"b"}',
            b'{"execEpoch":"1","exec_epoch":"1"}',
            b'{"newFacts":[{"seq":1,"seq":1}]}',
            b'{"stateRev":NaN}',
            b'{"stateRev":Infinity}',
            b'{"stateRev":-Infinity}',
        ):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                decode_raw(raw)

    def test_invalid_base64(self):
        valid = base64.urlsafe_b64encode(b"payload").rstrip(b"=").decode("ascii")
        data = request()
        data["exactSnapshot"] = valid
        data["capabilities"] = [{"capabilityId": "c", "capabilityVersion": "v1", "paramsSchemaJson": valid}]
        data["newFacts"][0]["inputAccepted"]["input"].append({"media": {"mimeType": "text/plain", "data": valid}})
        decoded = decode(data)
        expected = base64.b64encode(b"payload").decode("ascii")
        self.assertEqual(decoded["exactSnapshot"], expected)
        self.assertEqual(decoded["capabilities"][0]["paramsSchemaJson"], expected)
        self.assertEqual(decoded["newFacts"][0]["inputAccepted"]["input"][1]["media"]["data"], expected)

        std_b64 = base64.b64encode(b"\xfb\xef\xfe").decode("ascii")
        std_data = request()
        std_data["exactSnapshot"] = std_b64
        self.assertEqual(decode(std_data)["exactSnapshot"], std_b64)

        for bad_b64 in ("not!base64", "abc$", "a"):
            with self.subTest(exactSnapshot=bad_b64), self.assertRaises(ValueError):
                bad = request()
                bad["exactSnapshot"] = bad_b64
                decode(bad)
            with self.subTest(paramsSchemaJson=bad_b64), self.assertRaises(ValueError):
                bad = request()
                bad["capabilities"] = [{"capabilityId": "c", "capabilityVersion": "v1", "paramsSchemaJson": bad_b64}]
                decode(bad)
            with self.subTest(mediaData=bad_b64), self.assertRaises(ValueError):
                bad = request()
                bad["newFacts"][0]["inputAccepted"]["input"].append(
                    {"media": {"mimeType": "text/plain", "data": bad_b64}}
                )
                decode(bad)

    def test_multiple_oneof_fields(self):
        for bad in (
            {"newFacts": [{"inputAccepted": {}, "executionStarted": {}}]},
            {"newFacts": [{"inputAccepted": {"input": [{"text": {"text": "hi"}, "media": {"mimeType": "text/plain"}}]}}]},
        ):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                decode(bad)

    def test_timestamps(self):
        for valid_ts in ("2026-12-25T10:59:00Z", "2026-12-25T10:59:00.123456789+08:00"):
            data = request()
            data["newFacts"][0]["time"] = valid_ts
            self.assertEqual(decode(data)["newFacts"][0]["time"], valid_ts)

        for invalid_ts in (
            "2026-12-25",
            "2026-12-25 10:59:00Z",
            "2026-02-30T00:00:00Z",
            "not-a-timestamp",
            12345,
        ):
            data = request()
            data["newFacts"][0]["time"] = invalid_ts
            with self.subTest(timestamp=invalid_ts), self.assertRaises(ValueError):
                decode(data)

    def test_negotiate_request(self):
        req = decode(
            {
                "protocol_major": 1,
                "protocolMinor": 2**32 - 1,
                "guaranteeTier": "TIER_L0_MEDIATED",
                "requiredSemantics": ["effect_intents"],
                "supportedMandatoryKinds": [],
            },
            "NegotiateRequest",
        )
        self.assertEqual(req["protocolMajor"], 1)
        self.assertEqual(req["protocolMinor"], 2**32 - 1)

        for raw in (
            b'{"protocolMajor":1,"unknown":true}',
            b'{"protocolMajor":1,"protocolMajor":1}',
            b'{"protocolMajor":1,"protocol_major":1}',
            b'{"protocolMajor":1,"protocolMinor":NaN}',
            b'{"protocolMajor":1,"protocolMinor":4294967296}',
            b'{"protocolMajor":1,"protocolMinor":-1}',
            b'{"protocolMajor":1,"requiredSemantics":[{}]}',
        ):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                decode_raw(raw, "NegotiateRequest")

    def test_binary_proto3_optional_presence_and_strict_envelope(self):
        from yanshi._proto_wire import decode_message_binary, encode_message

        # proto3 optional bool=False must be encoded on wire and preserved on decode.
        raw = encode_message(
            "ControlledDispatch",
            {
                "protocolVersion": 1,
                "request": {
                    "effectId": "eff-1",
                    "deliveryNo": 1,
                    "dispatchEpoch": 1,
                    "capabilityId": "cap.x",
                    "capabilityVersion": "1",
                    "paramsSha256": "a" * 64,
                    "deadline": "2026-01-01T00:01:00.123456789Z",
                },
            },
        )
        decoded = decode_message_binary("ControlledDispatch", raw)
        self.assertEqual(decoded["request"]["deadline"], "2026-01-01T00:01:00.123456789Z")

        # Strict binary envelope rejects unknown field tags (field 15 varint = 1).
        unknown_tag = raw + bytes([(15 << 3) | 0, 1])
        with self.assertRaises(ValueError):
            decode_message_binary("ControlledDispatch", unknown_tag)

        # Strict binary envelope rejects duplicate scalar fields (protocolVersion = 1 repeated).
        dup_scalar = raw + bytes([(1 << 3) | 0, 1])
        with self.assertRaises(ValueError):
            decode_message_binary("ControlledDispatch", dup_scalar)

        # Explicit proto3 optional bool=False round-trips via has_presence.
        opt_raw = encode_message(
            "CapabilitySpec",
            {
                "capabilityId": "cap.x",
                "capabilityVersion": "1",
                "readOnly": False,
            },
        )
        opt_dec = decode_message_binary("CapabilitySpec", opt_raw)
        self.assertIn("readOnly", opt_dec)
        self.assertIs(opt_dec["readOnly"], False)
