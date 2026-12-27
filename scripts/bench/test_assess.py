import json
import math
import subprocess
import sys
import tempfile
from pathlib import Path
import unittest

import assess


class AssessmentTest(unittest.TestCase):
    def setUp(self):
        self.goal = assess.Target(200, 5, 0.999, 250, 1000)
        self.cfg = {
            "rate": "200",
            "fixture": "echo",
            "reuse": "1",
            "sessions": "512",
            "end_users": "0",
            "burst_rate": "0",
            "fault_after_seconds": "",
            "binary_sha256": "f" * 64,
            "success_event": "first_output_delivered",
        }
        self.db = {"synchronous_commit": "on", "fsync": "on", "full_page_writes": "on"}
        self.report = {
            "SuccessEvent": "first_output_delivered",
            "Seconds": 5,
            "Sessions": 512,
            "ReadySessions": 512,
            "Parameters": {
                "Rate": 200, "BurstRate": 0, "ReuseSessions": True,
                "Sessions": 512, "Users": 512, "Authenticated": True, "Target": "bench",
            },
            "Window": {
                "Planned": 1000,
                "ClientLimited": 1,
                "Started": 1000,
                "StartedFromWarmup": 1,
                "LateStarts": 0,
                "InFlightAtStart": 3,
                "InFlightAtEnd": 6,
                "Completed": 997,
                "CompletedFromWarmup": 4,
                "LateCompletions": 6,
                "Failed": 0,
                "Retries": 1,
                "DrainMs": 8,
            },
            "SuccessRate": 0.999,
            "Runs": {"completed": 999, "client_capacity": 1},
            "LatencyMs": {"p99": 10, "p99.9": 12},
            "ScheduledLatencyMs": {"p99": 250, "p99.9": 1000},
        }

    def check(self):
        return assess.evaluate(self.goal, self.cfg, self.db, self.report)

    def test_cohort_includes_client_rejections_and_late_completions(self):
        result = self.check()
        self.assertEqual(result["missed"], [])
        self.assertEqual(result["success"], 0.999)
        self.assertEqual(result["in_flight_end"], 6)
        self.goal = self.goal._replace(min_success=1)
        self.assertEqual(self.check()["missed"], ["success"])

    def test_reports_effective_user_count(self):
        self.assertEqual(self.check()["users"], 512)
        self.cfg["end_users"] = "1"
        self.report["Parameters"]["Users"] = 1
        self.assertEqual(self.check()["users"], 1)

    def test_uses_scheduled_percentiles(self):
        self.report["ScheduledLatencyMs"] = {"p99": 251, "p99.9": 1001}
        self.assertEqual(self.check()["missed"], ["p99", "p99.9"])

    def test_unusable_evidence_is_rejected(self):
        for container, key, value in [
            (self.report, "SuccessEvent", "execution_done"),
            (self.cfg, "fault_after_seconds", "1"),
            (self.cfg, "fault_after_seconds", None),
            (self.cfg, "end_users", "1"),
            (self.report["Parameters"], "Users", 0),
            (self.report["Parameters"], "Users", True),
            (self.report["Parameters"], "Sessions", 1),
            (self.report["Parameters"], "Authenticated", False),
            (self.report["Parameters"], "Target", "other"),
            (self.report["Window"], "InFlightAtStart", 513),
            (self.cfg, "rate", "100"),
            (self.cfg, "fixture", "configured"),
            (self.cfg, "reuse", "0"),
            (self.report["Parameters"], "ReuseSessions", False),
            (self.cfg, "binary_sha256", "f"),
            (self.report["Parameters"], "BurstRate", 400),
            (self.report, "Seconds", 1),
            (self.report, "ReadySessions", 100),
            (self.report, "SuccessRate", 1.0),
            (self.report, "SuccessRate", math.nan),
            (self.report["Runs"], "completed", 998),
            (self.report["Window"], "Planned", 1001),
            (self.report["Window"], "LateStarts", 1),
            (self.report["Window"], "InFlightAtEnd", 10),
            (self.report["Window"], "CompletedFromWarmup", 3),
            (self.report["Window"], "Retries", -1),
            (self.report["Window"], "ClientLimited", True),
            (self.report["ScheduledLatencyMs"], "p99", -1),
            (self.report["ScheduledLatencyMs"], "p99.9", math.inf),
            (self.report["ScheduledLatencyMs"], "p99.9", 12),
            (self.db, "fsync", "off"),
            (self.db, "synchronous_commit", "off"),
            (self.db, "full_page_writes", "off"),
        ]:
            with self.subTest(key=key, value=value):
                previous = container[key]
                container[key] = value
                try:
                    with self.assertRaises(ValueError):
                        self.check()
                finally:
                    container[key] = previous

    def test_concurrency_cannot_exceed_pool(self):
        w = self.report["Window"]
        w.update(InFlightAtStart=510, InFlightAtEnd=513)
        with self.assertRaises(ValueError):
            self.check()

    def test_exit_status_and_private_diagnostics(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            results = [("manifest", self.cfg), ("database", self.db), ("bench", self.report)]
            marker = "private-marker"
            self.report["ErrorSamples"] = {"internal": marker}

            def check_status(expected):
                for name, data in results:
                    (path / f"{name}.json").write_text(json.dumps(data), encoding="utf-8")
                output = subprocess.run(
                    [sys.executable, "-B", assess.__file__, tmp, "--rate", "200", "--seconds", "5",
                     "--min-success", "0.999", "--p99-ms", "250", "--p999-ms", "1000"],
                    capture_output=True, text=True, check=False,
                )
                self.assertEqual(output.returncode, expected)
                self.assertNotIn(marker, output.stdout + output.stderr)
                self.assertNotIn("Traceback", output.stderr)

            check_status(0)
            self.report["ScheduledLatencyMs"]["p99"] = 251
            check_status(1)
            self.cfg["rate"] = marker
            check_status(2)
