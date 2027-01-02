"""Regression checks require the same input and cancellation outcomes."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts/bench/summarize.py"


class BenchmarkSummary(unittest.TestCase):
    def test_workload_comparisons(self):
        cancelled = {"cancelled": True, "completed_before_request": False, "cancel_latency_ms": 3}
        early = {"cancelled": False, "completed_before_request": True, "cancel_latency_ms": None}

        def write_log(path, **changes):
            lines = [
                {"fixture": "data.csv", "page_size": 250, "trials": 2},
                {"operation": "import", "n": 2, "median_ms": 10},
                {"rows": 500, "columns": 8, "input_bytes": 53000, "source_sha256": "a" * 64,
                 "annotation_workload": 500, "sort_source": "sort_key", "request_after_ms": 20,
                 "cancellation_details": [early, cancelled], **changes},
                {"operation": "complete"},
            ]
            path.write_text("\n".join(map(json.dumps, lines)), encoding="utf-8")

        with tempfile.TemporaryDirectory() as root:
            baseline, candidate = Path(root) / "baseline", Path(root) / "candidate"
            write_log(baseline)
            for changes in ({}, {"annotation_workload": 5}, {"request_after_ms": 60},
                            {"sort_source": "EventID"}, {"source_sha256": "b" * 64},
                            {"cancellation_details": [cancelled, cancelled]}):
                with self.subTest(changes=changes):
                    write_log(candidate, **changes)
                    run = subprocess.run([sys.executable, SCRIPT, baseline, candidate, "--max-regression", "0"],
                                         capture_output=True, text=True)
                    self.assertEqual(run.returncode, 2 if changes else 0, run.stderr)
                    if not changes:
                        self.assertIn("| cancel_latency_ms | 3.00", run.stdout)


if __name__ == "__main__":
    unittest.main()
