import json
import pathlib
import subprocess
import sys
import tempfile
import unittest

HERE = pathlib.Path(__file__).parent
BASE = [sys.executable, str(HERE / "retention.py")]
DATE = "2026-02-15T00:00:00Z"

class ReplayCLI(unittest.TestCase):
    def invoke(self, *extra, events=None, date=DATE):
        with tempfile.TemporaryDirectory() as tmp:
            latest = pathlib.Path(tmp) / "events.json"
            latest.write_text(events if events is not None else (HERE / "events.json").read_text())
            return subprocess.run(BASE + [str(latest), str(HERE/"policy.json"), "--as-of", date, *extra],
                                  capture_output=True, text=True)
    def good(self, *extra, **kwargs):
        result = self.invoke(*extra, **kwargs)
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)
    def test_region_hold_and_missing_policy(self):
        out = self.good()
        rows = out["report"]["decisions"]
        self.assertEqual([r["status"] for r in rows], ["eligible", "hold", "keep", "unknown-policy"])
        self.assertEqual(rows[1]["active_holds"], {"hold-02": "e6"})
        self.assertEqual(rows[1]["source_event_ids"], ["e2", "e5", "e6", "e7"])
    def test_future_events_excluded(self):
        out = self.good(date="2026-02-02T01:00:00+01:00")
        row = out["report"]["decisions"][1]
        self.assertEqual(row["active_holds"], {"hold-01": "e5", "hold-02": "e6"})
    def test_policy_version_and_exact_boundary(self):
        out = self.good(date="2026-04-02T00:00:00Z")
        self.assertEqual(out["report"]["decisions"][0]["policy"]["days"], 60)
        self.assertEqual(self.good(date="2026-02-01T00:00:00Z")["report"]["decisions"][0]["status"], "eligible")
    def test_pinned_verification_and_tamper(self):
        pin = self.good()["checkpoint"]
        self.assertEqual(self.good("--verify-pin", pin)["checkpoint"], pin)
        e = (HERE/"events.json").read_text().replace("unknown-region", "test-east")
        self.assertEqual(self.invoke("--verify-pin", pin, events=e).returncode, 1)
    def test_duplicate_json_field_is_rejected(self):
        e = (HERE/"events.json").read_text().replace('"id":"e1"', '"id":"e1","id":"e1"')
        self.assertEqual(self.invoke(events=e).returncode, 2)
    def test_reversed_events_and_invalid_hold_fail_closed(self):
        e = json.loads((HERE/"events.json").read_text())
        self.assertEqual(self.invoke(events=json.dumps(e[::-1])).returncode, 2)
        e[-1]["hold_id"] = "never-held"
        self.assertEqual(self.invoke(events=json.dumps(e)).returncode, 2)

if __name__ == "__main__":
    unittest.main()
