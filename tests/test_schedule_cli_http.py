"""Tests for the new bench/fuzz/fault-replay CLI commands and schedule HTTP API."""

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import threading
import unittest
import urllib.error
import urllib.request

from timber_kiln_feats.cli import run_cli
from timber_kiln_feats.qa_toolkit import run_fault_replay
from timber_kiln_feats.server import create_server

PROJECT_ROOT = Path(__file__).resolve().parents[1]


class TestQaCliCommands(unittest.TestCase):
    def test_bench_cli_reports_memory_target(self) -> None:
        out = run_cli(["bench", "--kilns", "1000", "--seed", "20261209"])
        self.assertTrue(out["ok"])
        self.assertTrue(out["memory_target_met"])
        self.assertGreaterEqual(out["peak_reduction_pct"]["streaming_summary"], 30.0)
        self.assertEqual(out["parity_max_abs_diff"], 0.0)

    def test_fuzz_cli_passes(self) -> None:
        out = run_cli(["fuzz", "--trials", "12", "--engine-trials", "1", "--seed", "7"])
        self.assertTrue(out["ok"])
        self.assertEqual(out["packer_fuzz"]["order_violations"], 0)
        self.assertLess(out["packer_fuzz"]["max_abs_diff"], 1e-9)
        self.assertTrue(out["engine_fuzz"]["ok"])

    def test_fault_replay_toolkit_all_checks_pass(self) -> None:
        report = run_fault_replay()
        self.assertTrue(report["ok"], msg=json.dumps(report["checks"], ensure_ascii=False, indent=2))
        self.assertEqual(report["checks_passed"], report["checks_total"])
        self.assertGreaterEqual(report["checks_total"], 20)

    def test_issue_handover_verify_retry_cli_flow(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "cli_http.sqlite3"
            payload_path = PROJECT_ROOT / "sample_data" / "probe_dropout_scenarios.json"
            cred_path = Path(tmp) / "credentials_B-CLI.json"
            issue = run_cli(
                [
                    "--db-path", str(db), "issue",
                    "--input", str(payload_path),
                    "--batch-id", "B-CLI",
                    "--idempotency-key", "KEY-CLI",
                    "--shift-id", "morning",
                    "--export-credentials", str(cred_path),
                ]
            )
            self.assertTrue(issue["ok"])
            report = issue["report"]
            self.assertEqual(report["issued_count"], 2)
            self.assertEqual(len(report["credentials"]), 2)
            self.assertTrue(cred_path.is_file())

            # Same idempotency key -> replay, no new vouchers.
            replay = run_cli(
                [
                    "--db-path", str(db), "issue",
                    "--input", str(payload_path),
                    "--batch-id", "B-CLI",
                    "--idempotency-key", "KEY-CLI",
                ]
            )
            self.assertTrue(replay["report"]["replayed"])
            self.assertEqual(len(replay["report"]["credentials"]), 2)

            token = report["credentials"][0]["token"]
            token_file = Path(tmp) / "token.txt"
            token_file.write_text(token, encoding="utf-8")
            verify = run_cli(["--db-path", str(db), "verify", "--token-file", str(token_file)])
            self.assertTrue(verify["valid"])

            handover = run_cli(["--db-path", str(db), "handover", "--batch-id", "B-CLI"])
            self.assertEqual(handover["report"]["total_kilns"], 2)

            retry = run_cli(
                [
                    "--db-path", str(db), "retry", "--batch-id", "B-CLI",
                    "--kiln-id", "KILN-BEECH-DEGRADED",
                ]
            )
            r = retry["report"]
            self.assertEqual(r["total_kilns"], 2)
            self.assertEqual(r["reused_count"], 1)
            self.assertEqual(r["issued_count"], 1)


class TestScheduleHttpApi(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "http.sqlite3"
        self.srv = create_server(host="127.0.0.1", port=0, db_path=str(self.db_path))
        self.port = self.srv.server_address[1]
        self.thread = threading.Thread(target=self.srv.serve_forever, daemon=True)
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.port}"
        self.payload = json.loads(
            (PROJECT_ROOT / "sample_data" / "kiln_chamber_telemetry.json").read_text(encoding="utf-8")
        )

    def tearDown(self) -> None:
        self.srv.shutdown()
        self.srv.server_close()
        self._tmp.cleanup()

    def _call(self, method: str, path: str, body=None, headers=None):
        data = json.dumps(body).encode("utf-8") if body is not None else None
        req = urllib.request.Request(
            self.base + path,
            data=data,
            headers={"Content-Type": "application/json", **(headers or {})},
            method=method,
        )
        try:
            with urllib.request.urlopen(req, timeout=8) as resp:
                return resp.status, dict(resp.headers), json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            return exc.code, dict(exc.headers), json.loads(exc.read().decode("utf-8"))

    def test_issue_replay_report_verify_retry_roundtrip(self) -> None:
        status, _h, out = self._call(
            "POST",
            "/api/timber/schedule/issue",
            {**self.payload, "batch_id": "B-HTTP", "shift_id": "day"},
            {"Idempotency-Key": "HTTP-IDEM-1"},
        )
        self.assertEqual(status, 200)
        self.assertFalse(out["replayed"])
        report = out["report"]
        self.assertEqual(report["issued_count"], 2)
        token = report["credentials"][0]["token"]

        status, headers, replay = self._call(
            "POST",
            "/api/timber/schedule/issue",
            {**self.payload, "batch_id": "B-HTTP"},
            {"Idempotency-Key": "HTTP-IDEM-1"},
        )
        self.assertEqual(status, 200)
        self.assertTrue(replay["replayed"])
        self.assertEqual(headers.get("X-TKF-Replayed"), "1")

        status, _h, rep = self._call("GET", "/api/timber/schedule/report?batch_id=B-HTTP")
        self.assertEqual(status, 200)
        self.assertEqual(rep["report"]["manifest_hash"] and len(rep["report"]["manifest_hash"]), 64)

        status, _h, verified = self._call("POST", "/api/timber/schedule/verify", {"token": token})
        self.assertEqual(status, 200)
        self.assertTrue(verified["valid"])

        status, _h, bad = self._call("POST", "/api/timber/schedule/verify", {"token": token[:-4] + "zzzz"})
        self.assertEqual(status, 400)
        self.assertEqual(bad["error_code"], "E_SCHEDULE_CREDENTIAL_INVALID")

        status, _h, retry = self._call(
            "POST", "/api/timber/schedule/retry", {"batch_id": "B-HTTP", "kiln_ids": ["KILN-OAK-01"]}
        )
        self.assertEqual(status, 200)
        self.assertEqual(retry["report"]["total_kilns"], 2)

        status, _h, missing = self._call("GET", "/api/timber/schedule/report?batch_id=MISSING")
        self.assertEqual(status, 404)
        self.assertEqual(missing["error_code"], "E_SCHEDULE_BATCH_NOT_FOUND")

    def test_routes_catalog_includes_schedule_endpoints(self) -> None:
        status, _h, routes = self._call("GET", "/routes")
        self.assertEqual(status, 200)
        paths = {r["path"] for r in routes["routes"]}
        for expected in (
            "/api/timber/schedule/issue",
            "/api/timber/schedule/retry",
            "/api/timber/schedule/report",
            "/api/timber/schedule/verify",
        ):
            self.assertIn(expected, paths)


if __name__ == "__main__":
    unittest.main()
