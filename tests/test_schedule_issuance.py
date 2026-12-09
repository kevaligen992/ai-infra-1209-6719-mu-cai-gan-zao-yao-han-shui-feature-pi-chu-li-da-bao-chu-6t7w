"""Tests for schedule credential signing, retry idempotency and generation fencing."""

from __future__ import annotations

import copy
import json
from pathlib import Path
import tempfile
import threading
import unittest

from timber_kiln_feats.cli import TimberKilnEngine
from timber_kiln_feats.schedule_issuance import (
    CredentialSigner,
    CredentialVerificationError,
    ScheduleIssuanceService,
    ScheduleIssuanceStore,
    STATUS_ISSUED,
    STATUS_REUSED,
    STATUS_STALE,
    report_to_dict,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def load_payload(name: str) -> dict:
    import json

    return json.loads((PROJECT_ROOT / "sample_data" / name).read_text(encoding="utf-8"))


class TestCredentialSigner(unittest.TestCase):
    def setUp(self) -> None:
        self.signer = CredentialSigner(signing_key="unit-test-secret")

    def _kwargs(self, **over) -> dict:
        base = dict(
            batch_id="B1",
            kiln_id="K1",
            input_fingerprint="fp-input",
            feature_digest="fd-feat",
            contract_version=1,
            config_hash="hash-a",
            schema_version=2,
        )
        base.update(over)
        return base

    def test_credential_id_is_deterministic_and_token_verifies(self) -> None:
        c1 = self.signer.issue(**self._kwargs(), issued_at_utc="2026-12-09T08:00:00Z")
        c2 = self.signer.issue(**self._kwargs(), issued_at_utc="2026-12-09T09:00:00Z")
        # Timestamp does not participate in the stable voucher identity.
        self.assertEqual(c1.credential_id, c2.credential_id)
        self.assertEqual(c1.credential_id.startswith("TKF-CRED-"), True)
        self.assertEqual(len(c1.credential_id), len("TKF-CRED-") + 24)
        claims = self.signer.verify_token(c1.token)
        self.assertEqual(claims["credential_id"], c1.credential_id)
        self.assertEqual(claims["config_hash"], "hash-a")
        self.assertTrue(self.signer.verify_credential(c1))

    def test_tampered_token_and_wrong_key_rejected(self) -> None:
        cred = self.signer.issue(**self._kwargs())
        with self.assertRaises(CredentialVerificationError):
            self.signer.verify_token(cred.token[:-2] + "AA")
        other = CredentialSigner(signing_key="different-secret")
        with self.assertRaises(CredentialVerificationError):
            other.verify_token(cred.token)

    def test_scope_change_changes_credential_id(self) -> None:
        c1 = self.signer.issue(**self._kwargs())
        c2 = self.signer.issue(**self._kwargs(config_hash="hash-b", contract_version=2))
        self.assertNotEqual(c1.credential_id, c2.credential_id)


class TestIssuanceIdempotency(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = Path(self._tmp.name) / "issuance.sqlite3"
        self.store = ScheduleIssuanceStore(self.db)
        self.svc = ScheduleIssuanceService(
            store=self.store, signer=CredentialSigner(signing_key="test-key")
        )
        self.engine = TimberKilnEngine(db_path=self.db, signing_key="engine-test-key")
        # Share the same ledger DB but keep the engine's own service; wire a
        # fresh service over the same file for direct low-level checks.
        self.payload = load_payload("probe_dropout_scenarios.json")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_same_prepared_batch_issued_twice_reuses_vouchers(self) -> None:
        prepared = self.engine.prepare_schedule_batch(
            self.payload, batch_id="B-IDEM", idempotency_key="K-IDEM"
        )
        r1 = self.engine.issue_prepared(prepared)
        self.assertEqual(r1.issued_count, 2)
        ids_1 = [c.credential_id for c in r1.credentials]

        # Simulate a timeout: the same prepared result set is submitted again.
        r2 = self.engine.issue_prepared(prepared)
        self.assertEqual(r2.issued_count, 0)
        self.assertEqual(r2.reused_count, 2)
        ids_2 = [c.credential_id for c in r2.credentials]
        self.assertEqual(sorted(ids_1), sorted(ids_2))
        rows = self.engine.issuance.store.list_credential_rows("B-IDEM")
        self.assertEqual(len(rows), 2)

    def test_idempotency_key_replay_returns_same_report(self) -> None:
        r1 = self.engine.issue_schedule_batch(
            self.payload, batch_id="B-KEY", idempotency_key="CLIENT-KEY-1"
        )
        self.assertFalse(r1.replayed)
        r2 = self.engine.issue_schedule_batch(
            copy.deepcopy(self.payload), batch_id="B-KEY", idempotency_key="CLIENT-KEY-1"
        )
        self.assertTrue(r2.replayed)
        self.assertEqual(
            [c.credential_id for c in r1.credentials],
            [c.credential_id for c in r2.credentials],
        )
        self.assertEqual(
            len(self.engine.issuance.store.list_credential_rows("B-KEY")), 2
        )

    def test_concurrent_issue_same_scope_single_credential(self) -> None:
        prepared = self.engine.prepare_schedule_batch(self.payload, batch_id="B-RACE")
        errors: list[Exception] = []

        def worker() -> None:
            try:
                self.engine.issue_prepared(prepared)
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        rows = self.engine.issuance.store.list_credential_rows("B-RACE")
        self.assertEqual(len(rows), 2)


class TestGenerationFenceAndHandover(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = Path(self._tmp.name) / "fence.sqlite3"
        self.engine = TimberKilnEngine(db_path=self.db, signing_key="fence-key")
        self.payload = load_payload("kiln_chamber_telemetry.json")
        self.active0 = self.engine.vault.get_active_contract()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_upgrade_then_rollback_quarantines_invalidated_features(self) -> None:
        up = self.engine.vault.upgrade(
            expected_version=self.active0.version,
            target_schema_version=3,
            operator="release",
            reason="v3",
        )
        prepared_v3 = self.engine.prepare_schedule_batch(self.payload, batch_id="B-ROLLBACK")
        self.assertTrue(all(r.config_hash == up.new_config_hash for r in prepared_v3.results))

        rb = self.engine.vault.rollback(
            expected_version=up.new_version,
            target_schema_version=2,
            operator="rollback",
            reason="revert",
        )
        self.assertNotEqual(up.new_config_hash, rb.new_config_hash)

        report = self.engine.issue_prepared(prepared_v3)
        self.assertEqual(report.quarantined_count, len(prepared_v3.results))
        self.assertEqual(report.issued_count, 0)
        self.assertEqual(report.credentials, ())
        for decision in report.decisions:
            self.assertEqual(decision.status, STATUS_STALE)
            self.assertEqual(decision.reason_code, "E_STALE_CONFIG_GENERATION")
            self.assertIsNone(decision.credential)

        # Invalidated moisture features never reach the official archive log.
        h3_rows = self.engine.store.query_archive_records(
            config_hash=up.new_config_hash, limit=1000
        )
        self.assertEqual(h3_rows, [])
        self.assertEqual(
            self.engine.issuance.store.count_quarantine_by_config(up.new_config_hash),
            len(prepared_v3.results),
        )

        # Partial retry under the restored stable generation signs every kiln.
        recovered = self.engine.retry_schedule_batch("B-ROLLBACK")
        self.assertEqual(recovered.quarantined_count, 0)
        self.assertEqual(recovered.issued_count + recovered.reused_count, len(self.payload["kilns"]))
        self.assertTrue(all(c.config_hash == rb.new_config_hash for c in recovered.credentials))
        h2_rows = self.engine.store.query_archive_records(
            config_hash=rb.new_config_hash, limit=1000
        )
        archived_kilns = {row["kiln_id"] for row in h2_rows}
        for kiln in self.payload["kilns"]:
            self.assertIn(kiln["kiln_id"], archived_kilns)

    def test_mixed_generation_batch_signs_only_current_results(self) -> None:
        up = self.engine.vault.upgrade(expected_version=1, target_schema_version=3)
        prepared = self.engine.prepare_schedule_batch(self.payload, batch_id="B-MIXED")
        self.engine.vault.rollback(expected_version=up.new_version, target_schema_version=2)
        active = self.engine.vault.get_active_contract()

        import dataclasses

        stale = dataclasses.replace(prepared.results[0], kiln_id="K-STALE")
        current = dataclasses.replace(
            prepared.results[1],
            kiln_id="K-CURRENT",
            contract_version=active.version,
            config_hash=active.config_hash,
            schema_version=active.schema_version,
        )
        report = self.engine.issuance.issue_results(
            batch_id="B-MIXED", results=[current, stale]
        )
        self.assertEqual(report.issued_count, 1)
        self.assertEqual(report.quarantined_count, 1)
        self.assertEqual({c.kiln_id for c in report.credentials}, {"K-CURRENT"})
        stale_archive = [
            row
            for row in self.engine.store.query_archive_records(
                config_hash=up.new_config_hash, limit=1000
            )
            if row["kiln_id"] == "K-STALE"
        ]
        self.assertEqual(stale_archive, [])

    def test_handover_report_and_credentials_export(self) -> None:
        report = self.engine.issue_schedule_batch(
            self.payload, batch_id="B-HANDOVER", idempotency_key="KEY-H"
        )
        self.assertEqual(report.status, "COMPLETED")
        self.assertEqual(len(report.credentials), len(self.payload["kilns"]))
        self.assertEqual(len(report.manifest_hash), 64)

        handover = self.engine.issuance.build_handover_report("B-HANDOVER")
        self.assertEqual(handover.total_kilns, len(self.payload["kilns"]))
        self.assertEqual(handover.issued_count, len(self.payload["kilns"]))

        export_path = Path(self._tmp.name) / "credentials_B-HANDOVER.json"
        outcome = self.engine.issuance.export_credentials("B-HANDOVER", export_path)
        self.assertTrue(outcome["ok"])
        self.assertTrue(export_path.is_file())
        exported = json.loads(export_path.read_text(encoding="utf-8"))
        self.assertEqual(len(exported["credentials"]), len(self.payload["kilns"]))
        self.assertTrue(all("token" in c and "signature" in c for c in exported["credentials"]))

        # Serialization is JSON-safe for the HTTP layer (tuples become arrays).
        serialized = report_to_dict(handover)
        self.assertIsInstance(serialized["decisions"], (list, tuple))
        json.dumps(serialized, ensure_ascii=False)
        self.assertEqual(serialized["credentials"][0]["algorithm"], "HMAC-SHA256")

    def test_unknown_batch_handover_raises_404(self) -> None:
        from timber_kiln_feats.schedule_issuance import ScheduleBatchNotFoundError

        with self.assertRaises(ScheduleBatchNotFoundError) as ctx:
            self.engine.issuance.build_handover_report("DOES-NOT-EXIST")
        self.assertEqual(ctx.exception.http_status, 404)
        self.assertEqual(ctx.exception.error_code, "E_SCHEDULE_BATCH_NOT_FOUND")


class TestIssuanceParityWithSingleRun(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.engine = TimberKilnEngine(
            db_path=Path(self._tmp.name) / "parity.sqlite3", signing_key="parity-key"
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_issuance_summary_matches_assemble_and_is_permutation_invariant(self) -> None:
        payload = load_payload("probe_dropout_scenarios.json")
        legacy = self.engine.assemble_features(payload)
        legacy_by_id = {f["kiln_id"]: f for f in legacy["frames"]}

        prepared = self.engine.prepare_schedule_batch(payload, batch_id="B-PARITY")
        self.assertEqual(len(prepared.results), len(payload["kilns"]))
        for result in prepared.results:
            legacy_frame = legacy_by_id[result.kiln_id]
            self.assertEqual(
                result.frame_summary["valid_mask"], legacy_frame["valid_mask"]
            )
            for name, value in legacy_frame["pooled_mean"].items():
                self.assertAlmostEqual(
                    result.frame_summary["pooled_mean"][name], value, places=12
                )
            for name, value in legacy_frame["pooled_max"].items():
                self.assertAlmostEqual(
                    result.frame_summary["pooled_max"][name], value, places=12
                )

        # Shuffle kiln order and add an extra empty-slot kiln: per-kiln results
        # must remain identical.
        shuffled = copy.deepcopy(payload)
        shuffled["kilns"] = list(reversed(shuffled["kilns"]))
        shuffled["kilns"].append(
            {
                "kiln_id": "KILN-EMPTY-EXTRA",
                "species": "asian_ash",
                "schedule_ts": "2026-12-06T09:00:00Z",
                "lookback_sec": 3600,
                "target_schema_version": 3,
                "zones": [],
            }
        )
        prepared_shuffled = self.engine.prepare_schedule_batch(
            shuffled, batch_id="B-PARITY-SHUFFLED"
        )
        by_id = {r.kiln_id: r for r in prepared_shuffled.results}
        for original in prepared.results:
            other = by_id[original.kiln_id]
            self.assertEqual(other.feature_digest, original.feature_digest)
            self.assertEqual(
                other.frame_summary["pooled_mean"], original.frame_summary["pooled_mean"]
            )
        empty_result = by_id["KILN-EMPTY-EXTRA"]
        self.assertEqual(empty_result.frame_summary["status_code"], "EMPTY_ZONE_FRAME")
        self.assertTrue(all(v == 0.0 for v in empty_result.frame_summary["pooled_mean"].values()))


if __name__ == "__main__":
    unittest.main()
