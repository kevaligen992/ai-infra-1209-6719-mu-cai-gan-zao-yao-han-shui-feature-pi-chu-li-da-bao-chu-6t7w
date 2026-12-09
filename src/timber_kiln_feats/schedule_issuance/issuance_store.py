"""SQLite WAL ledger for schedule batches, credentials, decisions and quarantine.

The ledger shares the same database file as :class:`WoodWalStore` so contract
generations and issuance records live in one transactional boundary, while
keeping the new tables owned by the issuance subpackage.
"""

from __future__ import annotations

import json
import sqlite3
import threading
from pathlib import Path
from typing import Any

from timber_kiln_feats.core import WoodWalStore, utc_now_iso
from timber_kiln_feats.schedule_issuance.contracts import (
    BatchIssuanceReport,
    KilnIssuanceDecision,
    ScheduleCredential,
)


class ScheduleIssuanceStore:
    """Thread-safe SQLite persistence for the scheduling issuance ledger."""

    def __init__(self, db_path: str | Path | WoodWalStore) -> None:
        if isinstance(db_path, WoodWalStore):
            self.db_path = db_path.db_path
        else:
            self.db_path = Path(db_path)
        self._lock = threading.RLock()
        self._memory_conn: sqlite3.Connection | None = None
        if str(self.db_path) == ":memory:":
            self._memory_conn = sqlite3.connect(
                ":memory:", timeout=5.0, isolation_level=None, check_same_thread=False
            )
            self._memory_conn.row_factory = sqlite3.Row
            self._memory_conn.execute("PRAGMA busy_timeout=5000")
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        if self._memory_conn is not None:
            return self._memory_conn
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(self.db_path), timeout=5.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA busy_timeout=5000")
        return conn

    def _init_db(self) -> None:
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    conn.execute(
                        """
                        CREATE TABLE IF NOT EXISTS schedule_batches (
                            batch_id TEXT PRIMARY KEY,
                            shift_id TEXT NOT NULL DEFAULT '',
                            idempotency_key TEXT,
                            status TEXT NOT NULL,
                            total_kilns INTEGER NOT NULL DEFAULT 0,
                            issued_count INTEGER NOT NULL DEFAULT 0,
                            reused_count INTEGER NOT NULL DEFAULT 0,
                            quarantined_count INTEGER NOT NULL DEFAULT 0,
                            failed_count INTEGER NOT NULL DEFAULT 0,
                            rejected_count INTEGER NOT NULL DEFAULT 0,
                            manifest_hash TEXT NOT NULL DEFAULT '',
                            request_fingerprint TEXT NOT NULL DEFAULT '',
                            request_payload_json TEXT,
                            created_at_utc TEXT NOT NULL,
                            updated_at_utc TEXT NOT NULL,
                            UNIQUE(idempotency_key)
                        )
                        """
                    )
                    conn.execute(
                        """
                        CREATE TABLE IF NOT EXISTS schedule_credentials (
                            credential_id TEXT PRIMARY KEY,
                            batch_id TEXT NOT NULL,
                            kiln_id TEXT NOT NULL,
                            idempotency_key TEXT,
                            input_fingerprint TEXT NOT NULL,
                            feature_digest TEXT NOT NULL,
                            contract_version INTEGER NOT NULL,
                            config_hash TEXT NOT NULL,
                            schema_version INTEGER NOT NULL,
                            issuer TEXT NOT NULL,
                            issued_at_utc TEXT NOT NULL,
                            algorithm TEXT NOT NULL,
                            token TEXT NOT NULL,
                            signature TEXT NOT NULL,
                            claims_json TEXT NOT NULL,
                            created_at_utc TEXT NOT NULL,
                            UNIQUE(batch_id, kiln_id, input_fingerprint, contract_version, config_hash)
                        )
                        """
                    )
                    conn.execute(
                        "CREATE INDEX IF NOT EXISTS idx_sched_cred_batch ON schedule_credentials(batch_id)"
                    )
                    conn.execute(
                        """
                        CREATE TABLE IF NOT EXISTS schedule_kiln_ledger (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            batch_id TEXT NOT NULL,
                            kiln_id TEXT NOT NULL,
                            attempt_no INTEGER NOT NULL DEFAULT 1,
                            input_fingerprint TEXT NOT NULL DEFAULT '',
                            feature_digest TEXT NOT NULL DEFAULT '',
                            contract_version INTEGER NOT NULL DEFAULT 0,
                            config_hash TEXT NOT NULL DEFAULT '',
                            status TEXT NOT NULL,
                            reason_code TEXT NOT NULL DEFAULT '',
                            credential_id TEXT NOT NULL DEFAULT '',
                            detail_json TEXT NOT NULL DEFAULT '{}',
                            created_at_utc TEXT NOT NULL
                        )
                        """
                    )
                    conn.execute(
                        "CREATE INDEX IF NOT EXISTS idx_sched_ledger_batch ON schedule_kiln_ledger(batch_id, kiln_id)"
                    )
                    conn.execute(
                        """
                        CREATE TABLE IF NOT EXISTS schedule_quarantine (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            batch_id TEXT NOT NULL,
                            kiln_id TEXT NOT NULL,
                            input_fingerprint TEXT NOT NULL DEFAULT '',
                            feature_digest TEXT NOT NULL DEFAULT '',
                            contract_version INTEGER NOT NULL DEFAULT 0,
                            config_hash TEXT NOT NULL DEFAULT '',
                            reason_code TEXT NOT NULL,
                            detail_json TEXT NOT NULL DEFAULT '{}',
                            created_at_utc TEXT NOT NULL,
                            resolved_at_utc TEXT
                        )
                        """
                    )
                    conn.execute(
                        "CREATE INDEX IF NOT EXISTS idx_sched_quar_batch ON schedule_quarantine(batch_id)"
                    )
                    conn.execute("COMMIT")
                except Exception:
                    conn.execute("ROLLBACK")
                    raise

    # -- batches --------------------------------------------------------------
    def upsert_batch(self, report: BatchIssuanceReport, request_payload: dict[str, Any] | None = None) -> None:
        now = utc_now_iso()
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    existing = conn.execute(
                        "SELECT request_payload_json, created_at_utc FROM schedule_batches WHERE batch_id = ?",
                        (report.batch_id,),
                    ).fetchone()
                    if existing is None:
                        payload_json = json.dumps(request_payload, sort_keys=True, ensure_ascii=False) if request_payload is not None else None
                        created = now
                        conn.execute(
                            """
                            INSERT INTO schedule_batches
                            (batch_id, shift_id, idempotency_key, status, total_kilns, issued_count, reused_count,
                             quarantined_count, failed_count, rejected_count, manifest_hash, request_fingerprint,
                             request_payload_json, created_at_utc, updated_at_utc)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                report.batch_id,
                                report.shift_id or "",
                                report.idempotency_key,
                                report.status,
                                report.total_kilns,
                                report.issued_count,
                                report.reused_count,
                                report.quarantined_count,
                                report.failed_count,
                                report.rejected_count,
                                report.manifest_hash,
                                report.request_fingerprint,
                                payload_json,
                                created,
                                now,
                            ),
                        )
                    else:
                        payload_json = existing["request_payload_json"]
                        if request_payload is not None and not payload_json:
                            payload_json = json.dumps(request_payload, sort_keys=True, ensure_ascii=False)
                        conn.execute(
                            """
                            UPDATE schedule_batches SET
                                shift_id = ?, idempotency_key = COALESCE(?, idempotency_key), status = ?,
                                total_kilns = ?, issued_count = ?, reused_count = ?, quarantined_count = ?,
                                failed_count = ?, rejected_count = ?, manifest_hash = ?, request_fingerprint = ?,
                                request_payload_json = COALESCE(?, request_payload_json), updated_at_utc = ?
                            WHERE batch_id = ?
                            """,
                            (
                                report.shift_id or "",
                                report.idempotency_key,
                                report.status,
                                report.total_kilns,
                                report.issued_count,
                                report.reused_count,
                                report.quarantined_count,
                                report.failed_count,
                                report.rejected_count,
                                report.manifest_hash,
                                report.request_fingerprint,
                                payload_json,
                                now,
                                report.batch_id,
                            ),
                        )
                    conn.execute("COMMIT")
                except Exception:
                    conn.execute("ROLLBACK")
                    raise

    def get_batch(self, batch_id: str) -> dict[str, Any] | None:
        with self._lock:
            with self._connect() as conn:
                row = conn.execute(
                    "SELECT * FROM schedule_batches WHERE batch_id = ?", (batch_id,)
                ).fetchone()
                return dict(row) if row is not None else None

    def get_batch_by_idempotency_key(self, idempotency_key: str) -> dict[str, Any] | None:
        with self._lock:
            with self._connect() as conn:
                row = conn.execute(
                    "SELECT * FROM schedule_batches WHERE idempotency_key = ?", (idempotency_key,)
                ).fetchone()
                return dict(row) if row is not None else None

    def save_batch_request(self, batch_id: str, request_payload: dict[str, Any]) -> None:
        payload_json = json.dumps(request_payload, sort_keys=True, ensure_ascii=False)
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    conn.execute(
                        "UPDATE schedule_batches SET request_payload_json = ?, updated_at_utc = ? WHERE batch_id = ?",
                        (payload_json, utc_now_iso(), batch_id),
                    )
                    conn.execute("COMMIT")
                except Exception:
                    conn.execute("ROLLBACK")
                    raise

    def get_batch_request(self, batch_id: str) -> dict[str, Any] | None:
        row = self.get_batch(batch_id)
        if row is None or not row.get("request_payload_json"):
            return None
        return json.loads(row["request_payload_json"])

    # -- credentials -----------------------------------------------------------
    def find_credential_scope(
        self,
        batch_id: str,
        kiln_id: str,
        input_fingerprint: str,
        contract_version: int,
        config_hash: str,
    ) -> dict[str, Any] | None:
        with self._lock:
            with self._connect() as conn:
                row = conn.execute(
                    """
                    SELECT * FROM schedule_credentials
                    WHERE batch_id = ? AND kiln_id = ? AND input_fingerprint = ?
                      AND contract_version = ? AND config_hash = ?
                    """,
                    (batch_id, kiln_id, input_fingerprint, int(contract_version), config_hash),
                ).fetchone()
                return dict(row) if row is not None else None

    def insert_credential(self, credential: ScheduleCredential) -> bool:
        """Insert a credential; return False when the natural scope already exists."""
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    cur = conn.execute(
                        """
                        INSERT OR IGNORE INTO schedule_credentials
                        (credential_id, batch_id, kiln_id, idempotency_key, input_fingerprint, feature_digest,
                         contract_version, config_hash, schema_version, issuer, issued_at_utc, algorithm,
                         token, signature, claims_json, created_at_utc)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            credential.credential_id,
                            credential.batch_id,
                            credential.kiln_id,
                            credential.idempotency_key,
                            credential.input_fingerprint,
                            credential.feature_digest,
                            credential.contract_version,
                            credential.config_hash,
                            credential.schema_version,
                            credential.issuer,
                            credential.issued_at_utc,
                            credential.algorithm,
                            credential.token,
                            credential.signature,
                            json.dumps(credential.claims, sort_keys=True, ensure_ascii=False),
                            utc_now_iso(),
                        ),
                    )
                    inserted = cur.rowcount == 1
                    conn.execute("COMMIT")
                    return inserted
                except Exception:
                    conn.execute("ROLLBACK")
                    raise

    def list_credential_rows(self, batch_id: str) -> list[dict[str, Any]]:
        with self._lock:
            with self._connect() as conn:
                rows = conn.execute(
                    "SELECT * FROM schedule_credentials WHERE batch_id = ? ORDER BY rowid ASC",
                    (batch_id,),
                ).fetchall()
                return [dict(r) for r in rows]

    def get_credential_row(self, credential_id: str) -> dict[str, Any] | None:
        with self._lock:
            with self._connect() as conn:
                row = conn.execute(
                    "SELECT * FROM schedule_credentials WHERE credential_id = ?", (credential_id,)
                ).fetchone()
                return dict(row) if row is not None else None

    # -- decision ledger ------------------------------------------------------
    def next_attempt_no(self, batch_id: str, kiln_id: str) -> int:
        with self._lock:
            with self._connect() as conn:
                row = conn.execute(
                    "SELECT COUNT(*) AS n FROM schedule_kiln_ledger WHERE batch_id = ? AND kiln_id = ?",
                    (batch_id, kiln_id),
                ).fetchone()
                return int(row["n"]) + 1

    def append_ledger(
        self,
        *,
        batch_id: str,
        kiln_id: str,
        status: str,
        reason_code: str = "",
        credential_id: str = "",
        input_fingerprint: str = "",
        feature_digest: str = "",
        contract_version: int = 0,
        config_hash: str = "",
        attempt_no: int | None = None,
        detail: dict[str, Any] | None = None,
    ) -> int:
        if attempt_no is None:
            attempt_no = self.next_attempt_no(batch_id, kiln_id)
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    cur = conn.execute(
                        """
                        INSERT INTO schedule_kiln_ledger
                        (batch_id, kiln_id, attempt_no, input_fingerprint, feature_digest, contract_version,
                         config_hash, status, reason_code, credential_id, detail_json, created_at_utc)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            batch_id,
                            kiln_id,
                            int(attempt_no),
                            input_fingerprint,
                            feature_digest,
                            int(contract_version),
                            config_hash,
                            status,
                            reason_code,
                            credential_id,
                            json.dumps(detail or {}, sort_keys=True, ensure_ascii=False),
                            utc_now_iso(),
                        ),
                    )
                    row_id = int(cur.lastrowid)
                    conn.execute("COMMIT")
                    return row_id
                except Exception:
                    conn.execute("ROLLBACK")
                    raise

    def list_ledger_rows(self, batch_id: str) -> list[dict[str, Any]]:
        with self._lock:
            with self._connect() as conn:
                rows = conn.execute(
                    "SELECT * FROM schedule_kiln_ledger WHERE batch_id = ? ORDER BY id ASC",
                    (batch_id,),
                ).fetchall()
                out = []
                for r in rows:
                    item = dict(r)
                    item["detail"] = json.loads(item.pop("detail_json") or "{}")
                    out.append(item)
                return out

    # -- quarantine -----------------------------------------------------------
    def insert_quarantine(
        self,
        *,
        batch_id: str,
        kiln_id: str,
        reason_code: str,
        input_fingerprint: str = "",
        feature_digest: str = "",
        contract_version: int = 0,
        config_hash: str = "",
        detail: dict[str, Any] | None = None,
    ) -> int:
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    cur = conn.execute(
                        """
                        INSERT INTO schedule_quarantine
                        (batch_id, kiln_id, input_fingerprint, feature_digest, contract_version, config_hash,
                         reason_code, detail_json, created_at_utc)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            batch_id,
                            kiln_id,
                            input_fingerprint,
                            feature_digest,
                            int(contract_version),
                            config_hash,
                            reason_code,
                            json.dumps(detail or {}, sort_keys=True, ensure_ascii=False),
                            utc_now_iso(),
                        ),
                    )
                    row_id = int(cur.lastrowid)
                    conn.execute("COMMIT")
                    return row_id
                except Exception:
                    conn.execute("ROLLBACK")
                    raise

    def list_quarantine_rows(self, batch_id: str) -> list[dict[str, Any]]:
        with self._lock:
            with self._connect() as conn:
                rows = conn.execute(
                    "SELECT * FROM schedule_quarantine WHERE batch_id = ? ORDER BY id ASC",
                    (batch_id,),
                ).fetchall()
                out = []
                for r in rows:
                    item = dict(r)
                    item["detail"] = json.loads(item.pop("detail_json") or "{}")
                    out.append(item)
                return out

    def count_quarantine_by_config(self, config_hash: str) -> int:
        with self._lock:
            with self._connect() as conn:
                row = conn.execute(
                    "SELECT COUNT(*) AS n FROM schedule_quarantine WHERE config_hash = ?",
                    (config_hash,),
                ).fetchone()
                return int(row["n"])

    # -- row mapping ----------------------------------------------------------
    @staticmethod
    def credential_from_row(row: dict[str, Any]) -> ScheduleCredential:
        claims = json.loads(row["claims_json"])
        return ScheduleCredential(
            credential_id=row["credential_id"],
            batch_id=row["batch_id"],
            kiln_id=row["kiln_id"],
            idempotency_key=row["idempotency_key"],
            input_fingerprint=row["input_fingerprint"],
            feature_digest=row["feature_digest"],
            contract_version=int(row["contract_version"]),
            config_hash=row["config_hash"],
            schema_version=int(row["schema_version"]),
            issuer=row["issuer"],
            issued_at_utc=row["issued_at_utc"],
            algorithm=row["algorithm"],
            token=row["token"],
            signature=row["signature"],
            claims=claims,
        )

    def latest_decisions(self, batch_id: str) -> dict[str, dict[str, Any]]:
        """Latest ledger row per kiln for handover reconstruction."""
        latest: dict[str, dict[str, Any]] = {}
        for row in self.list_ledger_rows(batch_id):
            latest[row["kiln_id"]] = row
        return latest
