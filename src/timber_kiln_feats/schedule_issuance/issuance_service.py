"""Schedule issuance service: generation fence, idempotent signing, handover.

Workflow
--------
1. A batch is computed by the feature pipeline and each
   :class:`KilnFeatureResult` is bound to the contract revision/config hash
   active at computation time (``prepare``).
2. :meth:`issue_prepared` re-reads the *current* contract generation and
   fences every result:
   - current ``config_hash`` + schema -> sign a deterministic credential and
     write exactly one official archive row per new credential;
   - superseded generation (e.g. upgraded then rolled back) -> quarantine,
     no credential, no official log row;
   - an existing voucher for the same natural scope is reused on retry and no
     second credential or archive row is created.
3. :meth:`build_handover_report` reconstructs the per-kiln signing decisions
   and retained vouchers for shift handover / reconciliation, allowing only
   the missing/stale kilns to be recomputed in a partial retry.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Callable, Sequence

from timber_kiln_feats.core import (
    KilnDomainError,
    atomic_write_json,
    utc_now_iso,
)
from timber_kiln_feats.schedule_issuance.coding import canonical_json, sha256_hex
from timber_kiln_feats.schedule_issuance.contracts import (
    BATCH_COMPLETED,
    BATCH_PARTIAL,
    BATCH_PROCESSING,
    DEFAULT_ISSUER,
    REASON_BATCH_NOT_FOUND,
    REASON_GENERATION_MISMATCH,
    REASON_KILN_COMPUTE_FAILED,
    REASON_STALE_CONFIG_GENERATION,
    STATUS_FAILED,
    STATUS_ISSUED,
    STATUS_QUARANTINED,
    STATUS_REUSED,
    STATUS_STALE,
    BatchIssuanceReport,
    KilnFailureInfo,
    KilnIssuanceDecision,
    KilnFeatureResult,
    PreparedScheduleBatch,
    ScheduleCredential,
)
from timber_kiln_feats.schedule_issuance.credential_signer import CredentialSigner
from timber_kiln_feats.schedule_issuance.issuance_store import ScheduleIssuanceStore

ActiveContractProvider = Callable[[], Any]
ArchiveSink = Any  # TimberFeatLogService (duck-typed build_entry/record)


class ScheduleBatchNotFoundError(KilnDomainError):
    def __init__(self, batch_id: str) -> None:
        super().__init__(
            error_code=REASON_BATCH_NOT_FOUND,
            message=f"Schedule batch '{batch_id}' was not found in the issuance ledger",
            http_status=404,
            detail={"batch_id": batch_id},
        )


class ScheduleIssuanceService:
    """Gate computed kiln results by contract generation and retain vouchers."""

    def __init__(
        self,
        *,
        db_path: str | Path | ScheduleIssuanceStore | None = None,
        store: ScheduleIssuanceStore | None = None,
        signer: CredentialSigner | None = None,
        signing_key: str | bytes | None = None,
        issuer: str = DEFAULT_ISSUER,
        active_contract_provider: ActiveContractProvider | None = None,
        archive_sink: ArchiveSink = None,
    ) -> None:
        if store is not None:
            self.store = store
        elif isinstance(db_path, ScheduleIssuanceStore):
            self.store = db_path
        else:
            key_path = None
            if db_path is not None:
                key_path = Path(db_path).parent / ".tkf_signing_key"
            self.store = ScheduleIssuanceStore(db_path or ":memory:")
            if signer is None and signing_key is None and key_path is not None:
                signer = CredentialSigner(issuer=issuer, key_path=key_path)
        self.signer = signer or CredentialSigner(signing_key=signing_key, issuer=issuer)
        self._active_contract_provider = active_contract_provider
        self._archive_sink = archive_sink

    def bind_active_contract_provider(self, provider: ActiveContractProvider) -> None:
        self._active_contract_provider = provider

    def bind_archive_sink(self, sink: ArchiveSink) -> None:
        self._archive_sink = sink

    # -- generation fence -----------------------------------------------------
    def _current_generation(self) -> tuple[int, str, int] | None:
        if self._active_contract_provider is None:
            return None
        active = self._active_contract_provider()
        return int(active.version), str(active.config_hash), int(active.schema_version)

    @staticmethod
    def fence_result(
        result: KilnFeatureResult,
        current: tuple[int, str, int] | None,
    ) -> tuple[str, str | None, dict[str, Any]]:
        """Return (decision_status, reason_code, detail) for one result."""
        detail: dict[str, Any] = {
            "bound_contract_version": result.contract_version,
            "bound_config_hash": result.config_hash,
            "bound_schema_version": result.schema_version,
        }
        if current is None:
            # No contract source wired (standalone ledger usage): content-bound
            # results are accepted; lineage is still retained on the voucher.
            return STATUS_ISSUED, None, detail
        current_rev, current_hash, current_schema = current
        detail["current_contract_version"] = current_rev
        detail["current_config_hash"] = current_hash
        detail["current_schema_version"] = current_schema
        if result.config_hash != current_hash:
            return (
                STATUS_STALE,
                REASON_STALE_CONFIG_GENERATION,
                {**detail, "invalidated_parameter": "config_hash"},
            )
        if int(result.schema_version) != current_schema:
            return (
                STATUS_STALE,
                REASON_GENERATION_MISMATCH,
                {**detail, "invalidated_parameter": "schema_version"},
            )
        if int(result.contract_version) != current_rev:
            # Same canonical parameter content (e.g. rollback restored the
            # stable hash) but a newer monotonic revision: still signable on
            # content, with the revision realignment recorded for audit.
            detail["revision_realigned"] = True
        return STATUS_ISSUED, None, detail

    # -- issuance -------------------------------------------------------------
    def issue_prepared(
        self,
        prepared: PreparedScheduleBatch,
        *,
        operator: str = "schedule_operator",
        failures: Sequence[KilnFailureInfo] = (),
    ) -> BatchIssuanceReport:
        """Fence and sign a prepared batch; idempotent under retries."""
        return self.issue_results(
            batch_id=prepared.batch_id,
            results=prepared.results,
            idempotency_key=prepared.idempotency_key,
            shift_id=prepared.shift_id,
            request_payload=prepared.request_payload,
            request_fingerprint=prepared.request_fingerprint,
            failures=failures,
            operator=operator,
        )

    def issue_results(
        self,
        *,
        batch_id: str,
        results: Sequence[KilnFeatureResult],
        idempotency_key: str | None = None,
        shift_id: str | None = None,
        request_payload: dict[str, Any] | None = None,
        request_fingerprint: str = "",
        failures: Sequence[KilnFailureInfo] = (),
        operator: str = "schedule_operator",
    ) -> BatchIssuanceReport:
        batch_id = str(batch_id).strip()
        if not batch_id:
            raise KilnDomainError(
                error_code="E_EMPTY_BATCH_ID",
                message="Schedule batch_id cannot be empty",
                http_status=400,
            )
        key = idempotency_key.strip() if isinstance(idempotency_key, str) and idempotency_key.strip() else None
        shift = shift_id.strip() if isinstance(shift_id, str) and shift_id.strip() else None
        current = self._current_generation()

        decisions: list[KilnIssuanceDecision] = []
        credentials_out: list[ScheduleCredential] = []
        issued = reused = quarantined = failed = rejected = 0

        # Mark batch processing (upsert a processing row so crashes are visible).
        processing = BatchIssuanceReport(
            batch_id=batch_id,
            shift_id=shift,
            idempotency_key=key,
            status=BATCH_PROCESSING,
            total_kilns=len(results) + len(failures),
            issued_count=0,
            reused_count=0,
            quarantined_count=0,
            failed_count=0,
            rejected_count=0,
            decisions=(),
            credentials=(),
            manifest_hash="",
            request_fingerprint=request_fingerprint,
            created_at_utc=utc_now_iso(),
            updated_at_utc=utc_now_iso(),
        )
        self.store.upsert_batch(processing, request_payload=request_payload)

        for result in results:
            status, reason, fence_detail = self.fence_result(result, current)
            attempt_no = self.store.next_attempt_no(batch_id, result.kiln_id)

            if status == STATUS_STALE:
                quarantined += 1
                qid = self.store.insert_quarantine(
                    batch_id=batch_id,
                    kiln_id=result.kiln_id,
                    reason_code=reason or REASON_STALE_CONFIG_GENERATION,
                    input_fingerprint=result.input_fingerprint,
                    feature_digest=result.feature_digest,
                    contract_version=result.contract_version,
                    config_hash=result.config_hash,
                    detail=fence_detail,
                )
                self.store.append_ledger(
                    batch_id=batch_id,
                    kiln_id=result.kiln_id,
                    status=STATUS_STALE,
                    reason_code=reason or REASON_STALE_CONFIG_GENERATION,
                    input_fingerprint=result.input_fingerprint,
                    feature_digest=result.feature_digest,
                    contract_version=result.contract_version,
                    config_hash=result.config_hash,
                    attempt_no=attempt_no,
                    detail={**fence_detail, "quarantine_row_id": qid},
                )
                decisions.append(
                    KilnIssuanceDecision(
                        kiln_id=result.kiln_id,
                        status=STATUS_STALE,
                        reason_code=reason,
                        credential=None,
                        attempts=attempt_no,
                        detail={**fence_detail, "quarantine_row_id": qid, "recompute_required": True},
                    )
                )
                continue

            existing_row = self.store.find_credential_scope(
                batch_id,
                result.kiln_id,
                result.input_fingerprint,
                result.contract_version,
                result.config_hash,
            )
            if existing_row is not None:
                credential = self.store.credential_from_row(existing_row)
                reused += 1
                self.store.append_ledger(
                    batch_id=batch_id,
                    kiln_id=result.kiln_id,
                    status=STATUS_REUSED,
                    credential_id=credential.credential_id,
                    input_fingerprint=result.input_fingerprint,
                    feature_digest=result.feature_digest,
                    contract_version=result.contract_version,
                    config_hash=result.config_hash,
                    attempt_no=attempt_no,
                    detail={"operator": operator, "retry": True},
                )
                decisions.append(
                    KilnIssuanceDecision(
                        kiln_id=result.kiln_id,
                        status=STATUS_REUSED,
                        reason_code=None,
                        credential=credential,
                        attempts=attempt_no,
                        detail={"operator": operator, **fence_detail},
                    )
                )
                credentials_out.append(credential)
                continue

            credential = self.signer.issue(
                batch_id=batch_id,
                kiln_id=result.kiln_id,
                input_fingerprint=result.input_fingerprint,
                feature_digest=result.feature_digest,
                contract_version=result.contract_version,
                config_hash=result.config_hash,
                schema_version=result.schema_version,
                idempotency_key=key,
            )
            inserted = self.store.insert_credential(credential)
            archive_record_id: int | None = None
            if not inserted:
                row = self.store.find_credential_scope(
                    batch_id,
                    result.kiln_id,
                    result.input_fingerprint,
                    result.contract_version,
                    result.config_hash,
                )
                assert row is not None
                credential = self.store.credential_from_row(row)
                reused += 1
                decision_status = STATUS_REUSED
            else:
                issued += 1
                decision_status = STATUS_ISSUED
                archive_record_id = self._write_official_archive(result, operator)

            self.store.append_ledger(
                batch_id=batch_id,
                kiln_id=result.kiln_id,
                status=decision_status,
                credential_id=credential.credential_id,
                input_fingerprint=result.input_fingerprint,
                feature_digest=result.feature_digest,
                contract_version=result.contract_version,
                config_hash=result.config_hash,
                attempt_no=attempt_no,
                detail={
                    "operator": operator,
                    "archive_record_id": archive_record_id,
                    **fence_detail,
                },
            )
            decisions.append(
                KilnIssuanceDecision(
                    kiln_id=result.kiln_id,
                    status=decision_status,
                    reason_code=None,
                    credential=credential,
                    attempts=attempt_no,
                    detail={"operator": operator, "archive_record_id": archive_record_id, **fence_detail},
                )
            )
            credentials_out.append(credential)

        for failure in failures:
            failed += 1
            attempt_no = self.store.next_attempt_no(batch_id, failure.kiln_id)
            self.store.append_ledger(
                batch_id=batch_id,
                kiln_id=failure.kiln_id,
                status=STATUS_FAILED,
                reason_code=failure.reason_code or REASON_KILN_COMPUTE_FAILED,
                input_fingerprint=failure.input_fingerprint or "",
                attempt_no=attempt_no,
                detail={"message": failure.message, "retryable": True},
            )
            decisions.append(
                KilnIssuanceDecision(
                    kiln_id=failure.kiln_id,
                    status=STATUS_FAILED,
                    reason_code=failure.reason_code or REASON_KILN_COMPUTE_FAILED,
                    credential=None,
                    attempts=attempt_no,
                    detail={"message": failure.message, "retryable": True},
                )
            )

        status = BATCH_PARTIAL if failed or rejected else BATCH_COMPLETED
        manifest_hash = self._build_manifest_hash(batch_id, key, decisions, credentials_out)
        report = BatchIssuanceReport(
            batch_id=batch_id,
            shift_id=shift,
            idempotency_key=key,
            status=status,
            total_kilns=len(results) + len(failures),
            issued_count=issued,
            reused_count=reused,
            quarantined_count=quarantined,
            failed_count=failed,
            rejected_count=rejected,
            decisions=tuple(decisions),
            credentials=tuple(credentials_out),
            manifest_hash=manifest_hash,
            request_fingerprint=request_fingerprint,
            created_at_utc=processing.created_at_utc,
            updated_at_utc=utc_now_iso(),
        )
        self.store.upsert_batch(report, request_payload=request_payload)
        return report

    def _write_official_archive(self, result: KilnFeatureResult, operator: str) -> int | None:
        """Write the one official audit row for a freshly issued result."""
        if self._archive_sink is None:
            return None
        entry = self._archive_sink.build_entry(
            kiln_id=result.kiln_id,
            species=result.species,
            schedule_ts_utc=result.schedule_ts,
            contract_version=result.contract_version,
            schema_version=result.schema_version,
            config_hash=result.config_hash,
            leakage_blocked_count=result.leakage_blocked_count,
            ood_reject_count=result.ood_reject_count,
            fallback_counts=dict(result.fallback_counts),
            frame_summary={
                **result.frame_summary,
                "credential_id": None,  # filled by caller via ledger detail if needed
                "issuance_operator": operator,
            },
        )
        return int(self._archive_sink.record(entry))

    @staticmethod
    def _build_manifest_hash(
        batch_id: str,
        idempotency_key: str | None,
        decisions: Sequence[KilnIssuanceDecision],
        credentials: Sequence[ScheduleCredential],
    ) -> str:
        manifest = {
            "batch_id": batch_id,
            "idempotency_key": idempotency_key,
            "decisions": [
                {
                    "kiln_id": d.kiln_id,
                    "status": d.status,
                    "reason_code": d.reason_code,
                    "credential_id": d.credential.credential_id if d.credential else None,
                    "feature_digest": (
                        d.credential.feature_digest if d.credential else d.detail.get("feature_digest")
                    ),
                    "config_hash": d.credential.config_hash if d.credential else d.detail.get("bound_config_hash"),
                }
                for d in decisions
            ],
            "credential_ids": sorted(c.credential_id for c in credentials),
        }
        return sha256_hex(canonical_json(manifest))

    # -- handover reconstruction / replay -------------------------------------
    def build_handover_report(self, batch_id: str, *, replayed: bool = False) -> BatchIssuanceReport:
        row = self.store.get_batch(batch_id)
        if row is None:
            raise ScheduleBatchNotFoundError(batch_id)
        credential_rows = self.store.list_credential_rows(batch_id)
        credentials = tuple(self.store.credential_from_row(r) for r in credential_rows)
        cred_by_kiln: dict[str, ScheduleCredential] = {c.kiln_id: c for c in credentials}
        latest = self.store.latest_decisions(batch_id)

        decisions: list[KilnIssuanceDecision] = []
        issued = reused = quarantined = failed = rejected = 0
        for kiln_id, ledger_row in latest.items():
            status = ledger_row["status"]
            cred = cred_by_kiln.get(kiln_id)
            detail = dict(ledger_row.get("detail") or {})
            attempts = int(ledger_row["attempt_no"])
            if status == STATUS_ISSUED:
                issued += 1
            elif status == STATUS_REUSED:
                reused += 1
            elif status == STATUS_STALE or status == STATUS_QUARANTINED:
                quarantined += 1
            elif status == STATUS_FAILED:
                failed += 1
            elif status == "REJECTED":
                rejected += 1
            decisions.append(
                KilnIssuanceDecision(
                    kiln_id=kiln_id,
                    status=status,
                    reason_code=ledger_row.get("reason_code") or None,
                    credential=cred,
                    attempts=attempts,
                    detail=detail,
                )
            )
        # Order decisions by first ledger appearance (kiln processing order).
        order_seen: list[str] = []
        for lr in self.store.list_ledger_rows(batch_id):
            if lr["kiln_id"] not in order_seen:
                order_seen.append(lr["kiln_id"])
        decisions.sort(key=lambda d: order_seen.index(d.kiln_id) if d.kiln_id in order_seen else 1 << 30)

        # The handover manifest is reconstructed from the append-only ledger so
        # that a later partial retry of one kiln never shrinks the whole-batch
        # reconciliation totals.
        handover_status = BATCH_COMPLETED
        if failed or quarantined or rejected:
            handover_status = BATCH_PARTIAL

        return BatchIssuanceReport(
            batch_id=batch_id,
            shift_id=row.get("shift_id") or None,
            idempotency_key=row.get("idempotency_key"),
            status=handover_status,
            total_kilns=len(latest),
            issued_count=issued,
            reused_count=reused,
            quarantined_count=quarantined,
            failed_count=failed,
            rejected_count=rejected,
            decisions=tuple(decisions),
            credentials=credentials,
            manifest_hash=row.get("manifest_hash", ""),
            request_fingerprint=row.get("request_fingerprint", ""),
            created_at_utc=row.get("created_at_utc", ""),
            updated_at_utc=row.get("updated_at_utc", ""),
            replayed=replayed,
        )

    def replay_by_idempotency_key(self, idempotency_key: str) -> BatchIssuanceReport | None:
        row = self.store.get_batch_by_idempotency_key(idempotency_key)
        if row is None:
            return None
        return self.build_handover_report(row["batch_id"], replayed=True)

    # -- verification / export ------------------------------------------------
    def verify_token(self, token: str) -> dict[str, Any]:
        return self.signer.verify_token(token)

    def export_credentials(
        self,
        batch_id: str,
        export_path: str | Path,
        *,
        config_hash: str = "",
    ) -> dict[str, Any]:
        report = self.build_handover_report(batch_id)
        from dataclasses import asdict

        payload = {
            "document": "timber_kiln_schedule_credentials",
            "batch_id": report.batch_id,
            "shift_id": report.shift_id,
            "manifest_hash": report.manifest_hash,
            "status": report.status,
            "counts": report.counts(),
            "exported_at_utc": utc_now_iso(),
            "credentials": [asdict(c) for c in report.credentials],
            "decisions": [
                {
                    "kiln_id": d.kiln_id,
                    "status": d.status,
                    "reason_code": d.reason_code,
                    "credential_id": d.credential.credential_id if d.credential else None,
                    "attempts": d.attempts,
                }
                for d in report.decisions
            ],
        }
        outcome = atomic_write_json(export_path, payload, config_hash=config_hash or report.manifest_hash)
        return {
            "ok": outcome.ok,
            "target_path": outcome.target_path,
            "written_path": outcome.written_path,
            "fallback_used": outcome.fallback_used,
            "error_code": outcome.error_code,
            "byte_count": outcome.byte_count,
            "credential_count": len(report.credentials),
            "manifest_hash": report.manifest_hash,
        }
