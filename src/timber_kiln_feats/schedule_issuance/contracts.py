"""Contracts for shift-batch scheduling result gating and credential issuance.

The issuance layer sits between the feature pipeline and the scheduling
consumer.  Every per-kiln result is bound to the contract generation
(monotonic ``contract_version`` revision + content ``config_hash``) that
produced its moisture features.  At signing time the generation is re-checked
against the active contract: results computed from superseded parameters
(e.g. an upgrade that was later rolled back) are quarantined and never receive
a scheduling credential or an official archive row.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Sequence

# --- Per-kiln issuance decision statuses -------------------------------------
STATUS_ISSUED = "ISSUED"                       # new credential minted
STATUS_REUSED = "REUSED"                       # existing voucher reused (retry)
STATUS_STALE = "STALE_CONFIG_GENERATION"       # bound params no longer active
STATUS_QUARANTINED = "QUARANTINED"             # persisted in quarantine ledger
STATUS_FAILED = "FAILED_RETRYABLE"             # computation/timeout failure
STATUS_REJECTED = "REJECTED"                   # input rejected before signing

# --- Batch lifecycle ---------------------------------------------------------
BATCH_PROCESSING = "PROCESSING"
BATCH_COMPLETED = "COMPLETED"
BATCH_PARTIAL = "PARTIAL"

# --- Structured reason codes (also appended to docs/SPEC.md) -----------------
REASON_STALE_CONFIG_GENERATION = "E_STALE_CONFIG_GENERATION"
REASON_GENERATION_MISMATCH = "E_SCHEDULE_GENERATION_MISMATCH"
REASON_BATCH_TIMEOUT_RETRY = "E_BATCH_TIMEOUT_RETRY"
REASON_KILN_COMPUTE_FAILED = "E_KILN_COMPUTE_FAILED"
REASON_BATCH_NOT_FOUND = "E_SCHEDULE_BATCH_NOT_FOUND"
REASON_BATCH_REQUEST_MISSING = "E_SCHEDULE_BATCH_REQUEST_MISSING"
REASON_CREDENTIAL_INVALID = "E_SCHEDULE_CREDENTIAL_INVALID"
REASON_IDEMPOTENCY_CONFLICT = "E_IDEMPOTENCY_KEY_CONFLICT"
REASON_PARITY_INVARIANT_FAILED = "E_PARITY_INVARIANT_FAILED"
REASON_FAULT_REPLAY_FAILED = "E_FAULT_REPLAY_FAILED"

CREDENTIAL_ID_PREFIX = "TKF-CRED-"
CREDENTIAL_ALGORITHM = "HMAC-SHA256"
DEFAULT_ISSUER = "timber-kiln-schedule"


@dataclass(frozen=True)
class KilnFeatureResult:
    """One kiln's computed moisture frame bound to a contract generation."""

    batch_id: str
    kiln_id: str
    species: str
    schedule_ts: str
    input_fingerprint: str
    feature_digest: str
    contract_version: int
    config_hash: str
    schema_version: int
    frame_summary: dict[str, Any]
    diagnostics: tuple[dict[str, Any], ...] = ()
    leakage_blocked_count: int = 0
    ood_reject_count: int = 0
    fallback_counts: dict[str, int] = field(default_factory=dict)
    created_at_utc: str = ""


@dataclass(frozen=True)
class PreparedScheduleBatch:
    """A fully computed batch awaiting the generation fence and signing."""

    batch_id: str
    idempotency_key: str | None
    shift_id: str | None
    request_payload: dict[str, Any]
    request_fingerprint: str
    results: tuple[KilnFeatureResult, ...]


@dataclass(frozen=True)
class ScheduleCredential:
    """A signed scheduling voucher retained in the issuance ledger."""

    credential_id: str
    batch_id: str
    kiln_id: str
    idempotency_key: str | None
    input_fingerprint: str
    feature_digest: str
    contract_version: int
    config_hash: str
    schema_version: int
    issuer: str
    issued_at_utc: str
    algorithm: str
    token: str
    signature: str
    claims: dict[str, Any]


@dataclass(frozen=True)
class KilnIssuanceDecision:
    """The system's signing decision for a single kiln result."""

    kiln_id: str
    status: str
    reason_code: str | None
    credential: ScheduleCredential | None
    attempts: int
    detail: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class KilnFailureInfo:
    """A per-kiln computation/timeout failure that remains retryable."""

    kiln_id: str
    reason_code: str = REASON_KILN_COMPUTE_FAILED
    message: str = ""
    input_fingerprint: str | None = None


@dataclass(frozen=True)
class BatchIssuanceReport:
    """Handover manifest: which kiln results are signable and their vouchers."""

    batch_id: str
    shift_id: str | None
    idempotency_key: str | None
    status: str
    total_kilns: int
    issued_count: int
    reused_count: int
    quarantined_count: int
    failed_count: int
    rejected_count: int
    decisions: tuple[KilnIssuanceDecision, ...]
    credentials: tuple[ScheduleCredential, ...]
    manifest_hash: str
    request_fingerprint: str = ""
    created_at_utc: str = ""
    updated_at_utc: str = ""
    replayed: bool = False

    def counts(self) -> dict[str, int]:
        return {
            "total_kilns": self.total_kilns,
            "issued": self.issued_count,
            "reused": self.reused_count,
            "quarantined": self.quarantined_count,
            "failed": self.failed_count,
            "rejected": self.rejected_count,
            "credentials": len(self.credentials),
        }


def report_to_dict(report: BatchIssuanceReport) -> dict[str, Any]:
    """JSON-safe serialization (dataclasses asdict with tuples -> lists)."""
    from dataclasses import asdict

    return asdict(report)


def iter_result_kiln_ids(results: Sequence[KilnFeatureResult]) -> tuple[str, ...]:
    return tuple(r.kiln_id for r in results)
