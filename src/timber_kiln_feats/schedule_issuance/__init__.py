"""Schedule batch issuance: generation fencing, idempotent credentials, handover."""

from __future__ import annotations

from timber_kiln_feats.schedule_issuance.contracts import (
    BATCH_COMPLETED,
    BATCH_PARTIAL,
    BATCH_PROCESSING,
    CREDENTIAL_ALGORITHM,
    CREDENTIAL_ID_PREFIX,
    DEFAULT_ISSUER,
    REASON_BATCH_NOT_FOUND,
    REASON_BATCH_REQUEST_MISSING,
    REASON_CREDENTIAL_INVALID,
    REASON_GENERATION_MISMATCH,
    REASON_IDEMPOTENCY_CONFLICT,
    REASON_KILN_COMPUTE_FAILED,
    REASON_STALE_CONFIG_GENERATION,
    STATUS_FAILED,
    STATUS_ISSUED,
    STATUS_QUARANTINED,
    STATUS_REJECTED,
    STATUS_REUSED,
    STATUS_STALE,
    BatchIssuanceReport,
    KilnFailureInfo,
    KilnIssuanceDecision,
    KilnFeatureResult,
    PreparedScheduleBatch,
    ScheduleCredential,
    report_to_dict,
)
from timber_kiln_feats.schedule_issuance.credential_signer import (
    CredentialSigner,
    CredentialVerificationError,
)
from timber_kiln_feats.schedule_issuance.issuance_service import (
    ScheduleBatchNotFoundError,
    ScheduleIssuanceService,
)
from timber_kiln_feats.schedule_issuance.issuance_store import ScheduleIssuanceStore

# Convenience aliases for callers that prefer the "credential vault" naming.
ScheduleCredentialVault = ScheduleIssuanceService
CredentialLedger = ScheduleIssuanceStore
BatchCredentialIssuer = ScheduleIssuanceService

__all__ = [
    # statuses / codes
    "BATCH_COMPLETED",
    "BATCH_PARTIAL",
    "BATCH_PROCESSING",
    "CREDENTIAL_ALGORITHM",
    "CREDENTIAL_ID_PREFIX",
    "DEFAULT_ISSUER",
    "REASON_BATCH_NOT_FOUND",
    "REASON_BATCH_REQUEST_MISSING",
    "REASON_CREDENTIAL_INVALID",
    "REASON_GENERATION_MISMATCH",
    "REASON_IDEMPOTENCY_CONFLICT",
    "REASON_KILN_COMPUTE_FAILED",
    "REASON_STALE_CONFIG_GENERATION",
    "STATUS_FAILED",
    "STATUS_ISSUED",
    "STATUS_QUARANTINED",
    "STATUS_REJECTED",
    "STATUS_REUSED",
    "STATUS_STALE",
    # contracts
    "BatchIssuanceReport",
    "KilnFailureInfo",
    "KilnIssuanceDecision",
    "KilnFeatureResult",
    "PreparedScheduleBatch",
    "ScheduleCredential",
    "report_to_dict",
    # implementation
    "CredentialSigner",
    "CredentialVerificationError",
    "ScheduleBatchNotFoundError",
    "ScheduleIssuanceService",
    "ScheduleIssuanceStore",
    "ScheduleCredentialVault",
    "CredentialLedger",
    "BatchCredentialIssuer",
]
