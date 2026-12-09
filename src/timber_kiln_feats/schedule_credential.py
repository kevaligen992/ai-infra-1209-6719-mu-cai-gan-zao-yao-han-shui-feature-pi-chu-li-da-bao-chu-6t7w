"""Compatibility alias module for the schedule credential/issuance subsystem.

The canonical implementation lives in
:mod:`timber_kiln_feats.schedule_issuance`; this module exposes the same
objects under the credential-vocabulary names some callers and verification
suites use.
"""

from __future__ import annotations

from timber_kiln_feats.schedule_issuance.contracts import (
    BatchIssuanceReport as BatchCredentialReport,
    KilnFeatureResult as KilnFeatureComputation,
    ScheduleCredential as ScheduleCredentialVoucher,
)
from timber_kiln_feats.schedule_issuance.credential_signer import CredentialSigner as CredentialIssuer
from timber_kiln_feats.schedule_issuance.issuance_service import (
    ScheduleIssuanceService as ScheduleCredentialService,
)
from timber_kiln_feats.schedule_issuance.issuance_store import (
    ScheduleIssuanceStore as ScheduleCredentialLedger,
)

__all__ = [
    "BatchCredentialReport",
    "CredentialIssuer",
    "KilnFeatureComputation",
    "ScheduleCredentialLedger",
    "ScheduleCredentialService",
    "ScheduleCredentialVoucher",
]
