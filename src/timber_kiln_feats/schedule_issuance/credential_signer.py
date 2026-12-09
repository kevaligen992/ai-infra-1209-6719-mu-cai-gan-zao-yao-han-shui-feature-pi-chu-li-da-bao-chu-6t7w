"""HMAC-SHA256 signed scheduling credentials with deterministic voucher ids."""

from __future__ import annotations

import hmac
import os
import secrets
from pathlib import Path
from typing import Any

from timber_kiln_feats.core import KilnDomainError, utc_now_iso
from timber_kiln_feats.schedule_issuance.coding import (
    b64url_decode,
    b64url_encode,
    canonical_json,
    sha256_hex,
)
from timber_kiln_feats.schedule_issuance.contracts import (
    CREDENTIAL_ALGORITHM,
    CREDENTIAL_ID_PREFIX,
    DEFAULT_ISSUER,
    REASON_CREDENTIAL_INVALID,
    ScheduleCredential,
)

DEFAULT_DEV_KEY = "tkf-schedule-credential-dev-key-v1"


class CredentialVerificationError(KilnDomainError):
    """Raised when a scheduling credential token is malformed or tampered."""

    def __init__(self, message: str = "Credential signature verification failed") -> None:
        super().__init__(
            error_code=REASON_CREDENTIAL_INVALID,
            message=message,
            http_status=400,
        )


class CredentialSigner:
    """Signs canonical credential claims with a local HMAC key.

    The credential id is derived from the stable generation-bound scope
    (excluding issuance timestamp/token), so a timeout retry that recomputes
    the same kiln result yields the same voucher id and the ledger can dedupe
    at the primary key.
    """

    def __init__(
        self,
        signing_key: str | bytes | None = None,
        issuer: str = DEFAULT_ISSUER,
        key_path: str | Path | None = None,
    ) -> None:
        self.issuer = issuer
        key = signing_key
        if key is None:
            env_key = os.environ.get("TKF_SIGNING_KEY", "").strip()
            if env_key:
                key = env_key
        if key is None and key_path is not None:
            path = Path(key_path)
            if path.is_file():
                key = path.read_text(encoding="utf-8").strip()
            else:
                path.parent.mkdir(parents=True, exist_ok=True)
                key = secrets.token_hex(32)
                path.write_text(key + "\n", encoding="utf-8")
                try:
                    os.chmod(path, 0o600)
                except OSError:
                    pass
        if key is None:
            key = DEFAULT_DEV_KEY
        self._key = key.encode("utf-8") if isinstance(key, str) else bytes(key)

    # -- stable scope ---------------------------------------------------------
    @staticmethod
    def stable_scope(
        *,
        batch_id: str,
        kiln_id: str,
        input_fingerprint: str,
        feature_digest: str,
        contract_version: int,
        config_hash: str,
        schema_version: int,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        return {
            "batch_id": str(batch_id),
            "kiln_id": str(kiln_id),
            "input_fingerprint": str(input_fingerprint),
            "feature_digest": str(feature_digest),
            "contract_version": int(contract_version),
            "config_hash": str(config_hash),
            "schema_version": int(schema_version),
            "idempotency_key": idempotency_key or None,
        }

    def credential_id_for_scope(self, scope: dict[str, Any]) -> str:
        return CREDENTIAL_ID_PREFIX + sha256_hex(canonical_json(scope))[:24]

    def _sign_payload(self, payload_b64: str) -> str:
        digest = hmac.new(self._key, payload_b64.encode("ascii"), "sha256").digest()
        return b64url_encode(digest)

    def sign_claims(self, claims: dict[str, Any]) -> str:
        payload_b64 = b64url_encode(canonical_json(claims).encode("utf-8"))
        signature_b64 = self._sign_payload(payload_b64)
        return f"{payload_b64}.{signature_b64}"

    def issue(
        self,
        *,
        batch_id: str,
        kiln_id: str,
        input_fingerprint: str,
        feature_digest: str,
        contract_version: int,
        config_hash: str,
        schema_version: int,
        idempotency_key: str | None = None,
        issued_at_utc: str | None = None,
    ) -> ScheduleCredential:
        scope = self.stable_scope(
            batch_id=batch_id,
            kiln_id=kiln_id,
            input_fingerprint=input_fingerprint,
            feature_digest=feature_digest,
            contract_version=contract_version,
            config_hash=config_hash,
            schema_version=schema_version,
            idempotency_key=idempotency_key,
        )
        credential_id = self.credential_id_for_scope(scope)
        issued_at = issued_at_utc or utc_now_iso()
        claims: dict[str, Any] = {
            "alg": CREDENTIAL_ALGORITHM,
            "credential_id": credential_id,
            "issuer": self.issuer,
            "issued_at_utc": issued_at,
            **scope,
        }
        token = self.sign_claims(claims)
        payload_b64, signature_b64 = token.split(".", 1)
        return ScheduleCredential(
            credential_id=credential_id,
            batch_id=scope["batch_id"],
            kiln_id=scope["kiln_id"],
            idempotency_key=scope["idempotency_key"],
            input_fingerprint=scope["input_fingerprint"],
            feature_digest=scope["feature_digest"],
            contract_version=scope["contract_version"],
            config_hash=scope["config_hash"],
            schema_version=scope["schema_version"],
            issuer=self.issuer,
            issued_at_utc=issued_at,
            algorithm=CREDENTIAL_ALGORITHM,
            token=token,
            signature=signature_b64,
            claims=claims,
        )

    def verify_token(self, token: str) -> dict[str, Any]:
        """Verify token signature and credential-id binding; return claims."""
        if not isinstance(token, str) or token.count(".") != 1:
            raise CredentialVerificationError("Credential token must be 'payload.signature'")
        payload_b64, signature_b64 = token.split(".", 1)
        expected_sig = self._sign_payload(payload_b64)
        if not hmac.compare_digest(expected_sig, signature_b64):
            raise CredentialVerificationError()
        try:
            raw = b64url_decode(payload_b64)
            parsed = json_loads(raw)
        except Exception as exc:  # noqa: BLE001
            raise CredentialVerificationError("Credential payload is not valid JSON") from exc
        if not isinstance(parsed, dict):
            raise CredentialVerificationError("Credential payload must be a JSON object")
        scope = self.stable_scope(
            batch_id=parsed.get("batch_id", ""),
            kiln_id=parsed.get("kiln_id", ""),
            input_fingerprint=parsed.get("input_fingerprint", ""),
            feature_digest=parsed.get("feature_digest", ""),
            contract_version=parsed.get("contract_version", 0),
            config_hash=parsed.get("config_hash", ""),
            schema_version=parsed.get("schema_version", 0),
            idempotency_key=parsed.get("idempotency_key"),
        )
        if parsed.get("credential_id") != self.credential_id_for_scope(scope):
            raise CredentialVerificationError("Credential id does not match its signed scope")
        return parsed

    def verify_credential(self, credential: ScheduleCredential) -> bool:
        try:
            claims = self.verify_token(credential.token)
        except CredentialVerificationError:
            return False
        return claims.get("credential_id") == credential.credential_id


def json_loads(raw: bytes) -> Any:
    import json

    return json.loads(raw.decode("utf-8"))
