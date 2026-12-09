"""Pipeline orchestration and CLI entrypoints for timber_kiln_feats."""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from typing import Any

from timber_kiln_feats.core import (
    InvalidKilnInputError,
    KilnDomainError,
    WoodWalStore,
    load_kiln_configs,
    utc_now_iso,
)
from timber_kiln_feats.humidity_welford import HumidityWelfordService
from timber_kiln_feats.kiln_frame_pack import (
    KilnFramePackService,
    KilnFrameSampleInput,
    KilnFrameSummary,
    KilnBatchFrame,
    ZoneFeatureVector,
)
from timber_kiln_feats.lumber_cut_guard import (
    DerivedFeatureEdge,
    LumberCutGuardService,
)
from timber_kiln_feats.schedule_issuance import (
    BatchIssuanceReport,
    KilnFeatureResult,
    PreparedScheduleBatch,
    ScheduleIssuanceService,
    report_to_dict,
)
from timber_kiln_feats.schedule_issuance.coding import canonical_json, fingerprint_object
from timber_kiln_feats.sensor_out_mux import SensorCandidate, SensorOutMuxService
from timber_kiln_feats.timber_feat_log import TimberFeatLogService
from timber_kiln_feats.wood_feat_vault import WoodFeatVaultService
from timber_kiln_feats.wood_ver_bridge import TimberSchemaInput, WoodVerBridgeService


def _project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _default_db_path() -> str:
    env_val = os.environ.get("TKF_DB_PATH", "").strip()
    if env_val:
        return env_val
    return str(_project_root() / "data" / "timber_kiln.sqlite3")


@dataclass
class FeaturePipeline:
    """Result of the per-kiln feature computation pipeline."""

    payload: dict[str, Any]
    active: Any
    target_schema: int
    schema_fields: tuple[str, ...]
    samples: list[KilnFrameSampleInput]
    kiln_meta: list[dict[str, Any]]
    raw_kilns: list[dict[str, Any]]
    leakage_total: int
    ood_total: int
    tier_totals: dict[str, int]
    batch_frame: KilnBatchFrame | None = None
    summaries: tuple[KilnFrameSummary, ...] | None = None


class TimberKilnEngine:
    """End-to-end orchestrator wiring all 7 independent timber kiln subpackages."""

    def __init__(
        self,
        db_path: str | Path | None = None,
        config_dir: str | Path | None = None,
        signing_key: str | bytes | None = None,
    ) -> None:
        self.species_catalog, self.contract_policy = load_kiln_configs(config_dir)
        self.store = WoodWalStore(db_path or _default_db_path())
        self.cut_guard = LumberCutGuardService()
        self.ver_bridge = WoodVerBridgeService(self.species_catalog)
        self.welford = HumidityWelfordService(
            epsilon=float(self.contract_policy.get("welford", {}).get("variance_epsilon", 1e-6))
        )
        self.sensor_mux = SensorOutMuxService(self.species_catalog, self.contract_policy)
        self.frame_packer = KilnFramePackService(self.welford)
        self.feat_log = TimberFeatLogService(self.store)
        self.vault = WoodFeatVaultService(
            store=self.store,
            bridge_service=self.ver_bridge,
            sensor_service=self.sensor_mux,
            log_service=self.feat_log,
            species_catalog=self.species_catalog,
            contract_policy=self.contract_policy,
        )
        self.issuance = ScheduleIssuanceService(
            db_path=self.store.db_path,
            active_contract_provider=self.vault.get_active_contract,
            archive_sink=self.feat_log,
            signing_key=signing_key or os.environ.get("TKF_SIGNING_KEY") or None,
        )
        self._bootstrap_welford_priors()

    def _bootstrap_welford_priors(self) -> None:
        """Seed baseline channel priors from species catalog so inference stays batch-invariant."""
        records: list[dict[str, float]] = []
        for sp_data in self.species_catalog.get("species", {}).values():
            db = float(sp_data["baseline_dry_bulb_c"])
            wb = float(sp_data["baseline_wet_bulb_c"])
            core = float(sp_data["baseline_core_mc_pct"])
            shell = float(sp_data["baseline_shell_mc_pct"])
            thick = max(1.0, float(sp_data["reference_thickness_mm"]))
            fsp = max(1.0, float(sp_data["fiber_saturation_pct"]))
            records.append(
                {
                    "dry_bulb_c": db,
                    "wet_bulb_c": wb,
                    "core_mc_pct": core,
                    "shell_mc_pct": shell,
                    "wet_bulb_depression_c": db - wb,
                    "emc_pct": 11.5,
                    "moisture_gradient_pct_per_mm": (core - shell) / thick,
                    "fiber_saturation_ratio": core / fsp,
                    "stress_index": 0.12,
                    "target_mc_delta": core - float(sp_data["target_core_mc_pct"]),
                }
            )
        all_fields = self.contract_policy["schema_generations"]["3"]["fields"]
        self.welford.observe_feature_dicts(records, all_fields)

    def _resolve_kilns(self, payload: dict[str, Any]) -> list[dict[str, Any]]:
        kilns_raw = payload.get("kilns")
        if kilns_raw is None and "kiln_id" in payload:
            kilns_raw = [payload]
        if not isinstance(kilns_raw, list) or not kilns_raw:
            raise InvalidKilnInputError("Payload must provide non-empty 'kilns' list", error_code="E_EMPTY_KILNS")
        return kilns_raw

    def _run_feature_pipeline(
        self,
        payload: dict[str, Any],
        *,
        pack_mode: str = "legacy",
    ) -> FeaturePipeline:
        """Run guard -> fallback -> bridge -> pack for every kiln in order.

        The per-kiln computation is fully isolated: the chamber peer pool is
        built from the current kiln's own point-in-time probes and the
        Welford snapshot is frozen from catalog priors before the loop, so
        batch composition, species ordering and extra empty slots cannot
        change any kiln's moisture features versus a single-kiln run.
        """
        if not isinstance(payload, dict):
            raise InvalidKilnInputError("Payload must be a JSON object")
        kilns_raw = self._resolve_kilns(payload)

        active = self.vault.get_active_contract()
        custom_edges: list[DerivedFeatureEdge] | None = None
        if "dag_edges" in payload:
            custom_edges = [
                DerivedFeatureEdge(str(e["upstream"]), str(e["downstream"]))
                for e in payload["dag_edges"]
            ]

        target_schema = int(payload.get("target_schema_version", active.schema_version))
        schema_fields = tuple(
            self.contract_policy["schema_generations"][str(target_schema)]["fields"]
        ) if str(target_schema) in self.contract_policy["schema_generations"] else active.schema_fields

        snapshot = self.welford.freeze_snapshot(schema_fields)
        samples: list[KilnFrameSampleInput] = []
        kiln_meta: list[dict[str, Any]] = []
        leakage_total = 0
        ood_total = 0
        tier_totals: dict[str, int] = {
            "live_probe": 0,
            "chamber_peer_probe": 0,
            "timber_species_baseline": 0,
        }

        for kiln in kilns_raw:
            if not isinstance(kiln, dict):
                raise InvalidKilnInputError("Each kiln entry must be an object")
            kiln_id = str(kiln.get("kiln_id", "")).strip()
            species = str(kiln.get("species", "")).strip()
            schedule_ts_iso = str(kiln.get("schedule_ts", "")).strip()
            if not kiln_id or not species or not schedule_ts_iso:
                raise InvalidKilnInputError(
                    "Each kiln requires kiln_id, species, and schedule_ts",
                    error_code="E_MISSING_KILN_FIELDS",
                )
            self.ver_bridge.get_envelope(species)
            thickness = float(kiln.get("board_thickness_mm", self.ver_bridge.get_envelope(species).reference_thickness_mm))
            lookback_sec = float(kiln.get("lookback_sec", 3600.0))
            zones_raw = kiln.get("zones", [])
            if not isinstance(zones_raw, list):
                raise InvalidKilnInputError(f"kiln '{kiln_id}' zones must be a list")

            # Step 1: point-in-time guard & DAG check across all zones in kiln
            guard_reports = []
            dag_acyclic = True
            for z_raw in zones_raw:
                req = self.cut_guard.build_zone_guard_request(
                    kiln_id=kiln_id,
                    zone_payload=z_raw,
                    schedule_ts_iso=schedule_ts_iso,
                    lookback_sec=lookback_sec,
                    dag_edges=custom_edges,
                )
                leak_rep, dag_rep = self.cut_guard.guard_zone_telemetry(req, raise_on_cycle=True)
                dag_acyclic = dag_acyclic and dag_rep.acyclic
                guard_reports.append((z_raw, leak_rep))

            # Collect chamber peer pool strictly from THIS kiln's point-in-time
            # allowed probes (same drying chamber / kiln only).
            peer_pool: list[SensorCandidate] = []
            for _, leak_rep in guard_reports:
                for p in leak_rep.allowed_probes:
                    peer_pool.append(
                        SensorCandidate(
                            probe_id=p.probe_id,
                            zone_id=p.zone_id,
                            ts_utc_sec=p.ts_utc_sec,
                            dry_bulb_c=p.dry_bulb_c,
                            wet_bulb_c=p.wet_bulb_c,
                            core_mc_pct=p.core_mc_pct,
                            shell_mc_pct=p.shell_mc_pct,
                        )
                    )

            # Step 2 & 3: 3-tier fallback + OOD check + schema version bridge per zone
            zone_vectors: list[ZoneFeatureVector] = []
            kiln_leak_blocked = 0
            kiln_ood_rejected = 0
            kiln_tiers: dict[str, int] = {
                "live_probe": 0,
                "chamber_peer_probe": 0,
                "timber_species_baseline": 0,
            }
            zone_diagnostics: list[dict[str, Any]] = []

            for z_raw, leak_rep in guard_reports:
                kiln_leak_blocked += leak_rep.leakage_blocked_count
                zone_cands = [
                    SensorCandidate(
                        probe_id=p.probe_id,
                        zone_id=p.zone_id,
                        ts_utc_sec=p.ts_utc_sec,
                        dry_bulb_c=p.dry_bulb_c,
                        wet_bulb_c=p.wet_bulb_c,
                        core_mc_pct=p.core_mc_pct,
                        shell_mc_pct=p.shell_mc_pct,
                    )
                    for p in leak_rep.allowed_probes
                ]
                fb_res = self.sensor_mux.resolve_zone(
                    zone_id=leak_rep.zone_id,
                    species=species,
                    schedule_ts_utc=leak_rep.schedule_ts_utc,
                    zone_probes=zone_cands,
                    chamber_peer_probes=peer_pool,
                    config_hash=active.config_hash,
                )
                kiln_tiers[fb_res.tier_used] = kiln_tiers.get(fb_res.tier_used, 0) + 1
                kiln_ood_rejected += len(fb_res.ood_rejected_probes)

                src_ver = int(z_raw.get("schema_version", 1))
                bridged = self.ver_bridge.convert(
                    TimberSchemaInput(
                        species=species,
                        source_version=src_ver,
                        target_version=target_schema,
                        dry_bulb_c=fb_res.dry_bulb_c,
                        wet_bulb_c=fb_res.wet_bulb_c,
                        core_mc_pct=fb_res.core_mc_pct,
                        shell_mc_pct=fb_res.shell_mc_pct,
                        board_thickness_mm=thickness,
                        config_hash=active.config_hash,
                    )
                )
                zone_vectors.append(
                    ZoneFeatureVector(
                        zone_id=leak_rep.zone_id,
                        raw_fields=bridged.fields,
                        tier_used=fb_res.tier_used,
                    )
                )
                zone_diagnostics.append(
                    {
                        "zone_id": leak_rep.zone_id,
                        "tier_used": fb_res.tier_used,
                        "status_code": fb_res.status_code,
                        "selected_probe_id": fb_res.selected_probe_id,
                        "calibrated_confidence": fb_res.calibrated_confidence,
                        "helmholtz_energy": fb_res.helmholtz_energy,
                        "ood_rejected_probes": list(fb_res.ood_rejected_probes),
                        "leakage_blocked_count": leak_rep.leakage_blocked_count,
                        "historical_crack_rate": leak_rep.historical_crack_rate,
                        "bridged_fields": bridged.fields,
                    }
                )

            leakage_total += kiln_leak_blocked
            ood_total += kiln_ood_rejected
            for tier_k, cnt in kiln_tiers.items():
                tier_totals[tier_k] = tier_totals.get(tier_k, 0) + cnt

            samples.append(
                KilnFrameSampleInput(
                    kiln_id=kiln_id,
                    species=species,
                    schema_version=target_schema,
                    config_hash=active.config_hash,
                    zones=tuple(zone_vectors),
                )
            )
            kiln_meta.append(
                {
                    "kiln_id": kiln_id,
                    "species": species,
                    "schedule_ts": schedule_ts_iso,
                    "dag_acyclic": dag_acyclic,
                    "leakage_blocked_count": kiln_leak_blocked,
                    "ood_reject_count": kiln_ood_rejected,
                    "fallback_counts": kiln_tiers,
                    "zone_diagnostics": zone_diagnostics,
                }
            )

        batch_frame: KilnBatchFrame | None = None
        summaries: tuple[KilnFrameSummary, ...] | None = None
        if pack_mode == "summary":
            summaries = self.frame_packer.pack_summaries(samples, schema_fields, snapshot)
        elif pack_mode == "compact":
            compact_batch = self.frame_packer.pack_compact_batch(samples, schema_fields, snapshot)
            summaries = tuple(
                KilnFrameSummary(
                    kiln_id=f.kiln_id,
                    species=f.species,
                    schema_version=f.schema_version,
                    config_hash=f.config_hash,
                    feature_names=f.feature_names,
                    valid_zone_count=f.valid_zone_count,
                    padded_zone_width=f.padded_zone_width,
                    valid_mask=f.valid_mask,
                    pooled_mean=dict(f.pooled_mean),
                    pooled_max=dict(f.pooled_max),
                    status_code=f.status_code,
                    digest=f.digest,
                )
                for f in compact_batch.frames
            )
        else:
            # Step 4: batch-invariant packed frames (legacy nested representation)
            batch_frame = self.frame_packer.pack_batch(samples, schema_fields, snapshot)

        return FeaturePipeline(
            payload=payload,
            active=active,
            target_schema=target_schema,
            schema_fields=schema_fields,
            samples=samples,
            kiln_meta=kiln_meta,
            raw_kilns=kilns_raw,
            leakage_total=leakage_total,
            ood_total=ood_total,
            tier_totals=tier_totals,
            batch_frame=batch_frame,
            summaries=summaries,
        )

    def assemble_features(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Legacy scheduling feature endpoint: compute, archive every kiln, return frames."""
        pipe = self._run_feature_pipeline(payload, pack_mode="legacy")
        batch_frame = pipe.batch_frame
        assert batch_frame is not None

        # Step 5: record audit logs per kiln (unchanged legacy behavior)
        archive_ids: list[int] = []
        for meta, frame in zip(pipe.kiln_meta, batch_frame.frames):
            entry = self.feat_log.build_entry(
                kiln_id=meta["kiln_id"],
                species=meta["species"],
                schedule_ts_utc=meta["schedule_ts"],
                contract_version=pipe.active.version,
                schema_version=pipe.target_schema,
                config_hash=pipe.active.config_hash,
                leakage_blocked_count=meta["leakage_blocked_count"],
                ood_reject_count=meta["ood_reject_count"],
                fallback_counts=meta["fallback_counts"],
                frame_summary={
                    "valid_zone_count": frame.valid_zone_count,
                    "padded_zone_width": frame.padded_zone_width,
                    "pooled_mean": frame.pooled_mean,
                },
            )
            archive_ids.append(self.feat_log.record(entry))

        return {
            "ok": True,
            "active_contract": asdict(pipe.active),
            "target_schema_version": pipe.target_schema,
            "batch_size": batch_frame.batch_size,
            "padded_zone_width": batch_frame.padded_zone_width,
            "feature_names": list(batch_frame.feature_names),
            "leakage_blocked_total": pipe.leakage_total,
            "ood_reject_total": pipe.ood_total,
            "fallback_tier_totals": pipe.tier_totals,
            "archive_record_ids": archive_ids,
            "frames": [
                {
                    "kiln_id": f.kiln_id,
                    "species": f.species,
                    "valid_zone_count": f.valid_zone_count,
                    "padded_zone_width": f.padded_zone_width,
                    "valid_mask": list(f.valid_mask),
                    "pooled_mean": f.pooled_mean,
                    "pooled_max": f.pooled_max,
                    "status_code": f.status_code,
                    "zone_diagnostics": m["zone_diagnostics"],
                }
                for f, m in zip(batch_frame.frames, pipe.kiln_meta)
            ],
        }

    # -- Scheduling issuance: generation-fenced signing + idempotent vouchers --
    @staticmethod
    def _resolve_batch_identity(
        payload: dict[str, Any],
        batch_id: str | None,
        idempotency_key: str | None,
        shift_id: str | None,
    ) -> tuple[str | None, str | None, str | None]:
        bid = str(batch_id or payload.get("batch_id") or payload.get("schedule_batch_id") or "").strip() or None
        key = str(idempotency_key or payload.get("idempotency_key") or payload.get("idem_key") or "").strip() or None
        shift = str(shift_id or payload.get("shift_id") or payload.get("shift") or "").strip() or None
        return bid, key, shift

    def prepare_schedule_batch(
        self,
        payload: dict[str, Any],
        *,
        batch_id: str | None = None,
        idempotency_key: str | None = None,
        shift_id: str | None = None,
    ) -> PreparedScheduleBatch:
        """Compute a shift batch and bind each kiln result to its generation."""
        explicit_bid, key, shift = self._resolve_batch_identity(payload, batch_id, idempotency_key, shift_id)
        pipe = self._run_feature_pipeline(payload, pack_mode="summary")
        assert pipe.summaries is not None

        kiln_fingerprints: list[str] = []
        results: list[KilnFeatureResult] = []
        provisional_id = explicit_bid or "AUTO"
        for raw_kiln, meta, summary in zip(pipe.raw_kilns, pipe.kiln_meta, pipe.summaries):
            fp = fingerprint_object(raw_kiln)
            kiln_fingerprints.append(fp)
            results.append(
                KilnFeatureResult(
                    batch_id=provisional_id,
                    kiln_id=meta["kiln_id"],
                    species=meta["species"],
                    schedule_ts=meta["schedule_ts"],
                    input_fingerprint=fp,
                    feature_digest=summary.digest,
                    contract_version=pipe.active.version,
                    config_hash=pipe.active.config_hash,
                    schema_version=pipe.target_schema,
                    frame_summary={
                        "valid_zone_count": summary.valid_zone_count,
                        "padded_zone_width": summary.padded_zone_width,
                        "valid_mask": list(summary.valid_mask),
                        "pooled_mean": dict(summary.pooled_mean),
                        "pooled_max": dict(summary.pooled_max),
                        "status_code": summary.status_code,
                    },
                    diagnostics=tuple(meta["zone_diagnostics"]),
                    leakage_blocked_count=meta["leakage_blocked_count"],
                    ood_reject_count=meta["ood_reject_count"],
                    fallback_counts=dict(meta["fallback_counts"]),
                    created_at_utc=utc_now_iso(),
                )
            )

        if explicit_bid is None:
            request_seed = canonical_json(
                {
                    "kiln_fingerprints": kiln_fingerprints,
                    "active_config_hash": pipe.active.config_hash,
                    "target_schema": pipe.target_schema,
                }
            )
            bid = "BATCH-" + sha256(request_seed.encode("utf-8")).hexdigest()[:16]
        else:
            bid = explicit_bid
        if bid != provisional_id:
            results = [
                KilnFeatureResult(
                    batch_id=bid,
                    kiln_id=r.kiln_id,
                    species=r.species,
                    schedule_ts=r.schedule_ts,
                    input_fingerprint=r.input_fingerprint,
                    feature_digest=r.feature_digest,
                    contract_version=r.contract_version,
                    config_hash=r.config_hash,
                    schema_version=r.schema_version,
                    frame_summary=r.frame_summary,
                    diagnostics=r.diagnostics,
                    leakage_blocked_count=r.leakage_blocked_count,
                    ood_reject_count=r.ood_reject_count,
                    fallback_counts=r.fallback_counts,
                    created_at_utc=r.created_at_utc,
                )
                for r in results
            ]
        request_fingerprint = fingerprint_object(
            {"batch_id": bid, "kiln_fingerprints": kiln_fingerprints}
        )
        return PreparedScheduleBatch(
            batch_id=bid,
            idempotency_key=key,
            shift_id=shift,
            request_payload=payload,
            request_fingerprint=request_fingerprint,
            results=tuple(results),
        )

    def issue_prepared(
        self,
        prepared: PreparedScheduleBatch,
        *,
        operator: str = "schedule_operator",
        failures: tuple[Any, ...] = (),
    ) -> BatchIssuanceReport:
        return self.issuance.issue_prepared(prepared, operator=operator, failures=failures)

    def issue_schedule_batch(
        self,
        payload: dict[str, Any],
        *,
        batch_id: str | None = None,
        idempotency_key: str | None = None,
        shift_id: str | None = None,
        operator: str = "schedule_operator",
    ) -> BatchIssuanceReport:
        """Compute + fence + sign a scheduling batch with retry idempotency."""
        _, key, _ = self._resolve_batch_identity(payload, batch_id, idempotency_key, shift_id)
        if key:
            replayed = self.issuance.replay_by_idempotency_key(key)
            if replayed is not None:
                return replayed
        prepared = self.prepare_schedule_batch(
            payload,
            batch_id=batch_id,
            idempotency_key=idempotency_key,
            shift_id=shift_id,
        )
        return self.issue_prepared(prepared, operator=operator)

    def retry_schedule_batch(
        self,
        batch_id: str,
        kiln_ids: list[str] | tuple[str, ...] | None = None,
        *,
        operator: str = "shift_handover",
    ) -> BatchIssuanceReport:
        """Partial retry: recompute only selected (or currently unsigned) kilns.

        Already-issued kilns keep their credentials; the returned report is
        the reconstructed whole-batch handover manifest.
        """
        batch_row = self.issuance.store.get_batch(batch_id)
        if batch_row is None:
            from timber_kiln_feats.schedule_issuance import ScheduleBatchNotFoundError

            raise ScheduleBatchNotFoundError(batch_id)
        payload = self.issuance.store.get_batch_request(batch_id)
        if payload is None:
            raise InvalidKilnInputError(
                f"Batch '{batch_id}' has no stored request payload; cannot partial retry",
                error_code="E_SCHEDULE_BATCH_REQUEST_MISSING",
            )
        all_kilns = payload.get("kilns") if isinstance(payload, dict) else None
        if not isinstance(all_kilns, list):
            raise InvalidKilnInputError(
                f"Stored request for batch '{batch_id}' lacks kilns list",
                error_code="E_SCHEDULE_BATCH_REQUEST_MISSING",
            )

        if kiln_ids:
            wanted = {str(k) for k in kiln_ids}
            selected = [k for k in all_kilns if isinstance(k, dict) and str(k.get("kiln_id")) in wanted]
            missing = wanted - {str(k.get("kiln_id")) for k in selected if isinstance(k, dict)}
            if missing:
                raise InvalidKilnInputError(
                    f"Kiln(s) not present in batch '{batch_id}': {sorted(missing)}",
                    error_code="E_KILN_NOT_IN_BATCH",
                )
        else:
            credential_kilns = {c.kiln_id for c in self.issuance.store.list_credential_rows(batch_id)}
            selected = [
                k
                for k in all_kilns
                if isinstance(k, dict) and str(k.get("kiln_id", "")) not in credential_kilns
            ]

        if selected:
            sub_payload = dict(payload)
            sub_payload["kilns"] = selected
            prepared = self.prepare_schedule_batch(
                sub_payload,
                batch_id=batch_id,
                idempotency_key=None,
                shift_id=batch_row.get("shift_id") or None,
            )
            self.issue_prepared(prepared, operator=operator)
        return self.issuance.build_handover_report(batch_id)

    def schedule_report_dict(self, batch_id: str, *, replayed: bool = False) -> dict[str, Any]:
        return report_to_dict(self.issuance.build_handover_report(batch_id, replayed=replayed))

    # -- Naming aliases for callers/tests using the "credential/batch" vocabulary --
    def issue_batch(self, payload: dict[str, Any], **kwargs: Any) -> BatchIssuanceReport:
        """Alias for :meth:`issue_schedule_batch`."""
        return self.issue_schedule_batch(payload, **kwargs)

    def sign_schedule_batch(self, payload: dict[str, Any], **kwargs: Any) -> BatchIssuanceReport:
        """Alias for :meth:`issue_schedule_batch` (compute + fence + sign)."""
        return self.issue_schedule_batch(payload, **kwargs)

    def handover_report(self, batch_id: str) -> BatchIssuanceReport:
        """Alias for ``issuance.build_handover_report``."""
        return self.issuance.build_handover_report(batch_id)

    def retry_batch(
        self,
        batch_id: str,
        kiln_ids: list[str] | tuple[str, ...] | None = None,
        *,
        operator: str = "shift_handover",
    ) -> BatchIssuanceReport:
        """Alias for :meth:`retry_schedule_batch`."""
        return self.retry_schedule_batch(batch_id, kiln_ids, operator=operator)


def _load_sample_json(rel_path: str) -> dict[str, Any]:
    path = Path(rel_path)
    if not path.is_file():
        path = _project_root() / rel_path
    with path.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def run_cli(argv: list[str] | None = None) -> dict[str, Any]:
    parser = argparse.ArgumentParser(prog="timber-kiln-feats", description="Timber kiln feature compatibility CLI")
    parser.add_argument("--db-path", default=_default_db_path(), help="SQLite WAL database path")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run normal kiln chamber telemetry demo")
    sub.add_parser("degraded", help="Run degraded sensor dropout, leakage & OOD demo")

    p_asm = sub.add_parser("assemble", help="Assemble kiln feature frames from JSON input")
    p_asm.add_argument("--input", required=True, help="Path to kiln telemetry JSON")

    p_up = sub.add_parser("upgrade", help="Optimistically upgrade contract schema version")
    p_up.add_argument("--expected-version", type=int, required=True)
    p_up.add_argument("--target-version", type=int, required=True)
    p_up.add_argument("--operator", default="cli_operator")
    p_up.add_argument("--reason", default="cli schema upgrade")

    p_rb = sub.add_parser("rollback", help="Optimistically rollback contract schema version")
    p_rb.add_argument("--expected-version", type=int, required=True)
    p_rb.add_argument("--target-version", type=int, required=True)
    p_rb.add_argument("--operator", default="cli_operator")
    p_rb.add_argument("--reason", default="cli schema rollback")

    p_logs = sub.add_parser("logs", help="Query and optionally export audit archive logs")
    p_logs.add_argument("--limit", type=int, default=20)
    p_logs.add_argument("--export", default="", help="Optional JSON snapshot export path")

    p_run = sub.add_parser("run", help="Start the standard-library HTTP JSON API server")
    p_run.add_argument("--host", default=None)
    p_run.add_argument("--port", type=int, default=None)

    p_bench = sub.add_parser("bench", help="Benchmark 1000-kiln mixed-batch frame memory and parity")
    p_bench.add_argument("--kilns", type=int, default=1000)
    p_bench.add_argument("--seed", type=int, default=20261209)

    p_fuzz = sub.add_parser("fuzz", help="Randomized shuffle/empty-slot parity fuzzing")
    p_fuzz.add_argument("--trials", type=int, default=40)
    p_fuzz.add_argument("--engine-trials", type=int, default=4)
    p_fuzz.add_argument("--seed", type=int, default=20261209)

    p_replay = sub.add_parser("fault-replay", help="Replay timeout-retry and upgrade/rollback issuance faults")
    p_replay.add_argument("--replay-db", default="", help="Optional SQLite path (default: temp database)")

    p_issue = sub.add_parser("issue", help="Compute, fence and sign a shift batch; retain scheduling credentials")
    p_issue.add_argument("--input", required=True, help="Path to kiln scheduling JSON payload")
    p_issue.add_argument("--batch-id", default="")
    p_issue.add_argument("--idempotency-key", default="")
    p_issue.add_argument("--shift-id", default="")
    p_issue.add_argument("--operator", default="cli_shift_operator")
    p_issue.add_argument("--export-credentials", default="", help="Optional credentials receipt JSON path")

    p_retry = sub.add_parser("retry", help="Partial retry of a batch (all unsigned or selected kiln ids)")
    p_retry.add_argument("--batch-id", required=True)
    p_retry.add_argument("--kiln-id", action="append", default=[], help="Kiln id to recompute (repeatable)")
    p_retry.add_argument("--operator", default="cli_shift_handover")

    p_handover = sub.add_parser("handover", help="Show the signed/quarantined handover report for a batch")
    p_handover.add_argument("--batch-id", required=True)
    p_handover.add_argument("--export", default="", help="Optional handover report JSON path")
    p_handover.add_argument("--export-credentials", default="", help="Optional credentials receipt JSON path")

    p_verify = sub.add_parser("verify", help="Verify a scheduling credential token signature")
    p_verify.add_argument("--token", default="")
    p_verify.add_argument("--token-file", default="")

    args = parser.parse_args(argv)

    # --- Pure QA / benchmark commands (no engine DB required) ---------------
    if args.command == "bench":
        from timber_kiln_feats.qa_toolkit import benchmark_frame_memory

        report = benchmark_frame_memory(kiln_count=args.kilns, seed=args.seed)
        if not report["memory_target_met"] or report["parity_max_abs_diff"] >= report["parity_atol"]:
            raise InvalidKilnInputError(
                "Frame memory/parity benchmark target not met",
                error_code="E_BENCH_TARGET_UNMET",
                detail=report,
            )
        return report
    if args.command == "fuzz":
        from timber_kiln_feats.qa_toolkit import run_parity_fuzz

        report = run_parity_fuzz(
            trials=args.trials, engine_trials=args.engine_trials, seed=args.seed
        )
        if not report["ok"]:
            raise InvalidKilnInputError(
                "Parity fuzz detected a batch/single-run divergence",
                error_code="E_PARITY_INVARIANT_FAILED",
                detail=report,
            )
        return report
    if args.command == "fault-replay":
        from timber_kiln_feats.qa_toolkit import run_fault_replay

        report = run_fault_replay(db_path=args.replay_db or None)
        if not report["ok"]:
            raise InvalidKilnInputError(
                "Fault replay checks failed",
                error_code="E_FAULT_REPLAY_FAILED",
                detail=report,
            )
        return report

    engine = TimberKilnEngine(db_path=args.db_path)

    if args.command == "run":
        from timber_kiln_feats.server import create_server

        host = args.host or os.environ.get("TKF_HOST", "0.0.0.0")
        port = args.port if args.port is not None else int(os.environ.get("TKF_PORT", "8000"))
        srv = create_server(host=host, port=port, db_path=args.db_path)
        print(json.dumps({"ok": True, "command": "run", "host": host, "port": srv.server_address[1]}, ensure_ascii=False))
        try:
            srv.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            srv.shutdown()
            srv.server_close()
        return {"ok": True, "command": "run", "stopped": True}

    if args.command == "demo":
        payload = _load_sample_json("sample_data/kiln_chamber_telemetry.json")
        return engine.assemble_features(payload)
    if args.command == "degraded":
        payload = _load_sample_json("sample_data/probe_dropout_scenarios.json")
        return engine.assemble_features(payload)
    if args.command == "assemble":
        payload = _load_sample_json(args.input)
        return engine.assemble_features(payload)
    if args.command == "upgrade":
        outcome = engine.vault.upgrade(
            expected_version=args.expected_version,
            target_schema_version=args.target_version,
            operator=args.operator,
            reason=args.reason,
        )
        return {"ok": True, "mutation": asdict(outcome)}
    if args.command == "rollback":
        outcome = engine.vault.rollback(
            expected_version=args.expected_version,
            target_schema_version=args.target_version,
            operator=args.operator,
            reason=args.reason,
        )
        return {"ok": True, "mutation": asdict(outcome)}
    if args.command == "logs":
        active = engine.vault.get_active_contract()
        summary = engine.feat_log.query_logs(active.config_hash, limit=args.limit)
        res: dict[str, Any] = {
            "ok": True,
            "active_config_hash": summary.active_config_hash,
            "total_returned": summary.total_returned,
            "total_leakage_blocked": summary.total_leakage_blocked,
            "total_ood_rejected": summary.total_ood_rejected,
            "fallback_totals": summary.fallback_totals,
            "records": list(summary.records),
        }
        if args.export:
            exp = engine.feat_log.export_snapshot(args.export, active.config_hash, limit=args.limit)
            res["export"] = asdict(exp)
        return res

    if args.command == "issue":
        payload = _load_sample_json(args.input)
        report = engine.issue_schedule_batch(
            payload,
            batch_id=args.batch_id or None,
            idempotency_key=args.idempotency_key or None,
            shift_id=args.shift_id or None,
            operator=args.operator,
        )
        result: dict[str, Any] = {"ok": True, "report": report_to_dict(report)}
        if args.export_credentials:
            export = engine.issuance.export_credentials(report.batch_id, args.export_credentials)
            result["credentials_export"] = export
        return result

    if args.command == "retry":
        report = engine.retry_schedule_batch(
            args.batch_id,
            kiln_ids=args.kiln_id or None,
            operator=args.operator,
        )
        return {"ok": True, "report": report_to_dict(report)}

    if args.command == "handover":
        report = engine.issuance.build_handover_report(args.batch_id)
        result = {"ok": True, "report": report_to_dict(report)}
        if args.export:
            from timber_kiln_feats.core import atomic_write_json

            outcome = atomic_write_json(args.export, {"report": report_to_dict(report)}, report.manifest_hash)
            result["export"] = asdict(outcome)
        if args.export_credentials:
            result["credentials_export"] = engine.issuance.export_credentials(args.batch_id, args.export_credentials)
        return result

    if args.command == "verify":
        token = args.token
        if not token and args.token_file:
            token = Path(args.token_file).read_text(encoding="utf-8").strip()
        if not token:
            raise InvalidKilnInputError("Provide --token or --token-file", error_code="E_EMPTY_CREDENTIAL_TOKEN")
        claims = engine.issuance.verify_token(token)
        return {"ok": True, "valid": True, "claims": claims}

    raise InvalidKilnInputError(f"Unsupported command: {args.command}")


def main(argv: list[str] | None = None) -> int:
    try:
        output = run_cli(argv)
        print(json.dumps(output, indent=2, ensure_ascii=False))
        return 0
    except KilnDomainError as exc:
        print(json.dumps({"ok": False, **exc.to_dict()}, indent=2, ensure_ascii=False), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
