"""Terminal QA toolkit: memory bench, parity fuzz and fault-replay scenarios.

These functions back the repository CLI subcommands ``bench``, ``fuzz`` and
``fault-replay`` advertised in RUNNING.md and are also safe to call from tests.
Everything is standard-library only and uses temporary databases by default.
"""

from __future__ import annotations

import gc
import random
import tempfile
import time
import tracemalloc
from pathlib import Path
from typing import Any, Callable, Sequence

from timber_kiln_feats.cli import TimberKilnEngine
from timber_kiln_feats.humidity_welford import HumidityWelfordService
from timber_kiln_feats.kiln_frame_pack import (
    KilnFramePackService,
    KilnFrameSampleInput,
    ZoneFeatureVector,
)
from timber_kiln_feats.kiln_frame_pack.batch_frame_packer import max_frame_difference
from timber_kiln_feats.kiln_frame_pack.compact_packer import compact_vs_legacy_max_diff
from timber_kiln_feats.schedule_issuance import CredentialVerificationError

SPECIES_CODES = (
    "white_oak",
    "black_walnut",
    "european_beech",
    "hard_maple",
    "scots_pine",
    "asian_ash",
)
V3_FEATURES = (
    "dry_bulb_c",
    "wet_bulb_c",
    "core_mc_pct",
    "shell_mc_pct",
    "wet_bulb_depression_c",
    "emc_pct",
    "moisture_gradient_pct_per_mm",
    "fiber_saturation_ratio",
    "stress_index",
    "target_mc_delta",
)
MEMORY_TARGET_REDUCTION_PCT = 30.0
PARITY_ATOL = 1e-9


# ---------------------------------------------------------------------------
# Memory benchmark
# ---------------------------------------------------------------------------
def _measure_peak_bytes(fn: Callable[[], Any]) -> int:
    gc.collect()
    tracemalloc.start(30)
    result: Any = None
    try:
        result = fn()
        _current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    del result
    gc.collect()
    return int(peak)


def build_thousand_kiln_samples(kiln_count: int = 1000, seed: int = 20261209) -> tuple[list[KilnFrameSampleInput], tuple[str, ...], Any]:
    """Build a deterministic mixed long/short kiln batch (peak-hour shape)."""
    rng = random.Random(seed)
    welford = HumidityWelfordService(epsilon=1e-6)
    welford.observe_feature_dicts(
        [{name: rng.uniform(10.0, 70.0) for name in V3_FEATURES} for _ in range(64)],
        V3_FEATURES,
    )
    snapshot = welford.freeze_snapshot(V3_FEATURES)
    samples: list[KilnFrameSampleInput] = []
    # Deliberately mixed long (6-8 zones) and short (1-3 zones) kilns.
    zone_shape = [1, 2, 3, 6, 7, 8, 1, 2, 8, 4]
    for i in range(kiln_count):
        nz = zone_shape[i % len(zone_shape)]
        zones = tuple(
            ZoneFeatureVector(
                zone_id=f"Z{z + 1}",
                raw_fields={name: round(rng.uniform(10.0, 70.0), 6) for name in V3_FEATURES},
            )
            for z in range(nz)
        )
        samples.append(
            KilnFrameSampleInput(
                kiln_id=f"KILN-{i:05d}",
                species=SPECIES_CODES[i % len(SPECIES_CODES)],
                schema_version=3,
                config_hash="bench-config-hash",
                zones=zones,
            )
        )
    return samples, V3_FEATURES, snapshot


def benchmark_frame_memory(kiln_count: int = 1000, seed: int = 20261209) -> dict[str, Any]:
    """Compare peak frame-assembly memory: legacy nested vs compact vs summary."""
    samples, features, snapshot = build_thousand_kiln_samples(kiln_count, seed)
    packer = KilnFramePackService()

    def run_legacy() -> Any:
        return packer.pack_batch(samples, features, snapshot)

    def run_compact() -> Any:
        return packer.pack_compact_batch(samples, features, snapshot)

    def run_summary() -> Any:
        return packer.pack_summaries(samples, features, snapshot)

    t0 = time.perf_counter()
    legacy_batch = run_legacy()
    legacy_ms = (time.perf_counter() - t0) * 1000.0

    peak_legacy = _measure_peak_bytes(run_legacy)
    peak_compact = _measure_peak_bytes(run_compact)
    peak_summary = _measure_peak_bytes(run_summary)

    # Parity spot-check every kiln between legacy and compact representations.
    parity_max = 0.0
    compact_batch = packer.pack_compact_batch(samples, features, snapshot)
    for legacy_frame, compact_frame in zip(legacy_batch.frames, compact_batch.frames):
        parity_max = max(parity_max, compact_vs_legacy_max_diff(compact_frame, legacy_frame))

    def reduction(base: int, value: int) -> float:
        return round((base - value) / base * 100.0, 2) if base else 0.0

    summary_reduction = reduction(peak_legacy, peak_summary)
    compact_reduction = reduction(peak_legacy, peak_compact)
    total_cells = sum(len(s.zones) for s in samples) * len(features)
    report = {
        "ok": True,
        "kiln_count": kiln_count,
        "feature_count": len(features),
        "valid_zone_feature_cells": total_cells,
        "padded_zone_width": legacy_batch.padded_zone_width,
        "peak_memory_bytes": {
            "legacy_nested": peak_legacy,
            "compact_flat_array": peak_compact,
            "streaming_summary": peak_summary,
        },
        "peak_memory_mb": {
            "legacy_nested": round(peak_legacy / 1e6, 3),
            "compact_flat_array": round(peak_compact / 1e6, 3),
            "streaming_summary": round(peak_summary / 1e6, 3),
        },
        "peak_reduction_pct": {
            "compact_flat_array": compact_reduction,
            "streaming_summary": summary_reduction,
        },
        "parity_max_abs_diff": parity_max,
        "parity_atol": PARITY_ATOL,
        "target_reduction_pct": MEMORY_TARGET_REDUCTION_PCT,
        "memory_target_met": summary_reduction >= MEMORY_TARGET_REDUCTION_PCT
        and compact_reduction >= MEMORY_TARGET_REDUCTION_PCT,
        "legacy_pack_wall_ms": round(legacy_ms, 2),
    }
    return report


# ---------------------------------------------------------------------------
# Randomized parity fuzz
# ---------------------------------------------------------------------------
def _random_features(rng: random.Random, n_features: int = 6) -> tuple[str, ...]:
    return V3_FEATURES[:n_features]


def run_packer_parity_fuzz(trials: int = 40, seed: int = 20261209) -> dict[str, Any]:
    rng = random.Random(seed)
    worst = 0.0
    order_violations = 0
    empty_cases = 0
    for trial in range(trials):
        features = _random_features(rng, rng.choice([3, 4, 7, 10]))
        welford = HumidityWelfordService(epsilon=1e-6)
        welford.observe_feature_dicts(
            [{name: rng.uniform(10.0, 70.0) for name in features} for _ in range(24)],
            features,
        )
        snapshot = welford.freeze_snapshot(features)
        packer = KilnFramePackService(welford)

        n_kilns = rng.randint(2, 9)
        samples: list[KilnFrameSampleInput] = []
        for i in range(n_kilns):
            if rng.random() < 0.18:
                zones: tuple[ZoneFeatureVector, ...] = ()
                empty_cases += 1
            else:
                nz = rng.randint(1, 9)
                zones = tuple(
                    ZoneFeatureVector(
                        zone_id=f"Z{z + 1}",
                        raw_fields={name: round(rng.uniform(0.0, 100.0), 6) for name in features},
                    )
                    for z in range(nz)
                )
            samples.append(
                KilnFrameSampleInput(
                    kiln_id=f"K{trial}-{i:02d}",
                    species=SPECIES_CODES[rng.randrange(len(SPECIES_CODES))],
                    schema_version=3,
                    config_hash=f"cfg-{trial}",
                    zones=zones,
                )
            )

        legacy_batch = packer.pack_batch(samples, features, snapshot)
        compact_batch = packer.pack_compact_batch(samples, features, snapshot)

        for sample, legacy_frame, compact_frame in zip(samples, legacy_batch.frames, compact_batch.frames):
            single = packer.pack_single(sample, features, snapshot)
            diff = max_frame_difference(single, legacy_frame)
            worst = max(worst, diff)
            cdiff = compact_vs_legacy_max_diff(compact_frame, single)
            worst = max(worst, cdiff)
            if diff >= PARITY_ATOL or cdiff >= PARITY_ATOL:
                raise AssertionError(
                    f"packer parity violation trial={trial} kiln={sample.kiln_id} "
                    f"legacy_diff={diff} compact_diff={cdiff}"
                )
            # Extra empty padding slots must not change pooled results.
            if len(sample.zones) > 0 and rng.random() < 0.5:
                wider = packer.pack_single(
                    sample, features, snapshot, pad_to_width=max(legacy_batch.padded_zone_width, len(sample.zones) + 3)
                )
                wdiff = max_frame_difference(single, wider)
                worst = max(worst, wdiff)
                if wdiff >= PARITY_ATOL:
                    raise AssertionError(f"padding-width parity violation {sample.kiln_id}: {wdiff}")

        # Species/order permutation invariance.
        shuffled = list(samples)
        rng.shuffle(shuffled)
        shuffled_batch = packer.pack_batch(shuffled, features, snapshot)
        base_by_id = {f.kiln_id: f for f in legacy_batch.frames}
        for frame in shuffled_batch.frames:
            base = base_by_id[frame.kiln_id]
            diff = max_frame_difference(base, frame)
            worst = max(worst, diff)
            if diff >= PARITY_ATOL:
                order_violations += 1
                raise AssertionError(f"order permutation violation kiln={frame.kiln_id}: {diff}")

    return {
        "ok": worst < PARITY_ATOL and order_violations == 0,
        "trials": trials,
        "empty_kiln_cases": empty_cases,
        "order_violations": order_violations,
        "max_abs_diff": worst,
        "atol": PARITY_ATOL,
    }


def _iso(epoch: float) -> str:
    import datetime

    return datetime.datetime.fromtimestamp(epoch, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def build_fuzz_payload(rng: random.Random, n_kilns: int) -> dict[str, Any]:
    base_ts = 1796745600.0  # 2026-12-09T08:00:00Z
    kilns: list[dict[str, Any]] = []
    for i in range(n_kilns):
        species = SPECIES_CODES[rng.randrange(len(SPECIES_CODES))]
        roll = rng.random()
        if roll < 0.12:
            zones: list[dict[str, Any]] = []
        else:
            nz = rng.choice([1, 2, 3, 5, 6, 7, 8])
            zones = []
            for zi in range(nz):
                probes = [
                    {
                        "probe_id": f"P-{i}-{zi}-LIVE",
                        "ts": _iso(base_ts - rng.randint(20, 240)),
                        "dry_bulb_c": round(rng.uniform(56.0, 70.0), 2),
                        "wet_bulb_c": round(rng.uniform(49.0, 57.0), 2),
                        "core_mc_pct": round(rng.uniform(11.5, 17.5), 2),
                        "shell_mc_pct": round(rng.uniform(9.5, 13.0), 2),
                    }
                ]
                if zi == 0 and rng.random() < 0.5:
                    # A stale-only zone that must use same-kiln peer fallback.
                    probes = [
                        {
                            "probe_id": f"P-{i}-{zi}-STALE",
                            "ts": _iso(base_ts - rng.randint(1200, 6000)),
                            "dry_bulb_c": 60.0,
                            "wet_bulb_c": 52.0,
                            "core_mc_pct": 15.0,
                            "shell_mc_pct": 11.5,
                        }
                    ]
                zones.append(
                    {
                        "zone_id": f"Z{zi + 1}",
                        "schema_version": rng.choice([1, 2, 3]),
                        "probes": probes,
                        "crack_labels": [],
                    }
                )
            if rng.random() < 0.3:
                zones.append(
                    {
                        "zone_id": f"Z-EXTRA-EMPTY-{i}",
                        "schema_version": 2,
                        "probes": [],
                        "crack_labels": [],
                    }
                )
        kilns.append(
            {
                "kiln_id": f"FUZZ-K{i:03d}",
                "species": species,
                "board_thickness_mm": rng.choice([30.0, 32.0, 38.0, 40.0, 45.0]),
                "schedule_ts": _iso(base_ts),
                "lookback_sec": 3600,
                "target_schema_version": 3,
                "zones": zones,
            }
        )
    rng.shuffle(kilns)
    return {"dataset_id": f"qa-fuzz-{rng.randrange(1 << 30)}", "kilns": kilns}


def run_engine_parity_fuzz(trials: int = 4, seed: int = 99173) -> dict[str, Any]:
    """End-to-end engine parity: mixed batch vs each kiln's single run."""
    rng = random.Random(seed)
    worst = 0.0
    compared_kilns = 0
    with tempfile.TemporaryDirectory(prefix="tkf_fuzz_") as tmp:
        tmp_path = Path(tmp)
        for trial in range(trials):
            payload = build_fuzz_payload(rng, rng.randint(2, 6))
            mix_db = tmp_path / f"mix_{trial}.sqlite3"
            mixed = TimberKilnEngine(db_path=mix_db).assemble_features(payload)
            mix_by_id = {f["kiln_id"]: f for f in mixed["frames"]}
            for i, kiln in enumerate(payload["kilns"]):
                solo_db = tmp_path / f"solo_{trial}_{i}.sqlite3"
                solo = TimberKilnEngine(db_path=solo_db).assemble_features({"kilns": [kiln]})
                solo_frame = solo["frames"][0]
                mix_frame = mix_by_id[kiln["kiln_id"]]
                compared_kilns += 1
                for name, value in solo_frame["pooled_mean"].items():
                    worst = max(worst, abs(value - mix_frame["pooled_mean"].get(name, 0.0)))
                for sm, ss in zip(mix_frame["zone_diagnostics"], solo_frame["zone_diagnostics"]):
                    if (sm["tier_used"], sm["selected_probe_id"]) != (
                        ss["tier_used"],
                        ss["selected_probe_id"],
                    ):
                        raise AssertionError(
                            f"tier/probe mismatch {kiln['kiln_id']} zone {sm['zone_id']}: "
                            f"mix={(sm['tier_used'], sm['selected_probe_id'])} "
                            f"solo={(ss['tier_used'], ss['selected_probe_id'])}"
                        )
                    for field_name in set(sm["bridged_fields"]) | set(ss["bridged_fields"]):
                        worst = max(
                            worst,
                            abs(
                                sm["bridged_fields"].get(field_name, 0.0)
                                - ss["bridged_fields"].get(field_name, 0.0)
                            ),
                        )
                if worst >= PARITY_ATOL and compared_kilns > 1:
                    raise AssertionError(f"engine parity drift worst={worst} at {kiln['kiln_id']}")
    return {
        "ok": worst < PARITY_ATOL,
        "engine_trials": trials,
        "compared_kilns": compared_kilns,
        "max_abs_diff": worst,
        "atol": PARITY_ATOL,
    }


def run_parity_fuzz(trials: int = 40, engine_trials: int = 4, seed: int = 20261209) -> dict[str, Any]:
    packer_report = run_packer_parity_fuzz(trials=trials, seed=seed)
    engine_report = run_engine_parity_fuzz(trials=engine_trials, seed=seed + 7)
    return {
        "ok": packer_report["ok"] and engine_report["ok"],
        "packer_fuzz": packer_report,
        "engine_fuzz": engine_report,
    }


# ---------------------------------------------------------------------------
# Fault replay: timeout retry idempotency + upgrade/rollback fencing + handover
# ---------------------------------------------------------------------------
def build_shift_payload() -> dict[str, Any]:
    rng = random.Random(20261209)
    return build_fuzz_payload(rng, 7)


def run_fault_replay(db_path: str | Path | None = None) -> dict[str, Any]:
    tmp_ctx: tempfile.TemporaryDirectory[str] | None = None
    if db_path is None:
        tmp_ctx = tempfile.TemporaryDirectory(prefix="tkf_replay_")
        db_path = Path(tmp_ctx.name) / "fault_replay.sqlite3"
    db_path = Path(db_path)
    engine = TimberKilnEngine(db_path=db_path)
    checks: list[dict[str, Any]] = []

    def check(name: str, cond: bool, detail: Any = "") -> None:
        checks.append({"name": name, "passed": bool(cond), "detail": detail})

    payload = build_shift_payload()
    kiln_count = len(payload["kilns"])
    batch_id = "SHIFT-HANDOVER-20261209"
    idem_key = "IDEMPOTENCY-SHIFT-0001"

    # Scenario A: batch issued; client times out waiting for the response and retries.
    first = engine.issue_schedule_batch(
        payload, batch_id=batch_id, idempotency_key=idem_key, shift_id="day_shift"
    )
    first_ids = [c.credential_id for c in first.credentials]
    check("A1_first_issue_all_kilns_signed", first.issued_count == kiln_count, first.counts())
    check("A1_first_issue_no_quarantine", first.quarantined_count == 0)

    retried = engine.issue_schedule_batch(
        payload, batch_id=batch_id, idempotency_key=idem_key, shift_id="day_shift"
    )
    retried_ids = [c.credential_id for c in retried.credentials]
    check("A2_timeout_retry_marked_replayed", retried.replayed is True)
    check("A2_timeout_retry_same_vouchers", sorted(first_ids) == sorted(retried_ids))
    check(
        "A2_timeout_retry_no_new_credential_rows",
        len(engine.issuance.store.list_credential_rows(batch_id)) == kiln_count,
        f"credential_rows={len(engine.issuance.store.list_credential_rows(batch_id))}",
    )

    # Retry without an idempotency key (same batch+payload): natural scope dedupe.
    plain_retry = engine.issue_schedule_batch(payload, batch_id=batch_id)
    check(
        "A3_plain_retry_reuses_all_vouchers",
        plain_retry.reused_count == kiln_count and plain_retry.issued_count == 0,
        plain_retry.counts(),
    )
    check(
        "A3_credential_table_stable",
        len(engine.issuance.store.list_credential_rows(batch_id)) == kiln_count,
    )

    # Credential signature verification + tamper rejection.
    credential = first.credentials[0]
    claims = engine.issuance.verify_token(credential.token)
    check("A4_credential_token_verifies", claims["credential_id"] == credential.credential_id)
    tampered_token = credential.token[:-2] + ("AA" if not credential.token.endswith("AA") else "BB")
    tamper_rejected = False
    try:
        engine.issuance.verify_token(tampered_token)
    except CredentialVerificationError:
        tamper_rejected = True
    check("A4_tampered_credential_rejected", tamper_rejected)

    # Scenario B: concurrent upgrade then rollback around an in-flight batch.
    up = engine.vault.upgrade(
        expected_version=1, target_schema_version=3, operator="concurrent_release", reason="v3 params"
    )
    hash_v3 = up.new_config_hash
    prepared_v3 = engine.prepare_schedule_batch(payload, batch_id="SHIFT-ROLLBACK-V3")
    check(
        "B1_inflight_batch_bound_to_v3_generation",
        all(r.config_hash == hash_v3 and r.contract_version == up.new_version for r in prepared_v3.results),
    )
    rb = engine.vault.rollback(
        expected_version=up.new_version, target_schema_version=2, operator="rollback_lead", reason="rollback v3"
    )
    hash_v2 = rb.new_config_hash

    stale_report = engine.issue_prepared(prepared_v3, operator="handover")
    check(
        "B2_rolled_back_params_quarantined",
        stale_report.quarantined_count == kiln_count and stale_report.issued_count == 0,
        stale_report.counts(),
    )
    check("B2_stale_batch_mints_no_credentials", len(stale_report.credentials) == 0)
    h3_archive = engine.store.query_archive_records(config_hash=hash_v3, limit=1000)
    check("B3_stale_features_absent_from_official_log", len(h3_archive) == 0, f"h3_rows={len(h3_archive)}")
    quarantine_rows = engine.issuance.store.list_quarantine_rows("SHIFT-ROLLBACK-V3")
    check("B3_quarantine_ledger_keeps_decisions", len(quarantine_rows) == kiln_count)

    # Mixed-generation subset: the gate signs only the still-current kiln results.
    import dataclasses

    stale_one = dataclasses.replace(prepared_v3.results[0], batch_id="SHIFT-MIXED", kiln_id="K-MIX-STALE")
    active_now = engine.vault.get_active_contract()
    current_one = dataclasses.replace(
        prepared_v3.results[1],
        batch_id="SHIFT-MIXED",
        kiln_id="K-MIX-CURRENT",
        contract_version=active_now.version,
        config_hash=active_now.config_hash,
        schema_version=active_now.schema_version,
    )
    mixed_report = engine.issuance.issue_results(
        batch_id="SHIFT-MIXED", results=[current_one, stale_one], shift_id="handover"
    )
    check(
        "B4_mixed_generation_only_current_signed",
        mixed_report.issued_count == 1 and mixed_report.quarantined_count == 1
        and {c.kiln_id for c in mixed_report.credentials} == {"K-MIX-CURRENT"},
        mixed_report.counts(),
    )
    mixed_archive = engine.store.query_archive_records(config_hash=hash_v3, limit=1000)
    check("B4_stale_subset_not_archived", all(r["kiln_id"] != "K-MIX-STALE" for r in mixed_archive))

    # Scenario C: partial retry of the quarantined rollback batch under restored v2.
    recovered = engine.retry_schedule_batch("SHIFT-ROLLBACK-V3")
    check(
        "C1_partial_retry_signs_recovered_kilns",
        recovered.issued_count == kiln_count and recovered.quarantined_count == 0,
        recovered.counts(),
    )
    check(
        "C1_recovered_vouchers_bound_to_restored_hash",
        all(c.config_hash == hash_v2 for c in recovered.credentials),
    )
    h2_archive = engine.store.query_archive_records(config_hash=hash_v2, limit=5000)
    h2_kiln_ids = {r["kiln_id"] for r in h2_archive}
    check(
        "C2_current_features_written_to_official_log",
        all(k["kiln_id"] in h2_kiln_ids for k in payload["kilns"]),
        f"h2_archive_rows={len(h2_archive)}",
    )

    # Scenario D: handover manifest + retained credentials export for reconciliation.
    export_path = Path(db_path).parent / "credentials_SHIFT-HANDOVER-20261209.json"
    export = engine.issuance.export_credentials(batch_id, export_path)
    check("D1_credentials_exported_atomically", export["ok"] and export_path.is_file(), export)
    handover = engine.issuance.build_handover_report(batch_id)
    check("D2_handover_manifest_hash_present", len(handover.manifest_hash) == 64 and handover.status == "COMPLETED")
    check("D2_handover_lists_all_vouchers", len(handover.credentials) == kiln_count)

    all_passed = all(c["passed"] for c in checks)
    report = {
        "ok": all_passed,
        "db_path": str(db_path),
        "checks_total": len(checks),
        "checks_passed": sum(1 for c in checks if c["passed"]),
        "checks": checks,
        "scenario_counts": {
            "shift_kilns": kiln_count,
            "credentials_batch_a": kiln_count,
            "quarantined_rollback_batch": kiln_count,
        },
    }
    if tmp_ctx is not None:
        # Keep the temp directory alive only for the duration of the call; the
        # caller gets the report; files are removed after checks are collected.
        tmp_ctx.cleanup()
    return report
