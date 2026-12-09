"""Tests for compact memory-efficient frame packing and the 30% memory target."""

from __future__ import annotations

import random
import unittest

from timber_kiln_feats.humidity_welford import HumidityWelfordService
from timber_kiln_feats.kiln_frame_pack import (
    KilnFramePackService,
    KilnFrameSampleInput,
    ZoneFeatureVector,
    compact_vs_legacy_max_diff,
    max_frame_difference,
)
from timber_kiln_feats.qa_toolkit import (
    MEMORY_TARGET_REDUCTION_PCT,
    benchmark_frame_memory,
    build_thousand_kiln_samples,
)

FEATURES = (
    "dry_bulb_c",
    "wet_bulb_c",
    "core_mc_pct",
    "shell_mc_pct",
    "wet_bulb_depression_c",
    "emc_pct",
    "moisture_gradient_pct_per_mm",
)


def _snapshot(features=FEATURES, seed: int = 7):
    rng = random.Random(seed)
    welford = HumidityWelfordService(epsilon=1e-6)
    welford.observe_feature_dicts(
        [{name: rng.uniform(10.0, 70.0) for name in features} for _ in range(20)],
        features,
    )
    return welford, welford.freeze_snapshot(features)


class TestCompactFrameParity(unittest.TestCase):
    def test_compact_matches_legacy_for_long_short_mix_and_empty_slots(self) -> None:
        welford, snapshot = _snapshot()
        packer = KilnFramePackService(welford)
        rng = random.Random(11)
        samples = [
            KilnFrameSampleInput(
                kiln_id="K-SHORT",
                species="white_oak",
                schema_version=2,
                config_hash="h",
                zones=(ZoneFeatureVector("Z1", {n: 60.0 + i for i, n in enumerate(FEATURES[:3])}),),
            ),
            KilnFrameSampleInput(
                kiln_id="K-LONG",
                species="scots_pine",
                schema_version=3,
                config_hash="h",
                zones=tuple(
                    ZoneFeatureVector(
                        f"Z{z}",
                        {name: rng.uniform(40.0, 80.0) for name in FEATURES},
                    )
                    for z in range(8)
                ),
            ),
            KilnFrameSampleInput(
                kiln_id="K-EMPTY",
                species="asian_ash",
                schema_version=2,
                config_hash="h",
                zones=(),
            ),
        ]
        legacy_batch = packer.pack_batch(samples, FEATURES, snapshot)
        compact_batch = packer.pack_compact_batch(samples, FEATURES, snapshot)
        summaries = packer.pack_summaries(samples, FEATURES, snapshot)

        self.assertEqual(legacy_batch.padded_zone_width, 8)
        self.assertEqual(compact_batch.padded_zone_width, 8)
        for legacy_frame, compact_frame, summary in zip(
            legacy_batch.frames, compact_batch.frames, summaries
        ):
            sample = _sample_for(samples, legacy_frame.kiln_id)
            single = packer.pack_single(sample, FEATURES, snapshot)
            self.assertLess(max_frame_difference(single, legacy_frame), 1e-9)
            self.assertLess(compact_vs_legacy_max_diff(compact_frame, legacy_frame), 1e-9)
            self.assertEqual(summary.digest, compact_frame.digest)
            for name in FEATURES:
                self.assertAlmostEqual(
                    summary.pooled_mean[name], compact_frame.pooled_mean[name], places=12
                )

    def test_permutation_and_extra_padding_invariant(self) -> None:
        welford, snapshot = _snapshot(seed=21)
        packer = KilnFramePackService(welford)
        rng = random.Random(22)
        samples = [
            KilnFrameSampleInput(
                kiln_id=f"K{i}",
                species=["white_oak", "black_walnut", "european_beech"][i % 3],
                schema_version=3,
                config_hash="h",
                zones=tuple(
                    ZoneFeatureVector(f"Z{z}", {n: rng.uniform(0.0, 100.0) for n in FEATURES})
                    for z in range(rng.randint(1, 7))
                ),
            )
            for i in range(6)
        ]
        base = packer.pack_batch(samples, FEATURES, snapshot)
        shuffled = list(reversed(samples))
        shuffled_batch = packer.pack_batch(shuffled, FEATURES, snapshot)
        base_by_id = {f.kiln_id: f for f in base.frames}
        for frame in shuffled_batch.frames:
            diff = max_frame_difference(base_by_id[frame.kiln_id], frame)
            self.assertLess(diff, 1e-9)


class TestThousandKilnMemoryTarget(unittest.TestCase):
    def test_benchmark_reports_at_least_30_percent_peak_reduction(self) -> None:
        report = benchmark_frame_memory(kiln_count=1000, seed=20261209)
        self.assertEqual(report["kiln_count"], 1000)
        self.assertEqual(report["parity_max_abs_diff"], 0.0)
        peaks = report["peak_memory_bytes"]
        self.assertLessEqual(
            peaks["streaming_summary"],
            (1.0 - MEMORY_TARGET_REDUCTION_PCT / 100.0) * peaks["legacy_nested"],
        )
        self.assertLessEqual(
            peaks["compact_flat_array"],
            (1.0 - MEMORY_TARGET_REDUCTION_PCT / 100.0) * peaks["legacy_nested"],
        )
        self.assertTrue(report["memory_target_met"])
        self.assertGreaterEqual(
            report["peak_reduction_pct"]["streaming_summary"], MEMORY_TARGET_REDUCTION_PCT
        )
        self.assertGreaterEqual(
            report["peak_reduction_pct"]["compact_flat_array"], MEMORY_TARGET_REDUCTION_PCT
        )

    def test_thousand_sample_shape_is_mixed_long_and_short(self) -> None:
        samples, features, _snapshot = build_thousand_kiln_samples(1000)
        zone_counts = sorted(len(s.zones) for s in samples)
        self.assertEqual(len(samples), 1000)
        self.assertLess(zone_counts[0], 3)          # short kilns exist
        self.assertGreaterEqual(zone_counts[-1], 7)  # long kilns exist
        self.assertEqual(len(features), 10)


def _sample_for(samples, kiln_id):
    return next(s for s in samples if s.kiln_id == kiln_id)


if __name__ == "__main__":
    unittest.main()
