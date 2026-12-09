"""Batch-invariant padded kiln scheduling feature frame packer."""

from __future__ import annotations

from timber_kiln_feats.kiln_frame_pack.batch_frame_packer import max_frame_difference
from timber_kiln_feats.kiln_frame_pack.compact_packer import (
    CompactKilnBatch,
    CompactKilnFrame,
    KilnFrameSummary,
    compact_vs_legacy_max_diff,
    pack_batch_compact,
    pack_batch_summaries,
    pack_single_kiln_compact,
    pack_single_kiln_summary,
)
from timber_kiln_feats.kiln_frame_pack.contracts import (
    KilnBatchFrame,
    KilnFrameSampleInput,
    PackedKilnFrame,
    ZoneFeatureVector,
)
from timber_kiln_feats.kiln_frame_pack.service import KilnFramePackService

__all__ = [
    "CompactKilnBatch",
    "CompactKilnFrame",
    "KilnBatchFrame",
    "KilnFramePackService",
    "KilnFrameSampleInput",
    "KilnFrameSummary",
    "PackedKilnFrame",
    "ZoneFeatureVector",
    "compact_vs_legacy_max_diff",
    "max_frame_difference",
    "pack_batch_compact",
    "pack_batch_summaries",
    "pack_single_kiln_compact",
    "pack_single_kiln_summary",
]
