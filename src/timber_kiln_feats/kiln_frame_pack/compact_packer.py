"""Memory-efficient compact frame packing.

The legacy :mod:`batch_frame_packer` retains nested Python tuples of freshly
allocated floats for both raw and normalized matrices of every kiln, which is
the dominant peak when assembling thousand-kiln mixed batches during peak
hours.  This module provides two lower-memory representations that keep the
exact same per-slot normalization and masked pooling semantics:

* :class:`CompactKilnFrame` stores valid-zone normalized values in a flat
  ``array('d')`` buffer (8 bytes per cell instead of a Python float object plus
  tuple reference) and carries a content digest;
* :class:`KilnFrameSummary` keeps only the masked pooled statistics, mask and
  digest -- no per-zone matrices at all -- for the scheduling issuance path.

Padding slots are never written to the flat buffer and never enter pooling,
so long/short kiln mixes, species permutations and extra empty slots produce
identical per-kiln results to the single-run legacy path (max diff < 1e-9).
"""

from __future__ import annotations

from array import array
from dataclasses import dataclass
import hashlib
import math
import struct
from typing import Sequence

from timber_kiln_feats.core import InvalidKilnInputError
from timber_kiln_feats.humidity_welford.contracts import WelfordFrozenSnapshot
from timber_kiln_feats.humidity_welford.service import HumidityWelfordService
from timber_kiln_feats.kiln_frame_pack.contracts import (
    KilnFrameSampleInput,
    PackedKilnFrame,
)

_DOUBLE_BE = struct.Struct(">d")


@dataclass(frozen=True)
class CompactKilnFrame:
    """Compact per-kiln frame with flat valid-slot normalized values."""

    kiln_id: str
    species: str
    schema_version: int
    config_hash: str
    feature_names: tuple[str, ...]
    valid_zone_count: int
    padded_zone_width: int
    valid_mask: tuple[int, ...]
    normalized_flat: array
    pooled_mean: dict[str, float]
    pooled_max: dict[str, float]
    status_code: str
    digest: str


@dataclass(frozen=True)
class KilnFrameSummary:
    """Matrix-free per-kiln frame summary used by the scheduling pipeline."""

    kiln_id: str
    species: str
    schema_version: int
    config_hash: str
    feature_names: tuple[str, ...]
    valid_zone_count: int
    padded_zone_width: int
    valid_mask: tuple[int, ...]
    pooled_mean: dict[str, float]
    pooled_max: dict[str, float]
    status_code: str
    digest: str


@dataclass(frozen=True)
class CompactKilnBatch:
    batch_size: int
    padded_zone_width: int
    feature_names: tuple[str, ...]
    frames: tuple[CompactKilnFrame, ...]
    config_hash: str


def _validate_width(sample: KilnFrameSampleInput, ordered_names: tuple[str, ...], pad_to_width: int) -> int:
    if not ordered_names:
        raise InvalidKilnInputError("feature_names cannot be empty", error_code="E_EMPTY_FEATURE_SCHEMA")
    if pad_to_width < len(sample.zones):
        raise InvalidKilnInputError(
            f"pad_to_width={pad_to_width} < valid zones={len(sample.zones)} for {sample.kiln_id}",
            error_code="E_PAD_WIDTH_UNDERFLOW",
        )
    return pad_to_width


def _digest_start(ordered_names: Sequence[str], valid_count: int, mask: Sequence[int]) -> "hashlib._Hash":
    h = hashlib.sha256()
    h.update(("|".join(ordered_names)).encode("utf-8"))
    h.update(b"\x00")
    h.update(str(valid_count).encode("ascii"))
    h.update(b"\x00")
    h.update(bytes(mask))
    h.update(b"\x00")
    return h


def _accumulate_kiln(
    sample: KilnFrameSampleInput,
    ordered_names: tuple[str, ...],
    snapshot: WelfordFrozenSnapshot,
    welford_service: HumidityWelfordService,
    width: int,
    *,
    keep_flat: bool,
) -> tuple[tuple[int, ...], dict[str, float], dict[str, float], str, str, array | None]:
    """Stream normalized zone values with masked online pooling.

    When ``keep_flat`` is False no per-zone matrix/array is retained: values
    are consumed column-by-column into sums/max and the digest hash.
    """
    f_count = len(ordered_names)
    valid_count = len(sample.zones)
    mask = tuple([1] * valid_count + [0] * (width - valid_count))

    flat = array("d") if keep_flat else None
    digest_hash = _digest_start(ordered_names, valid_count, mask)
    col_sum = [0.0] * f_count
    col_max = [-math.inf] * f_count

    for zone in sample.zones:
        selected_raw = {name: float(zone.raw_fields.get(name, 0.0)) for name in ordered_names}
        normed = welford_service.normalize_with_snapshot(snapshot, selected_raw)
        for c, name in enumerate(ordered_names):
            value = float(normed[name].normalized_value)
            col_sum[c] += value
            if value > col_max[c]:
                col_max[c] = value
            digest_hash.update(_DOUBLE_BE.pack(value))
            if flat is not None:
                flat.append(value)

    if valid_count == 0:
        pooled_mean = {name: 0.0 for name in ordered_names}
        pooled_max = {name: 0.0 for name in ordered_names}
        status = "EMPTY_ZONE_FRAME"
    else:
        pooled_mean = {name: col_sum[c] / valid_count for c, name in enumerate(ordered_names)}
        pooled_max = {
            name: (0.0 if not math.isfinite(col_max[c]) else col_max[c])
            for c, name in enumerate(ordered_names)
        }
        status = "OK"

    return mask, pooled_mean, pooled_max, status, digest_hash.hexdigest(), flat


def pack_single_kiln_compact(
    sample: KilnFrameSampleInput,
    feature_names: Sequence[str],
    snapshot: WelfordFrozenSnapshot,
    welford_service: HumidityWelfordService,
    pad_to_width: int | None = None,
    pad_value: float = 0.0,  # noqa: ARG001 - padding is represented by the mask only
) -> CompactKilnFrame:
    """Pack one kiln into a flat double buffer with masked online pooling."""
    ordered_names = tuple(feature_names)
    width = max(1, len(sample.zones)) if pad_to_width is None else int(pad_to_width)
    _validate_width(sample, ordered_names, width)
    mask, pooled_mean, pooled_max, status, digest, flat = _accumulate_kiln(
        sample, ordered_names, snapshot, welford_service, width, keep_flat=True
    )
    assert flat is not None
    return CompactKilnFrame(
        kiln_id=sample.kiln_id,
        species=sample.species,
        schema_version=sample.schema_version,
        config_hash=sample.config_hash,
        feature_names=ordered_names,
        valid_zone_count=len(sample.zones),
        padded_zone_width=width,
        valid_mask=mask,
        normalized_flat=flat,
        pooled_mean=pooled_mean,
        pooled_max=pooled_max,
        status_code=status,
        digest=digest,
    )


def pack_single_kiln_summary(
    sample: KilnFrameSampleInput,
    feature_names: Sequence[str],
    snapshot: WelfordFrozenSnapshot,
    welford_service: HumidityWelfordService,
    pad_to_width: int | None = None,
) -> KilnFrameSummary:
    """Pack one kiln as a matrix-free masked summary (lowest peak memory)."""
    ordered_names = tuple(feature_names)
    width = max(1, len(sample.zones)) if pad_to_width is None else int(pad_to_width)
    _validate_width(sample, ordered_names, width)
    mask, pooled_mean, pooled_max, status, digest, _flat = _accumulate_kiln(
        sample, ordered_names, snapshot, welford_service, width, keep_flat=False
    )
    return KilnFrameSummary(
        kiln_id=sample.kiln_id,
        species=sample.species,
        schema_version=sample.schema_version,
        config_hash=sample.config_hash,
        feature_names=ordered_names,
        valid_zone_count=len(sample.zones),
        padded_zone_width=width,
        valid_mask=mask,
        pooled_mean=pooled_mean,
        pooled_max=pooled_max,
        status_code=status,
        digest=digest,
    )


def compact_frame_summary(frame: CompactKilnFrame) -> KilnFrameSummary:
    return KilnFrameSummary(
        kiln_id=frame.kiln_id,
        species=frame.species,
        schema_version=frame.schema_version,
        config_hash=frame.config_hash,
        feature_names=frame.feature_names,
        valid_zone_count=frame.valid_zone_count,
        padded_zone_width=frame.padded_zone_width,
        valid_mask=frame.valid_mask,
        pooled_mean=dict(frame.pooled_mean),
        pooled_max=dict(frame.pooled_max),
        status_code=frame.status_code,
        digest=frame.digest,
    )


def pack_batch_compact(
    samples: Sequence[KilnFrameSampleInput],
    feature_names: Sequence[str],
    snapshot: WelfordFrozenSnapshot,
    welford_service: HumidityWelfordService,
    min_pad_width: int = 1,
    max_zones_cap: int = 64,
    pad_value: float = 0.0,
) -> CompactKilnBatch:
    """Dynamic-padding mixed batch packed into compact per-kiln flat frames."""
    ordered_names = tuple(feature_names)
    if not samples:
        return CompactKilnBatch(
            batch_size=0,
            padded_zone_width=0,
            feature_names=ordered_names,
            frames=(),
            config_hash="",
        )
    max_len = max(len(s.zones) for s in samples)
    if max_len > max_zones_cap:
        raise InvalidKilnInputError(
            f"Kiln zone count {max_len} exceeds cap {max_zones_cap}",
            error_code="E_ZONE_COUNT_EXCEEDS_CAP",
        )
    target_width = max(int(min_pad_width), max_len)
    frames = tuple(
        pack_single_kiln_compact(
            sample=sample,
            feature_names=ordered_names,
            snapshot=snapshot,
            welford_service=welford_service,
            pad_to_width=target_width,
            pad_value=pad_value,
        )
        for sample in samples
    )
    return CompactKilnBatch(
        batch_size=len(frames),
        padded_zone_width=target_width,
        feature_names=ordered_names,
        frames=frames,
        config_hash=samples[0].config_hash,
    )


def pack_batch_summaries(
    samples: Sequence[KilnFrameSampleInput],
    feature_names: Sequence[str],
    snapshot: WelfordFrozenSnapshot,
    welford_service: HumidityWelfordService,
    min_pad_width: int = 1,
    max_zones_cap: int = 64,
    pad_value: float = 0.0,  # noqa: ARG001
) -> tuple[KilnFrameSummary, ...]:
    """Pack a batch via true streaming accumulation; no matrices are retained."""
    ordered_names = tuple(feature_names)
    if not samples:
        return ()
    max_len = max(len(s.zones) for s in samples)
    if max_len > max_zones_cap:
        raise InvalidKilnInputError(
            f"Kiln zone count {max_len} exceeds cap {max_zones_cap}",
            error_code="E_ZONE_COUNT_EXCEEDS_CAP",
        )
    target_width = max(int(min_pad_width), max_len)
    return tuple(
        pack_single_kiln_summary(
            sample=sample,
            feature_names=ordered_names,
            snapshot=snapshot,
            welford_service=welford_service,
            pad_to_width=target_width,
        )
        for sample in samples
    )


def compact_vs_legacy_max_diff(compact: CompactKilnFrame, legacy: PackedKilnFrame) -> float:
    """Max deviation on valid slots and pooled summaries between the two paths."""
    if compact.kiln_id != legacy.kiln_id:
        raise InvalidKilnInputError("Kiln id mismatch while comparing frames", error_code="E_PARITY_MISMATCH")
    if compact.valid_zone_count != legacy.valid_zone_count:
        raise InvalidKilnInputError("Mismatched valid_zone_count", error_code="E_PARITY_MISMATCH")
    if compact.feature_names != legacy.feature_names:
        raise InvalidKilnInputError("Mismatched feature_names", error_code="E_PARITY_MISMATCH")
    f_count = len(compact.feature_names)
    max_diff = 0.0
    for r in range(compact.valid_zone_count):
        for c in range(f_count):
            diff = abs(compact.normalized_flat[r * f_count + c] - legacy.normalized_matrix[r][c])
            if diff > max_diff:
                max_diff = diff
    for name in compact.feature_names:
        max_diff = max(
            max_diff,
            abs(compact.pooled_mean[name] - legacy.pooled_mean[name]),
            abs(compact.pooled_max[name] - legacy.pooled_max[name]),
        )
    return max_diff
