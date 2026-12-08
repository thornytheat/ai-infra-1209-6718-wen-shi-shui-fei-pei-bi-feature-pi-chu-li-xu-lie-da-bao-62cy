"""Mask-propagated, per-sample locked batch frame packer guaranteeing batch invariance."""

from __future__ import annotations

import hashlib
import json
import math

from fertigation_feats.fert_batch_frame.contracts import (
    FRAME_FEATURE_NAMES,
    BenchFrameInput,
    PackedBatchFrame,
    PackedBenchFrame,
)


def vector_from_feature_row(feature: dict[str, Any], z_scores: dict[str, float]) -> tuple[float, ...]:
    """Build the canonical 9-D step vector from a bridged feature dict + z scores.

    Shared by the in-memory engine path and the checkpoint resume finalizer so
    both produce bit-identical vectors (and therefore digests/scores).
    """
    shares = feature.get("npk_shares") or {"N": 0.0, "P": 0.0, "K": 0.0}
    return (
        float(z_scores.get("ec_ms_cm", 0.0)),
        float(z_scores.get("ph_drift_delta", 0.0)),
        float(z_scores.get("substrate_temp_c", 0.0)),
        float(z_scores.get("moisture_kpa", 0.0)),
        float(feature.get("osmotic_mpa", 0.0)),
        float(feature.get("ca_mg_k_antagonism", 0.0)),
        float(shares.get("N", 0.0)),
        float(shares.get("P", 0.0)),
        float(shares.get("K", 0.0)),
    )


def _step_vector(bench: BenchFrameInput, idx: int) -> tuple[float, ...]:
    rec = bench.bridged_records[idx]
    pt = bench.norm_points[idx]
    feature = rec.to_feature_dict()
    return vector_from_feature_row(feature, pt.z_scores)


def _compute_dosing_urgency(pooled: tuple[float, ...], valid_steps: int) -> float:
    if valid_steps == 0:
        return 0.0
    ec_z, ph_z, _, moisture_z, osmotic_mpa, antagonism, _, _, _ = pooled
    raw_urgency = (
        0.38 * abs(ec_z)
        + 0.24 * abs(ph_z)
        + 0.22 * max(0.0, moisture_z)
        + 0.16 * max(0.0, antagonism - 1.0)
        + 0.10 * abs(osmotic_mpa)
    )
    score = 1.0 / (1.0 + math.exp(-max(-30.0, min(30.0, raw_urgency - 0.5))))
    return round(score, 9)


def _tier_counts_from_probes(resolved_probes: Any, valid_steps: int) -> dict[str, int]:
    tier_counts: dict[str, int] = {
        "live_probe": 0,
        "greenhouse_zone_median": 0,
        "crop_stage_baseline": 0,
    }
    for pr in resolved_probes[:valid_steps]:
        key = pr.tier_used.value
        tier_counts[key] = tier_counts.get(key, 0) + 1
    return tier_counts


def pack_bench_from_vectors(
    bench_id: str,
    zone_id: str,
    crop_stage: str,
    valid_vectors: list[tuple[float, ...]] | tuple[tuple[float, ...], ...],
    tier_counts: dict[str, int],
    target_len: int,
    truncated_future_count: int = 0,
) -> PackedBenchFrame:
    """Pack an already-computed per-step 9-D vector sequence.

    This is the streaming/resume entry point: the resumed pipeline reconstructs
    the exact same vectors the single-pass engine would produce from checkpointed
    Welford state and spilled bridge rows, then runs the identical masking,
    pooling, dosing-score and digest math as :func:`pack_single_bench`.
    """
    dim = len(FRAME_FEATURE_NAMES)
    vectors = list(valid_vectors)
    valid_steps = len(vectors)
    padded_steps = max(target_len, valid_steps, 1)

    mask: list[int] = [1] * valid_steps + [0] * (padded_steps - valid_steps)
    pad_row = tuple(0.0 for _ in range(dim))
    matrix: list[tuple[float, ...]] = vectors + [pad_row] * (padded_steps - valid_steps)

    if valid_steps == 0:
        pooled = pad_row
    else:
        sums = [0.0] * dim
        for row_idx in range(padded_steps):
            m = mask[row_idx]
            if m == 0:
                continue
            vec = matrix[row_idx]
            for d in range(dim):
                sums[d] += vec[d] * m
        pooled = tuple(round(s / valid_steps, 12) for s in sums)

    urgency = _compute_dosing_urgency(pooled, valid_steps)

    canonical = json.dumps(
        {
            "bench_id": bench_id,
            "valid_steps": valid_steps,
            "pooled_vector": list(pooled),
            "valid_vectors": [list(v) for v in vectors],
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    frame_digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    return PackedBenchFrame(
        bench_id=bench_id,
        zone_id=zone_id,
        crop_stage=crop_stage,
        valid_steps=valid_steps,
        padded_steps=padded_steps,
        attention_mask=tuple(mask),
        padded_matrix=tuple(matrix),
        pooled_vector=pooled,
        dosing_urgency_score=urgency,
        frame_digest=frame_digest,
        truncated_future_count=truncated_future_count,
        fallback_tier_counts=dict(tier_counts),
    )


def pack_single_bench(
    bench: BenchFrameInput,
    target_len: int,
) -> PackedBenchFrame:
    """Pack a single bench to target_len using causal mask without cross-batch interference."""
    valid_steps = min(len(bench.bridged_records), len(bench.norm_points), len(bench.resolved_probes))
    valid_vectors: list[tuple[float, ...]] = [_step_vector(bench, i) for i in range(valid_steps)]
    tier_counts = _tier_counts_from_probes(bench.resolved_probes, valid_steps)
    return pack_bench_from_vectors(
        bench_id=bench.bench_id,
        zone_id=bench.zone_id,
        crop_stage=bench.crop_stage,
        valid_vectors=valid_vectors,
        tier_counts=tier_counts,
        target_len=target_len,
        truncated_future_count=bench.truncated_future_count,
    )


def build_packed_batch(
    packed_benches: list[PackedBenchFrame] | tuple[PackedBenchFrame, ...],
    target_version: str,
    config_hash: str,
    min_pad_len: int = 1,
) -> PackedBatchFrame:
    """Assemble the batch digest envelope over already-packed bench frames."""
    max_seq = max([min_pad_len] + [p.valid_steps for p in packed_benches])
    batch_canonical = json.dumps(
        {
            "target_version": target_version,
            "config_hash": config_hash,
            "digests": [p.frame_digest for p in packed_benches],
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    batch_digest = hashlib.sha256(batch_canonical.encode("utf-8")).hexdigest()
    return PackedBatchFrame(
        target_version=target_version,
        config_hash=config_hash,
        batch_size=len(packed_benches),
        max_seq_len=max_seq,
        feature_names=FRAME_FEATURE_NAMES,
        benches=tuple(packed_benches),
        batch_digest=batch_digest,
    )


def pack_batch_frames(
    benches: list[BenchFrameInput],
    target_version: str,
    config_hash: str,
    min_pad_len: int = 1,
) -> PackedBatchFrame:
    """Pack benches into padded rectangular frame preserving strict batch=1 invariance."""
    max_seq = max(
        [min_pad_len]
        + [
            min(len(b.bridged_records), len(b.norm_points), len(b.resolved_probes))
            for b in benches
        ]
    )
    packed = [pack_single_bench(b, target_len=max_seq) for b in benches]
    return build_packed_batch(
        packed_benches=packed,
        target_version=target_version,
        config_hash=config_hash,
        min_pad_len=min_pad_len,
    )
