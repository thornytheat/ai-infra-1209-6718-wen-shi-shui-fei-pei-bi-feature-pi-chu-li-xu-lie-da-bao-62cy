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


def _step_vector(bench: BenchFrameInput, idx: int) -> tuple[float, ...]:
    rec = bench.bridged_records[idx]
    pt = bench.norm_points[idx]
    z = pt.z_scores
    shares = rec.npk_shares or {"N": 0.0, "P": 0.0, "K": 0.0}
    return (
        float(z.get("ec_ms_cm", 0.0)),
        float(z.get("ph_drift_delta", 0.0)),
        float(z.get("substrate_temp_c", 0.0)),
        float(z.get("moisture_kpa", 0.0)),
        float(rec.osmotic_mpa),
        float(rec.ca_mg_k_antagonism),
        float(shares.get("N", 0.0)),
        float(shares.get("P", 0.0)),
        float(shares.get("K", 0.0)),
    )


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


def pack_single_bench(
    bench: BenchFrameInput,
    target_len: int,
) -> PackedBenchFrame:
    """Pack a single bench to target_len using causal mask without cross-batch interference."""
    dim = len(FRAME_FEATURE_NAMES)
    valid_steps = min(len(bench.bridged_records), len(bench.norm_points), len(bench.resolved_probes))
    padded_steps = max(target_len, valid_steps, 1)

    valid_vectors: list[tuple[float, ...]] = [_step_vector(bench, i) for i in range(valid_steps)]
    mask: list[int] = [1] * valid_steps + [0] * (padded_steps - valid_steps)
    pad_row = tuple(0.0 for _ in range(dim))
    matrix: list[tuple[float, ...]] = valid_vectors + [pad_row] * (padded_steps - valid_steps)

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

    tier_counts: dict[str, int] = {
        "live_probe": 0,
        "greenhouse_zone_median": 0,
        "crop_stage_baseline": 0,
    }
    for pr in bench.resolved_probes[:valid_steps]:
        key = pr.tier_used.value
        tier_counts[key] = tier_counts.get(key, 0) + 1

    canonical = json.dumps(
        {
            "bench_id": bench.bench_id,
            "valid_steps": valid_steps,
            "pooled_vector": list(pooled),
            "valid_vectors": [list(v) for v in valid_vectors],
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    frame_digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    return PackedBenchFrame(
        bench_id=bench.bench_id,
        zone_id=bench.zone_id,
        crop_stage=bench.crop_stage,
        valid_steps=valid_steps,
        padded_steps=padded_steps,
        attention_mask=tuple(mask),
        padded_matrix=tuple(matrix),
        pooled_vector=pooled,
        dosing_urgency_score=urgency,
        frame_digest=frame_digest,
        truncated_future_count=bench.truncated_future_count,
        fallback_tier_counts=tier_counts,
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
    batch_canonical = json.dumps(
        {
            "target_version": target_version,
            "config_hash": config_hash,
            "digests": [p.frame_digest for p in packed],
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    batch_digest = hashlib.sha256(batch_canonical.encode("utf-8")).hexdigest()
    return PackedBatchFrame(
        target_version=target_version,
        config_hash=config_hash,
        batch_size=len(packed),
        max_seq_len=max_seq,
        feature_names=FRAME_FEATURE_NAMES,
        benches=tuple(packed),
        batch_digest=batch_digest,
    )
