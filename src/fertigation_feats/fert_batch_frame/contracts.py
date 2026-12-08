"""Typed contracts for batch-invariant padded fertigation feature frames."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from fertigation_feats.ec_schema_bridge.contracts import BridgedSchemaRecord
from fertigation_feats.probe_drop_mux.contracts import ResolvedProbeReading
from fertigation_feats.soil_welford_norm.contracts import NormalizedSubstratePoint

FRAME_FEATURE_NAMES: tuple[str, ...] = (
    "ec_z",
    "ph_drift_z",
    "temp_z",
    "moisture_z",
    "osmotic_mpa",
    "ca_mg_k_antagonism",
    "n_share",
    "p_share",
    "k_share",
)


@dataclass(frozen=True)
class BenchFrameInput:
    """Single greenhouse bench sequence ready for batch-invariant frame packing."""

    bench_id: str
    zone_id: str
    crop_stage: str
    bridged_records: tuple[BridgedSchemaRecord, ...]
    norm_points: tuple[NormalizedSubstratePoint, ...]
    resolved_probes: tuple[ResolvedProbeReading, ...]
    truncated_future_count: int = 0


@dataclass(frozen=True)
class PackedBenchFrame:
    """Padded feature matrix, mask, and pooled summary for one bench."""

    bench_id: str
    zone_id: str
    crop_stage: str
    valid_steps: int
    padded_steps: int
    attention_mask: tuple[int, ...]
    padded_matrix: tuple[tuple[float, ...], ...]
    pooled_vector: tuple[float, ...]
    dosing_urgency_score: float
    frame_digest: str
    truncated_future_count: int
    fallback_tier_counts: dict[str, int]

    def to_dict(self) -> dict[str, Any]:
        return {
            "bench_id": self.bench_id,
            "zone_id": self.zone_id,
            "crop_stage": self.crop_stage,
            "valid_steps": self.valid_steps,
            "padded_steps": self.padded_steps,
            "attention_mask": list(self.attention_mask),
            "padded_matrix": [list(row) for row in self.padded_matrix],
            "pooled_vector": list(self.pooled_vector),
            "dosing_urgency_score": self.dosing_urgency_score,
            "frame_digest": self.frame_digest,
            "truncated_future_count": self.truncated_future_count,
            "fallback_tier_counts": dict(self.fallback_tier_counts),
        }


@dataclass(frozen=True)
class PackedBatchFrame:
    """Batch of uniformly padded bench frames preserving strict single-bench invariance."""

    target_version: str
    config_hash: str
    batch_size: int
    max_seq_len: int
    feature_names: tuple[str, ...]
    benches: tuple[PackedBenchFrame, ...]
    batch_digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "target_version": self.target_version,
            "config_hash": self.config_hash,
            "batch_size": self.batch_size,
            "max_seq_len": self.max_seq_len,
            "feature_names": list(self.feature_names),
            "batch_digest": self.batch_digest,
            "benches": [b.to_dict() for b in self.benches],
        }
