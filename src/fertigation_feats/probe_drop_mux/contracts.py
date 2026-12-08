"""Typed data contracts for three-tier sensor dropout fallback and OOD detection."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class FallbackTier(str, Enum):
    """Deterministic priority chain when drip probes drop offline or fail OOD check."""

    LIVE_PROBE = "live_probe"
    GREENHOUSE_ZONE_MEDIAN = "greenhouse_zone_median"
    CROP_STAGE_BASELINE = "crop_stage_baseline"


@dataclass(frozen=True)
class ResolvedProbeReading:
    """Resolved sensor reading after calibration, Helmholtz OOD check, and fallback."""

    event_id: str
    zone_id: str
    crop_stage: str
    tier_used: FallbackTier
    ec_ms_cm: float
    ph: float
    substrate_temp_c: float
    moisture_kpa: float
    nitrate_meq_l: float
    phosphate_meq_l: float
    potassium_meq_l: float
    calcium_meq_l: float
    magnesium_meq_l: float
    calibrated_prob: float
    helmholtz_energy: float
    total_energy: float
    ood_rejected: bool
    rejection_reason: str
    config_hash: str
    cache_hit: bool = False

    def to_payload_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "zone_id": self.zone_id,
            "crop_stage": self.crop_stage,
            "tier_used": self.tier_used.value,
            "ec_ms_cm": self.ec_ms_cm,
            "ph": self.ph,
            "substrate_temp_c": self.substrate_temp_c,
            "moisture_kpa": self.moisture_kpa,
            "nitrate_meq_l": self.nitrate_meq_l,
            "phosphate_meq_l": self.phosphate_meq_l,
            "potassium_meq_l": self.potassium_meq_l,
            "calcium_meq_l": self.calcium_meq_l,
            "magnesium_meq_l": self.magnesium_meq_l,
            "calibrated_prob": self.calibrated_prob,
            "helmholtz_energy": self.helmholtz_energy,
            "total_energy": self.total_energy,
            "ood_rejected": self.ood_rejected,
            "rejection_reason": self.rejection_reason,
            "config_hash": self.config_hash,
            "cache_hit": self.cache_hit,
        }


@dataclass(frozen=True)
class CalibrationSummary:
    """Comparison of uncalibrated vs temperature-scaled Expected Calibration Error."""

    uncalibrated_ece: float
    calibrated_ece: float
    temperature: float
    sample_count: int


@dataclass(frozen=True)
class MuxBatchSummary:
    """Aggregated fallback distribution and OOD rejection counts across a bench."""

    bench_id: str
    total_events: int
    live_probe_count: int
    zone_median_count: int
    stage_baseline_count: int
    ood_rejected_count: int
    live_probe_ratio: float
    status: str
    resolved_readings: tuple[ResolvedProbeReading, ...]

    def to_summary_dict(self) -> dict[str, Any]:
        return {
            "bench_id": self.bench_id,
            "total_events": self.total_events,
            "live_probe_count": self.live_probe_count,
            "zone_median_count": self.zone_median_count,
            "stage_baseline_count": self.stage_baseline_count,
            "ood_rejected_count": self.ood_rejected_count,
            "live_probe_ratio": self.live_probe_ratio,
            "status": self.status,
        }
