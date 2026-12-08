"""Typed contracts for multi-generation fertigation schema bridging (v1 -> v2 -> v3)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class OsmoticBinRule:
    """Half-open [low, high) EC osmotic interval for a specific crop stage."""

    label: str
    low_inclusive: float
    high_exclusive: float

    def contains(self, ec_ms_cm: float) -> bool:
        return self.low_inclusive <= ec_ms_cm < self.high_exclusive


@dataclass(frozen=True)
class BridgedSchemaRecord:
    """Canonical feature representation projected onto target contract generation."""

    event_id: str
    source_version: str
    target_version: str
    crop_stage: str
    ec_ms_cm: float
    ph: float
    substrate_temp_c: float
    moisture_kpa: float
    osmotic_bin: str
    ph_drift_delta: float
    osmotic_mpa: float
    npk_shares: dict[str, float]
    ca_mg_k_antagonism: float
    migrated_fields: tuple[str, ...]
    defaulted_fields: tuple[str, ...]
    config_hash: str
    cache_hit: bool = False

    def to_feature_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "source_version": self.source_version,
            "target_version": self.target_version,
            "crop_stage": self.crop_stage,
            "ec_ms_cm": self.ec_ms_cm,
            "ph": self.ph,
            "substrate_temp_c": self.substrate_temp_c,
            "moisture_kpa": self.moisture_kpa,
            "osmotic_bin": self.osmotic_bin,
            "ph_drift_delta": self.ph_drift_delta,
            "osmotic_mpa": self.osmotic_mpa,
            "npk_shares": dict(self.npk_shares),
            "ca_mg_k_antagonism": self.ca_mg_k_antagonism,
            "migrated_fields": list(self.migrated_fields),
            "defaulted_fields": list(self.defaulted_fields),
            "config_hash": self.config_hash,
            "cache_hit": self.cache_hit,
        }


@dataclass(frozen=True)
class SchemaMigrationReport:
    """Summary of schema adaptation across a bench or batch."""

    target_version: str
    config_hash: str
    records: tuple[BridgedSchemaRecord, ...]
    cache_hits: int
    cache_misses: int
    invalidations_observed: int
