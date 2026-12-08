"""Public service facade for three-tier probe dropout fallback and OOD rejection."""

from __future__ import annotations

from typing import Any

from fertigation_feats.core.fert_wal_store import ConfigCacheRegistry
from fertigation_feats.probe_drop_mux.contracts import (
    CalibrationSummary,
    MuxBatchSummary,
    ResolvedProbeReading,
)
from fertigation_feats.probe_drop_mux.zone_probe_fallback import (
    digest_probe_input,
    evaluate_temperature_calibration,
    resolve_probe_with_fallback,
    summarize_mux_batch,
)


class ProbeDropMuxService:
    """Resolves probe streams with Helmholtz OOD gate and config_hash cache invalidation."""

    MODULE_NAME = "probe_drop_mux"

    def __init__(self, cache_registry: ConfigCacheRegistry | None = None) -> None:
        self._registry = cache_registry or ConfigCacheRegistry()
        self.invalidations_observed = 0
        self._registry.register_module(self.MODULE_NAME, self._on_invalidate)

    def _on_invalidate(self, old_hash: str, new_hash: str) -> None:
        if old_hash != new_hash:
            self.invalidations_observed += 1

    def resolve_event(
        self,
        event: dict[str, Any],
        zone_id: str,
        crop_stage: str,
        policy: dict[str, Any],
        zones_cfg: dict[str, Any],
        config_hash: str,
    ) -> ResolvedProbeReading:
        upstream_digest = digest_probe_input(event, zone_id, crop_stage)
        cached = self._registry.get(self.MODULE_NAME, config_hash, upstream_digest)
        if cached is not None:
            return ResolvedProbeReading(
                event_id=cached.event_id,
                zone_id=cached.zone_id,
                crop_stage=cached.crop_stage,
                tier_used=cached.tier_used,
                ec_ms_cm=cached.ec_ms_cm,
                ph=cached.ph,
                substrate_temp_c=cached.substrate_temp_c,
                moisture_kpa=cached.moisture_kpa,
                nitrate_meq_l=cached.nitrate_meq_l,
                phosphate_meq_l=cached.phosphate_meq_l,
                potassium_meq_l=cached.potassium_meq_l,
                calcium_meq_l=cached.calcium_meq_l,
                magnesium_meq_l=cached.magnesium_meq_l,
                calibrated_prob=cached.calibrated_prob,
                helmholtz_energy=cached.helmholtz_energy,
                total_energy=cached.total_energy,
                ood_rejected=cached.ood_rejected,
                rejection_reason=cached.rejection_reason,
                config_hash=cached.config_hash,
                cache_hit=True,
            )

        resolved = resolve_probe_with_fallback(
            event=event,
            zone_id=zone_id,
            crop_stage=crop_stage,
            policy=policy,
            zones_cfg=zones_cfg,
            config_hash=config_hash,
        )
        self._registry.put(self.MODULE_NAME, config_hash, upstream_digest, resolved)
        return resolved

    def resolve_bench_stream(
        self,
        bench_id: str,
        events: list[dict[str, Any]],
        zone_id: str,
        crop_stage: str,
        policy: dict[str, Any],
        zones_cfg: dict[str, Any],
        config_hash: str,
    ) -> MuxBatchSummary:
        resolved_list = [
            self.resolve_event(
                event=ev,
                zone_id=zone_id,
                crop_stage=crop_stage,
                policy=policy,
                zones_cfg=zones_cfg,
                config_hash=config_hash,
            )
            for ev in events
        ]
        return summarize_mux_batch(bench_id=bench_id, resolved=resolved_list)

    def calibrate_confidence(
        self,
        logits_list: list[tuple[float, float]],
        labels: list[int],
        temperature: float,
    ) -> CalibrationSummary:
        return evaluate_temperature_calibration(
            logits_list=logits_list,
            labels=labels,
            temperature=temperature,
        )
