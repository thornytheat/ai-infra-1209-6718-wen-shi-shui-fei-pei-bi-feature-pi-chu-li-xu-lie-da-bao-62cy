"""Public service facade for ec_schema_bridge with config_hash cache invalidation."""

from __future__ import annotations

from typing import Any

from fertigation_feats.core.fert_wal_store import ConfigCacheRegistry
from fertigation_feats.ec_schema_bridge.contracts import (
    BridgedSchemaRecord,
    SchemaMigrationReport,
)
from fertigation_feats.ec_schema_bridge.ion_schema_adapter import (
    bridge_record,
    digest_bridge_input,
)


class EcSchemaBridgeService:
    """Bridges v1/v2/v3 fertigation features and invalidates cache on config_hash change."""

    MODULE_NAME = "ec_schema_bridge"

    def __init__(self, cache_registry: ConfigCacheRegistry | None = None) -> None:
        self._registry = cache_registry or ConfigCacheRegistry()
        self.invalidations_observed = 0
        self._registry.register_module(self.MODULE_NAME, self._on_invalidate)

    def _on_invalidate(self, old_hash: str, new_hash: str) -> None:
        if old_hash != new_hash:
            self.invalidations_observed += 1

    def bridge_event(
        self,
        payload: dict[str, Any],
        source_version: str,
        target_version: str,
        crop_stage: str,
        policy: dict[str, Any],
        stage_baseline: dict[str, Any],
        config_hash: str,
    ) -> BridgedSchemaRecord:
        upstream_digest = digest_bridge_input(payload, source_version, target_version, crop_stage)
        cached = self._registry.get(self.MODULE_NAME, config_hash, upstream_digest)
        if cached is not None:
            return BridgedSchemaRecord(
                event_id=cached.event_id,
                source_version=cached.source_version,
                target_version=cached.target_version,
                crop_stage=cached.crop_stage,
                ec_ms_cm=cached.ec_ms_cm,
                ph=cached.ph,
                substrate_temp_c=cached.substrate_temp_c,
                moisture_kpa=cached.moisture_kpa,
                osmotic_bin=cached.osmotic_bin,
                ph_drift_delta=cached.ph_drift_delta,
                osmotic_mpa=cached.osmotic_mpa,
                npk_shares=cached.npk_shares,
                ca_mg_k_antagonism=cached.ca_mg_k_antagonism,
                migrated_fields=cached.migrated_fields,
                defaulted_fields=cached.defaulted_fields,
                config_hash=cached.config_hash,
                cache_hit=True,
            )

        record = bridge_record(
            payload=payload,
            source_version=source_version,
            target_version=target_version,
            crop_stage=crop_stage,
            policy=policy,
            stage_baseline=stage_baseline,
            config_hash=config_hash,
        )
        self._registry.put(self.MODULE_NAME, config_hash, upstream_digest, record)
        return record

    def bridge_stream(
        self,
        events: list[dict[str, Any]],
        source_version: str,
        target_version: str,
        crop_stage: str,
        policy: dict[str, Any],
        stage_baseline: dict[str, Any],
        config_hash: str,
    ) -> SchemaMigrationReport:
        records: list[BridgedSchemaRecord] = []
        hits = 0
        misses = 0
        for ev in events:
            rec = self.bridge_event(
                payload=ev,
                source_version=source_version,
                target_version=target_version,
                crop_stage=crop_stage,
                policy=policy,
                stage_baseline=stage_baseline,
                config_hash=config_hash,
            )
            if rec.cache_hit:
                hits += 1
            else:
                misses += 1
            records.append(rec)
        return SchemaMigrationReport(
            target_version=target_version,
            config_hash=config_hash,
            records=tuple(records),
            cache_hits=hits,
            cache_misses=misses,
            invalidations_observed=self.invalidations_observed,
        )
