"""Public service facade for fertigation audit archiving with config_hash invalidation."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from fertigation_feats.core.fert_wal_store import (
    ConfigCacheRegistry,
    FertWalStore,
    FertigationDomainError,
)
from fertigation_feats.fert_batch_frame.contracts import PackedBatchFrame
from fertigation_feats.fert_feat_audit.audit_archiver import (
    aggregate_fallback_summary,
    build_query_result,
    export_archive_atomic,
)
from fertigation_feats.fert_feat_audit.contracts import (
    AuditQueryResult,
    ExportReceipt,
)
from fertigation_feats.probe_drop_mux.contracts import MuxBatchSummary


class FertFeatAuditService:
    """Persists config-hash-bound audit frames and exports JSON snapshots atomically."""

    MODULE_NAME = "fert_feat_audit"

    def __init__(
        self,
        store: FertWalStore,
        cache_registry: ConfigCacheRegistry | None = None,
    ) -> None:
        self._store = store
        self._registry = cache_registry or ConfigCacheRegistry()
        self.invalidations_observed = 0
        self._registry.register_module(self.MODULE_NAME, self._on_invalidate)

    def _on_invalidate(self, old_hash: str, new_hash: str) -> None:
        if old_hash != new_hash:
            self.invalidations_observed += 1

    def record_frame_run(
        self,
        request_id: str,
        packed_batch: PackedBatchFrame,
        mux_summaries: list[MuxBatchSummary],
    ) -> dict[str, Any]:
        if not request_id:
            raise FertigationDomainError("FGF_VALIDATION_ERROR", "request_id cannot be empty")
        truncated_total, summary, status = aggregate_fallback_summary(
            packed=packed_batch,
            mux_summaries=mux_summaries,
        )
        audit_id = self._store.append_audit_record(
            request_id=request_id,
            config_hash=packed_batch.config_hash,
            schema_gen=packed_batch.target_version,
            bench_count=packed_batch.batch_size,
            truncated_future_count=truncated_total,
            fallback_summary=summary,
            frame_digest=packed_batch.batch_digest,
            status=status,
        )
        # Invalidate cached query views for the active config_hash since a new record arrived
        self._registry.put(self.MODULE_NAME, packed_batch.config_hash, "latest_audit_dirty", audit_id)
        return {
            "audit_id": audit_id,
            "request_id": request_id,
            "config_hash": packed_batch.config_hash,
            "schema_gen": packed_batch.target_version,
            "truncated_future_count": truncated_total,
            "fallback_summary": summary,
            "frame_digest": packed_batch.batch_digest,
            "status": status,
        }

    def query_archive(
        self,
        active_config_hash: str,
        limit: int = 25,
        config_hash_filter: str | None = None,
    ) -> AuditQueryResult:
        if limit < 1 or limit > 500:
            raise FertigationDomainError("FGF_VALIDATION_ERROR", "limit must be between 1 and 500")
        cache_key = f"q:{limit}:{config_hash_filter or '*'}"
        latest_marker = self._registry.get(self.MODULE_NAME, active_config_hash, "latest_audit_dirty")
        cached = self._registry.get(self.MODULE_NAME, active_config_hash, f"{cache_key}:{latest_marker}")
        if cached is not None:
            return AuditQueryResult(
                storage_mode=cached.storage_mode,
                storage_warning=cached.storage_warning,
                active_config_hash=cached.active_config_hash,
                cache_invalidations_observed=self.invalidations_observed,
                cache_hit=True,
                records=cached.records,
                invalidation_events=cached.invalidation_events,
            )

        res = build_query_result(
            store=self._store,
            limit=limit,
            config_hash_filter=config_hash_filter,
            active_config_hash=active_config_hash,
            invalidations_observed=self.invalidations_observed,
            cache_hit=False,
        )
        self._registry.put(self.MODULE_NAME, active_config_hash, f"{cache_key}:{latest_marker}", res)
        return res

    def export_json(
        self,
        target_path: Path | str,
        active_config_hash: str,
        limit: int = 100,
    ) -> ExportReceipt:
        query_res = self.query_archive(active_config_hash=active_config_hash, limit=limit)
        return export_archive_atomic(target_path=target_path, query_result=query_res)
