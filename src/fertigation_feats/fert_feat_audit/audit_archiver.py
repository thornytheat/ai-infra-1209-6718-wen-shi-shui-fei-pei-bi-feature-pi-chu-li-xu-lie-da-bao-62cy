"""Audit summary aggregation, WAL archiving, and atomic JSON export."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from fertigation_feats.core.fert_wal_store import (
    FertWalStore,
    atomic_write_json,
    utc_now_iso,
)
from fertigation_feats.fert_batch_frame.contracts import PackedBatchFrame
from fertigation_feats.fert_feat_audit.contracts import (
    AuditArchiveEntry,
    AuditQueryResult,
    ExportReceipt,
)
from fertigation_feats.probe_drop_mux.contracts import MuxBatchSummary


def aggregate_fallback_summary(
    packed: PackedBatchFrame,
    mux_summaries: list[MuxBatchSummary],
) -> tuple[int, dict[str, int], str]:
    """Compute cross-bench truncation, tier fallback, and OOD rejection counts."""
    truncated_total = sum(b.truncated_future_count for b in packed.benches)
    live_cnt = sum(m.live_probe_count for m in mux_summaries)
    zone_cnt = sum(m.zone_median_count for m in mux_summaries)
    stage_cnt = sum(m.stage_baseline_count for m in mux_summaries)
    ood_cnt = sum(m.ood_rejected_count for m in mux_summaries)

    summary = {
        "live_probe_count": live_cnt,
        "zone_median_count": zone_cnt,
        "stage_baseline_count": stage_cnt,
        "ood_rejected_count": ood_cnt,
    }
    total_events = live_cnt + zone_cnt + stage_cnt
    if total_events == 0:
        status = "EMPTY_ACTIVE_PROBES"
    elif live_cnt == 0:
        status = "FULL_FALLBACK_ACTIVE"
    elif truncated_total > 0 or ood_cnt > 0 or zone_cnt > 0 or stage_cnt > 0:
        status = "GUARDED_WITH_FALLBACK"
    else:
        status = "NOMINAL_LIVE_FRAME"
    return truncated_total, summary, status


def build_query_result(
    store: FertWalStore,
    limit: int,
    config_hash_filter: str | None,
    active_config_hash: str,
    invalidations_observed: int,
    cache_hit: bool,
) -> AuditQueryResult:
    raw = store.query_audit_records(limit=limit, config_hash=config_hash_filter)
    entries = tuple(
        AuditArchiveEntry(
            audit_id=r["audit_id"],
            request_id=r["request_id"],
            config_hash=r["config_hash"],
            schema_gen=r["schema_gen"],
            bench_count=r["bench_count"],
            truncated_future_count=r["truncated_future_count"],
            fallback_summary=r["fallback_summary"],
            frame_digest=r["frame_digest"],
            status=r["status"],
            created_at=r["created_at"],
        )
        for r in raw["records"]
    )
    return AuditQueryResult(
        storage_mode=raw["storage_mode"],
        storage_warning=raw["storage_warning"],
        active_config_hash=active_config_hash,
        cache_invalidations_observed=invalidations_observed,
        cache_hit=cache_hit,
        records=entries,
        invalidation_events=tuple(raw["invalidation_events"]),
    )


def export_archive_atomic(
    target_path: Path | str,
    query_result: AuditQueryResult,
) -> ExportReceipt:
    payload = {
        "exported_at": utc_now_iso(),
        "active_config_hash": query_result.active_config_hash,
        "storage_mode": query_result.storage_mode,
        "record_count": len(query_result.records),
        "records": [r.to_dict() for r in query_result.records],
        "invalidation_events": list(query_result.invalidation_events),
    }
    dest = atomic_write_json(target_path, payload)
    size = dest.stat().st_size
    return ExportReceipt(
        export_path=str(dest),
        record_count=len(query_result.records),
        config_hash=query_result.active_config_hash,
        bytes_written=size,
        status="EXPORTED_ATOMICALLY",
    )
