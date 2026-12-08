"""Typed contracts for config-hash-bound fertigation audit archive and atomic export."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class AuditArchiveEntry:
    """Single persisted fertigation frame assembly and fallback audit record."""

    audit_id: int
    request_id: str
    config_hash: str
    schema_gen: str
    bench_count: int
    truncated_future_count: int
    fallback_summary: dict[str, int]
    frame_digest: str
    status: str
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "audit_id": self.audit_id,
            "request_id": self.request_id,
            "config_hash": self.config_hash,
            "schema_gen": self.schema_gen,
            "bench_count": self.bench_count,
            "truncated_future_count": self.truncated_future_count,
            "fallback_summary": dict(self.fallback_summary),
            "frame_digest": self.frame_digest,
            "status": self.status,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class AuditQueryResult:
    """Audit archive query output paired with contract invalidation events."""

    storage_mode: str
    storage_warning: str | None
    active_config_hash: str
    cache_invalidations_observed: int
    cache_hit: bool
    records: tuple[AuditArchiveEntry, ...]
    invalidation_events: tuple[dict[str, Any], ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "storage_mode": self.storage_mode,
            "storage_warning": self.storage_warning,
            "active_config_hash": self.active_config_hash,
            "cache_invalidations_observed": self.cache_invalidations_observed,
            "cache_hit": self.cache_hit,
            "records": [r.to_dict() for r in self.records],
            "invalidation_events": list(self.invalidation_events),
        }


@dataclass(frozen=True)
class ExportReceipt:
    """Receipt returned after atomic JSON export of the fertigation audit archive."""

    export_path: str
    record_count: int
    config_hash: str
    bytes_written: int
    status: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "export_path": self.export_path,
            "record_count": self.record_count,
            "config_hash": self.config_hash,
            "bytes_written": self.bytes_written,
            "status": self.status,
        }
