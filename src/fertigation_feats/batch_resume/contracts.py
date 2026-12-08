"""Resumable, idempotent, contract-caliber-adjudicated batch feature assembly.

This package sits on top of the seven existing fertigation subpackages and adds:

* chunked single-pass processing with durable per-segment Welford checkpoints;
* exactly-once batch accounting keyed by an idempotency key / batch id;
* per-segment adjudication against a pinned or currently active contract
  ``config_hash`` so a recipe rollback can never mix two calibers in one frame;
* memory-bounded streaming sources (JSONL / iterators) and a tracemalloc
  benchmark proving the 10k-reading resume peak is >= 30% below full recompute.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

CALIBER_PINNED = "pinned"
CALIBER_ACTIVE = "active"
CALIBER_MODES = (CALIBER_PINNED, CALIBER_ACTIVE)

LEDGER_RUNNING = "RUNNING"
LEDGER_COMPLETED = "COMPLETED"
LEDGER_FAILED = "FAILED"

VERDICT_USABLE = "USABLE"
VERDICT_STALE_CALIBER = "STALE_CALIBER"
VERDICT_MISSING_OR_CORRUPT = "MISSING_OR_CORRUPT"

SEGMENT_COMMITTED = "COMMITTED"
SEGMENT_STALE = "STALE"

#: Minimum required peak-memory reduction of streaming resume vs full recompute.
MEMORY_SAVING_REQUIRED = 0.30


class BatchInterrupted(Exception):
    """Control-flow signal raised when a fault injection stops a run mid-batch.

    All segments committed before the interruption are durable in SQLite and
    the ledger stays ``RUNNING`` so a fresh runner can resume the batch.
    """

    def __init__(
        self,
        batch_id: str,
        completed_segments: int,
        committed: list[dict[str, Any]] | None = None,
    ) -> None:
        super().__init__(
            f"Batch {batch_id} interrupted after {completed_segments} segment(s)"
        )
        self.code = "FGF_BATCH_INTERRUPTED"
        self.batch_id = batch_id
        self.completed_segments = completed_segments
        self.committed = committed or []

    def to_dict(self) -> dict[str, Any]:
        return {
            "error_code": self.code,
            "message": str(self),
            "detail": {
                "batch_id": self.batch_id,
                "completed_segments": self.completed_segments,
            },
        }


@dataclass(frozen=True)
class StreamSpec:
    """Metadata and source for a memory-bounded single-bench JSONL/iterator stream."""

    batch_id: str
    idempotency_key: str
    request_id: str
    decision_ts: str
    bench_id: str
    zone_id: str
    crop_stage: str = "vegetative"
    source_version: str = "v1"
    target_version: str | None = None
    chunk_size: int = 500
    caliber_mode: str = CALIBER_PINNED
    events_path: str | None = None
    events_iter: Any = None  # iterable of raw event dicts (kept out of JSON contracts)
    window_start_ts: str | None = None
    feature_dag: dict[str, list[str]] | None = None

    def to_meta_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "idempotency_key": self.idempotency_key,
            "request_id": self.request_id,
            "decision_ts": self.decision_ts,
            "bench_id": self.bench_id,
            "zone_id": self.zone_id,
            "crop_stage": self.crop_stage,
            "source_version": self.source_version,
            "target_version": self.target_version,
            "chunk_size": self.chunk_size,
            "caliber_mode": self.caliber_mode,
            "events_path": self.events_path,
            "window_start_ts": self.window_start_ts,
        }


@dataclass(frozen=True)
class SegmentVerdict:
    """Adjudication result for one checkpointed segment."""

    bench_id: str
    segment_index: int
    start_index: int
    end_index: int
    event_count: int
    stored_config_hash: str
    desired_config_hash: str
    verdict: str
    reason: str
    segment_digest: str | None = None
    digest_valid: bool | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "bench_id": self.bench_id,
            "segment_index": self.segment_index,
            "start_index": self.start_index,
            "end_index": self.end_index,
            "event_count": self.event_count,
            "stored_config_hash": self.stored_config_hash,
            "desired_config_hash": self.desired_config_hash,
            "verdict": self.verdict,
            "reason": self.reason,
            "segment_digest": self.segment_digest,
            "digest_valid": self.digest_valid,
        }


@dataclass
class AdjudicationReport:
    """System verdict over every segment of a batch for one chosen caliber."""

    batch_id: str
    caliber_mode: str
    desired_config_hash: str
    desired_version_num: int | None
    active_config_hash: str | None
    contract_drifted: bool
    decisions: list[SegmentVerdict] = field(default_factory=list)
    usable_segments: int = 0
    stale_segments: int = 0
    corrupt_segments: int = 0
    #: bench_id -> first segment index that must be recomputed (prefix reuse boundary)
    recompute_from: dict[str, int] = field(default_factory=dict)
    frame_caliber_homogeneous: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "caliber_mode": self.caliber_mode,
            "desired_config_hash": self.desired_config_hash,
            "desired_version_num": self.desired_version_num,
            "active_config_hash": self.active_config_hash,
            "contract_drifted": self.contract_drifted,
            "usable_segments": self.usable_segments,
            "stale_segments": self.stale_segments,
            "corrupt_segments": self.corrupt_segments,
            "recompute_from": dict(self.recompute_from),
            "frame_caliber_homogeneous": self.frame_caliber_homogeneous,
            "segments": [d.to_dict() for d in self.decisions],
        }
