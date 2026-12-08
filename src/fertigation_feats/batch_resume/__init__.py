"""Resumable batch feature assembly with idempotent accounting and caliber adjudication.

Public entry points:

* :class:`BatchResumeService` -- submit/retry/resume a chunked feature batch;
* :func:`adjudicate_segments` -- pure per-segment contract-caliber ruling;
* :func:`run_memory_benchmark` -- 10k-reading peak-memory vs full recompute;
* :func:`run_fault_replay` -- disconnect-retry idempotency + rollback scenarios;
* :class:`StreamSpec` / :class:`BatchInterrupted` -- streaming source and fault signal.
"""

from __future__ import annotations

from fertigation_feats.batch_resume.adjudicator import (
    adjudicate_segments,
    compute_segment_digest,
    summarize_adjudication,
)
from fertigation_feats.batch_resume.contracts import (
    CALIBER_ACTIVE,
    CALIBER_PINNED,
    CALIBER_MODES,
    MEMORY_SAVING_REQUIRED,
    BatchInterrupted,
    AdjudicationReport,
    SegmentVerdict,
    StreamSpec,
)
from fertigation_feats.batch_resume.fault_replay import run_fault_replay
from fertigation_feats.batch_resume.memory_bench import run_memory_benchmark
from fertigation_feats.batch_resume.resume_service import BatchResumeService
from fertigation_feats.batch_resume.streaming import (
    generate_high_base_low_var_events,
    measure_peak_memory,
    write_events_jsonl,
)

# Descriptive aliases for callers that prefer the checkpoint/manager vocabulary.
ResumeOrchestrator = BatchResumeService
BatchCheckpointManager = BatchResumeService

__all__ = [
    "BatchResumeService",
    "ResumeOrchestrator",
    "BatchCheckpointManager",
    "adjudicate_segments",
    "compute_segment_digest",
    "summarize_adjudication",
    "AdjudicationReport",
    "SegmentVerdict",
    "StreamSpec",
    "BatchInterrupted",
    "CALIBER_PINNED",
    "CALIBER_ACTIVE",
    "CALIBER_MODES",
    "MEMORY_SAVING_REQUIRED",
    "run_memory_benchmark",
    "run_fault_replay",
    "generate_high_base_low_var_events",
    "measure_peak_memory",
    "write_events_jsonl",
]
