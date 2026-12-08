"""Convenience top-level entry for the resumable batch assembly subsystem.

Equivalent to ``fertigation_feats.batch_resume`` for the main public API::

    from fertigation_feats.resume import BatchResumeService, run_memory_benchmark
"""

from __future__ import annotations

from fertigation_feats.batch_resume import (
    CALIBER_ACTIVE,
    CALIBER_PINNED,
    MEMORY_SAVING_REQUIRED,
    BatchInterrupted,
    BatchResumeService,
    StreamSpec,
    adjudicate_segments,
    run_fault_replay,
    run_memory_benchmark,
)

__all__ = [
    "BatchResumeService",
    "BatchInterrupted",
    "StreamSpec",
    "adjudicate_segments",
    "run_memory_benchmark",
    "run_fault_replay",
    "CALIBER_PINNED",
    "CALIBER_ACTIVE",
    "MEMORY_SAVING_REQUIRED",
]
