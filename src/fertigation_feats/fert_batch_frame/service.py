"""Public service facade for batch-invariant fertigation feature frame packing."""

from __future__ import annotations

from fertigation_feats.core.fert_wal_store import FertigationDomainError
from fertigation_feats.fert_batch_frame.contracts import (
    BenchFrameInput,
    PackedBatchFrame,
    PackedBenchFrame,
)
from fertigation_feats.fert_batch_frame.invariant_packer import (
    pack_batch_frames,
    pack_single_bench,
)


class FertBatchFrameService:
    """Packs variable-length greenhouse bench streams into padded frames without batch drift."""

    def pack_single(
        self,
        bench: BenchFrameInput,
        target_version: str,
        config_hash: str,
        pad_to_len: int = 1,
    ) -> PackedBenchFrame:
        if pad_to_len < 1:
            raise FertigationDomainError("FGF_VALIDATION_ERROR", "pad_to_len must be >= 1")
        batch_frame = pack_batch_frames(
            benches=[bench],
            target_version=target_version,
            config_hash=config_hash,
            min_pad_len=pad_to_len,
        )
        return batch_frame.benches[0]

    def pack_batch(
        self,
        benches: list[BenchFrameInput],
        target_version: str,
        config_hash: str,
        min_pad_len: int = 1,
    ) -> PackedBatchFrame:
        if not benches:
            raise FertigationDomainError("FGF_EMPTY_BATCH", "Cannot pack an empty bench list")
        if min_pad_len < 1:
            raise FertigationDomainError("FGF_VALIDATION_ERROR", "min_pad_len must be >= 1")
        return pack_batch_frames(
            benches=benches,
            target_version=target_version,
            config_hash=config_hash,
            min_pad_len=min_pad_len,
        )

    def max_pooled_diff(self, frame_a: PackedBenchFrame, frame_b: PackedBenchFrame) -> float:
        """Measure max absolute difference across valid pooled feature vectors."""
        if not frame_a.pooled_vector or not frame_b.pooled_vector:
            return 0.0
        return max(abs(a - b) for a, b in zip(frame_a.pooled_vector, frame_b.pooled_vector))
