"""Public service facade for streaming Welford substrate normalization."""

from __future__ import annotations

from typing import Any

from fertigation_feats.core.fert_wal_store import FertigationDomainError
from fertigation_feats.soil_welford_norm.contracts import (
    StreamBalanceMetrics,
    WelfordNormResult,
)
from fertigation_feats.soil_welford_norm.substrate_welford import (
    compute_safe_alert_metrics,
    normalize_substrate_stream,
)


class SoilWelfordNormService:
    """Provides single-pass Welford normalization with zero-variance & empty-stream guards."""

    def normalize_bench(
        self,
        bench_id: str,
        records: list[dict[str, Any]],
        eps: float = 1e-8,
    ) -> WelfordNormResult:
        if not bench_id:
            raise FertigationDomainError("FGF_VALIDATION_ERROR", "bench_id cannot be empty")
        if eps <= 0:
            raise FertigationDomainError("FGF_VALIDATION_ERROR", "eps must be strictly positive")
        return normalize_substrate_stream(bench_id=bench_id, records=records, eps=eps)

    def evaluate_alert_balance(
        self,
        truth_flags: list[bool],
        pred_flags: list[bool],
    ) -> StreamBalanceMetrics:
        return compute_safe_alert_metrics(truth_flags=truth_flags, pred_flags=pred_flags)

    def normalize_batch(
        self,
        bench_records: dict[str, list[dict[str, Any]]],
        eps: float = 1e-8,
    ) -> dict[str, WelfordNormResult]:
        if not bench_records:
            raise FertigationDomainError("FGF_EMPTY_BATCH", "bench_records cannot be empty")
        return {
            bench_id: self.normalize_bench(bench_id=bench_id, records=recs, eps=eps)
            for bench_id, recs in bench_records.items()
        }
