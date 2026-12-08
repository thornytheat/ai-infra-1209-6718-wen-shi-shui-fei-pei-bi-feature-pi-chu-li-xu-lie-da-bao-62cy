"""Public service facade for point-in-time drip event guarding and DAG verification."""

from __future__ import annotations

from typing import Any

from fertigation_feats.core.fert_wal_store import FertigationDomainError
from fertigation_feats.drip_event_guard.contracts import (
    DagValidationResult,
    DripEventRaw,
    GuardAuditReport,
)
from fertigation_feats.drip_event_guard.temporal_dag_guard import (
    parse_utc_timestamp,
    truncate_future_events,
    validate_feature_dag,
)


class DripEventGuardService:
    """Guards drip telemetry against future harvest leakage and cyclic feature definitions."""

    def verify_feature_dag(self, feature_dag: dict[str, list[str]], raise_on_cycle: bool = True) -> DagValidationResult:
        if not isinstance(feature_dag, dict):
            raise FertigationDomainError("FGF_VALIDATION_ERROR", "feature_dag must be a mapping")
        result = validate_feature_dag(feature_dag)
        if raise_on_cycle and not result.acyclic:
            cycle_text = [" -> ".join(c) for c in result.cycles]
            raise FertigationDomainError(
                "FGF_FEATURE_DAG_CYCLE",
                f"Derived nutrient feature DAG contains dependency cycle(s): {'; '.join(cycle_text)}",
                {"cycles": [list(c) for c in result.cycles]},
            )
        return result

    def guard_bench_events(
        self,
        bench_id: str,
        raw_events: list[dict[str, Any]] | list[DripEventRaw],
        decision_ts: str,
        window_start_ts: str | None = None,
    ) -> GuardAuditReport:
        if not bench_id:
            raise FertigationDomainError("FGF_VALIDATION_ERROR", "bench_id cannot be empty")
        parsed_events = [
            ev if isinstance(ev, DripEventRaw) else DripEventRaw.from_dict(ev)
            for ev in raw_events
        ]
        return truncate_future_events(
            bench_id=bench_id,
            events=parsed_events,
            decision_ts=decision_ts,
            window_start_ts=window_start_ts,
        )

    def guard_batch(
        self,
        benches: list[dict[str, Any]],
        decision_ts: str,
        feature_dag: dict[str, list[str]] | None = None,
        window_start_ts: str | None = None,
    ) -> tuple[DagValidationResult, list[GuardAuditReport]]:
        if not benches:
            raise FertigationDomainError("FGF_EMPTY_BATCH", "At least one greenhouse bench is required")
        dag_res = self.verify_feature_dag(feature_dag or {}, raise_on_cycle=True)
        parse_utc_timestamp(decision_ts)
        reports: list[GuardAuditReport] = []
        for bench in benches:
            bench_id = str(bench.get("bench_id", "")).strip()
            raw_events = bench.get("events", [])
            if not isinstance(raw_events, list):
                raise FertigationDomainError(
                    "FGF_VALIDATION_ERROR",
                    f"events for bench {bench_id} must be a list",
                )
            reports.append(
                self.guard_bench_events(
                    bench_id=bench_id,
                    raw_events=raw_events,
                    decision_ts=decision_ts,
                    window_start_ts=window_start_ts,
                )
            )
        return dag_res, reports
