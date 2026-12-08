"""BatchResumeService: chunked checkpoint/resume with idempotent accounting and
contract-caliber adjudication on top of the existing fertigation pipeline."""

from __future__ import annotations

import json
import sqlite3
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterator

from fertigation_feats.batch_resume.adjudicator import (
    adjudicate_segments,
    compute_segment_digest,
)
from fertigation_feats.batch_resume.contracts import (
    CALIBER_ACTIVE,
    CALIBER_PINNED,
    CALIBER_MODES,
    LEDGER_COMPLETED,
    LEDGER_RUNNING,
    BatchInterrupted,
    StreamSpec,
)
from fertigation_feats.batch_resume.streaming import (
    canonical_digest,
    iter_chunks,
    read_events_jsonl,
)
from fertigation_feats.core.fert_wal_store import (
    ConfigCacheRegistry,
    FertWalStore,
    FertigationDomainError,
    _project_root,
    atomic_write_json,
)
from fertigation_feats.ec_schema_bridge.service import EcSchemaBridgeService
from fertigation_feats.fert_batch_frame.invariant_packer import (
    build_packed_batch,
    pack_bench_from_vectors,
    vector_from_feature_row,
)
from fertigation_feats.fert_feat_audit.audit_archiver import aggregate_fallback_summary
from fertigation_feats.probe_drop_mux.contracts import MuxBatchSummary
from fertigation_feats.probe_drop_mux.service import ProbeDropMuxService
from fertigation_feats.soil_welford_norm.contracts import SUBSTRATE_CHANNELS
from fertigation_feats.soil_welford_norm.substrate_welford import (
    OnlineWelfordAccumulator,
    compute_safe_alert_metrics,
    z_score_for_channel,
)

RESUME_CONTROL_KEYS = {
    "idempotency_key",
    "idempotencyKey",
    "batch_id",
    "chunk_size",
    "caliber_mode",
    "fail_after_segments",
    "pad_to_len",
}


def default_resume_db_path() -> Path:
    import os

    env_db = os.environ.get("FGF_DB_PATH")
    return Path(env_db) if env_db else _project_root() / "data" / "fertigation_feats.sqlite3"


def _guarded_event_to_dict(ev: Any) -> dict[str, Any]:
    """Mirror FertigationEngine.assemble_features guarded-event projection exactly."""
    return {
        "event_id": ev.event_id,
        "event_ts_utc": ev.event_ts_utc,
        "ec_ms_cm": ev.ec_ms_cm,
        "ph": ev.ph,
        "substrate_temp_c": ev.substrate_temp_c,
        "moisture_kpa": ev.moisture_kpa,
        "nitrate_meq_l": ev.nitrate_meq_l,
        "phosphate_meq_l": ev.phosphate_meq_l,
        "potassium_meq_l": ev.potassium_meq_l,
        "calcium_meq_l": ev.calcium_meq_l,
        "magnesium_meq_l": ev.magnesium_meq_l,
        "osmotic_bin": ev.osmotic_bin,
        "probe_logits": list(ev.probe_logits),
        "probe_online": ev.probe_online,
    }


def _mux_status(total: int, live: int, zone: int, stage: int) -> str:
    if total == 0:
        return "EMPTY_PROBE_WINDOW"
    if live == 0:
        return "NO_LIVE_PROBES"
    if live < total:
        return "PARTIAL_FALLBACK_ACTIVE"
    return "ALL_LIVE_PROBES_HEALTHY"


@dataclass
class _BenchPlan:
    bench_id: str
    zone_id: str
    crop_stage: str
    source_version: str
    stage_baseline: dict[str, Any]
    guard_summary: dict[str, Any]
    accepted: tuple[Any, ...]


@dataclass
class _BenchOutput:
    bench_id: str
    zone_id: str
    crop_stage: str
    source_version: str
    target_version: str
    guard_summary: dict[str, Any]
    mux_summary: dict[str, Any]
    migration_summary: dict[str, Any]
    welford_summary: dict[str, Any]
    frame: Any
    mux_object: MuxBatchSummary


class BatchResumeService:
    """Orchestrates chunked resume assembly, idempotent retries, and caliber adjudication."""

    def __init__(
        self,
        engine: Any | None = None,
        *,
        db_path: Path | str | None = None,
        policy_path: Path | str | None = None,
        zones_path: Path | str | None = None,
        result_dir: Path | str | None = None,
    ) -> None:
        if engine is not None:
            self.engine = engine
            self._owns_engine = False
        else:
            # Imported lazily to avoid a CLI <-> service import cycle.
            from fertigation_feats.cli import FertigationEngine

            self.engine = FertigationEngine(
                db_path=db_path if db_path is not None else default_resume_db_path(),
                policy_path=policy_path,
                zones_path=zones_path,
            )
            self._owns_engine = True
        self.store: FertWalStore = self.engine.store
        self._result_dir = Path(result_dir) if result_dir else (
            Path(self.store.requested_path).parent / "batch_results"
        )
        # The resume path's reuse mechanism is the durable segment checkpoint
        # store, not the cross-request content cache. A dedicated registry keeps
        # cached per-event objects bounded to the current chunk (cleared after
        # each checkpoint commit) so 10k-reading resumes stay memory-lean.
        self.resume_registry = ConfigCacheRegistry()
        self.mux = ProbeDropMuxService(self.resume_registry)
        self.bridge = EcSchemaBridgeService(self.resume_registry)
        self._key_locks_guard = threading.Lock()
        self._key_locks: dict[str, threading.Lock] = {}
        self._result_cache: dict[str, dict[str, Any]] = {}

    def clear_chunk_caches(self) -> None:
        """Release per-event memoized objects after a chunk is checkpointed."""
        self.resume_registry.clear()

    def close(self) -> None:
        if self._owns_engine:
            self.engine.close()

    def _key_lock(self, key: str) -> threading.Lock:
        with self._key_locks_guard:
            lock = self._key_locks.get(key)
            if lock is None:
                lock = threading.Lock()
                self._key_locks[key] = lock
            return lock

    # ------------------------------------------------------------------
    # Public entry points
    # ------------------------------------------------------------------

    def submit_or_resume(
        self,
        payload: dict[str, Any],
        *,
        idempotency_key: str | None = None,
        batch_id: str | None = None,
        chunk_size: int | None = None,
        caliber_mode: str | None = None,
        fail_after_segments: int | None = None,
    ) -> dict[str, Any]:
        """Submit a full payload batch; retry returns the booked frame exactly once."""
        if not isinstance(payload, dict):
            raise FertigationDomainError("FGF_VALIDATION_ERROR", "Payload must be a JSON object")
        bid, key, resolved_chunk, resolved_mode = self._resolve_options(
            payload, idempotency_key, batch_id, chunk_size, caliber_mode
        )
        with self._key_lock(key):
            ledger = self.store.get_batch_ledger(idempotency_key=key)
            business_digest = canonical_digest(
                {k: v for k, v in payload.items() if k not in RESUME_CONTROL_KEYS}
            )
            if ledger is not None:
                if ledger["request_digest"] != business_digest:
                    raise FertigationDomainError(
                        "FGF_IDEMPOTENCY_CONFLICT",
                        f"Idempotency key {key!r} was already used by a different batch payload",
                        {"idempotency_key": key, "batch_id": ledger["batch_id"]},
                    )
                if ledger["status"] == LEDGER_COMPLETED:
                    return self._replay_completed(ledger)
                return self._resume_dict(
                    ledger,
                    payload,
                    business_digest,
                    fail_after_segments=fail_after_segments,
                )

            plan = self._build_dict_plan(payload)
            active = self.engine.hub.active_contract()
            effective_policy = self.engine.hub.effective_policy()
            request_id = str(payload.get("request_id") or key).strip() or key
            ledger = self._register_ledger(
                batch_id=bid,
                idempotency_key=key,
                request_digest=business_digest,
                request_id=request_id,
                caliber_mode=resolved_mode,
                contract_id=active.contract_id,
                pin_version_num=active.version_num,
                pin_schema_gen=active.schema_gen,
                pin_config_hash=active.config_hash,
                pin_policy=effective_policy,
                active_config_hash_at_start=active.config_hash,
                target_version=plan.target_version,
                chunk_size=resolved_chunk,
                total_benches=len(plan.benches),
            )
            return self._execute_dict(
                ledger, plan, payload, fail_after_segments=fail_after_segments
            )

    def run_stream(
        self,
        spec: StreamSpec,
        *,
        fail_after_segments: int | None = None,
    ) -> dict[str, Any]:
        """Run (or resume) a memory-bounded single-bench JSONL/iterator stream."""
        if spec.chunk_size <= 0:
            raise FertigationDomainError("FGF_VALIDATION_ERROR", "chunk_size must be positive")
        if spec.caliber_mode not in CALIBER_MODES:
            raise FertigationDomainError(
                "FGF_VALIDATION_ERROR",
                f"caliber_mode must be one of {CALIBER_MODES}",
            )
        with self._key_lock(spec.idempotency_key):
            ledger = self.store.get_batch_ledger(idempotency_key=spec.idempotency_key)
            business_digest = canonical_digest(spec.to_meta_dict())
            if ledger is not None:
                if ledger["status"] == LEDGER_COMPLETED:
                    return self._replay_completed(ledger)
                return self._resume_stream(ledger, spec, fail_after_segments)

            active = self.engine.hub.active_contract()
            effective_policy = self.engine.hub.effective_policy()
            target_version = spec.target_version or active.schema_gen
            if target_version not in {"v1", "v2", "v3"}:
                raise FertigationDomainError(
                    "FGF_UNSUPPORTED_VERSION", f"Unsupported target_version: {target_version}"
                )
            dag = self.engine.guard.verify_feature_dag(
                spec.feature_dag or self.engine.zones_cfg.get("default_feature_dag", {}),
                raise_on_cycle=True,
            )
            ledger = self._register_ledger(
                batch_id=spec.batch_id,
                idempotency_key=spec.idempotency_key,
                request_digest=business_digest,
                request_id=spec.request_id,
                caliber_mode=spec.caliber_mode,
                contract_id=active.contract_id,
                pin_version_num=active.version_num,
                pin_schema_gen=active.schema_gen,
                pin_config_hash=active.config_hash,
                pin_policy=effective_policy,
                active_config_hash_at_start=active.config_hash,
                target_version=target_version,
                chunk_size=spec.chunk_size,
                total_benches=1,
            )
            return self._execute_stream(
                ledger, spec, dag, fail_after_segments=fail_after_segments
            )

    def adjudicate(
        self,
        batch_id: str,
        caliber_mode: str | None = None,
    ) -> dict[str, Any]:
        """Rule on every stored segment against pinned or currently active caliber."""
        ledger = self.store.get_batch_ledger(batch_id=batch_id)
        if ledger is None:
            raise FertigationDomainError("FGF_BATCH_NOT_FOUND", f"Unknown batch_id: {batch_id}")
        mode = caliber_mode or ledger["caliber_mode"]
        active = self.engine.hub.active_contract()
        if mode == CALIBER_ACTIVE:
            desired_hash = active.config_hash
            desired_version = active.version_num
        else:
            mode = CALIBER_PINNED
            desired_hash = ledger["pin_config_hash"]
            desired_version = ledger["pin_version_num"]
        segments = self.store.list_segment_checkpoints(batch_id, include_rows=False)
        report = adjudicate_segments(
            segments,
            batch_id=batch_id,
            caliber_mode=mode,
            desired_config_hash=desired_hash,
            desired_version_num=desired_version,
            active_config_hash=active.config_hash,
        )
        return report.to_dict()

    def get_batch_status(self, batch_id: str) -> dict[str, Any]:
        ledger = self.store.get_batch_ledger(batch_id=batch_id)
        if ledger is None:
            raise FertigationDomainError("FGF_BATCH_NOT_FOUND", f"Unknown batch_id: {batch_id}")
        segments = self.store.list_segment_checkpoints(batch_id, include_rows=False)
        return {
            "ledger": self._ledger_public(ledger),
            "segments": [
                {
                    "bench_id": s["bench_id"],
                    "bench_order": s["bench_order"],
                    "segment_index": s["segment_index"],
                    "start_index": s["start_index"],
                    "end_index": s["end_index"],
                    "event_count": s["event_count"],
                    "config_hash": s["config_hash"],
                    "status": s["status"],
                    "segment_digest": s["segment_digest"],
                }
                for s in segments
            ],
            "adjudication": self.adjudicate(batch_id),
        }

    # ------------------------------------------------------------------
    # Option / ledger helpers
    # ------------------------------------------------------------------

    def _resolve_options(
        self,
        payload: dict[str, Any],
        idempotency_key: str | None,
        batch_id: str | None,
        chunk_size: int | None,
        caliber_mode: str | None,
    ) -> tuple[str, str, int, str]:
        key = str(
            idempotency_key
            or payload.get("idempotency_key")
            or payload.get("idempotencyKey")
            or payload.get("batch_id")
            or payload.get("request_id")
            or ""
        ).strip()
        if not key:
            raise FertigationDomainError(
                "FGF_VALIDATION_ERROR",
                "request_id or idempotency_key/batch_id is required for resumable batches",
            )
        bid = str(batch_id or payload.get("batch_id") or key).strip()
        cs = int(chunk_size if chunk_size is not None else payload.get("chunk_size", 500))
        if cs <= 0:
            raise FertigationDomainError("FGF_VALIDATION_ERROR", "chunk_size must be positive")
        mode = str(caliber_mode or payload.get("caliber_mode") or CALIBER_PINNED)
        if mode not in CALIBER_MODES:
            raise FertigationDomainError(
                "FGF_VALIDATION_ERROR", f"caliber_mode must be one of {CALIBER_MODES}"
            )
        return bid, key, cs, mode

    def _register_ledger(self, **fields: Any) -> dict[str, Any]:
        try:
            return self.store.insert_batch_ledger(fields)
        except sqlite3.IntegrityError:
            existing = self.store.get_batch_ledger(idempotency_key=fields["idempotency_key"])
            if existing is None:
                raise
            return existing

    def _caliber_for_run(self, ledger: dict[str, Any]) -> tuple[str, int, str, dict[str, Any], Any]:
        """Return (hash, version_num, schema_gen, effective_policy, active_view)."""
        active = self.engine.hub.active_contract()
        if ledger["caliber_mode"] == CALIBER_ACTIVE:
            return (
                active.config_hash,
                active.version_num,
                active.schema_gen,
                self.engine.hub.effective_policy(),
                active,
            )
        return (
            ledger["pin_config_hash"],
            ledger["pin_version_num"],
            ledger["pin_schema_gen"],
            ledger["pin_policy"],
            active,
        )

    def _ledger_public(self, ledger: dict[str, Any]) -> dict[str, Any]:
        return {
            k: v
            for k, v in ledger.items()
            if k not in ("pin_policy", "meta")
        }

    # ------------------------------------------------------------------
    # Dict-payload plan
    # ------------------------------------------------------------------

    def _build_dict_plan(self, payload: dict[str, Any]) -> Any:
        decision_ts = str(payload.get("decision_ts", "")).strip()
        if not decision_ts:
            raise FertigationDomainError("FGF_VALIDATION_ERROR", "decision_ts is required")
        benches = payload.get("benches")
        if not isinstance(benches, list) or not benches:
            raise FertigationDomainError("FGF_EMPTY_BATCH", "benches must be a non-empty list")

        active = self.engine.hub.active_contract()
        target_version = str(payload.get("target_version") or active.schema_gen)
        if target_version not in {"v1", "v2", "v3"}:
            raise FertigationDomainError(
                "FGF_UNSUPPORTED_VERSION", f"Unsupported target_version: {target_version}"
            )
        feature_dag = payload.get("feature_dag")
        if feature_dag is None:
            feature_dag = self.engine.zones_cfg.get("default_feature_dag", {})
        window_start_ts = payload.get("window_start_ts")

        dag_result, guard_reports = self.engine.guard.guard_batch(
            benches=benches,
            decision_ts=decision_ts,
            feature_dag=feature_dag,
            window_start_ts=window_start_ts,
        )
        stage_baselines = self.engine.zones_cfg.get("crop_stage_baselines", {})
        zones_map = self.engine.zones_cfg.get("zones", {})

        plans: list[_BenchPlan] = []
        for bench_raw, guard_rep in zip(benches, guard_reports):
            bench_id = guard_rep.bench_id
            zone_id = str(bench_raw.get("zone_id", "")).strip()
            zone_meta = zones_map.get(zone_id, {})
            crop_stage = str(
                bench_raw.get("crop_stage")
                or zone_meta.get("default_stage")
                or "vegetative"
            )
            source_version = str(bench_raw.get("schema_version") or "v1")
            stage_baseline = stage_baselines.get(crop_stage) or stage_baselines.get("vegetative") or {}
            plans.append(
                _BenchPlan(
                    bench_id=bench_id,
                    zone_id=zone_id,
                    crop_stage=crop_stage,
                    source_version=source_version,
                    stage_baseline=stage_baseline,
                    guard_summary=guard_rep.to_summary_dict(),
                    accepted=guard_rep.accepted_events,
                )
            )
        return type(
            "DictPlan",
            (),
            {
                "benches": plans,
                "dag_result": dag_result,
                "guard_reports": guard_reports,
                "target_version": target_version,
                "decision_ts": decision_ts,
                "pad_to_len": int(payload.get("pad_to_len", 1)),
            },
        )()

    # ------------------------------------------------------------------
    # Resume of an existing RUNNING dict batch
    # ------------------------------------------------------------------

    def _resume_dict(
        self,
        ledger: dict[str, Any],
        payload: dict[str, Any],
        business_digest: str,
        *,
        fail_after_segments: int | None,
    ) -> dict[str, Any]:
        plan = self._build_dict_plan(payload)
        # The stored chunk size / caliber are sticky for the lifetime of the batch.
        return self._execute_dict(
            ledger, plan, payload, fail_after_segments=fail_after_segments
        )

    def _resume_stream(
        self,
        ledger: dict[str, Any],
        spec: StreamSpec,
        fail_after_segments: int | None,
    ) -> dict[str, Any]:
        dag = self.engine.guard.verify_feature_dag(
            spec.feature_dag or self.engine.zones_cfg.get("default_feature_dag", {}),
            raise_on_cycle=True,
        )
        return self._execute_stream(ledger, spec, dag, fail_after_segments=fail_after_segments)

    # ------------------------------------------------------------------
    # Core chunk execution (dict path)
    # ------------------------------------------------------------------

    def _execute_dict(
        self,
        ledger: dict[str, Any],
        plan: Any,
        payload: dict[str, Any],
        *,
        fail_after_segments: int | None,
    ) -> dict[str, Any]:
        self.store.increment_batch_attempt(ledger["batch_id"])
        desired_hash, desired_version, caliber_gen, policy, active = self._caliber_for_run(ledger)
        eps = float(policy.get("welford_eps", 1e-8))
        chunk_size = int(ledger["chunk_size"])
        pad_to_len = int(getattr(plan, "pad_to_len", 1) or 1)
        projection_version = plan.target_version
        max_seq = max([pad_to_len, 1] + [len(b.accepted) for b in plan.benches])

        existing = self.store.list_segment_checkpoints(
            ledger["batch_id"], include_rows=False
        )
        pre_report = adjudicate_segments(
            existing,
            batch_id=ledger["batch_id"],
            caliber_mode=ledger["caliber_mode"],
            desired_config_hash=desired_hash,
            desired_version_num=desired_version,
            active_config_hash=active.config_hash,
        )
        boundary_by_bench = dict(pre_report.recompute_from)

        outputs: list[_BenchOutput] = []
        segments_this_run = 0
        committed_total = 0
        for bench_order, bench in enumerate(plan.benches):
            runner = _BenchChunkRunner(
                service=self,
                ledger=ledger,
                bench=bench,
                bench_order=bench_order,
                desired_hash=desired_hash,
                desired_version=desired_version,
                policy=policy,
                eps=eps,
                chunk_size=chunk_size,
                boundary=int(boundary_by_bench.get(bench.bench_id, 0)),
            )
            result = runner.run_dict(
                fail_after_segments=fail_after_segments,
                segments_this_run=segments_this_run,
            )
            segments_this_run = result.segments_this_run
            committed_total += result.committed_total
            if result.interrupted is not None:
                self.store.update_batch_ledger(
                    ledger["batch_id"],
                    {
                        "status": LEDGER_RUNNING,
                        "completed_segments": committed_total,
                        "processed_events": result.processed_events,
                        "last_error": str(result.interrupted),
                    },
                )
                self.store.increment_batch_attempt(ledger["batch_id"], interrupted=True)
                raise result.interrupted
            output = self._finalize_bench_output(
                ledger=ledger,
                bench=bench,
                accumulators=runner.finalize_stats(),
                tier_counts=runner.tier_counts,
                mux_counts=runner.mux_counts,
                bridge_totals=runner.bridge_totals,
                max_seq=max_seq,
                desired_hash=desired_hash,
                projection_version=projection_version,
            )
            outputs.append(output)
            self.store.update_batch_ledger(
                ledger["batch_id"],
                {
                    "completed_segments": committed_total,
                    "processed_events": sum(len(b.accepted) for b in plan.benches),
                },
            )

        response = self._assemble_response(
            ledger=ledger,
            plan=plan,
            outputs=outputs,
            desired_hash=desired_hash,
            desired_version=desired_version,
            contract_schema_gen=caliber_gen,
            projection_version=projection_version,
            active=active,
            pre_report=pre_report,
            request_id=str(payload.get("request_id") or ledger["request_id"]),
            idempotent_replay=False,
        )
        return self._book_and_store(ledger, response, pre_report, outputs)

    # ------------------------------------------------------------------
    # Core chunk execution (streaming JSONL/iterator path)
    # ------------------------------------------------------------------

    def _execute_stream(
        self,
        ledger: dict[str, Any],
        spec: StreamSpec,
        dag_result: Any,
        *,
        fail_after_segments: int | None,
    ) -> dict[str, Any]:
        self.store.increment_batch_attempt(ledger["batch_id"])
        desired_hash, desired_version, caliber_gen, policy, active = self._caliber_for_run(ledger)
        projection_version = ledger["target_version"]
        eps = float(policy.get("welford_eps", 1e-8))
        chunk_size = int(ledger["chunk_size"])

        existing = self.store.list_segment_checkpoints(
            ledger["batch_id"], include_rows=False
        )
        pre_report = adjudicate_segments(
            existing,
            batch_id=ledger["batch_id"],
            caliber_mode=ledger["caliber_mode"],
            desired_config_hash=desired_hash,
            desired_version_num=desired_version,
            active_config_hash=active.config_hash,
        )
        boundary = int(pre_report.recompute_from.get(spec.bench_id, 0))

        source: Iterator[dict[str, Any]]
        if spec.events_iter is not None:
            source = iter(spec.events_iter)
        elif spec.events_path:
            source = read_events_jsonl(spec.events_path)
        else:
            raise FertigationDomainError(
                "FGF_VALIDATION_ERROR", "StreamSpec requires events_path or events_iter"
            )

        stage_baselines = self.engine.zones_cfg.get("crop_stage_baselines", {})
        stage_baseline = (
            stage_baselines.get(spec.crop_stage) or stage_baselines.get("vegetative") or {}
        )
        bench = _BenchPlan(
            bench_id=spec.bench_id,
            zone_id=spec.zone_id,
            crop_stage=spec.crop_stage,
            source_version=spec.source_version,
            stage_baseline=stage_baseline,
            guard_summary={},
            accepted=(),
        )
        runner = _BenchChunkRunner(
            service=self,
            ledger=ledger,
            bench=bench,
            bench_order=0,
            desired_hash=desired_hash,
            desired_version=desired_version,
            policy=policy,
            eps=eps,
            chunk_size=chunk_size,
            boundary=boundary,
            decision_ts=spec.decision_ts,
            window_start_ts=spec.window_start_ts,
        )

        segments_this_run = 0
        raw_offset = 0
        for chunk_index, raw_chunk in enumerate(iter_chunks(source, chunk_size)):
            chunk_len = len(raw_chunk)
            if chunk_index < boundary:
                raw_offset += chunk_len
                continue
            outcome = runner.process_stream_chunk(
                raw_chunk=raw_chunk,
                chunk_index=chunk_index,
                start_index=raw_offset,
                fail_after_segments=fail_after_segments,
                segments_this_run=segments_this_run,
            )
            segments_this_run = outcome.segments_this_run
            raw_offset += chunk_len
            if outcome.interrupted is not None:
                self.store.update_batch_ledger(
                    ledger["batch_id"],
                    {
                        "completed_segments": outcome.committed_total,
                        "processed_events": runner.accepted_total,
                        "last_error": str(outcome.interrupted),
                    },
                )
                self.store.increment_batch_attempt(ledger["batch_id"], interrupted=True)
                raise outcome.interrupted

        stats = runner.finalize_stats()
        total_valid = runner.accepted_total
        max_seq = max(1, total_valid)
        guard_summary = runner.merge_guard_summary(spec.decision_ts, raw_offset)
        bench.guard_summary = guard_summary

        output = self._finalize_bench_output(
            ledger=ledger,
            bench=bench,
            accumulators=stats,
            tier_counts=runner.tier_counts,
            mux_counts=runner.mux_counts,
            bridge_totals=runner.bridge_totals,
            max_seq=max_seq,
            desired_hash=desired_hash,
            projection_version=projection_version,
        )
        plan_like = type(
            "StreamPlan",
            (),
            {
                "benches": [bench],
                "dag_result": dag_result,
                "guard_reports": [],
                "target_version": ledger["target_version"],
                "decision_ts": spec.decision_ts,
                "pad_to_len": 1,
            },
        )()
        response = self._assemble_response(
            ledger=ledger,
            plan=plan_like,
            outputs=[output],
            desired_hash=desired_hash,
            desired_version=desired_version,
            contract_schema_gen=caliber_gen,
            projection_version=projection_version,
            active=active,
            pre_report=pre_report,
            request_id=spec.request_id,
            idempotent_replay=False,
            guard_summary_override=[guard_summary],
        )
        return self._book_and_store(ledger, response, pre_report, [output])

    # ------------------------------------------------------------------
    # Final frame construction + accounting + durable result
    # ------------------------------------------------------------------

    def _finalize_bench_output(
        self,
        *,
        ledger: dict[str, Any],
        bench: _BenchPlan,
        accumulators: dict[str, OnlineWelfordAccumulator],
        tier_counts: dict[str, int],
        mux_counts: dict[str, int],
        bridge_totals: dict[str, int],
        max_seq: int,
        desired_hash: str,
        projection_version: str,
    ) -> _BenchOutput:
        stats_by_ch = {ch: acc.finalize() for ch, acc in accumulators.items()}
        vectors: list[tuple[float, ...]] = []
        truth_alerts: list[bool] = []
        pred_alerts: list[bool] = []
        for _seg_idx, rows, _tiers, _mux in self.store.iter_segment_rows(
            ledger["batch_id"], bench.bench_id
        ):
            for row in rows:
                z_scores = {
                    ch: z_score_for_channel(row.get(ch), ch, stats_by_ch[ch])
                    for ch in SUBSTRATE_CHANNELS
                }
                vectors.append(vector_from_feature_row(row, z_scores))
                truth_alerts.append(bool(row.get("osmotic_bin") == "hyper"))
                pred_alerts.append(abs(z_scores.get("ec_ms_cm", 0.0)) >= 1.5)

        metrics = compute_safe_alert_metrics(truth_alerts, pred_alerts)
        n = len(vectors)
        if n == 0:
            status = "EMPTY_STREAM"
        elif any(st.is_zero_variance and not st.is_empty for st in stats_by_ch.values()):
            status = "ZERO_VARIANCE_CLAMPED"
        else:
            status = "WELFORD_NORMALIZED"

        frame = pack_bench_from_vectors(
            bench_id=bench.bench_id,
            zone_id=bench.zone_id,
            crop_stage=bench.crop_stage,
            valid_vectors=vectors,
            tier_counts=tier_counts,
            target_len=max_seq,
            truncated_future_count=int(bench.guard_summary.get("truncated_future_count", 0)),
        )

        welford_summary = {
            "bench_id": bench.bench_id,
            "sample_count": n,
            "status": status,
            "channels": {ch: st.to_dict() for ch, st in stats_by_ch.items()},
            "alert_metrics": metrics.to_dict(),
        }
        total_events = int(mux_counts.get("total_events", n))
        live = int(mux_counts.get("live_probe_count", tier_counts.get("live_probe", 0)))
        zone = int(mux_counts.get("zone_median_count", tier_counts.get("greenhouse_zone_median", 0)))
        stage = int(
            mux_counts.get("stage_baseline_count", tier_counts.get("crop_stage_baseline", 0))
        )
        ood = int(mux_counts.get("ood_rejected_count", 0))
        mux_summary = {
            "bench_id": bench.bench_id,
            "total_events": total_events,
            "live_probe_count": live,
            "zone_median_count": zone,
            "stage_baseline_count": stage,
            "ood_rejected_count": ood,
            "live_probe_ratio": round(live / total_events, 6) if total_events else 0.0,
            "status": _mux_status(total_events, live, zone, stage),
        }
        mux_object = MuxBatchSummary(
            bench_id=bench.bench_id,
            total_events=total_events,
            live_probe_count=live,
            zone_median_count=zone,
            stage_baseline_count=stage,
            ood_rejected_count=ood,
            live_probe_ratio=mux_summary["live_probe_ratio"],
            status=mux_summary["status"],
            resolved_readings=(),
        )
        migration_summary = {
            "bench_id": bench.bench_id,
            "source_version": bench.source_version,
            "target_version": projection_version,
            "cache_hits": int(bridge_totals.get("cache_hits", 0)),
            "cache_misses": int(bridge_totals.get("cache_misses", 0)),
            "invalidations_observed": int(bridge_totals.get("invalidations_observed", 0)),
        }
        return _BenchOutput(
            bench_id=bench.bench_id,
            zone_id=bench.zone_id,
            crop_stage=bench.crop_stage,
            source_version=bench.source_version,
            target_version=projection_version,
            guard_summary=bench.guard_summary,
            mux_summary=mux_summary,
            migration_summary=migration_summary,
            welford_summary=welford_summary,
            frame=frame,
            mux_object=mux_object,
        )

    def _assemble_response(
        self,
        *,
        ledger: dict[str, Any],
        plan: Any,
        outputs: list[_BenchOutput],
        desired_hash: str,
        desired_version: int,
        contract_schema_gen: str,
        projection_version: str,
        active: Any,
        pre_report: Any,
        request_id: str,
        idempotent_replay: bool,
        guard_summary_override: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        packed_batch = build_packed_batch(
            packed_benches=[o.frame for o in outputs],
            target_version=projection_version,
            config_hash=desired_hash,
            min_pad_len=int(getattr(plan, "pad_to_len", 1) or 1),
        )
        guard_summaries = guard_summary_override or [o.guard_summary for o in outputs]
        truncated_total, fallback_summary, audit_status = aggregate_fallback_summary(
            packed=packed_batch,
            mux_summaries=[o.mux_object for o in outputs],
        )
        adjudication_dict = pre_report.to_dict() if pre_report is not None else None
        resume_meta: dict[str, Any] = {
            "batch_id": ledger["batch_id"],
            "idempotency_key": ledger["idempotency_key"],
            "idempotent_replay": idempotent_replay,
            "caliber_mode": ledger["caliber_mode"],
            "frame_config_hash": desired_hash,
            "frame_target_version": projection_version,
            "caliber_schema_gen": contract_schema_gen,
            "pinned_caliber": {
                "contract_id": ledger["contract_id"],
                "version_num": ledger["pin_version_num"],
                "schema_gen": ledger["pin_schema_gen"],
                "config_hash": ledger["pin_config_hash"],
            },
            "active_caliber": {
                "version_num": active.version_num,
                "schema_gen": active.schema_gen,
                "config_hash": active.config_hash,
            },
            "contract_drifted_during_resume": desired_hash != active.config_hash,
            "segments_total_at_start": len(adjudication_dict["segments"]) if adjudication_dict else 0,
            "segments_reused_at_resume": pre_report.usable_segments if pre_report else 0,
            "segments_stale_at_resume": pre_report.stale_segments if pre_report else 0,
            "segments_corrupt_at_resume": pre_report.corrupt_segments if pre_report else 0,
            "adjudication_before_resume": adjudication_dict,
            "chunk_size": int(ledger["chunk_size"]),
            "processed_events": sum(o.frame.valid_steps for o in outputs),
            "accounting": {
                "status": LEDGER_COMPLETED,
                "audit_id": None,
                "booked": not idempotent_replay,
                "attempts": int(ledger.get("attempts", 1)),
            },
        }
        return {
            "request_id": request_id,
            "contract": {
                "contract_id": ledger["contract_id"],
                "version_num": desired_version,
                "schema_gen": contract_schema_gen,
                "config_hash": desired_hash,
                "storage_mode": self.store.storage_mode,
            },
            "dag_validation": {
                "acyclic": bool(plan.dag_result.acyclic),
                "topo_order": list(plan.dag_result.topo_order),
                "node_count": plan.dag_result.node_count,
            },
            "guard_reports": guard_summaries,
            "mux_summaries": [o.mux_summary for o in outputs],
            "migration_summaries": [o.migration_summary for o in outputs],
            "welford_summaries": [o.welford_summary for o in outputs],
            "packed_batch": packed_batch.to_dict(),
            "audit_receipt": None,
            "cache_state": self.engine.registry.current_state(),
            "resume": resume_meta,
            "_audit_aggregation": {
                "truncated_total": truncated_total,
                "fallback_summary": fallback_summary,
                "status": audit_status,
                "packed_batch": packed_batch,
            },
        }

    def _book_and_store(
        self,
        ledger: dict[str, Any],
        response: dict[str, Any],
        pre_report: Any,
        outputs: list[_BenchOutput],
    ) -> dict[str, Any]:
        agg = response.pop("_audit_aggregation")
        packed_batch = agg["packed_batch"]
        receipt_fields = self.store.complete_batch_with_audit(
            batch_id=ledger["batch_id"],
            request_id=response["request_id"],
            config_hash=packed_batch.config_hash,
            schema_gen=packed_batch.target_version,
            bench_count=packed_batch.batch_size,
            truncated_future_count=agg["truncated_total"],
            fallback_summary=agg["fallback_summary"],
            frame_digest=packed_batch.batch_digest,
            status=agg["status"],
            result_path=None,
            result_digest=None,
            meta={
                "caliber_mode": ledger["caliber_mode"],
                "frame_config_hash": packed_batch.config_hash,
                "frame_digest": packed_batch.batch_digest,
                "adjudication": pre_report.to_dict() if pre_report is not None else None,
                "bench_digests": [o.frame.frame_digest for o in outputs],
            },
        )
        audit_id = receipt_fields["audit_id"]
        response["audit_receipt"] = {
            "audit_id": audit_id,
            "request_id": response["request_id"],
            "config_hash": packed_batch.config_hash,
            "schema_gen": packed_batch.target_version,
            "truncated_future_count": agg["truncated_total"],
            "fallback_summary": agg["fallback_summary"],
            "frame_digest": packed_batch.batch_digest,
            "status": agg["status"],
        }
        response["resume"]["accounting"]["audit_id"] = audit_id

        # Durable full-frame artifact so a lost response / retry can replay the
        # exact complete feature frame without recomputation or re-booking.
        result_path: str | None = None
        result_digest: str | None = None
        try:
            result_file = self._result_dir / f"{ledger['batch_id']}.result.json"
            atomic_write_json(result_file, response)
            result_path = str(result_file)
            result_digest = canonical_digest(response)
            self.store.update_batch_ledger(
                ledger["batch_id"],
                {"result_path": result_path, "result_digest": result_digest},
            )
        except FertigationDomainError:
            # Read-only artifact directory: same-instance retry still replays from cache.
            result_path = None

        self._result_cache[ledger["idempotency_key"]] = response
        return response

    def _replay_completed(self, ledger: dict[str, Any]) -> dict[str, Any]:
        cached = self._result_cache.get(ledger["idempotency_key"])
        if cached is not None:
            response = json.loads(json.dumps(cached))  # detach so callers cannot mutate cache
        else:
            result_path = ledger.get("result_path")
            if result_path and Path(result_path).is_file():
                response = json.loads(Path(result_path).read_text(encoding="utf-8"))
            else:
                raise FertigationDomainError(
                    "FGF_BATCH_RESULT_MISSING",
                    f"Batch {ledger['batch_id']} is completed but its result artifact is unavailable",
                    {"batch_id": ledger["batch_id"], "audit_id": ledger.get("audit_id")},
                )
        resume_meta = response.setdefault("resume", {})
        resume_meta["idempotent_replay"] = True
        resume_meta["replayed_batch_id"] = ledger["batch_id"]
        accounting = resume_meta.setdefault("accounting", {})
        accounting["booked"] = False
        accounting["audit_id"] = ledger.get("audit_id") or accounting.get("audit_id")
        accounting["status"] = LEDGER_COMPLETED
        return response


@dataclass
class _ChunkOutcome:
    segments_this_run: int
    committed_total: int
    processed_events: int
    interrupted: BatchInterrupted | None = None


class _BenchChunkRunner:
    """Per-bench sequential chunk processor with restorable Welford state."""

    def __init__(
        self,
        *,
        service: BatchResumeService,
        ledger: dict[str, Any],
        bench: _BenchPlan,
        bench_order: int,
        desired_hash: str,
        desired_version: int,
        policy: dict[str, Any],
        eps: float,
        chunk_size: int,
        boundary: int,
        decision_ts: str | None = None,
        window_start_ts: str | None = None,
    ) -> None:
        self.service = service
        self.store = service.store
        self.ledger = ledger
        self.bench = bench
        self.bench_order = bench_order
        self.desired_hash = desired_hash
        self.desired_version = desired_version
        self.policy = policy
        self.eps = eps
        self.chunk_size = chunk_size
        self.boundary = boundary
        self.decision_ts = decision_ts
        self.window_start_ts = window_start_ts
        self.accumulators = {
            ch: OnlineWelfordAccumulator(ch, eps=eps) for ch in SUBSTRATE_CHANNELS
        }
        self.tier_counts: dict[str, int] = {
            "live_probe": 0,
            "greenhouse_zone_median": 0,
            "crop_stage_baseline": 0,
        }
        self.mux_counts: dict[str, int] = {
            "total_events": 0,
            "live_probe_count": 0,
            "zone_median_count": 0,
            "stage_baseline_count": 0,
            "ood_rejected_count": 0,
        }
        self.bridge_totals: dict[str, int] = {
            "cache_hits": 0,
            "cache_misses": 0,
            "invalidations_observed": 0,
        }
        self.accepted_total = 0
        self.committed_total = 0
        self._restored = False
        self._guard_parts: list[dict[str, Any]] = []

    def _restore_prefix(self) -> None:
        if self._restored or self.boundary <= 0:
            self._restored = True
            return
        segments = self.store.list_segment_checkpoints(
            self.ledger["batch_id"], include_rows=False
        )
        prefix = [
            s
            for s in segments
            if s["bench_id"] == self.bench.bench_id
            and int(s["segment_index"]) < self.boundary
        ]
        prefix.sort(key=lambda s: int(s["segment_index"]))
        if prefix:
            state = prefix[-1]["welford_state"]
            for ch in SUBSTRATE_CHANNELS:
                ch_state = state.get(ch, {})
                acc = self.accumulators[ch]
                acc.count = int(ch_state.get("count", 0))
                acc.mean = float(ch_state.get("mean", 0.0))
                acc.m2 = float(ch_state.get("m2", 0.0))
            for seg in prefix:
                for key, target in (
                    ("live_probe", "live_probe_count"),
                    ("greenhouse_zone_median", "zone_median_count"),
                    ("crop_stage_baseline", "stage_baseline_count"),
                ):
                    self.tier_counts[key] += int(seg["tier_counts"].get(key, 0))
                mc = seg["mux_counts"]
                self.mux_counts["total_events"] += int(mc.get("total_events", seg["event_count"]))
                self.mux_counts["live_probe_count"] += int(mc.get("live_probe_count", 0))
                self.mux_counts["zone_median_count"] += int(mc.get("zone_median_count", 0))
                self.mux_counts["stage_baseline_count"] += int(
                    mc.get("stage_baseline_count", 0)
                )
                self.mux_counts["ood_rejected_count"] += int(mc.get("ood_rejected_count", 0))
                self.accepted_total += int(seg["event_count"])
                self.committed_total += 1
        self._restored = True

    def run_dict(
        self,
        *,
        fail_after_segments: int | None,
        segments_this_run: int,
    ) -> _ChunkOutcome:
        self._restore_prefix()
        accepted = list(self.bench.accepted)
        ranges = [
            (start, min(start + self.chunk_size, len(accepted)))
            for start in range(0, len(accepted), self.chunk_size)
        ]
        for chunk_index, (start, end) in enumerate(ranges):
            if chunk_index < self.boundary:
                continue
            chunk_events = [_guarded_event_to_dict(ev) for ev in accepted[start:end]]
            outcome = self._process_chunk_events(
                chunk_events=chunk_events,
                chunk_index=chunk_index,
                start_index=start,
                end_index=end,
                raw_event_count=end - start,
                guard_summary=None,
                fail_after_segments=fail_after_segments,
                segments_this_run=segments_this_run,
            )
            segments_this_run = outcome.segments_this_run
            if outcome.interrupted is not None:
                return outcome
        return _ChunkOutcome(
            segments_this_run=segments_this_run,
            committed_total=self.committed_total,
            processed_events=self.accepted_total,
        )

    def process_stream_chunk(
        self,
        *,
        raw_chunk: list[dict[str, Any]],
        chunk_index: int,
        start_index: int,
        fail_after_segments: int | None,
        segments_this_run: int,
    ) -> _ChunkOutcome:
        self._restore_prefix()
        guard_rep = self.service.engine.guard.guard_bench_events(
            bench_id=self.bench.bench_id,
            raw_events=raw_chunk,
            decision_ts=str(self.decision_ts),
            window_start_ts=self.window_start_ts,
        )
        self._guard_parts.append(guard_rep.to_summary_dict())
        chunk_events = [_guarded_event_to_dict(ev) for ev in guard_rep.accepted_events]
        return self._process_chunk_events(
            chunk_events=chunk_events,
            chunk_index=chunk_index,
            start_index=start_index,
            end_index=start_index + len(raw_chunk),
            raw_event_count=len(raw_chunk),
            guard_summary=guard_rep.to_summary_dict(),
            fail_after_segments=fail_after_segments,
            segments_this_run=segments_this_run,
        )

    def merge_guard_summary(self, decision_ts: str, raw_total: int) -> dict[str, Any]:
        truncated_ids: list[str] = []
        before_window: list[str] = []
        stripped = 0
        accepted = 0
        for part in self._guard_parts:
            truncated_ids.extend(part.get("truncated_future_ids", []))
            before_window.extend(part.get("truncated_before_window_ids", []))
            stripped += int(part.get("stripped_future_label_count", 0))
            accepted += int(part.get("accepted_count", 0))
        if not accepted:
            status = "ALL_EVENTS_TRUNCATED" if truncated_ids else "EMPTY_EVENT_STREAM"
        elif truncated_ids:
            status = "FUTURE_LEAKAGE_TRUNCATED"
        else:
            status = "POINT_IN_TIME_CLEAN"
        return {
            "bench_id": self.bench.bench_id,
            "decision_ts_utc": decision_ts.replace("+00:00", "Z") if decision_ts.endswith("+00:00") else decision_ts,
            "total_input_events": raw_total,
            "accepted_count": accepted,
            "truncated_future_count": len(truncated_ids),
            "truncated_future_ids": truncated_ids,
            "truncated_before_window_ids": before_window,
            "stripped_future_label_count": stripped,
            "status": status,
        }

    def finalize_stats(self) -> dict[str, OnlineWelfordAccumulator]:
        return self.accumulators

    def _process_chunk_events(
        self,
        *,
        chunk_events: list[dict[str, Any]],
        chunk_index: int,
        start_index: int,
        end_index: int,
        raw_event_count: int,
        guard_summary: dict[str, Any] | None,
        fail_after_segments: int | None,
        segments_this_run: int,
    ) -> _ChunkOutcome:
        if not chunk_events:
            # Empty accepted chunk (all truncated): still record a checkpoint so
            # resume boundaries stay aligned, with zero rows and unchanged stats.
            feature_rows: list[dict[str, Any]] = []
            mux_counts = {
                "total_events": raw_event_count,
                "live_probe_count": 0,
                "zone_median_count": 0,
                "stage_baseline_count": 0,
                "ood_rejected_count": 0,
            }
            tier_counts = {k: 0 for k in self.tier_counts}
            hits = misses = 0
            invalidations = 0
        else:
            mux_summary = self.service.mux.resolve_bench_stream(
                bench_id=self.bench.bench_id,
                events=chunk_events,
                zone_id=self.bench.zone_id,
                crop_stage=self.bench.crop_stage,
                policy=self.policy,
                zones_cfg=self.service.engine.zones_cfg,
                config_hash=self.desired_hash,
            )
            bridged_inputs: list[dict[str, Any]] = []
            for raw_ev, resolved in zip(chunk_events, mux_summary.resolved_readings):
                merged = resolved.to_payload_dict()
                merged["osmotic_bin"] = raw_ev.get("osmotic_bin")
                bridged_inputs.append(merged)
            migration = self.service.bridge.bridge_stream(
                events=bridged_inputs,
                source_version=self.bench.source_version,
                target_version=self.ledger["target_version"],
                crop_stage=self.bench.crop_stage,
                policy=self.policy,
                stage_baseline=self.bench.stage_baseline,
                config_hash=self.desired_hash,
            )
            feature_rows = [rec.to_feature_dict() for rec in migration.records]
            for row in feature_rows:
                for ch in SUBSTRATE_CHANNELS:
                    val = row.get(ch)
                    if val is not None and not isinstance(val, bool):
                        self.accumulators[ch].update(float(val))

            tier_counts = {
                "live_probe": 0,
                "greenhouse_zone_median": 0,
                "crop_stage_baseline": 0,
            }
            for pr in mux_summary.resolved_readings:
                key = pr.tier_used.value
                tier_counts[key] = tier_counts.get(key, 0) + 1
            mux_counts = {
                "total_events": mux_summary.total_events,
                "live_probe_count": mux_summary.live_probe_count,
                "zone_median_count": mux_summary.zone_median_count,
                "stage_baseline_count": mux_summary.stage_baseline_count,
                "ood_rejected_count": mux_summary.ood_rejected_count,
            }
            hits = migration.cache_hits
            misses = migration.cache_misses
            invalidations = migration.invalidations_observed

        rows_json = json.dumps(
            feature_rows, sort_keys=True, ensure_ascii=False, separators=(",", ":")
        )
        state_snapshot = {
            ch: {"count": acc.count, "mean": acc.mean, "m2": acc.m2}
            for ch, acc in self.accumulators.items()
        }
        digest = compute_segment_digest(
            batch_id=self.ledger["batch_id"],
            bench_id=self.bench.bench_id,
            segment_index=chunk_index,
            start_index=start_index,
            end_index=end_index,
            rows_json=rows_json,
            tier_counts=tier_counts,
        )
        self.store.upsert_segment_checkpoint(
            {
                "batch_id": self.ledger["batch_id"],
                "bench_id": self.bench.bench_id,
                "bench_order": self.bench_order,
                "segment_index": chunk_index,
                "start_index": start_index,
                "end_index": end_index,
                "event_count": len(feature_rows),
                "config_hash": self.desired_hash,
                "contract_version_num": self.desired_version,
                "welford_state": state_snapshot,
                "rows": feature_rows,
                "tier_counts": tier_counts,
                "mux_counts": mux_counts,
                "segment_digest": digest,
                "status": "COMMITTED",
            }
        )

        for key, value in tier_counts.items():
            self.tier_counts[key] = self.tier_counts.get(key, 0) + int(value)
        for key, value in mux_counts.items():
            self.mux_counts[key] = self.mux_counts.get(key, 0) + int(value)
        self.bridge_totals["cache_hits"] += hits
        self.bridge_totals["cache_misses"] += misses
        self.bridge_totals["invalidations_observed"] = max(
            self.bridge_totals["invalidations_observed"], invalidations
        )
        self.accepted_total += len(feature_rows)
        self.committed_total += 1
        segments_this_run += 1

        # Chunk artifacts are durable in SQLite and all counts/state are captured;
        # release the per-event memoized objects so peak memory stays O(chunk).
        self.service.clear_chunk_caches()

        if (
            fail_after_segments is not None
            and segments_this_run >= int(fail_after_segments)
        ):
            interrupted = BatchInterrupted(
                self.ledger["batch_id"],
                completed_segments=self.committed_total,
            )
            return _ChunkOutcome(
                segments_this_run=segments_this_run,
                committed_total=self.committed_total,
                processed_events=self.accepted_total,
                interrupted=interrupted,
            )
        return _ChunkOutcome(
            segments_this_run=segments_this_run,
            committed_total=self.committed_total,
            processed_events=self.accepted_total,
        )
