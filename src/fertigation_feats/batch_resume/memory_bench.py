"""Memory benchmark comparing full-batch recompute against chunked checkpoint resume.

The headline acceptance number (10,000 readings): the streaming resume path's
tracemalloc peak must be at least 30% lower than the materialized full-recompute
path, while EC variance and dosing score stay identical to the same-version batch.
"""

from __future__ import annotations

import json
import resource
import tempfile
import time
from pathlib import Path
from typing import Any

from fertigation_feats.batch_resume.contracts import (
    MEMORY_SAVING_REQUIRED,
    StreamSpec,
)
from fertigation_feats.batch_resume.resume_service import BatchResumeService
from fertigation_feats.batch_resume.streaming import (
    BENCH_BENCH_ID,
    BENCH_DECISION_TS,
    BENCH_CROP_STAGE,
    BENCH_ZONE_ID,
    build_memory_payload,
    generate_high_base_low_var_events,
    measure_peak_memory,
    peak_kib,
    write_events_jsonl,
)


def _new_engine(db_path: Path) -> Any:
    # Lazy import keeps the cli <-> batch_resume import graph acyclic.
    from fertigation_feats.cli import FertigationEngine

    return FertigationEngine(db_path=db_path)


def _ec_variance(result: dict[str, Any], bench_index: int = 0) -> float:
    return float(
        result["welford_summaries"][bench_index]["channels"]["ec_ms_cm"]["variance"]
    )


def _bench_frame(result: dict[str, Any], bench_index: int = 0) -> dict[str, Any]:
    return result["packed_batch"]["benches"][bench_index]


def run_memory_benchmark(
    readings: int = 10_000,
    chunk_size: int = 250,
    workdir: Path | str | None = None,
    threshold: float = MEMORY_SAVING_REQUIRED,
    keep_workdir: bool = False,
    crash_after_segments: int = 2,
) -> dict[str, Any]:
    """Execute full-recompute vs interrupted streaming-resume and report the gap."""
    owns_workdir = workdir is None
    work = Path(workdir) if workdir else Path(tempfile.mkdtemp(prefix="fgf_bench_"))
    work.mkdir(parents=True, exist_ok=True)
    jsonl_path = work / "high_base_low_var.jsonl"
    events_path = write_events_jsonl(generate_high_base_low_var_events(readings), jsonl_path)

    full_db = work / "full_recompute.sqlite3"
    resume_db = work / "resume_checkpoint.sqlite3"
    result_dir = work / "batch_results"

    # ---- Path A: from-scratch whole-batch recompute (materialized payload) ----
    full_t0 = time.perf_counter()

    def _full_job() -> dict[str, Any]:
        events = list(generate_high_base_low_var_events(readings))
        payload = build_memory_payload(events, request_id="req-bench-full-10k")
        engine = _new_engine(full_db)
        try:
            return engine.assemble_features(payload)
        finally:
            engine.close()

    full_peak_bytes, full_result = measure_peak_memory(_full_job)
    full_seconds = time.perf_counter() - full_t0

    # ---- Path B: chunked resume with a durable crash + fresh runner ----
    resume_t0 = time.perf_counter()
    spec = StreamSpec(
        batch_id="bench-resume-10k",
        idempotency_key="bench-resume-key-10k",
        request_id="req-bench-resume-10k",
        decision_ts=BENCH_DECISION_TS,
        bench_id=BENCH_BENCH_ID,
        zone_id=BENCH_ZONE_ID,
        crop_stage=BENCH_CROP_STAGE,
        source_version="v3",
        target_version="v3",
        chunk_size=chunk_size,
        caliber_mode="pinned",
        events_path=str(jsonl_path),
    )

    def _resume_job() -> dict[str, Any]:
        svc1 = BatchResumeService(db_path=resume_db, result_dir=result_dir)
        try:
            try:
                svc1.run_stream(spec, fail_after_segments=crash_after_segments)
            except Exception as exc:  # BatchInterrupted is the expected crash
                if getattr(exc, "code", "") != "FGF_BATCH_INTERRUPTED":
                    raise
        finally:
            svc1.close()
        svc2 = BatchResumeService(db_path=resume_db, result_dir=result_dir)
        try:
            return svc2.run_stream(spec)
        finally:
            svc2.close()

    resume_peak_bytes, resume_result = measure_peak_memory(_resume_job)
    resume_seconds = time.perf_counter() - resume_t0

    full_frame = _bench_frame(full_result)
    resume_frame = _bench_frame(resume_result)
    full_var = _ec_variance(full_result)
    resume_var = _ec_variance(resume_result)
    variance_exact = full_var == resume_var
    variance_close = abs(full_var - resume_var) <= 1e-12 * max(1.0, abs(full_var))
    score_full = float(full_frame["dosing_urgency_score"])
    score_resume = float(resume_frame["dosing_urgency_score"])
    score_exact = score_full == score_resume
    digest_match = full_frame["frame_digest"] == resume_frame["frame_digest"]
    pooled_match = full_frame["pooled_vector"] == resume_frame["pooled_vector"]
    batch_digest_match = (
        full_result["packed_batch"]["batch_digest"]
        == resume_result["packed_batch"]["batch_digest"]
    )

    saving_ratio = (
        1.0 - resume_peak_bytes / full_peak_bytes if full_peak_bytes > 0 else 0.0
    )
    saving_pct = round(saving_ratio * 100.0, 2)
    memory_passed = saving_ratio + 1e-9 >= threshold
    consistency_passed = variance_close and score_exact and digest_match and pooled_match
    passed = memory_passed and consistency_passed

    rss_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss

    report: dict[str, Any] = {
        "benchmark": "fertigation_batch_resume_memory",
        "readings": readings,
        "chunk_size": chunk_size,
        "jsonl_events": events_path,
        "workdir": str(work),
        "keep_workdir": keep_workdir or not owns_workdir,
        "threshold_saving_pct": round(threshold * 100.0, 2),
        "memory": {
            "full_peak_bytes": full_peak_bytes,
            "resume_peak_bytes": resume_peak_bytes,
            "full_peak_kib": peak_kib(full_peak_bytes),
            "resume_peak_kib": peak_kib(resume_peak_bytes),
            "full_peak_mib": round(full_peak_bytes / (1024 * 1024), 3),
            "resume_peak_mib": round(resume_peak_bytes / (1024 * 1024), 3),
            "peak_memory_full_kb": peak_kib(full_peak_bytes),
            "peak_memory_resume_kb": peak_kib(resume_peak_bytes),
            "memory_reduction_ratio": round(saving_ratio, 6),
            "memory_saving_pct": saving_pct,
            "reduction_pct": saving_pct,
            "saving_pct": saving_pct,
            "required_saving_pct": round(threshold * 100.0, 2),
            "tracemalloc": True,
            "process_max_rss_kb": int(rss_kb),
        },
        "timing_seconds": {
            "full_recompute": round(full_seconds, 3),
            "resume_with_crash": round(resume_seconds, 3),
        },
        "consistency": {
            "ec_base_note": "high base (~3.82 mS/cm) with sub-0.02 spread",
            "full_ec_variance": full_var,
            "resume_ec_variance": resume_var,
            "variance_exact": variance_exact,
            "variance_within_tolerance": variance_close,
            "full_dosing_score": score_full,
            "resume_dosing_score": score_resume,
            "score_exact_match": score_exact,
            "pooled_vector_exact_match": pooled_match,
            "frame_digest_match": digest_match,
            "batch_digest_match": batch_digest_match,
            "resume_segments_reused": resume_result["resume"]["segments_reused_at_resume"],
            "resume_segments_stale": resume_result["resume"]["segments_stale_at_resume"],
            "frame_config_hash": resume_result["contract"]["config_hash"],
        },
        "checks": [
            {
                "name": "peak_memory_reduced_at_least_30pct",
                "passed": memory_passed,
                "detail": f"resume {peak_kib(resume_peak_bytes)} KiB vs full {peak_kib(full_peak_bytes)} KiB -> {saving_pct}% lower",
            },
            {
                "name": "resume_variance_matches_same_version_full_batch",
                "passed": variance_close,
                "detail": f"full={full_var!r} resume={resume_var!r} exact={variance_exact}",
            },
            {
                "name": "resume_dosing_score_matches_full_batch",
                "passed": score_exact,
                "detail": f"full={score_full} resume={score_resume}",
            },
            {
                "name": "resume_frame_digest_matches_full_batch",
                "passed": digest_match,
                "detail": f"{full_frame['frame_digest']} == {resume_frame['frame_digest']}",
            },
            {
                "name": "pooled_vector_matches_full_batch",
                "passed": pooled_match,
                "detail": "9-D pooled vectors identical",
            },
        ],
        # Top-level aliases for CLI/verifier consumers that read flat fields.
        "memory_saving_pct": saving_pct,
        "memory_reduction_ratio": round(saving_ratio, 6),
        "saving_pct": saving_pct,
        "reduction_pct": saving_pct,
        "required_saving_pct": round(threshold * 100.0, 2),
        "full_peak_kib": peak_kib(full_peak_bytes),
        "resume_peak_kib": peak_kib(resume_peak_bytes),
        "peak_memory_full_kb": peak_kib(full_peak_bytes),
        "peak_memory_resume_kb": peak_kib(resume_peak_bytes),
        "variance_match": variance_close,
        "variance_exact": variance_exact,
        "score_match": score_exact,
        "digest_match": digest_match,
        "pooled_match": pooled_match,
        "passed": passed,
    }

    if not keep_workdir and owns_workdir:
        # Best-effort cleanup of the temporary benchmark workspace. The SQLite
        # files are closed via engine close(); remove the whole directory.
        import shutil

        shutil.rmtree(work, ignore_errors=True)
    return report


def run_memory_benchmark_cli(args: Any) -> int:
    report = run_memory_benchmark(
        readings=int(args.readings),
        chunk_size=int(args.chunk_size),
        workdir=args.workdir,
        threshold=float(args.threshold),
        keep_workdir=bool(args.keep),
    )
    print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    if args.no_assert:
        return 0
    return 0 if report["passed"] else 1
