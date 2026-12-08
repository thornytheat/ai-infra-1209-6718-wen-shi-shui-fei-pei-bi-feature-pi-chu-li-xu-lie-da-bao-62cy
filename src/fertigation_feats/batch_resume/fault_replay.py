"""Adversarial fault replay: disconnect-retry idempotency and recipe rollback
caliber adjudication across interrupted resume runs.

This is the command-line verification counterpart of the acceptance criteria:

* ``idempotency`` -- a batch crashes after durable segments; the same batch key is
  retried after the lost response and retried again after completion; the audit
  ledger books the batch exactly once and every frame matches the same-version
  full recompute.
* ``rollback`` -- a mid-flight batch hits a contract rollback. The system rules
  per segment under both ``pinned`` (complete under the batch's original caliber
  via the pinned policy snapshot) and ``active`` (invalidate stale segments and
  recompute under the rolled-back caliber) modes; in both cases the final frame is
  homogeneous and matches a same-caliber full batch.
"""

from __future__ import annotations

import json
import tempfile
from pathlib import Path
from typing import Any

from fertigation_feats.batch_resume.contracts import BatchInterrupted
from fertigation_feats.batch_resume.resume_service import BatchResumeService
from fertigation_feats.batch_resume.streaming import build_memory_payload, generate_high_base_low_var_events


def _new_engine(db_path: Path) -> Any:
    # Lazy import keeps the cli <-> batch_resume import graph acyclic.
    from fertigation_feats.cli import FertigationEngine

    return FertigationEngine(db_path=db_path)


def _signature(result: dict[str, Any]) -> dict[str, Any]:
    frame = result["packed_batch"]["benches"][0]
    return {
        "ec_variance": result["welford_summaries"][0]["channels"]["ec_ms_cm"]["variance"],
        "dosing_score": frame["dosing_urgency_score"],
        "frame_digest": frame["frame_digest"],
        "batch_digest": result["packed_batch"]["batch_digest"],
        "pooled_vector": frame["pooled_vector"],
        "config_hash": result["contract"]["config_hash"],
    }


def _check(name: str, passed: bool, detail: Any) -> dict[str, Any]:
    return {"name": name, "passed": bool(passed), "detail": detail}


def _payload(readings: int, request_id: str) -> dict[str, Any]:
    events = list(generate_high_base_low_var_events(readings))
    return build_memory_payload(events, request_id=request_id)


def _scenario_idempotency(work: Path, readings: int, chunk_size: int) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    checks: list[dict[str, Any]] = []
    db = work / "idempotency.sqlite3"
    result_dir = work / "idem_results"
    request_id = "req-fgf-fault-idem"
    key = "key-fgf-idem-0001"
    batch_id = "batch-fgf-idem-0001"
    payload = _payload(readings, request_id)

    ref_engine = _new_engine(work / "idempotency_reference.sqlite3")
    try:
        ref = ref_engine.assemble_features({**payload, "request_id": f"{request_id}-ref"})
    finally:
        ref_engine.close()
    ref_sig = _signature(ref)

    svc1 = BatchResumeService(db_path=db, result_dir=result_dir)
    interrupted: BatchInterrupted | None = None
    try:
        svc1.submit_or_resume(
            payload,
            idempotency_key=key,
            batch_id=batch_id,
            chunk_size=chunk_size,
            fail_after_segments=3,
        )
    except BatchInterrupted as exc:
        interrupted = exc
    finally:
        svc1.close()
    checks.append(
        _check(
            "crash_after_durable_segments",
            interrupted is not None and interrupted.completed_segments == 3,
            {"interrupted": interrupted.to_dict() if interrupted else None},
        )
    )

    svc2 = BatchResumeService(db_path=db, result_dir=result_dir)
    try:
        resumed = svc2.submit_or_resume(
            payload, idempotency_key=key, batch_id=batch_id, chunk_size=chunk_size
        )
        replay = svc2.submit_or_resume(
            payload, idempotency_key=key, batch_id=batch_id, chunk_size=chunk_size
        )
        audit_count = svc2.store.count_audit_records(request_id)
        ledger = svc2.store.get_batch_ledger(idempotency_key=key)
        segment_hashes = sorted({s["config_hash"] for s in svc2.store.list_segment_checkpoints(batch_id)})
    finally:
        svc2.close()

    resumed_sig = _signature(resumed)
    replay_sig = _signature(replay)
    checks.append(
        _check(
            "resume_matches_same_version_full_batch",
            resumed_sig["ec_variance"] == ref_sig["ec_variance"]
            and resumed_sig["dosing_score"] == ref_sig["dosing_score"]
            and resumed_sig["frame_digest"] == ref_sig["frame_digest"]
            and resumed_sig["pooled_vector"] == ref_sig["pooled_vector"],
            {"reference": ref_sig, "resumed": resumed_sig},
        )
    )
    checks.append(
        _check(
            "retry_after_completion_replays_same_frame",
            replay["resume"]["idempotent_replay"] is True
            and replay_sig["frame_digest"] == resumed_sig["frame_digest"],
            {"replay_flag": replay["resume"].get("idempotent_replay"),
             "replay_audit_id": replay["resume"]["accounting"].get("audit_id")},
        )
    )
    checks.append(
        _check(
            "same_batch_booked_exactly_once",
            audit_count == 1 and ledger is not None and ledger["status"] == "COMPLETED",
            {"audit_records_for_request": audit_count, "ledger_status": ledger["status"] if ledger else None,
             "audit_id": ledger["audit_id"] if ledger else None,
             "attempts": ledger["attempts"] if ledger else None},
        )
    )
    checks.append(
        _check(
            "all_segments_share_one_caliber",
            len(segment_hashes) == 1 and segment_hashes[0] == resumed_sig["config_hash"],
            {"segment_config_hashes": segment_hashes, "frame_config_hash": resumed_sig["config_hash"]},
        )
    )
    details = {
        "reference_signature": ref_sig,
        "resumed_signature": resumed_sig,
        "audit_count": audit_count,
        "ledger": None if ledger is None else {
            "batch_id": ledger["batch_id"],
            "status": ledger["status"],
            "audit_id": ledger["audit_id"],
            "attempts": ledger["attempts"],
            "interruption_count": ledger["interruption_count"],
            "completed_segments": ledger["completed_segments"],
        },
    }
    return checks, details


def _rollback_scenario(work: Path, readings: int, chunk_size: int) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    checks: list[dict[str, Any]] = []
    db = work / "rollback.sqlite3"
    result_dir = work / "rb_results"
    eng = _new_engine(db)
    try:
        # Seed contract is version 1 / schema v2 with hash h1.
        h1_seed = eng.store.get_history_version(
            "greenhouse_fertigation_main", 1
        )["config_hash"]

        up = eng.upgrade_contract(
            {"expected_version": 1, "target_version": "v3", "note": "fault replay: activate v3"}
        )
        h3 = up["active_contract"]["config_hash"]
        version_after_up = up["active_contract"]["version_num"]
        checks.append(
            _check("upgrade_changes_caliber_hash", h3 != h1_seed, {"h1_seed": h1_seed, "h3": h3})
        )

        # ---- Pinned-caliber branch: batch starts under H3, crashes, then rollback to H1 ----
        payload_p = _payload(readings, "req-fgf-rb-pinned")
        ref_p = eng.assemble_features({**payload_p, "request_id": "req-fgf-rb-pinned-ref"})
        ref_p_sig = _signature(ref_p)

        svc_p1 = BatchResumeService(engine=eng, result_dir=result_dir)
        interrupted_p: BatchInterrupted | None = None
        try:
            svc_p1.submit_or_resume(
                payload_p, idempotency_key="key-rb-pinned", batch_id="batch-rb-pinned",
                chunk_size=chunk_size, caliber_mode="pinned", fail_after_segments=2,
            )
        except BatchInterrupted as exc:
            interrupted_p = exc

        rb_p = eng.rollback_contract(
            {"expected_version": version_after_up, "rollback_to_version": 1,
             "note": "fault replay: pinned branch rollback"}
        )
        h1 = rb_p["active_contract"]["config_hash"]
        version_after_rb_p = rb_p["active_contract"]["version_num"]
        checks.append(
            _check(
                "rollback_restores_seed_caliber_hash",
                h1 == h1_seed and version_after_rb_p == version_after_up + 1,
                {"h1_after_rollback": h1, "h1_seed": h1_seed,
                 "new_version": version_after_rb_p},
            )
        )

        svc_p2 = BatchResumeService(engine=eng, result_dir=result_dir)
        adj_p = svc_p2.adjudicate("batch-rb-pinned", "pinned")
        resumed_p = svc_p2.submit_or_resume(
            payload_p, idempotency_key="key-rb-pinned", batch_id="batch-rb-pinned",
            chunk_size=chunk_size,
        )
        pinned_seg_hashes = sorted(
            {s["config_hash"] for s in svc_p2.store.list_segment_checkpoints("batch-rb-pinned")}
        )
        resumed_p_sig = _signature(resumed_p)
        checks.append(
            _check(
                "pinned_adjudication_keeps_prefix_usable_under_original_caliber",
                adj_p["usable_segments"] >= 2 and adj_p["stale_segments"] == 0
                and adj_p["desired_config_hash"] == h3 and adj_p["active_config_hash"] == h1
                and adj_p["contract_drifted"] is True
                and interrupted_p is not None,
                {"adjudication": {k: adj_p[k] for k in
                 ("usable_segments", "stale_segments", "corrupt_segments",
                  "desired_config_hash", "active_config_hash", "contract_drifted")}},
            )
        )
        checks.append(
            _check(
                "pinned_resume_frame_matches_pre_rollback_same_version_batch",
                resumed_p_sig["config_hash"] == h3
                and resumed_p_sig["ec_variance"] == ref_p_sig["ec_variance"]
                and resumed_p_sig["dosing_score"] == ref_p_sig["dosing_score"]
                and resumed_p_sig["frame_digest"] == ref_p_sig["frame_digest"],
                {"reference": ref_p_sig, "resumed": resumed_p_sig},
            )
        )
        checks.append(
            _check(
                "pinned_frame_never_mixes_calibers",
                pinned_seg_hashes == [h3] and resumed_p["resume"]["contract_drifted_during_resume"] is True,
                {"segment_hashes": pinned_seg_hashes, "frame_hash": resumed_p_sig["config_hash"]},
            )
        )

        # ---- Active-caliber branch: H3 batch crashes, rollback to H1, recompute stale ----
        up2 = eng.upgrade_contract(
            {"expected_version": version_after_rb_p, "target_version": "v3",
             "note": "fault replay: re-upgrade for active branch"}
        )
        h3_b = up2["active_contract"]["config_hash"]
        version_before_rb_a = up2["active_contract"]["version_num"]
        payload_a = _payload(readings, "req-fgf-rb-active")
        svc_a1 = BatchResumeService(engine=eng, result_dir=result_dir)
        interrupted_a: BatchInterrupted | None = None
        try:
            svc_a1.submit_or_resume(
                payload_a, idempotency_key="key-rb-active", batch_id="batch-rb-active",
                chunk_size=chunk_size, caliber_mode="active", fail_after_segments=2,
            )
        except BatchInterrupted as exc:
            interrupted_a = exc

        rb_a = eng.rollback_contract(
            {"expected_version": version_before_rb_a, "rollback_to_version": 1,
             "note": "fault replay: active branch rollback"}
        )
        h1_b = rb_a["active_contract"]["config_hash"]
        svc_a2 = BatchResumeService(engine=eng, result_dir=result_dir)
        adj_a = svc_a2.adjudicate("batch-rb-active", "active")
        ref_a = eng.assemble_features({**payload_a, "request_id": "req-fgf-rb-active-ref"})
        ref_a_sig = _signature(ref_a)
        resumed_a = svc_a2.submit_or_resume(
            payload_a, idempotency_key="key-rb-active", batch_id="batch-rb-active",
            chunk_size=chunk_size,
        )
        active_seg_hashes = sorted(
            {s["config_hash"] for s in svc_a2.store.list_segment_checkpoints("batch-rb-active")}
        )
        resumed_a_sig = _signature(resumed_a)
        checks.append(
            _check(
                "active_adjudication_rules_old_segments_stale_after_rollback",
                adj_a["stale_segments"] >= 2 and adj_a["usable_segments"] == 0
                and adj_a["desired_config_hash"] == h1_b
                and h3_b == h3 and interrupted_a is not None,
                {"adjudication": {k: adj_a[k] for k in
                 ("usable_segments", "stale_segments", "corrupt_segments",
                  "desired_config_hash", "active_config_hash")}},
            )
        )
        checks.append(
            _check(
                "active_resume_recomputes_under_rolled_back_caliber_and_matches_full_batch",
                resumed_a_sig["config_hash"] == h1_b
                and resumed_a_sig["config_hash"] == ref_a_sig["config_hash"]
                and resumed_a_sig["ec_variance"] == ref_a_sig["ec_variance"]
                and resumed_a_sig["dosing_score"] == ref_a_sig["dosing_score"]
                and resumed_a_sig["frame_digest"] == ref_a_sig["frame_digest"],
                {"reference": ref_a_sig, "resumed": resumed_a_sig,
                 "old_h3_hash": h3_b},
            )
        )
        checks.append(
            _check(
                "active_frame_uses_only_rolled_back_caliber",
                active_seg_hashes == [h1_b],
                {"segment_hashes": active_seg_hashes, "frame_hash": resumed_a_sig["config_hash"]},
            )
        )
        details = {
            "hashes": {"seed_v2_h1": h1_seed, "v3_h3": h3, "pinned_rollback_h1": h1,
                       "reup_h3": h3_b, "active_rollback_h1": h1_b},
            "pinned": {"adjudication": adj_p, "signature": resumed_p_sig,
                       "segment_hashes": pinned_seg_hashes},
            "active": {"adjudication": adj_a, "signature": resumed_a_sig,
                       "reference_signature": ref_a_sig, "segment_hashes": active_seg_hashes},
            "interruptions": {"pinned": interrupted_p.to_dict() if interrupted_p else None,
                              "active": interrupted_a.to_dict() if interrupted_a else None},
        }
        return checks, details
    finally:
        eng.close()


def run_fault_replay(
    readings: int = 2_000,
    chunk_size: int = 200,
    workdir: Path | str | None = None,
    scenario: str = "all",
    keep_workdir: bool = False,
) -> dict[str, Any]:
    if scenario not in {"all", "idempotency", "rollback"}:
        raise ValueError(f"unknown scenario: {scenario}")
    work = Path(workdir) if workdir else Path(tempfile.mkdtemp(prefix="fgf_fault_replay_"))
    work.mkdir(parents=True, exist_ok=True)
    all_checks: list[dict[str, Any]] = []
    scenarios: dict[str, Any] = {}
    if scenario in {"all", "idempotency"}:
        checks, details = _scenario_idempotency(work, readings, chunk_size)
        all_checks.extend(checks)
        scenarios["idempotency"] = {"checks": checks, "details": details}
    if scenario in {"all", "rollback"}:
        checks, details = _rollback_scenario(work, readings, chunk_size)
        all_checks.extend(checks)
        scenarios["rollback"] = {"checks": checks, "details": details}
    passed = all(c["passed"] for c in all_checks)
    report = {
        "command": "fault-replay",
        "readings": readings,
        "chunk_size": chunk_size,
        "scenario": scenario,
        "workdir": str(work),
        "keep_workdir": keep_workdir or workdir is not None,
        "checks": all_checks,
        "check_count": len(all_checks),
        "passed_count": sum(1 for c in all_checks if c["passed"]),
        "all_passed": passed,
        "passed": passed,
        "scenarios": scenarios,
    }
    if not keep_workdir and workdir is None:
        import shutil

        shutil.rmtree(work, ignore_errors=True)
    return report


def run_fault_replay_cli(args: Any) -> int:
    report = run_fault_replay(
        readings=int(args.readings),
        chunk_size=int(args.chunk_size),
        workdir=args.workdir,
        scenario=str(args.scenario),
        keep_workdir=bool(getattr(args, "keep", False)),
    )
    print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    return 0 if report["passed"] else 1
