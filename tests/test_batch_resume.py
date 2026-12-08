"""Tests for resumable batch assembly: checkpoint equivalence, idempotent
accounting, contract-rollback adjudication, and the 30% memory claim.
"""

import json
import os
from pathlib import Path
import tempfile
import threading
import unittest
from urllib.request import Request, urlopen

from fertigation_feats.batch_resume.adjudicator import adjudicate_segments, compute_segment_digest
from fertigation_feats.batch_resume.contracts import BatchInterrupted, StreamSpec
from fertigation_feats.batch_resume.fault_replay import run_fault_replay
from fertigation_feats.batch_resume.memory_bench import run_memory_benchmark
from fertigation_feats.batch_resume.resume_service import BatchResumeService
from fertigation_feats.batch_resume.streaming import (
    build_memory_payload,
    generate_high_base_low_var_events,
    measure_peak_memory,
)
from fertigation_feats.cli import FertigationEngine, run_cli
from fertigation_feats.server import create_server


def _payload(n: int, request_id: str = "test-resume-req", **overrides) -> dict:
    events = list(generate_high_base_low_var_events(n))
    payload = build_memory_payload(events, request_id=request_id)
    payload.update(overrides)
    return payload


def _signature(result: dict) -> tuple:
    frame = result["packed_batch"]["benches"][0]
    return (
        result["welford_summaries"][0]["channels"]["ec_ms_cm"]["variance"],
        frame["dosing_urgency_score"],
        frame["frame_digest"],
        tuple(frame["pooled_vector"]),
        result["packed_batch"]["batch_digest"],
    )


class TestAdjudicator(unittest.TestCase):
    def _seg(self, idx, hash_, *, digest_ok=True, status="COMMITTED", bench="b1"):
        rows_json = json.dumps([{"event_id": f"e{idx}"}], sort_keys=True)
        digest = compute_segment_digest(
            batch_id="batch-x", bench_id=bench, segment_index=idx,
            start_index=idx * 10, end_index=(idx + 1) * 10,
            rows_json=rows_json, tier_counts={},
        ) if digest_ok else "deadbeef"
        return {
            "batch_id": "batch-x", "bench_id": bench, "bench_order": 0,
            "segment_index": idx, "start_index": idx * 10, "end_index": (idx + 1) * 10,
            "event_count": 10, "config_hash": hash_, "contract_version_num": 1,
            "welford_state": {}, "rows_json": rows_json, "tier_counts": {},
            "mux_counts": {}, "segment_digest": digest, "status": status,
        }

    def test_all_matching_segments_usable_with_prefix_boundary(self) -> None:
        segs = [self._seg(0, "H1"), self._seg(1, "H1"), self._seg(2, "H1")]
        report = adjudicate_segments(
            segs, batch_id="batch-x", caliber_mode="pinned",
            desired_config_hash="H1", active_config_hash="H1",
        )
        self.assertEqual(report.usable_segments, 3)
        self.assertEqual(report.recompute_from, {"b1": 3})
        self.assertTrue(all(d.verdict == "USABLE" for d in report.decisions))

    def test_rollback_hash_mismatch_marks_stale_and_resets_prefix(self) -> None:
        segs = [self._seg(0, "H3"), self._seg(1, "H3"), self._seg(2, "H1")]
        report = adjudicate_segments(
            segs, batch_id="batch-x", caliber_mode="active",
            desired_config_hash="H1", active_config_hash="H1",
        )
        verdicts = {d.segment_index: d.verdict for d in report.decisions}
        self.assertEqual(verdicts[0], "STALE_CALIBER")
        self.assertEqual(verdicts[1], "STALE_CALIBER")
        self.assertEqual(verdicts[2], "USABLE")
        # A stale segment at index 0 breaks the contiguous prefix -> recompute all.
        self.assertEqual(report.recompute_from, {"b1": 0})
        self.assertEqual(report.stale_segments, 2)

    def test_corrupt_digest_marked_missing_or_corrupt(self) -> None:
        segs = [self._seg(0, "H1", digest_ok=False)]
        report = adjudicate_segments(
            segs, batch_id="batch-x", caliber_mode="pinned",
            desired_config_hash="H1", active_config_hash="H1",
        )
        self.assertEqual(report.corrupt_segments, 1)
        self.assertEqual(report.decisions[0].verdict, "MISSING_OR_CORRUPT")
        self.assertEqual(report.recompute_from, {"b1": 0})

    def test_pinned_mode_flags_contract_drift(self) -> None:
        segs = [self._seg(0, "H3")]
        report = adjudicate_segments(
            segs, batch_id="batch-x", caliber_mode="pinned",
            desired_config_hash="H3", active_config_hash="H1",
        )
        self.assertTrue(report.contract_drifted)
        self.assertEqual(report.decisions[0].verdict, "USABLE")


class TestResumeEquivalenceAndIdempotency(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.db = self.dir / "resume.sqlite3"
        self.ref_db = self.dir / "reference.sqlite3"
        self.result_dir = self.dir / "results"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_crash_resume_matches_same_version_full_batch_exactly(self) -> None:
        n = 1200
        payload = _payload(n, request_id="req-equiv-1200")

        ref_engine = FertigationEngine(db_path=self.ref_db)
        try:
            ref = ref_engine.assemble_features(payload)
        finally:
            ref_engine.close()
        ref_sig = _signature(ref)
        # High base (~3.82) / tiny spread EC variance is nonzero and numerically stable.
        self.assertGreater(ref["welford_summaries"][0]["channels"]["ec_ms_cm"]["variance"], 0.0)

        svc1 = BatchResumeService(db_path=self.db, result_dir=self.result_dir)
        try:
            with self.assertRaises(BatchInterrupted) as ctx:
                svc1.submit_or_resume(
                    payload, idempotency_key="key-equiv", batch_id="batch-equiv",
                    chunk_size=128, fail_after_segments=3,
                )
            self.assertEqual(ctx.exception.completed_segments, 3)
        finally:
            svc1.close()

        # A brand-new runner (simulating a process restart) resumes from SQLite.
        svc2 = BatchResumeService(db_path=self.db, result_dir=self.result_dir)
        try:
            resumed = svc2.submit_or_resume(
                payload, idempotency_key="key-equiv", batch_id="batch-equiv", chunk_size=128
            )
            self.assertEqual(_signature(resumed), ref_sig)
            self.assertEqual(resumed["resume"]["segments_reused_at_resume"], 3)
            self.assertEqual(resumed["resume"]["segments_stale_at_resume"], 0)
            self.assertEqual(svc2.store.count_audit_records("req-equiv-1200"), 1)

            # Lost-response retry: same key replays the stored complete frame, no new booking.
            replay = svc2.submit_or_resume(
                payload, idempotency_key="key-equiv", batch_id="batch-equiv", chunk_size=128
            )
            self.assertTrue(replay["resume"]["idempotent_replay"])
            self.assertEqual(_signature(replay), ref_sig)
            self.assertEqual(svc2.store.count_audit_records("req-equiv-1200"), 1)
            ledger = svc2.store.get_batch_ledger(idempotency_key="key-equiv")
            self.assertEqual(ledger["status"], "COMPLETED")
            self.assertEqual(ledger["audit_id"], replay["audit_receipt"]["audit_id"])
        finally:
            svc2.close()

        # A third service instance replays from the atomic result artifact on disk.
        svc3 = BatchResumeService(db_path=self.db, result_dir=self.result_dir)
        try:
            disk_replay = svc3.submit_or_resume(
                payload, idempotency_key="key-equiv", batch_id="batch-equiv", chunk_size=128
            )
            self.assertTrue(disk_replay["resume"]["idempotent_replay"])
            self.assertEqual(_signature(disk_replay), ref_sig)
            self.assertEqual(svc3.store.count_audit_records("req-equiv-1200"), 1)
        finally:
            svc3.close()

    def test_concurrent_retries_book_batch_once(self) -> None:
        payload = _payload(600, request_id="req-concurrent")
        svc = BatchResumeService(db_path=self.db, result_dir=self.result_dir)
        errors: list[Exception] = []
        results: list[dict] = []

        def _call() -> None:
            try:
                results.append(
                    svc.submit_or_resume(
                        payload, idempotency_key="key-concurrent",
                        batch_id="batch-concurrent", chunk_size=100,
                    )
                )
            except Exception as exc:  # pragma: no cover - reported below
                errors.append(exc)

        threads = [threading.Thread(target=_call) for _ in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=60)
        svc.close()
        self.assertEqual(errors, [])
        self.assertEqual(len(results), 6)
        # Re-open to inspect durable state after closing the service.
        checker = BatchResumeService(db_path=self.db, result_dir=self.result_dir)
        try:
            self.assertEqual(checker.store.count_audit_records("req-concurrent"), 1)
            ledger = checker.store.get_batch_ledger(idempotency_key="key-concurrent")
            self.assertEqual(ledger["status"], "COMPLETED")
        finally:
            checker.close()

    def test_same_key_different_payload_rejected(self) -> None:
        payload_a = _payload(300, request_id="req-conflict-a")
        payload_b = _payload(300, request_id="req-conflict-b")
        svc = BatchResumeService(db_path=self.db, result_dir=self.result_dir)
        try:
            svc.submit_or_resume(payload_a, idempotency_key="same-key", batch_id="b1", chunk_size=100)
            from fertigation_feats.core.fert_wal_store import FertigationDomainError

            with self.assertRaises(FertigationDomainError) as ctx:
                svc.submit_or_resume(payload_b, idempotency_key="same-key", batch_id="b1", chunk_size=100)
            self.assertEqual(ctx.exception.code, "FGF_IDEMPOTENCY_CONFLICT")
        finally:
            svc.close()

    def test_stream_jsonl_resume_equivalence(self) -> None:
        n = 800
        jsonl = self.dir / "stream.jsonl"
        events = list(generate_high_base_low_var_events(n))
        with jsonl.open("w", encoding="utf-8") as fh:
            for ev in events:
                fh.write(json.dumps(ev, separators=(",", ":")) + "\n")
        payload = build_memory_payload(events, request_id="req-stream-ref")
        ref_engine = FertigationEngine(db_path=self.ref_db)
        try:
            ref = ref_engine.assemble_features(payload)
        finally:
            ref_engine.close()
        ref_sig = _signature(ref)

        spec = StreamSpec(
            batch_id="batch-stream", idempotency_key="key-stream",
            request_id="req-stream", decision_ts="2026-12-06T08:00:00Z",
            bench_id="bench_ec_high_lowvar_10k", zone_id="zone_a_tomato",
            crop_stage="fruiting", source_version="v3", target_version="v3",
            chunk_size=100, events_path=str(jsonl),
        )
        svc1 = BatchResumeService(db_path=self.db, result_dir=self.result_dir)
        try:
            with self.assertRaises(BatchInterrupted):
                svc1.run_stream(spec, fail_after_segments=2)
        finally:
            svc1.close()
        svc2 = BatchResumeService(db_path=self.db, result_dir=self.result_dir)
        try:
            res = svc2.run_stream(spec)
            self.assertEqual(_signature(res), ref_sig)
        finally:
            svc2.close()


class TestRollbackAdjudicationScenarios(unittest.TestCase):
    def test_fault_replay_idempotency_and_rollback_all_pass(self) -> None:
        report = run_fault_replay(readings=500, chunk_size=100, scenario="all")
        self.assertTrue(report["passed"], msg=json.dumps(report["checks"], ensure_ascii=False, indent=2))
        self.assertGreaterEqual(report["passed_count"], 13)
        names = {c["name"] for c in report["checks"]}
        self.assertIn("same_batch_booked_exactly_once", names)
        self.assertIn("pinned_resume_frame_matches_pre_rollback_same_version_batch", names)
        self.assertIn("active_resume_recomputes_under_rolled_back_caliber_and_matches_full_batch", names)
        self.assertIn("pinned_frame_never_mixes_calibers", names)
        self.assertIn("active_frame_uses_only_rolled_back_caliber", names)


class TestMemoryClaim(unittest.TestCase):
    def test_small_scale_dict_resume_keeps_at_least_30pct_peak_margin(self) -> None:
        n = 800
        tmp = tempfile.TemporaryDirectory()
        try:
            work = Path(tmp.name)
            payload = _payload(n, request_id="req-mem-small")

            def full_job():
                eng = FertigationEngine(db_path=work / "full.sqlite3")
                try:
                    return eng.assemble_features(payload)
                finally:
                    eng.close()

            full_peak, full_res = measure_peak_memory(full_job)

            def resume_job():
                svc1 = BatchResumeService(db_path=work / "res.sqlite3", result_dir=work / "res")
                try:
                    try:
                        svc1.submit_or_resume(
                            payload, idempotency_key="mem-k", batch_id="mem-b",
                            chunk_size=100, fail_after_segments=2,
                        )
                    except BatchInterrupted:
                        pass
                finally:
                    svc1.close()
                svc2 = BatchResumeService(db_path=work / "res.sqlite3", result_dir=work / "res")
                try:
                    return svc2.submit_or_resume(
                        payload, idempotency_key="mem-k", batch_id="mem-b", chunk_size=100
                    )
                finally:
                    svc2.close()

            resume_peak, resume_res = measure_peak_memory(resume_job)
            saving = 1.0 - resume_peak / full_peak
            self.assertGreaterEqual(saving, 0.30, msg=f"memory saving only {saving:.2%}")
            self.assertEqual(
                resume_res["packed_batch"]["benches"][0]["frame_digest"],
                full_res["packed_batch"]["benches"][0]["frame_digest"],
            )
        finally:
            tmp.cleanup()

    @unittest.skipUnless(os.environ.get("FGF_RUN_HEAVY_TESTS") == "1",
                         "Set FGF_RUN_HEAVY_TESTS=1 to run the 10k-reading benchmark in-suite")
    def test_ten_thousand_readings_benchmark_meets_threshold(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            report = run_memory_benchmark(
                readings=10_000, chunk_size=250, workdir=tmp, keep_workdir=True
            )
            self.assertTrue(report["passed"], msg=json.dumps(report["checks"], ensure_ascii=False))
            self.assertGreaterEqual(
                report["memory"]["memory_reduction_ratio"] + 1e-9, 0.30
            )
            self.assertTrue(report["consistency"]["variance_exact"])
            self.assertTrue(report["consistency"]["score_exact_match"])
            self.assertTrue(report["consistency"]["frame_digest_match"])


class TestCliAndHttpResume(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.db = self.dir / "cli_http.sqlite3"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_cli_resume_crash_then_retry_and_cli_fault_replay(self) -> None:
        payload = _payload(400, request_id="req-cli-resume")
        input_path = self.dir / "payload.json"
        input_path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")

        code1, out1 = run_cli(
            ["--db-path", str(self.db), "resume", "--input", str(input_path),
             "--idempotency-key", "cli-key", "--batch-id", "cli-batch",
             "--chunk-size", "80", "--fail-after-segments", "1"]
        )
        self.assertEqual(code1, 0)
        self.assertEqual(out1["status"], "INTERRUPTED")
        self.assertEqual(out1["detail"]["completed_segments"], 1)

        code2, out2 = run_cli(
            ["--db-path", str(self.db), "resume", "--input", str(input_path),
             "--idempotency-key", "cli-key", "--batch-id", "cli-batch", "--chunk-size", "80"]
        )
        self.assertEqual(code2, 0)
        self.assertNotIn("status", out2)
        self.assertEqual(out2["resume"]["batch_id"], "cli-batch")
        self.assertFalse(out2["resume"]["idempotent_replay"])

        code3, out3 = run_cli(
            ["--db-path", str(self.db), "resume", "--input", str(input_path),
             "--idempotency-key", "cli-key", "--batch-id", "cli-batch", "--chunk-size", "80"]
        )
        self.assertEqual(code3, 0)
        self.assertTrue(out3["resume"]["idempotent_replay"])

        code_fr, fr = run_cli(
            ["fault-replay", "--readings", "300", "--chunk-size", "100",
             "--workdir", str(self.dir / "fr")]
        )
        self.assertEqual(code_fr, 0, msg=json.dumps(fr, ensure_ascii=False)[:1000])
        self.assertTrue(fr["passed"])

    def test_cli_bench_small_reports_pass(self) -> None:
        code, report = run_cli(
            ["bench", "--readings", "800", "--chunk-size", "100",
             "--workdir", str(self.dir / "bench"), "--no-assert"]
        )
        self.assertEqual(code, 0)
        self.assertTrue(report["passed"], msg=json.dumps(report["checks"], ensure_ascii=False))
        self.assertGreaterEqual(report["memory"]["memory_saving_pct"], 30.0)

    def test_http_batch_resume_idempotent_route(self) -> None:
        server = create_server(host="127.0.0.1", port=0, db_path=str(self.db))
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{port}"
        payload = _payload(300, request_id="req-http-resume")
        payload["idempotency_key"] = "http-key-1"
        payload["batch_id"] = "http-batch-1"
        try:
            data = json.dumps(payload).encode("utf-8")
            req = Request(f"{base}/api/fert/batches/resume", data=data,
                         headers={"Content-Type": "application/json"}, method="POST")
            with urlopen(req, timeout=30) as resp:
                first = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(first["packed_batch"]["batch_size"], 1)
            self.assertFalse(first["resume"]["idempotent_replay"])

            req2 = Request(f"{base}/api/fert/batches/resume", data=data,
                           headers={"Content-Type": "application/json"}, method="POST")
            with urlopen(req2, timeout=30) as resp:
                second = json.loads(resp.read().decode("utf-8"))
            self.assertTrue(second["resume"]["idempotent_replay"])
            self.assertEqual(
                second["packed_batch"]["benches"][0]["frame_digest"],
                first["packed_batch"]["benches"][0]["frame_digest"],
            )

            with urlopen(f"{base}/api/fert/batches/http-batch-1", timeout=10) as resp:
                status = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(status["ledger"]["status"], "COMPLETED")
            self.assertIn("adjudication", status)

            adj_payload = json.dumps({"caliber_mode": "pinned"}).encode("utf-8")
            req_adj = Request(
                f"{base}/api/fert/batches/http-batch-1/adjudicate",
                data=adj_payload, headers={"Content-Type": "application/json"}, method="POST",
            )
            with urlopen(req_adj, timeout=10) as resp:
                adj = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(adj["desired_config_hash"], first["contract"]["config_hash"])
        finally:
            server.shutdown()
            server.engine.close()
            server.server_close()
            thread.join(timeout=5)


if __name__ == "__main__":
    unittest.main()
