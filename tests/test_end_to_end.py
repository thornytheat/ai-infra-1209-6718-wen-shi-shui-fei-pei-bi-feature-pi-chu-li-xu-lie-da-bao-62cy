"""End-to-end tests covering CLI subcommands, HTTP API server, and sample data."""

import json
from pathlib import Path
import tempfile
import threading
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from fertigation_feats.cli import FertigationEngine, run_cli
from fertigation_feats.server import create_server


def _http_json(url: str, method: str = "GET", payload: dict | None = None) -> tuple[int, dict]:
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = Request(url, data=data, headers=headers, method=method)
    try:
        with urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


class TestEndToEnd(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp_dir.name) / "e2e.sqlite3"
        self.project_root = Path(__file__).resolve().parents[1]

    def tearDown(self) -> None:
        self.tmp_dir.cleanup()

    def test_cli_demo_and_degraded_identical_pipeline(self) -> None:
        code_demo, out_demo = run_cli(["--db-path", str(self.db_path), "demo"])
        self.assertEqual(code_demo, 0)
        self.assertEqual(out_demo["packed_batch"]["batch_size"], 3)
        self.assertEqual(out_demo["audit_receipt"]["truncated_future_count"], 0)
        self.assertEqual(out_demo["audit_receipt"]["status"], "NOMINAL_LIVE_FRAME")

        code_deg, out_deg = run_cli(["--db-path", str(self.db_path), "degraded"])
        self.assertEqual(code_deg, 0)
        self.assertEqual(out_deg["packed_batch"]["batch_size"], 4)
        self.assertGreaterEqual(out_deg["audit_receipt"]["truncated_future_count"], 1)
        self.assertGreaterEqual(out_deg["audit_receipt"]["fallback_summary"]["ood_rejected_count"], 1)
        self.assertGreaterEqual(out_deg["audit_receipt"]["fallback_summary"]["stage_baseline_count"], 1)

    def test_cli_upgrade_rollback_and_audit_export(self) -> None:
        code_u, out_u = run_cli(
            [
                "--db-path",
                str(self.db_path),
                "upgrade",
                "--expected-version",
                "1",
                "--target-version",
                "v3",
                "--note",
                "CLI upgrade to v3",
            ]
        )
        self.assertEqual(code_u, 0)
        self.assertEqual(out_u["active_contract"]["version_num"], 2)
        self.assertEqual(out_u["active_contract"]["schema_gen"], "v3")

        code_rb, out_rb = run_cli(
            [
                "--db-path",
                str(self.db_path),
                "rollback",
                "--expected-version",
                "2",
                "--rollback-to-version",
                "1",
                "--note",
                "CLI rollback",
            ]
        )
        self.assertEqual(code_rb, 0)
        self.assertEqual(out_rb["active_contract"]["version_num"], 3)
        self.assertEqual(out_rb["active_contract"]["schema_gen"], "v2")

        export_path = Path(self.tmp_dir.name) / "cli_audit.json"
        code_a, out_a = run_cli(
            ["--db-path", str(self.db_path), "audit", "--limit", "10", "--export-path", str(export_path)]
        )
        self.assertEqual(code_a, 0)
        self.assertTrue(export_path.is_file())
        self.assertIn("export_receipt", out_a)

    def test_cli_assemble_from_sample_file(self) -> None:
        sample = self.project_root / "sample_data" / "greenhouse_drip_telemetry.json"
        code, out = run_cli(
            [
                "--db-path",
                str(self.db_path),
                "assemble",
                "--input",
                str(sample),
                "--target-version",
                "v2",
                "--pad-to-len",
                "5",
            ]
        )
        self.assertEqual(code, 0)
        self.assertEqual(out["packed_batch"]["target_version"], "v2")
        self.assertEqual(out["packed_batch"]["max_seq_len"], 5)

    def test_http_server_roundtrip_and_error_codes(self) -> None:
        server = create_server(host="127.0.0.1", port=0, db_path=str(self.db_path))
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{port}"
        try:
            st_h, health = _http_json(f"{base}/healthz")
            self.assertEqual(st_h, 200)
            self.assertEqual(health["status"], "ok")

            st_r, routes = _http_json(f"{base}/routes")
            self.assertEqual(st_r, 200)
            self.assertGreaterEqual(len(routes["routes"]), 6)

            sample_payload = json.loads(
                (self.project_root / "sample_data" / "degraded_probe_burst.json").read_text(encoding="utf-8")
            )
            st_f, feat_res = _http_json(f"{base}/api/fert/features", method="POST", payload=sample_payload)
            self.assertEqual(st_f, 200)
            self.assertEqual(feat_res["packed_batch"]["batch_size"], 4)

            rev_payload = json.loads(
                (self.project_root / "sample_data" / "recipe_contract_revisions.json").read_text(encoding="utf-8")
            )
            st_u, upg_res = _http_json(
                f"{base}/api/fert/contract/upgrade",
                method="POST",
                payload=rev_payload["revisions"][0],
            )
            self.assertEqual(st_u, 200)
            self.assertEqual(upg_res["receipt"]["new_version"], 2)

            # Stale version submission must return HTTP 400 with FGF_STALE_CONTRACT_VERSION
            st_stale, stale_res = _http_json(
                f"{base}/api/fert/contract/upgrade",
                method="POST",
                payload=rev_payload["revisions"][0],
            )
            self.assertEqual(st_stale, 400)
            self.assertEqual(stale_res["error_code"], "FGF_STALE_CONTRACT_VERSION")

            # Rollback via HTTP
            st_rb, rb_res = _http_json(
                f"{base}/api/fert/contract/rollback",
                method="POST",
                payload={"expected_version": 2, "rollback_to_version": 1, "note": "HTTP rollback"},
            )
            self.assertEqual(st_rb, 200)
            self.assertEqual(rb_res["active_contract"]["version_num"], 3)

            st_a, audit_res = _http_json(f"{base}/api/fert/audit?limit=10")
            self.assertEqual(st_a, 200)
            self.assertGreaterEqual(len(audit_res["records"]), 1)
            self.assertGreaterEqual(len(audit_res["invalidation_events"]), 2)
        finally:
            server.shutdown()
            server.engine.close()
            server.server_close()
            thread.join(timeout=3)

    def test_http_malformed_json_and_cycle_return_400(self) -> None:
        server = create_server(host="127.0.0.1", port=0, db_path=str(self.db_path))
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{port}"
        try:
            req = Request(
                f"{base}/api/fert/features",
                data=b"{bad-json",
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            try:
                urlopen(req, timeout=5)
                self.fail("Expected HTTP 400 for malformed JSON")
            except HTTPError as err:
                self.assertEqual(err.code, 400)
                body = json.loads(err.read().decode("utf-8"))
                self.assertEqual(body["error_code"], "FGF_INVALID_JSON")

            cyclic_payload = {
                "request_id": "req-cycle",
                "decision_ts": "2026-12-06T08:00:00Z",
                "feature_dag": {"a": ["b"], "b": ["a"]},
                "benches": [{"bench_id": "b1", "zone_id": "zone_a_tomato", "events": []}],
            }
            st_c, body_c = _http_json(f"{base}/api/fert/features", method="POST", payload=cyclic_payload)
            self.assertEqual(st_c, 400)
            self.assertEqual(body_c["error_code"], "FGF_FEATURE_DAG_CYCLE")
        finally:
            server.shutdown()
            server.engine.close()
            server.server_close()
            thread.join(timeout=3)

    def test_cross_module_config_hash_invalidation_during_assembly(self) -> None:
        engine = FertigationEngine(db_path=self.db_path)
        try:
            sample = json.loads(
                (self.project_root / "sample_data" / "greenhouse_drip_telemetry.json").read_text(encoding="utf-8")
            )
            res1 = engine.assemble_features(sample)
            res2 = engine.assemble_features(sample)
            self.assertGreater(res2["migration_summaries"][0]["cache_hits"], 0)

            upg = engine.upgrade_contract(
                {
                    "expected_version": 1,
                    "target_version": "v3",
                    "rules_patch": {"ood_energy_threshold": -1.05},
                }
            )
            self.assertEqual(
                set(upg["receipt"]["invalidated_modules"]),
                {"ec_schema_bridge", "probe_drop_mux", "fert_feat_audit"},
            )
            res3 = engine.assemble_features(sample)
            self.assertEqual(res3["migration_summaries"][0]["cache_hits"], 0)
            self.assertNotEqual(res1["contract"]["config_hash"], res3["contract"]["config_hash"])
        finally:
            engine.close()

    def test_engine_readonly_db_path_fallback_and_sample_data_integrity(self) -> None:
        blocker = Path(self.tmp_dir.name) / "db_blocker"
        blocker.write_text("file", encoding="utf-8")
        engine = FertigationEngine(db_path=blocker / "nested.sqlite3")
        try:
            sample = json.loads(
                (self.project_root / "sample_data" / "degraded_probe_burst.json").read_text(encoding="utf-8")
            )
            res = engine.assemble_features(sample)
            self.assertEqual(res["contract"]["storage_mode"], "readonly_memory_fallback")
            self.assertEqual(res["packed_batch"]["batch_size"], 4)
        finally:
            engine.close()

    def test_batch_invariance_through_full_engine_pipeline(self) -> None:
        engine = FertigationEngine(db_path=self.db_path)
        try:
            sample = json.loads(
                (self.project_root / "sample_data" / "greenhouse_drip_telemetry.json").read_text(encoding="utf-8")
            )
            full_res = engine.assemble_features(sample)
            single_payload = {
                "request_id": "req-single-c1",
                "decision_ts": sample["decision_ts"],
                "target_version": sample["target_version"],
                "feature_dag": sample["feature_dag"],
                "benches": [sample["benches"][2]],
            }
            single_res = engine.assemble_features(single_payload)
            bench_c1_in_batch = full_res["packed_batch"]["benches"][2]
            bench_c1_single = single_res["packed_batch"]["benches"][0]
            self.assertEqual(bench_c1_in_batch["frame_digest"], bench_c1_single["frame_digest"])
            self.assertEqual(bench_c1_in_batch["pooled_vector"], bench_c1_single["pooled_vector"])
        finally:
            engine.close()


if __name__ == "__main__":
    unittest.main()
