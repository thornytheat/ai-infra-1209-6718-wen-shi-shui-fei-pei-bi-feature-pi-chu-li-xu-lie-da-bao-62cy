"""Unit tests for fert_feat_audit archiving, cache invalidation, and atomic JSON export."""

import json
from pathlib import Path
import tempfile
import unittest

from fertigation_feats.core.fert_wal_store import (
    ConfigCacheRegistry,
    FertWalStore,
    FertigationDomainError,
)
from fertigation_feats.fert_batch_frame.contracts import PackedBatchFrame, PackedBenchFrame
from fertigation_feats.fert_feat_audit.service import FertFeatAuditService
from fertigation_feats.probe_drop_mux.contracts import MuxBatchSummary


def _load_policy() -> dict:
    root = Path(__file__).resolve().parents[1]
    return json.loads((root / "configs" / "fertigation_policy.json").read_text(encoding="utf-8"))


def _sample_packed(config_hash: str, truncated: int = 0) -> PackedBatchFrame:
    bench = PackedBenchFrame(
        bench_id="b1",
        zone_id="zone_a_tomato",
        crop_stage="fruiting",
        valid_steps=2,
        padded_steps=2,
        attention_mask=(1, 1),
        padded_matrix=((0.0,) * 9, (0.1,) * 9),
        pooled_vector=(0.05,) * 9,
        dosing_urgency_score=0.45,
        frame_digest="digest-b1",
        truncated_future_count=truncated,
        fallback_tier_counts={"live_probe": 2, "greenhouse_zone_median": 0, "crop_stage_baseline": 0},
    )
    return PackedBatchFrame(
        target_version="v3",
        config_hash=config_hash,
        batch_size=1,
        max_seq_len=2,
        feature_names=("ec_z", "ph_drift_z", "temp_z", "moisture_z", "osmotic_mpa", "ca_mg_k_antagonism", "n_share", "p_share", "k_share"),
        benches=(bench,),
        batch_digest="batch-digest-1",
    )


class TestFertFeatAudit(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp_dir.name) / "audit.sqlite3"
        self.store = FertWalStore(self.db_path, initial_policy=_load_policy())
        self.registry = ConfigCacheRegistry()
        self.registry.propagate_hash("cfg-hash-1")
        self.svc = FertFeatAuditService(self.store, self.registry)

    def tearDown(self) -> None:
        self.store.close()
        self.tmp_dir.cleanup()

    def test_record_and_query_audit_entry(self) -> None:
        packed = _sample_packed("cfg-hash-1", truncated=1)
        mux = MuxBatchSummary(
            bench_id="b1",
            total_events=2,
            live_probe_count=1,
            zone_median_count=1,
            stage_baseline_count=0,
            ood_rejected_count=1,
            live_probe_ratio=0.5,
            status="PARTIAL_FALLBACK_ACTIVE",
            resolved_readings=(),
        )
        receipt = self.svc.record_frame_run("req-001", packed, [mux])
        self.assertEqual(receipt["status"], "GUARDED_WITH_FALLBACK")
        self.assertEqual(receipt["truncated_future_count"], 1)

        res = self.svc.query_archive("cfg-hash-1", limit=10)
        self.assertEqual(len(res.records), 1)
        self.assertEqual(res.records[0].request_id, "req-001")
        self.assertEqual(res.records[0].fallback_summary["ood_rejected_count"], 1)

    def test_empty_active_probes_status(self) -> None:
        packed = _sample_packed("cfg-hash-1", truncated=0)
        mux = MuxBatchSummary(
            bench_id="b1",
            total_events=0,
            live_probe_count=0,
            zone_median_count=0,
            stage_baseline_count=0,
            ood_rejected_count=0,
            live_probe_ratio=0.0,
            status="EMPTY_PROBE_WINDOW",
            resolved_readings=(),
        )
        receipt = self.svc.record_frame_run("req-empty", packed, [mux])
        self.assertEqual(receipt["status"], "EMPTY_ACTIVE_PROBES")

    def test_query_cache_invalidated_on_new_record_and_hash_change(self) -> None:
        packed = _sample_packed("cfg-hash-1")
        mux = MuxBatchSummary("b1", 2, 2, 0, 0, 0, 1.0, "ALL_LIVE_PROBES_HEALTHY", ())
        self.svc.record_frame_run("req-1", packed, [mux])

        q1 = self.svc.query_archive("cfg-hash-1")
        q2 = self.svc.query_archive("cfg-hash-1")
        self.assertFalse(q1.cache_hit)
        self.assertTrue(q2.cache_hit)

        # Recording another frame invalidates cache for cfg-hash-1
        self.svc.record_frame_run("req-2", packed, [mux])
        q3 = self.svc.query_archive("cfg-hash-1")
        self.assertFalse(q3.cache_hit)
        self.assertEqual(len(q3.records), 2)

        # Config hash rotation triggers registry invalidation
        self.registry.propagate_hash("cfg-hash-2")
        self.assertGreaterEqual(self.svc.invalidations_observed, 1)

    def test_filter_by_config_hash(self) -> None:
        mux = MuxBatchSummary("b1", 1, 1, 0, 0, 0, 1.0, "ALL_LIVE_PROBES_HEALTHY", ())
        self.svc.record_frame_run("req-a", _sample_packed("cfg-hash-1"), [mux])
        self.registry.propagate_hash("cfg-hash-2")
        self.svc.record_frame_run("req-b", _sample_packed("cfg-hash-2"), [mux])

        filtered = self.svc.query_archive("cfg-hash-2", config_hash_filter="cfg-hash-1")
        self.assertEqual(len(filtered.records), 1)
        self.assertEqual(filtered.records[0].request_id, "req-a")

    def test_atomic_json_export_writes_valid_snapshot(self) -> None:
        mux = MuxBatchSummary("b1", 1, 1, 0, 0, 0, 1.0, "ALL_LIVE_PROBES_HEALTHY", ())
        self.svc.record_frame_run("req-exp", _sample_packed("cfg-hash-1"), [mux])
        export_file = Path(self.tmp_dir.name) / "exports" / "audit_snapshot.json"
        receipt = self.svc.export_json(export_file, active_config_hash="cfg-hash-1")
        self.assertTrue(export_file.is_file())
        self.assertEqual(receipt.record_count, 1)
        self.assertGreater(receipt.bytes_written, 10)
        parsed = json.loads(export_file.read_text(encoding="utf-8"))
        self.assertEqual(parsed["records"][0]["request_id"], "req-exp")

    def test_atomic_export_readonly_blocker_raises_structured_error(self) -> None:
        blocker_file = Path(self.tmp_dir.name) / "export_blocker"
        blocker_file.write_text("file not dir", encoding="utf-8")
        with self.assertRaises(FertigationDomainError) as ctx:
            self.svc.export_json(blocker_file / "nested_export.json", active_config_hash="cfg-hash-1")
        self.assertEqual(ctx.exception.code, "FGF_STORAGE_READONLY")

    def test_invalid_limit_or_empty_request_id_rejected(self) -> None:
        with self.assertRaises(FertigationDomainError) as ctx_lim:
            self.svc.query_archive("cfg-hash-1", limit=0)
        self.assertEqual(ctx_lim.exception.code, "FGF_VALIDATION_ERROR")

        with self.assertRaises(FertigationDomainError) as ctx_req:
            self.svc.record_frame_run("", _sample_packed("cfg-hash-1"), [])
        self.assertEqual(ctx_req.exception.code, "FGF_VALIDATION_ERROR")


if __name__ == "__main__":
    unittest.main()
