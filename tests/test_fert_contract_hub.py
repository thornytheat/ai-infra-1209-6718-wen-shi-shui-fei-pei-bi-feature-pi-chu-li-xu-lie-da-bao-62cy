"""Unit tests for fert_contract_hub WAL optimistic locking and hash propagation."""

import json
from pathlib import Path
import tempfile
import unittest

from fertigation_feats.core.fert_wal_store import (
    ConfigCacheRegistry,
    FertWalStore,
    FertigationDomainError,
)
from fertigation_feats.ec_schema_bridge.service import EcSchemaBridgeService
from fertigation_feats.fert_contract_hub.service import FertContractHubService
from fertigation_feats.fert_feat_audit.service import FertFeatAuditService
from fertigation_feats.probe_drop_mux.service import ProbeDropMuxService


def _load_policy() -> dict:
    root = Path(__file__).resolve().parents[1]
    return json.loads((root / "configs" / "fertigation_policy.json").read_text(encoding="utf-8"))


def _load_zones() -> dict:
    root = Path(__file__).resolve().parents[1]
    return json.loads((root / "configs" / "greenhouse_zones.json").read_text(encoding="utf-8"))


class TestFertContractHub(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp_dir.name) / "contract_hub.sqlite3"
        self.policy = _load_policy()
        self.zones = _load_zones()
        self.store = FertWalStore(self.db_path, initial_policy=self.policy)
        self.registry = ConfigCacheRegistry()
        self.bridge = EcSchemaBridgeService(self.registry)
        self.mux = ProbeDropMuxService(self.registry)
        self.audit = FertFeatAuditService(self.store, self.registry)
        self.hub = FertContractHubService(
            store=self.store,
            registry=self.registry,
            base_policy=self.policy,
            bridge_service=self.bridge,
            mux_service=self.mux,
            audit_service=self.audit,
        )

    def tearDown(self) -> None:
        self.store.close()
        self.tmp_dir.cleanup()

    def test_initial_contract_seeded_in_wal_mode(self) -> None:
        active = self.hub.active_contract()
        self.assertEqual(active.version_num, 1)
        self.assertEqual(active.schema_gen, "v2")
        self.assertEqual(active.storage_mode, "sqlite_wal")
        self.assertEqual(len(active.config_hash), 64)

    def test_upgrade_advances_version_and_history(self) -> None:
        receipt = self.hub.upgrade(
            expected_version=1,
            target_version="v3",
            author="lead_agronomist",
            note="Enable v3 ion ratios",
            rules_patch={"antagonism_k_ca_mg_warn": 1.35},
        )
        self.assertEqual(receipt.previous_version, 1)
        self.assertEqual(receipt.new_version, 2)
        self.assertEqual(receipt.new_schema_gen, "v3")
        self.assertNotEqual(receipt.old_config_hash, receipt.new_config_hash)
        history = self.hub.list_history()
        self.assertEqual(len(history), 2)

    def test_stale_version_commit_rejected(self) -> None:
        self.hub.upgrade(expected_version=1, target_version="v3", note="First upgrade")
        with self.assertRaises(FertigationDomainError) as ctx:
            self.hub.upgrade(expected_version=1, target_version="v3", note="Stale overwrite")
        self.assertEqual(ctx.exception.code, "FGF_STALE_CONTRACT_VERSION")
        self.assertEqual(ctx.exception.detail["actual_version"], 2)
        self.assertEqual(self.hub.active_contract().version_num, 2)

    def test_backward_upgrade_rejected_use_rollback(self) -> None:
        self.hub.upgrade(expected_version=1, target_version="v3", note="Go to v3")
        with self.assertRaises(FertigationDomainError) as ctx:
            self.hub.upgrade(expected_version=2, target_version="v1", note="Invalid backward upgrade")
        self.assertEqual(ctx.exception.code, "FGF_INVALID_VERSION_TRANSITION")

    def test_rollback_restores_historical_rules_and_hash(self) -> None:
        v1_state = self.hub.active_contract()
        self.hub.upgrade(
            expected_version=1,
            target_version="v3",
            rules_patch={"ood_energy_threshold": -0.9},
        )
        rb = self.hub.rollback(
            expected_version=2,
            rollback_to_version=1,
            note="Revert OOD threshold",
        )
        self.assertEqual(rb.new_version, 3)
        self.assertEqual(rb.new_schema_gen, "v2")
        self.assertEqual(rb.new_config_hash, v1_state.config_hash)

    def test_config_hash_invalidation_propagates(self) -> None:
        h1 = self.hub.active_contract().config_hash
        baseline = self.zones["crop_stage_baselines"]["vegetative"]
        ev = {"event_id": "p1", "ec_ms_cm": 1.8, "ph": 5.9, "substrate_temp_c": 21.0, "moisture_kpa": 14.0, "probe_logits": [2.4, -0.8], "probe_online": True}

        # Populate caches in bridge, mux, and audit under h1
        r1 = self.bridge.bridge_event(ev, "v1", "v2", "vegetative", self.policy, baseline, h1)
        m1 = self.mux.resolve_event(ev, "zone_c_strawberry", "vegetative", self.policy, self.zones, h1)
        a1 = self.audit.query_archive(active_config_hash=h1)
        self.assertFalse(r1.cache_hit)
        self.assertFalse(m1.cache_hit)
        self.assertFalse(a1.cache_hit)

        # Warm cache hit under h1
        self.assertTrue(self.bridge.bridge_event(ev, "v1", "v2", "vegetative", self.policy, baseline, h1).cache_hit)
        self.assertTrue(self.mux.resolve_event(ev, "zone_c_strawberry", "vegetative", self.policy, self.zones, h1).cache_hit)
        self.assertTrue(self.audit.query_archive(active_config_hash=h1).cache_hit)

        # Upgrade contract -> new config_hash must invalidate all 3 modules
        receipt = self.hub.upgrade(expected_version=1, target_version="v3", note="Propagate invalidation")
        self.assertEqual(
            set(receipt.invalidated_modules),
            {"ec_schema_bridge", "probe_drop_mux", "fert_feat_audit"},
        )
        h2 = receipt.new_config_hash
        self.assertFalse(self.bridge.bridge_event(ev, "v1", "v3", "vegetative", self.policy, baseline, h2).cache_hit)
        self.assertFalse(self.mux.resolve_event(ev, "zone_c_strawberry", "vegetative", self.policy, self.zones, h2).cache_hit)
        self.assertFalse(self.audit.query_archive(active_config_hash=h2).cache_hit)

    def test_readonly_parent_blocker_falls_back_gracefully(self) -> None:
        blocker_file = Path(self.tmp_dir.name) / "regular_file_blocker"
        blocker_file.write_text("not a directory", encoding="utf-8")
        bad_db_path = blocker_file / "nested.sqlite3"
        ro_store = FertWalStore(bad_db_path, initial_policy=self.policy)
        try:
            self.assertEqual(ro_store.storage_mode, "readonly_memory_fallback")
            self.assertIsNotNone(ro_store.storage_warning)
            contract = ro_store.get_contract()
            self.assertEqual(contract["version_num"], 1)
        finally:
            ro_store.close()


if __name__ == "__main__":
    unittest.main()
