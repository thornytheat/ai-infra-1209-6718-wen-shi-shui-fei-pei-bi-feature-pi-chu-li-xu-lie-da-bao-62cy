"""Unit tests for ec_schema_bridge multi-generation adaptation and ion conservation."""

import json
from pathlib import Path
import unittest

from fertigation_feats.core.fert_wal_store import ConfigCacheRegistry, FertigationDomainError
from fertigation_feats.ec_schema_bridge.service import EcSchemaBridgeService


def _load_policy() -> dict:
    root = Path(__file__).resolve().parents[1]
    return json.loads((root / "configs" / "fertigation_policy.json").read_text(encoding="utf-8"))


def _load_zones() -> dict:
    root = Path(__file__).resolve().parents[1]
    return json.loads((root / "configs" / "greenhouse_zones.json").read_text(encoding="utf-8"))


class TestEcSchemaBridge(unittest.TestCase):
    def setUp(self) -> None:
        self.policy = _load_policy()
        self.zones = _load_zones()
        self.registry = ConfigCacheRegistry()
        self.svc = EcSchemaBridgeService(self.registry)

    def test_v1_to_v3_migration_populates_osmotic_bin_and_npk(self) -> None:
        baseline = self.zones["crop_stage_baselines"]["fruiting"]
        rec = self.svc.bridge_event(
            payload={"event_id": "e1", "ec_ms_cm": 2.6, "ph": 5.9, "substrate_temp_c": 22.0, "moisture_kpa": 15.0},
            source_version="v1",
            target_version="v3",
            crop_stage="fruiting",
            policy=self.policy,
            stage_baseline=baseline,
            config_hash="hash-v3-a",
        )
        self.assertEqual(rec.osmotic_bin, "optimal")
        self.assertIn("osmotic_bin", rec.migrated_fields)
        self.assertIn("npk_shares", rec.defaulted_fields)
        self.assertAlmostEqual(sum(rec.npk_shares.values()), 1.0, places=9)

    def test_half_open_osmotic_bin_boundaries(self) -> None:
        baseline = self.zones["crop_stage_baselines"]["vegetative"]
        # vegetative bins: [0,1.4) hypo, [1.4,2.3) optimal, [2.3,3.2) elevated, [3.2,100) hyper
        at_boundary = self.svc.bridge_event(
            payload={"event_id": "b1", "ec_ms_cm": 1.4, "ph": 5.8, "substrate_temp_c": 21.0, "moisture_kpa": 14.0},
            source_version="v1",
            target_version="v2",
            crop_stage="vegetative",
            policy=self.policy,
            stage_baseline=baseline,
            config_hash="hash-v2-a",
        )
        just_below = self.svc.bridge_event(
            payload={"event_id": "b2", "ec_ms_cm": 1.3999, "ph": 5.8, "substrate_temp_c": 21.0, "moisture_kpa": 14.0},
            source_version="v1",
            target_version="v2",
            crop_stage="vegetative",
            policy=self.policy,
            stage_baseline=baseline,
            config_hash="hash-v2-a",
        )
        self.assertEqual(at_boundary.osmotic_bin, "optimal")
        self.assertEqual(just_below.osmotic_bin, "hypo")

    def test_decimal_largest_remainder_ion_shares_conserve_unity(self) -> None:
        baseline = self.zones["crop_stage_baselines"]["flowering"]
        rec = self.svc.bridge_event(
            payload={
                "event_id": "ion1",
                "ec_ms_cm": 2.4,
                "ph": 5.9,
                "substrate_temp_c": 21.5,
                "moisture_kpa": 13.0,
                "nitrate_meq_l": 1.0,
                "phosphate_meq_l": 1.0,
                "potassium_meq_l": 1.0,
                "calcium_meq_l": 7.0,
                "magnesium_meq_l": 2.5,
            },
            source_version="v3",
            target_version="v3",
            crop_stage="flowering",
            policy=self.policy,
            stage_baseline=baseline,
            config_hash="hash-v3-b",
        )
        total = round(sum(rec.npk_shares.values()), 10)
        self.assertEqual(total, 1.0)
        self.assertAlmostEqual(rec.ca_mg_k_antagonism, 1.0 / 9.5, places=5)

    def test_cache_hit_and_config_hash_invalidation(self) -> None:
        baseline = self.zones["crop_stage_baselines"]["seedling"]
        ev = {"event_id": "c1", "ec_ms_cm": 1.3, "ph": 5.8, "substrate_temp_c": 22.0, "moisture_kpa": 12.0}
        self.registry.propagate_hash("hash-1")
        r1 = self.svc.bridge_event(ev, "v1", "v2", "seedling", self.policy, baseline, "hash-1")
        r2 = self.svc.bridge_event(ev, "v1", "v2", "seedling", self.policy, baseline, "hash-1")
        self.assertFalse(r1.cache_hit)
        self.assertTrue(r2.cache_hit)

        invalidated = self.registry.propagate_hash("hash-2")
        self.assertIn("ec_schema_bridge", invalidated)
        r3 = self.svc.bridge_event(ev, "v1", "v2", "seedling", self.policy, baseline, "hash-2")
        self.assertFalse(r3.cache_hit)
        self.assertGreaterEqual(self.svc.invalidations_observed, 1)

    def test_v3_downgrade_projection_to_v1(self) -> None:
        baseline = self.zones["crop_stage_baselines"]["fruiting"]
        rec = self.svc.bridge_event(
            payload={
                "event_id": "d1",
                "ec_ms_cm": 2.8,
                "ph": 5.9,
                "substrate_temp_c": 22.0,
                "moisture_kpa": 16.0,
                "nitrate_meq_l": 12.0,
                "phosphate_meq_l": 1.8,
                "potassium_meq_l": 8.0,
            },
            source_version="v3",
            target_version="v1",
            crop_stage="fruiting",
            policy=self.policy,
            stage_baseline=baseline,
            config_hash="hash-v1",
        )
        self.assertEqual(rec.osmotic_bin, "raw_v1")
        self.assertEqual(rec.npk_shares, {})

    def test_unsupported_version_raises_domain_error(self) -> None:
        baseline = self.zones["crop_stage_baselines"]["seedling"]
        with self.assertRaises(FertigationDomainError) as ctx:
            self.svc.bridge_event(
                {"event_id": "bad", "ec_ms_cm": 1.2, "ph": 5.8, "substrate_temp_c": 20.0, "moisture_kpa": 10.0},
                "v9",
                "v2",
                "seedling",
                self.policy,
                baseline,
                "hash-err",
            )
        self.assertEqual(ctx.exception.code, "FGF_UNSUPPORTED_VERSION")

    def test_stream_bridge_reports_hits_and_misses(self) -> None:
        baseline = self.zones["crop_stage_baselines"]["vegetative"]
        events = [
            {"event_id": "s1", "ec_ms_cm": 1.8, "ph": 5.8, "substrate_temp_c": 21.0, "moisture_kpa": 14.0},
            {"event_id": "s1", "ec_ms_cm": 1.8, "ph": 5.8, "substrate_temp_c": 21.0, "moisture_kpa": 14.0},
        ]
        self.registry.propagate_hash("hash-stream")
        report = self.svc.bridge_stream(events, "v1", "v2", "vegetative", self.policy, baseline, "hash-stream")
        self.assertEqual(report.cache_misses, 1)
        self.assertEqual(report.cache_hits, 1)


if __name__ == "__main__":
    unittest.main()
