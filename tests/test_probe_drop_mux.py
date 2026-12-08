"""Unit tests for probe_drop_mux 3-tier fallback, calibration, and Helmholtz OOD."""

import json
from pathlib import Path
import unittest

from fertigation_feats.core.fert_wal_store import ConfigCacheRegistry
from fertigation_feats.probe_drop_mux.contracts import FallbackTier
from fertigation_feats.probe_drop_mux.service import ProbeDropMuxService


def _load_policy() -> dict:
    root = Path(__file__).resolve().parents[1]
    return json.loads((root / "configs" / "fertigation_policy.json").read_text(encoding="utf-8"))


def _load_zones() -> dict:
    root = Path(__file__).resolve().parents[1]
    return json.loads((root / "configs" / "greenhouse_zones.json").read_text(encoding="utf-8"))


class TestProbeDropMux(unittest.TestCase):
    def setUp(self) -> None:
        self.policy = _load_policy()
        self.zones = _load_zones()
        self.registry = ConfigCacheRegistry()
        self.svc = ProbeDropMuxService(self.registry)

    def test_live_probe_accepted_when_in_bounds_and_confident(self) -> None:
        ev = {
            "event_id": "ok1",
            "ec_ms_cm": 2.7,
            "ph": 5.9,
            "substrate_temp_c": 21.5,
            "moisture_kpa": 14.2,
            "probe_logits": [2.6, -1.0],
            "probe_online": True,
        }
        res = self.svc.resolve_event(ev, "zone_a_tomato", "fruiting", self.policy, self.zones, "h1")
        self.assertEqual(res.tier_used, FallbackTier.LIVE_PROBE)
        self.assertFalse(res.ood_rejected)
        self.assertEqual(res.ec_ms_cm, 2.7)

    def test_offline_probe_falls_back_to_zone_median(self) -> None:
        ev = {
            "event_id": "off1",
            "ec_ms_cm": None,
            "ph": None,
            "substrate_temp_c": None,
            "moisture_kpa": None,
            "probe_logits": [0.0, 0.0],
            "probe_online": False,
        }
        res = self.svc.resolve_event(ev, "zone_a_tomato", "fruiting", self.policy, self.zones, "h1")
        self.assertEqual(res.tier_used, FallbackTier.GREENHOUSE_ZONE_MEDIAN)
        self.assertEqual(res.ec_ms_cm, self.zones["zones"]["zone_a_tomato"]["historical_median"]["ec_ms_cm"])

    def test_unknown_zone_falls_back_to_crop_stage_baseline(self) -> None:
        ev = {
            "event_id": "off2",
            "ec_ms_cm": None,
            "ph": None,
            "substrate_temp_c": None,
            "moisture_kpa": None,
            "probe_logits": [0.0, 0.0],
            "probe_online": False,
        }
        res = self.svc.resolve_event(ev, "zone_unknown_99", "seedling", self.policy, self.zones, "h1")
        self.assertEqual(res.tier_used, FallbackTier.CROP_STAGE_BASELINE)
        self.assertEqual(res.ec_ms_cm, self.zones["crop_stage_baselines"]["seedling"]["ec_ms_cm"])

    def test_ood_sensor_burst_triggers_fallback(self) -> None:
        # Shorted probe emits physically impossible EC/pH with deceptively high raw logits
        ev = {
            "event_id": "burst1",
            "ec_ms_cm": 44.8,
            "ph": 13.6,
            "substrate_temp_c": 68.0,
            "moisture_kpa": 920.0,
            "probe_logits": [6.5, -6.2],
            "probe_online": True,
        }
        res = self.svc.resolve_event(ev, "zone_b_cucumber", "flowering", self.policy, self.zones, "h1")
        self.assertTrue(res.ood_rejected)
        self.assertIn("OOD_SENSOR_BURST_REJECTED", res.rejection_reason)
        self.assertEqual(res.tier_used, FallbackTier.GREENHOUSE_ZONE_MEDIAN)
        self.assertEqual(res.ec_ms_cm, self.zones["zones"]["zone_b_cucumber"]["historical_median"]["ec_ms_cm"])

    def test_helmholtz_energy_rejects_ambiguous_logits(self) -> None:
        ev = {
            "event_id": "ambig1",
            "ec_ms_cm": 2.2,
            "ph": 5.9,
            "substrate_temp_c": 21.0,
            "moisture_kpa": 14.0,
            "probe_logits": [-0.2, -0.1],
            "probe_online": True,
        }
        res = self.svc.resolve_event(ev, "zone_b_cucumber", "flowering", self.policy, self.zones, "h1")
        self.assertTrue(res.ood_rejected)
        self.assertIn("OOD_HELMHOLTZ_ENERGY_EXCEEDED", res.rejection_reason)
        self.assertEqual(res.tier_used, FallbackTier.GREENHOUSE_ZONE_MEDIAN)

    def test_temperature_scaling_reduces_ece_on_overconfident_logits(self) -> None:
        # Overconfident logits (raw p ~0.98) on a 4/6 (~0.667) empirical accuracy set
        logits_list = [(2.0, -2.0), (2.2, -2.2), (1.8, -1.8), (2.1, -2.1), (1.9, -1.9), (2.0, -2.0)]
        labels = [1, 1, 1, 0, 1, 0]
        cal = self.svc.calibrate_confidence(logits_list, labels, temperature=3.5)
        self.assertLess(cal.calibrated_ece, cal.uncalibrated_ece)

    def test_empty_live_probes_safe_ratio_and_cache_invalidation(self) -> None:
        events = [
            {"event_id": "d1", "probe_online": False, "probe_logits": [0.0, 0.0]},
            {"event_id": "d2", "probe_online": False, "probe_logits": [0.0, 0.0]},
        ]
        self.registry.propagate_hash("h-a")
        summary = self.svc.resolve_bench_stream("bench_d", events, "zone_d_pepper", "seedling", self.policy, self.zones, "h-a")
        self.assertEqual(summary.status, "NO_LIVE_PROBES")
        self.assertEqual(summary.live_probe_ratio, 0.0)
        self.assertEqual(summary.zone_median_count, 2)

        invalidated = self.registry.propagate_hash("h-b")
        self.assertIn("probe_drop_mux", invalidated)
        self.assertGreaterEqual(self.svc.invalidations_observed, 1)


if __name__ == "__main__":
    unittest.main()
