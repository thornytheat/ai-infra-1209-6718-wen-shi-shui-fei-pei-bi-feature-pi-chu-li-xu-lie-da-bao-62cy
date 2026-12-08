"""Unit tests for soil_welford_norm online normalization and empty-bucket guards."""

import math
import unittest

from fertigation_feats.core.fert_wal_store import FertigationDomainError
from fertigation_feats.soil_welford_norm.service import SoilWelfordNormService


class TestSoilWelfordNorm(unittest.TestCase):
    def setUp(self) -> None:
        self.svc = SoilWelfordNormService()

    def test_large_offset_cancellation_and_zero_variance(self) -> None:
        # Mean ~ 1e8 + tiny perturbations would fail naive E[x^2]-E[x]^2 in float64
        records = [
            {"event_id": "o1", "ec_ms_cm": 1e8 + 0.001, "ph_drift_delta": 0.0, "substrate_temp_c": 21.0, "moisture_kpa": 15.0},
            {"event_id": "o2", "ec_ms_cm": 1e8 + 0.003, "ph_drift_delta": 0.0, "substrate_temp_c": 21.0, "moisture_kpa": 15.0},
            {"event_id": "o3", "ec_ms_cm": 1e8 + 0.002, "ph_drift_delta": 0.0, "substrate_temp_c": 21.0, "moisture_kpa": 15.0},
        ]
        res = self.svc.normalize_bench("bench_offset", records, eps=1e-8)
        ec_stats = res.channel_stats["ec_ms_cm"]
        self.assertGreaterEqual(ec_stats.variance, 0.0)
        self.assertTrue(math.isfinite(ec_stats.std_safe))
        self.assertAlmostEqual(ec_stats.variance, 2e-6 / 3.0, places=10)
        # Constant channels must not divide by zero and must clamp z-score to 0.0
        self.assertTrue(res.channel_stats["ph_drift_delta"].is_zero_variance)
        self.assertEqual(res.points[0].z_scores["ph_drift_delta"], 0.0)
        self.assertEqual(res.status, "ZERO_VARIANCE_CLAMPED")

    def test_empty_stream_returns_safe_status(self) -> None:
        res = self.svc.normalize_bench("bench_empty", [])
        self.assertEqual(res.status, "EMPTY_STREAM")
        self.assertEqual(res.sample_count, 0)
        self.assertTrue(res.channel_stats["ec_ms_cm"].is_empty)
        self.assertTrue(res.alert_metrics.empty_positive_bucket)
        self.assertEqual(res.alert_metrics.f1, 0.0)

    def test_empty_stream_and_empty_positive_bucket_safe(self) -> None:
        metrics = self.svc.evaluate_alert_balance(
            truth_flags=[False, False, False, False],
            pred_flags=[False, False, False, False],
        )
        self.assertTrue(metrics.empty_positive_bucket)
        self.assertEqual(metrics.precision, 0.0)
        self.assertEqual(metrics.recall, 0.0)
        self.assertEqual(metrics.f1, 0.0)
        self.assertEqual(metrics.status, "EMPTY_POSITIVE_BUCKET")

    def test_all_false_positives_with_empty_truth_positive_safe(self) -> None:
        metrics = self.svc.evaluate_alert_balance(
            truth_flags=[False, False, False],
            pred_flags=[True, False, True],
        )
        self.assertTrue(metrics.empty_positive_bucket)
        self.assertEqual(metrics.precision, 0.0)
        self.assertEqual(metrics.recall, 0.0)
        self.assertEqual(metrics.f1, 0.0)

    def test_balanced_alert_metrics_computation(self) -> None:
        metrics = self.svc.evaluate_alert_balance(
            truth_flags=[True, True, False, False],
            pred_flags=[True, False, True, False],
        )
        self.assertFalse(metrics.empty_positive_bucket)
        self.assertAlmostEqual(metrics.precision, 0.5, places=6)
        self.assertAlmostEqual(metrics.recall, 0.5, places=6)
        self.assertAlmostEqual(metrics.f1, 0.5, places=6)

    def test_nan_and_none_values_skipped_gracefully(self) -> None:
        records = [
            {"event_id": "n1", "ec_ms_cm": float("nan"), "ph_drift_delta": None, "substrate_temp_c": 20.0, "moisture_kpa": 12.0},
            {"event_id": "n2", "ec_ms_cm": 2.0, "ph_drift_delta": 0.1, "substrate_temp_c": 22.0, "moisture_kpa": 14.0},
            {"event_id": "n3", "ec_ms_cm": 2.4, "ph_drift_delta": -0.1, "substrate_temp_c": 24.0, "moisture_kpa": 16.0},
        ]
        res = self.svc.normalize_bench("bench_nan", records)
        self.assertEqual(res.channel_stats["ec_ms_cm"].count, 2)
        self.assertEqual(res.points[0].z_scores["ec_ms_cm"], 0.0)
        self.assertTrue(math.isfinite(res.points[1].z_scores["ec_ms_cm"]))

    def test_invalid_inputs_raise_domain_errors(self) -> None:
        with self.assertRaises(FertigationDomainError) as ctx_eps:
            self.svc.normalize_bench("bench_x", [], eps=0.0)
        self.assertEqual(ctx_eps.exception.code, "FGF_VALIDATION_ERROR")

        with self.assertRaises(FertigationDomainError) as ctx_batch:
            self.svc.normalize_batch({})
        self.assertEqual(ctx_batch.exception.code, "FGF_EMPTY_BATCH")


if __name__ == "__main__":
    unittest.main()
