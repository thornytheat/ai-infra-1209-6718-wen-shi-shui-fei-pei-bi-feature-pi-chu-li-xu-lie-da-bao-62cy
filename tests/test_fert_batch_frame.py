"""Unit tests for fert_batch_frame mask-isolated batch-invariant frame packing."""

import unittest

from fertigation_feats.core.fert_wal_store import FertigationDomainError
from fertigation_feats.ec_schema_bridge.contracts import BridgedSchemaRecord
from fertigation_feats.fert_batch_frame.contracts import BenchFrameInput, FRAME_FEATURE_NAMES
from fertigation_feats.fert_batch_frame.service import FertBatchFrameService
from fertigation_feats.probe_drop_mux.contracts import FallbackTier, ResolvedProbeReading
from fertigation_feats.soil_welford_norm.contracts import NormalizedSubstratePoint


def _make_bench(bench_id: str, steps: int, ec_base: float = 2.0) -> BenchFrameInput:
    bridged = []
    points = []
    probes = []
    for i in range(steps):
        eid = f"{bench_id}_e{i}"
        bridged.append(
            BridgedSchemaRecord(
                event_id=eid,
                source_version="v2",
                target_version="v3",
                crop_stage="fruiting",
                ec_ms_cm=ec_base + 0.1 * i,
                ph=5.9,
                substrate_temp_c=21.5,
                moisture_kpa=14.0 + i,
                osmotic_bin="optimal",
                ph_drift_delta=-0.05 + 0.02 * i,
                osmotic_mpa=-0.09 - 0.004 * i,
                npk_shares={"N": 0.30, "P": 0.20, "K": 0.50},
                ca_mg_k_antagonism=0.78 + 0.03 * i,
                migrated_fields=(),
                defaulted_fields=(),
                config_hash="h-pack",
            )
        )
        points.append(
            NormalizedSubstratePoint(
                event_id=eid,
                z_scores={
                    "ec_ms_cm": -0.5 + 0.4 * i,
                    "ph_drift_delta": 0.1 * i,
                    "substrate_temp_c": 0.05 * i,
                    "moisture_kpa": 0.2 * i,
                },
                zero_variance_channels=(),
            )
        )
        probes.append(
            ResolvedProbeReading(
                event_id=eid,
                zone_id="zone_a_tomato",
                crop_stage="fruiting",
                tier_used=FallbackTier.LIVE_PROBE,
                ec_ms_cm=ec_base + 0.1 * i,
                ph=5.9,
                substrate_temp_c=21.5,
                moisture_kpa=14.0 + i,
                nitrate_meq_l=12.0,
                phosphate_meq_l=1.8,
                potassium_meq_l=8.0,
                calcium_meq_l=8.2,
                magnesium_meq_l=3.0,
                calibrated_prob=0.92,
                helmholtz_energy=-2.4,
                total_energy=-2.4,
                ood_rejected=False,
                rejection_reason="LIVE_PROBE_ACCEPTED",
                config_hash="h-pack",
            )
        )
    return BenchFrameInput(
        bench_id=bench_id,
        zone_id="zone_a_tomato",
        crop_stage="fruiting",
        bridged_records=tuple(bridged),
        norm_points=tuple(points),
        resolved_probes=tuple(probes),
        truncated_future_count=0,
    )


class TestFertBatchFrame(unittest.TestCase):
    def setUp(self) -> None:
        self.svc = FertBatchFrameService()

    def test_batch_invariance_single_vs_padded_batch(self) -> None:
        short_bench = _make_bench("short_bench", steps=2, ec_base=2.1)
        single = self.svc.pack_single(short_bench, target_version="v3", config_hash="h-pack", pad_to_len=1)

        long_benches = [_make_bench(f"other_{k}", steps=5 + k, ec_base=1.5 + 0.3 * k) for k in range(7)]
        mixed_batch = self.svc.pack_batch([short_bench] + long_benches, target_version="v3", config_hash="h-pack")

        self.assertEqual(mixed_batch.batch_size, 8)
        self.assertEqual(mixed_batch.max_seq_len, 11)
        packed_in_batch = mixed_batch.benches[0]
        diff = self.svc.max_pooled_diff(single, packed_in_batch)
        self.assertLess(diff, 1e-9)
        self.assertEqual(single.frame_digest, packed_in_batch.frame_digest)
        self.assertEqual(single.dosing_urgency_score, packed_in_batch.dosing_urgency_score)

    def test_padded_positions_are_strictly_zeroed(self) -> None:
        bench = _make_bench("b_pad", steps=2)
        packed = self.svc.pack_single(bench, target_version="v3", config_hash="h-pack", pad_to_len=6)
        self.assertEqual(packed.attention_mask, (1, 1, 0, 0, 0, 0))
        self.assertEqual(packed.padded_steps, 6)
        for row in packed.padded_matrix[2:]:
            self.assertEqual(row, tuple(0.0 for _ in range(len(FRAME_FEATURE_NAMES))))

    def test_empty_bench_steps_safe_zero_frame(self) -> None:
        empty_bench = _make_bench("b_zero", steps=0)
        packed = self.svc.pack_single(empty_bench, target_version="v3", config_hash="h-pack", pad_to_len=3)
        self.assertEqual(packed.valid_steps, 0)
        self.assertEqual(packed.attention_mask, (0, 0, 0))
        self.assertEqual(packed.dosing_urgency_score, 0.0)
        self.assertEqual(packed.pooled_vector, tuple(0.0 for _ in range(len(FRAME_FEATURE_NAMES))))

    def test_batch_order_invariance_per_bench_digest(self) -> None:
        b1 = _make_bench("b1", steps=3, ec_base=1.8)
        b2 = _make_bench("b2", steps=6, ec_base=3.1)
        fwd = self.svc.pack_batch([b1, b2], target_version="v3", config_hash="h-pack")
        rev = self.svc.pack_batch([b2, b1], target_version="v3", config_hash="h-pack")
        self.assertEqual(fwd.benches[0].frame_digest, rev.benches[1].frame_digest)
        self.assertEqual(fwd.benches[1].frame_digest, rev.benches[0].frame_digest)

    def test_fallback_tier_counts_recorded(self) -> None:
        bench = _make_bench("b_tier", steps=3)
        packed = self.svc.pack_single(bench, target_version="v3", config_hash="h-pack")
        self.assertEqual(packed.fallback_tier_counts["live_probe"], 3)
        self.assertEqual(packed.fallback_tier_counts["greenhouse_zone_median"], 0)

    def test_empty_batch_raises_error(self) -> None:
        with self.assertRaises(FertigationDomainError) as ctx:
            self.svc.pack_batch([], target_version="v3", config_hash="h-pack")
        self.assertEqual(ctx.exception.code, "FGF_EMPTY_BATCH")

    def test_invalid_pad_length_rejected(self) -> None:
        bench = _make_bench("b_bad_pad", steps=1)
        with self.assertRaises(FertigationDomainError) as ctx:
            self.svc.pack_single(bench, target_version="v3", config_hash="h-pack", pad_to_len=0)
        self.assertEqual(ctx.exception.code, "FGF_VALIDATION_ERROR")


if __name__ == "__main__":
    unittest.main()
