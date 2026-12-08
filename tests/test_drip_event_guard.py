"""Unit tests for drip_event_guard temporal truncation and iterative Tarjan DAG check."""

import unittest

from fertigation_feats.core.fert_wal_store import FertigationDomainError
from fertigation_feats.drip_event_guard.service import DripEventGuardService


class TestDripEventGuard(unittest.TestCase):
    def setUp(self) -> None:
        self.svc = DripEventGuardService()

    def test_future_events_and_yield_labels_truncated(self) -> None:
        raw = [
            {
                "event_id": "e1",
                "event_ts": "2026-12-06T07:30:00Z",
                "ec_ms_cm": 2.4,
                "harvest_yield_kg_m2": 19.2,
                "brix_grade": 7.5,
            },
            {
                "event_id": "e2",
                "event_ts": "2026-12-06T09:15:00Z",
                "ec_ms_cm": 3.9,
                "harvest_yield_kg_m2": 21.0,
            },
        ]
        rep = self.svc.guard_bench_events("bench_a", raw, decision_ts="2026-12-06T08:00:00Z")
        self.assertEqual(len(rep.accepted_events), 1)
        self.assertEqual(rep.accepted_events[0].event_id, "e1")
        self.assertEqual(rep.accepted_events[0].stripped_label_keys, ("brix_grade", "harvest_yield_kg_m2"))
        self.assertEqual(rep.truncated_future_ids, ("e2",))
        self.assertEqual(rep.stripped_future_label_count, 2)
        self.assertEqual(rep.status, "FUTURE_LEAKAGE_TRUNCATED")

    def test_mutating_future_events_preserves_historical_output(self) -> None:
        base = [
            {"event_id": "e1", "event_ts": "2026-12-06T07:10:00Z", "ec_ms_cm": 2.1, "ph": 5.8},
            {"event_id": "e2", "event_ts": "2026-12-06T10:00:00Z", "ec_ms_cm": 4.9, "ph": 6.9},
        ]
        mutated = [
            {"event_id": "e1", "event_ts": "2026-12-06T07:10:00Z", "ec_ms_cm": 2.1, "ph": 5.8},
            {"event_id": "e2", "event_ts": "2026-12-06T10:00:00Z", "ec_ms_cm": 9.9, "ph": 4.1},
            {"event_id": "e3", "event_ts": "2026-12-06T11:30:00Z", "ec_ms_cm": 1.0, "ph": 7.7},
        ]
        rep_a = self.svc.guard_bench_events("bench_a", base, decision_ts="2026-12-06T08:00:00Z")
        rep_b = self.svc.guard_bench_events("bench_a", mutated, decision_ts="2026-12-06T08:00:00Z")
        self.assertEqual(rep_a.accepted_events, rep_b.accepted_events)

    def test_timezone_offset_normalized_and_sorted_utc(self) -> None:
        events = [
            {"event_id": "late_utc", "event_ts": "2026-12-06T07:50:00Z", "ec_ms_cm": 2.3},
            {"event_id": "beijing_early", "event_ts": "2026-12-06T15:30:00+08:00", "ec_ms_cm": 2.2},
            {"event_id": "beijing_future", "event_ts": "2026-12-06T16:05:00+08:00", "ec_ms_cm": 2.9},
        ]
        rep = self.svc.guard_bench_events("bench_tz", events, decision_ts="2026-12-06T16:00:00+08:00")
        self.assertEqual([e.event_id for e in rep.accepted_events], ["beijing_early", "late_utc"])
        self.assertEqual(rep.truncated_future_ids, ("beijing_future",))

    def test_window_start_boundary_truncation(self) -> None:
        events = [
            {"event_id": "too_old", "event_ts": "2026-12-06T06:59:59Z", "ec_ms_cm": 1.8},
            {"event_id": "on_start", "event_ts": "2026-12-06T07:00:00Z", "ec_ms_cm": 2.0},
            {"event_id": "on_end", "event_ts": "2026-12-06T08:00:00Z", "ec_ms_cm": 2.1},
        ]
        rep = self.svc.guard_bench_events(
            "bench_win",
            events,
            decision_ts="2026-12-06T08:00:00Z",
            window_start_ts="2026-12-06T07:00:00Z",
        )
        self.assertEqual([e.event_id for e in rep.accepted_events], ["on_start", "on_end"])
        self.assertEqual(rep.truncated_before_window_ids, ("too_old",))

    def test_cyclic_feature_dag_rejected_iteratively(self) -> None:
        cyclic = {
            "ec_ms_cm": [],
            "osmotic_stress": ["ec_ms_cm", "k_antagonism"],
            "k_antagonism": ["ca_ratio"],
            "ca_ratio": ["osmotic_stress"],
        }
        with self.assertRaises(FertigationDomainError) as ctx:
            self.svc.verify_feature_dag(cyclic, raise_on_cycle=True)
        self.assertEqual(ctx.exception.code, "FGF_FEATURE_DAG_CYCLE")
        self.assertTrue(ctx.exception.detail["cycles"])

    def test_self_loop_feature_dag_rejected(self) -> None:
        self_loop = {"ec_ms_cm": [], "ion_balance": ["ion_balance", "ec_ms_cm"]}
        res = self.svc.verify_feature_dag(self_loop, raise_on_cycle=False)
        self.assertFalse(res.acyclic)
        self.assertEqual(res.cycles, (("ion_balance", "ion_balance"),))

    def test_deep_acyclic_dag_avoids_recursion_limit(self) -> None:
        depth = 1400
        deep_dag = {"f_0": []}
        for i in range(1, depth):
            deep_dag[f"f_{i}"] = [f"f_{i - 1}"]
        res = self.svc.verify_feature_dag(deep_dag, raise_on_cycle=True)
        self.assertTrue(res.acyclic)
        self.assertEqual(res.node_count, depth)
        self.assertEqual(res.topo_order[0], "f_0")
        self.assertEqual(res.topo_order[-1], f"f_{depth - 1}")


if __name__ == "__main__":
    unittest.main()
