from __future__ import annotations

import unittest

from baijiu_cellar_acid.ferment_parity import FermentParityService


class TestFermentParity(unittest.TestCase):
    def setUp(self) -> None:
        self.svc = FermentParityService()

    def test_six_topologies_exact_numerical_and_digest_parity(self) -> None:
        readings = self.svc.generate_synthetic_readings(count=36, cutoff_day=35, seed=9816)
        report = self.svc.verify_parity_suite(readings, cutoff_day=35, micro_batch_size=5)
        self.assertTrue(report.all_matched)
        self.assertEqual(len(report.outcomes), 6)
        self.assertTrue(all(report.digest_matches.values()))
        self.assertLessEqual(report.max_mean_abs_diff, 1e-12)
        self.assertLessEqual(report.max_var_abs_diff, 1e-10)
        self.assertLessEqual(report.max_weight_abs_diff, 1e-12)

    def test_parity_holds_with_spoilage_outliers_and_future_days(self) -> None:
        readings = self.svc.generate_synthetic_readings(count=24, cutoff_day=45, seed=2026)
        spoiled = readings[0].__class__(
            cellar_row_id="ROW-EAST-1",
            pit_code="PIT-SPOIL",
            ferment_day=22,
            sample_seq=999,
            titratable_acidity=12.5,
            ester_ratio=0.01,
            mash_core_temp=48.5,
            moisture_pct=65.0,
        )
        readings.append(spoiled)
        report = self.svc.verify_parity_suite(readings, cutoff_day=35, micro_batch_size=4)
        self.assertTrue(report.all_matched)

    def test_linear_memory_bound_under_tracemalloc(self) -> None:
        probe = self.svc.probe_memory_scaling(small_n=80, large_n=320, cutoff_day=40)
        self.assertTrue(probe.is_linear_bound)
        self.assertGreater(probe.large_peak_kb, 0.0)
        self.assertLess(probe.observed_growth_ratio, probe.scale_factor * 1.85)

    def test_fault_replay_contains_all_six_fault_scenarios(self) -> None:
        replay = self.svc.run_fault_replay(sample_count=32, cutoff_day=35)
        self.assertTrue(replay.all_faults_contained)
        self.assertTrue(replay.parity.all_matched)
        self.assertTrue(replay.stale_revision_blocked)
        self.assertTrue(replay.stale_policy_blocked)
        self.assertTrue(replay.optimistic_conflict_blocked)
        self.assertTrue(replay.idempotent_replay_verified)
        self.assertTrue(replay.late_retraction_exact)
        self.assertTrue(replay.rollback_isolation_verified)

    def test_memory_probe_rejects_invalid_scale_arguments(self) -> None:
        with self.assertRaises(ValueError):
            self.svc.probe_memory_scaling(small_n=200, large_n=100)
        with self.assertRaises(ValueError):
            self.svc.probe_memory_scaling(small_n=0, large_n=100)

    def test_report_serialization_contract_keys(self) -> None:
        replay = self.svc.run_fault_replay(sample_count=20, cutoff_day=35)
        as_dict = replay.to_dict()
        self.assertIn("all_faults_contained", as_dict)
        self.assertIn("parity", as_dict)
        self.assertIn("fault_checks", as_dict)
        self.assertEqual(len(as_dict["parity"]["topologies"]), 6)


if __name__ == "__main__":
    unittest.main()
