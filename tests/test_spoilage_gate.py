from __future__ import annotations

import math
import unittest

from baijiu_cellar_acid.ester_acid_align import EsterAcidAlignService
from baijiu_cellar_acid.pit_mash_ingest import (
    IngestPolicy,
    PitMashIngestService,
    PitReading,
)
from baijiu_cellar_acid.spoilage_gate import SpoilageGateService, SpoilagePolicy


def _pit(seq: int, acidity: float, ester: float = 0.60, temp: float = 30.5) -> PitReading:
    return PitReading(
        cellar_row_id="ROW-EAST-A",
        pit_code=f"PIT-{seq:02d}",
        ferment_day=24,
        sample_seq=seq,
        titratable_acidity=acidity,
        ester_ratio=ester,
        mash_core_temp=temp,
        moisture_pct=57.0,
    )


class TestSpoilageGate(unittest.TestCase):
    def setUp(self) -> None:
        self.ingest = PitMashIngestService()
        self.align = EsterAcidAlignService()
        self.gate = SpoilageGateService(SpoilagePolicy(policy_revision=2, epoch_fence=1))

    def test_extreme_logits_normalized_without_overflow_or_underflow(self) -> None:
        high = self.gate.normalize_extreme_risk_scores([1e5, 1e5 + 1.0, 1e5 - 2.0])
        low = self.gate.normalize_extreme_risk_scores([-1e5, -1e5 - 1.0, -1e5 + 0.5])
        mixed = self.gate.normalize_extreme_risk_scores([-5000.0, 0.0, 5000.0])

        for probs in (high, low, mixed):
            self.assertTrue(all(math.isfinite(p) and 0.0 <= p <= 1.0 for p in probs))
            self.assertAlmostEqual(sum(probs), 1.0, places=12)
        self.assertGreater(high[1], high[0])
        self.assertAlmostEqual(mixed[2], 1.0, places=12)

    def test_severe_spoilage_quarantined_with_zero_weight(self) -> None:
        readings = [
            _pit(1, 2.8),
            _pit(2, 2.9),
            _pit(3, 3.0),
            _pit(4, 3.1),
            _pit(5, 11.4, ester=0.02, temp=48.0),
        ]
        batch = self.ingest.ingest(readings, IngestPolicy(cutoff_day=35))
        aligned = self.align.align_records(batch.records)
        report = self.gate.evaluate_batch(batch.records, aligned.features)

        self.assertEqual(report.quarantined_count, 1)
        spoiled_key = ("ROW-EAST-A", "PIT-05", 24, 5)
        self.assertEqual(report.attenuation_map[spoiled_key], 0.0)
        self.assertIn(spoiled_key, report.quarantined_keys)

    def test_moderate_acetic_drift_attenuated_not_quarantined(self) -> None:
        readings = [
            _pit(1, 2.90),
            _pit(2, 2.95),
            _pit(3, 3.00),
            _pit(4, 3.05),
            _pit(5, 3.10),
            _pit(6, 3.50),
        ]
        batch = self.ingest.ingest(readings, IngestPolicy(cutoff_day=35))
        report = self.gate.evaluate_batch(batch.records)
        drift_key = ("ROW-EAST-A", "PIT-06", 24, 6)
        weight = report.attenuation_map[drift_key]
        self.assertGreater(weight, 0.0)
        self.assertLess(weight, 1.0)
        self.assertEqual(report.attenuated_count, 1)
        self.assertEqual(report.quarantined_count, 0)

    def test_stale_policy_revision_and_epoch_fence_rejected(self) -> None:
        batch = self.ingest.ingest([_pit(1, 3.0)], IngestPolicy(cutoff_day=35))
        with self.assertRaises(ValueError):
            self.gate.evaluate_batch(batch.records, policy=SpoilagePolicy(policy_revision=1, epoch_fence=1))
        with self.assertRaises(ValueError):
            self.gate.evaluate_batch(batch.records, policy=SpoilagePolicy(policy_revision=2, epoch_fence=0))
        with self.assertRaises(ValueError):
            self.gate.upgrade_policy(SpoilagePolicy(policy_revision=1, epoch_fence=2))

    def test_policy_upgrade_allows_newer_revision(self) -> None:
        upgraded = self.gate.upgrade_policy(SpoilagePolicy(policy_revision=3, epoch_fence=2, quarantine_acidity_cap=7.0))
        self.assertEqual(upgraded.policy_revision, 3)
        batch = self.ingest.ingest([_pit(1, 7.5)], IngestPolicy(cutoff_day=35))
        report = self.gate.evaluate_batch(batch.records)
        self.assertEqual(report.quarantined_count, 1)

    def test_empty_or_masked_batch_returns_empty_report(self) -> None:
        padded = PitReading(
            cellar_row_id="ROW-PAD",
            pit_code="PAD-1",
            ferment_day=10,
            sample_seq=1,
            titratable_acidity=12.0,
            ester_ratio=0.01,
            mash_core_temp=60.0,
            moisture_pct=50.0,
            is_padding=True,
        )
        batch = self.ingest.ingest([padded], IngestPolicy(cutoff_day=35))
        report = self.gate.evaluate_batch(batch.records)
        self.assertEqual(report.active_evaluated, 0)
        self.assertEqual(report.quarantined_count, 0)
        self.assertEqual(report.decisions, ())


if __name__ == "__main__":
    unittest.main()
