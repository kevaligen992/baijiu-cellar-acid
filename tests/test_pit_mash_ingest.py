from __future__ import annotations

import math
import unittest

from baijiu_cellar_acid.pit_mash_ingest import (
    DEFAULT_SENTINEL_VALUE,
    IngestPolicy,
    PitMashIngestService,
    PitReading,
)


def _make_reading(**overrides) -> PitReading:
    base = dict(
        cellar_row_id="ROW-EAST-A",
        pit_code="PIT-01",
        ferment_day=18,
        sample_seq=1,
        titratable_acidity=2.95,
        ester_ratio=0.58,
        mash_core_temp=31.0,
        moisture_pct=57.2,
        cellar_age_years=30,
        sample_weight=1.0,
        pit_status="active",
        is_padding=False,
        target_acid_delta=0.19,
    )
    base.update(overrides)
    return PitReading(**base)


class TestPitMashIngest(unittest.TestCase):
    def setUp(self) -> None:
        self.svc = PitMashIngestService()

    def test_causal_cutoff_rejects_future_ferment_day(self) -> None:
        readings = [
            _make_reading(pit_code="PIT-01", ferment_day=20, sample_seq=1),
            _make_reading(pit_code="PIT-02", ferment_day=35, sample_seq=2),
            _make_reading(pit_code="PIT-03", ferment_day=36, sample_seq=3),
            _make_reading(pit_code="PIT-04", ferment_day=60, sample_seq=4),
        ]
        batch = self.svc.ingest(readings, IngestPolicy(cutoff_day=35))
        self.assertEqual(batch.summary.active_count, 2)
        self.assertEqual(batch.summary.future_rejected_count, 2)
        future_recs = [r for r in batch.records if r.reading.ferment_day > 35]
        self.assertEqual(len(future_recs), 2)
        self.assertTrue(all(not r.is_effective and r.effective_weight == 0.0 for r in future_recs))

    def test_padding_and_idle_pits_have_zero_contribution(self) -> None:
        active = _make_reading(pit_code="PIT-01", sample_seq=1, titratable_acidity=3.1)
        idle = _make_reading(pit_code="PIT-02", sample_seq=2, pit_status="idle", titratable_acidity=88.0)
        pad = _make_reading(pit_code="PIT-03", sample_seq=3, is_padding=True, titratable_acidity=999.0)
        maint = _make_reading(pit_code="PIT-04", sample_seq=4, pit_status="maintenance")
        batch = self.svc.ingest([active, idle, pad, maint], IngestPolicy(cutoff_day=35))
        self.assertEqual(batch.summary.active_count, 1)
        self.assertEqual(batch.summary.masked_count, 3)
        digest_with_pad = self.svc.canonical_digest(batch.records)
        batch_clean = self.svc.ingest([active], IngestPolicy(cutoff_day=35))
        self.assertEqual(digest_with_pad, self.svc.canonical_digest(batch_clean.records))

    def test_sentinel_and_non_finite_readings_masked(self) -> None:
        readings = [
            _make_reading(pit_code="PIT-01", sample_seq=1, titratable_acidity=DEFAULT_SENTINEL_VALUE),
            _make_reading(pit_code="PIT-02", sample_seq=2, ester_ratio=math.nan),
            _make_reading(pit_code="PIT-03", sample_seq=3, mash_core_temp=math.inf),
            _make_reading(pit_code="PIT-04", sample_seq=4, sample_weight=0.0),
            _make_reading(pit_code="PIT-05", sample_seq=5, titratable_acidity=-0.5),
            _make_reading(pit_code="PIT-06", sample_seq=6),
        ]
        batch = self.svc.ingest(readings, IngestPolicy(cutoff_day=35))
        self.assertEqual(batch.summary.active_count, 1)
        self.assertEqual(batch.summary.masked_count, 5)

    def test_canonical_ordering_independent_of_arrival_order(self) -> None:
        r1 = _make_reading(cellar_row_id="ROW-B", pit_code="PIT-02", ferment_day=20, sample_seq=2)
        r2 = _make_reading(cellar_row_id="ROW-A", pit_code="PIT-01", ferment_day=10, sample_seq=1)
        r3 = _make_reading(cellar_row_id="ROW-A", pit_code="PIT-01", ferment_day=15, sample_seq=3)
        b1 = self.svc.ingest([r1, r2, r3], IngestPolicy(cutoff_day=35))
        b2 = self.svc.ingest([r3, r1, r2], IngestPolicy(cutoff_day=35))
        self.assertEqual([r.canonical_key for r in b1.records], [r.canonical_key for r in b2.records])
        self.assertEqual(self.svc.canonical_digest(b1.records), self.svc.canonical_digest(b2.records))

    def test_micro_batch_slicing_and_row_partitioning(self) -> None:
        readings = [
            _make_reading(cellar_row_id="ROW-A" if i % 2 == 0 else "ROW-B", pit_code=f"PIT-{i:02d}", sample_seq=i)
            for i in range(9)
        ]
        batch = self.svc.ingest(readings, IngestPolicy(cutoff_day=35))
        slices = self.svc.slice_micro_batches(batch, micro_batch_size=4)
        self.assertEqual([len(s.records) for s in slices], [4, 4, 1])
        row_parts = self.svc.partition_by_cellar_row(batch)
        self.assertEqual(sorted(row_parts.keys()), ["ROW-A", "ROW-B"])
        self.assertEqual(row_parts["ROW-A"].summary.active_count + row_parts["ROW-B"].summary.active_count, 9)

    def test_parse_dict_and_missing_field_validation(self) -> None:
        raw = _make_reading(pit_code="PIT-DICT").to_dict()
        parsed = self.svc.parse_reading(raw)
        self.assertEqual(parsed.pit_code, "PIT-DICT")
        del raw["ester_ratio"]
        with self.assertRaises(ValueError):
            self.svc.parse_reading(raw)
        with self.assertRaises(ValueError):
            self.svc.slice_micro_batches(self.svc.ingest([], IngestPolicy(cutoff_day=35)), 0)


if __name__ == "__main__":
    unittest.main()
