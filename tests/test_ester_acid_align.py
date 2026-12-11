from __future__ import annotations

import math
import unittest

from baijiu_cellar_acid.ester_acid_align import (
    AlignmentConfig,
    EsterAcidAlignService,
)
from baijiu_cellar_acid.pit_mash_ingest import (
    IngestPolicy,
    PitMashIngestService,
    PitReading,
)


def _reading(seq: int, acidity: float, ester: float = 0.6, temp: float = 30.0, weight: float = 1.0, **kw) -> PitReading:
    return PitReading(
        cellar_row_id=kw.get("cellar_row_id", "ROW-A"),
        pit_code=f"PIT-{seq:02d}",
        ferment_day=20,
        sample_seq=seq,
        titratable_acidity=acidity,
        ester_ratio=ester,
        mash_core_temp=temp,
        moisture_pct=kw.get("moisture_pct", 57.0),
        sample_weight=weight,
        pit_status=kw.get("pit_status", "active"),
        is_padding=kw.get("is_padding", False),
    )


class TestEsterAcidAlign(unittest.TestCase):
    def setUp(self) -> None:
        self.ingest = PitMashIngestService()
        self.align = EsterAcidAlignService(AlignmentConfig(variance_floor=1e-12))

    def test_large_offset_centered_moments_no_cancellation(self) -> None:
        offset = 1_000_000_000.0
        deltas = [0.125, 0.25, 0.375, 0.5, 0.625]
        shifted = [_reading(i, offset + d) for i, d in enumerate(deltas)]
        base = [_reading(i, d) for i, d in enumerate(deltas)]

        s_batch = self.ingest.ingest(shifted, IngestPolicy(cutoff_day=35))
        b_batch = self.ingest.ingest(base, IngestPolicy(cutoff_day=35))
        s_res = self.align.align_records(s_batch.records)
        b_res = self.align.align_records(b_batch.records)

        s_var = s_res.channel_stats["titratable_acidity"].variance
        b_var = b_res.channel_stats["titratable_acidity"].variance
        self.assertAlmostEqual(b_var, 0.03125, places=12)
        self.assertAlmostEqual(s_var, b_var, places=12)
        for sf, bf in zip(s_res.features, b_res.features):
            self.assertAlmostEqual(sf.z_acidity, bf.z_acidity, places=12)

    def test_zero_variance_bucket_produces_finite_zeros(self) -> None:
        readings = [_reading(i, 3.25, ester=0.62, temp=30.5, moisture_pct=57.0) for i in range(5)]
        batch = self.ingest.ingest(readings, IngestPolicy(cutoff_day=35))
        res = self.align.align_records(batch.records)
        self.assertEqual(res.bucket_status, "partial_zero_variance")
        self.assertEqual(res.channel_stats["titratable_acidity"].status, "zero_variance")
        for feat in res.features:
            self.assertEqual(feat.z_acidity, 0.0)
            self.assertTrue(math.isfinite(feat.acid_surge_confidence))

    def test_empty_bucket_and_all_masked_guard(self) -> None:
        masked_only = [_reading(1, 3.0, is_padding=True), _reading(2, 4.0, pit_status="idle")]
        batch = self.ingest.ingest(masked_only, IngestPolicy(cutoff_day=35))
        res = self.align.align_records(batch.records)
        self.assertEqual(res.active_count, 0)
        self.assertEqual(res.bucket_status, "empty_bucket")
        self.assertEqual(res.channel_stats["titratable_acidity"].status, "empty_bucket")
        self.assertTrue(all(not f.is_effective and f.z_acidity == 0.0 for f in res.features))

    def test_parallel_shard_moment_merge_matches_full_batch(self) -> None:
        readings = [
            _reading(i, 2.2 + 0.17 * i, ester=0.45 + 0.02 * i, temp=28.0 + 0.3 * i,
                     cellar_row_id="ROW-A" if i < 4 else "ROW-B")
            for i in range(8)
        ]
        batch = self.ingest.ingest(readings, IngestPolicy(cutoff_day=35))
        full = self.align.align_records(batch.records)
        parts = self.ingest.partition_by_cellar_row(batch)
        shard_moments = [self.align.align_records(p.records).moment_states for p in parts.values()]
        merged_stats = self.align.combine_shard_moments(shard_moments)
        for ch in ("titratable_acidity", "ester_ratio", "mash_core_temp", "moisture_pct"):
            self.assertAlmostEqual(merged_stats[ch].mean, full.channel_stats[ch].mean, places=11)
            self.assertAlmostEqual(merged_stats[ch].variance, full.channel_stats[ch].variance, places=11)

    def test_extreme_acid_surge_confidence_no_overflow_or_underflow(self) -> None:
        self.assertEqual(self.align.stable_surge_confidence(1e6), 1.0)
        self.assertEqual(self.align.stable_surge_confidence(-1e6), 0.0)
        self.assertAlmostEqual(self.align.stable_surge_confidence(0.0), 0.5, places=12)
        self.assertEqual(self.align.stable_surge_confidence(math.nan), 0.5)

    def test_masked_extreme_padding_does_not_shift_alignment(self) -> None:
        clean = [_reading(i, 2.5 + 0.2 * i, ester=0.5 + 0.03 * i) for i in range(6)]
        with_pad = clean + [_reading(99, 1e9, ester=1e6, temp=999.0, is_padding=True)]
        res_clean = self.align.align_records(self.ingest.ingest(clean, IngestPolicy(cutoff_day=35)).records)
        res_pad = self.align.align_records(self.ingest.ingest(with_pad, IngestPolicy(cutoff_day=35)).records)
        self.assertAlmostEqual(
            res_clean.channel_stats["titratable_acidity"].mean,
            res_pad.channel_stats["titratable_acidity"].mean,
            places=12,
        )
        self.assertAlmostEqual(
            res_clean.channel_stats["titratable_acidity"].variance,
            res_pad.channel_stats["titratable_acidity"].variance,
            places=12,
        )


if __name__ == "__main__":
    unittest.main()
