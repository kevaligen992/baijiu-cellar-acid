from __future__ import annotations

import random
import unittest

from baijiu_cellar_acid.cellar_row_reduce import CellarRowReduceService, MICRO_SCALE
from baijiu_cellar_acid.pit_mash_ingest import (
    IngestPolicy,
    PitMashIngestService,
    PitReading,
)


def _sample_readings(n: int = 18) -> list[PitReading]:
    rng = random.Random(42)
    rows = ("ROW-A", "ROW-B", "ROW-C")
    out: list[PitReading] = []
    for i in range(n):
        out.append(
            PitReading(
                cellar_row_id=rows[i % len(rows)],
                pit_code=f"PIT-{i:02d}",
                ferment_day=10 + (i % 20),
                sample_seq=i,
                titratable_acidity=round(2.4 + rng.uniform(0.0, 1.8), 6),
                ester_ratio=round(0.45 + rng.uniform(0.0, 0.35), 6),
                mash_core_temp=round(28.5 + rng.uniform(0.0, 5.5), 6),
                moisture_pct=round(55.0 + rng.uniform(0.0, 4.5), 6),
                sample_weight=round(0.5 + (i % 4) * 0.5, 3),
                target_acid_delta=round(rng.uniform(-0.1, 0.35), 6),
            )
        )
    return out


class TestCellarRowReduce(unittest.TestCase):
    def setUp(self) -> None:
        self.ingest = PitMashIngestService()
        self.reducer = CellarRowReduceService()

    def test_order_and_partition_exact_invariance(self) -> None:
        readings = _sample_readings(24)
        batch = self.ingest.ingest(readings, IngestPolicy(cutoff_day=35))
        full_snap = self.reducer.reduce_records(batch.records)

        shuffled_recs = list(batch.records)
        random.Random(101).shuffle(shuffled_recs)
        shuf_snap = self.reducer.reduce_records(shuffled_recs)

        row_parts = self.ingest.partition_by_cellar_row(batch)
        row_states = [self.reducer.reduce_records(p.records).global_state for p in row_parts.values()]
        merged_global = self.reducer.merge_accumulators(row_states)

        self.assertEqual(full_snap.global_state.state_digest, shuf_snap.global_state.state_digest)
        self.assertEqual(full_snap.global_state.state_digest, merged_global.state_digest)
        self.assertEqual(full_snap.global_state.acidity_weighted_micro, merged_global.acidity_weighted_micro)

    def test_single_item_micro_batch_and_padded_exact_parity(self) -> None:
        readings = _sample_readings(15)
        batch = self.ingest.ingest(readings, IngestPolicy(cutoff_day=35))
        full = self.reducer.reduce_records(batch.records)

        single_acc = self.reducer.empty_accumulator()
        for rec in batch.records:
            single_acc = self.reducer.apply_delta(single_acc, self.reducer.encode_record_delta(rec))

        padded = readings + list(self.ingest.build_padding_records(5, cutoff_day=35))
        padded_snap = self.reducer.reduce_records(self.ingest.ingest(padded, IngestPolicy(cutoff_day=35)).records)

        self.assertEqual(single_acc.state_digest, full.global_state.state_digest)
        self.assertEqual(padded_snap.global_state.state_digest, full.global_state.state_digest)

    def test_exact_late_pit_retraction_leaves_zero_drift(self) -> None:
        readings = _sample_readings(12)
        batch = self.ingest.ingest(readings, IngestPolicy(cutoff_day=35))
        full_snap = self.reducer.reduce_records(batch.records)

        retracted_rec = batch.records[5]
        delta = self.reducer.encode_record_delta(retracted_rec)
        after_retract = self.reducer.retract_delta(full_snap.global_state, delta)

        without_rec = [r for i, r in enumerate(batch.records) if i != 5]
        expected_snap = self.reducer.reduce_records(without_rec)

        self.assertEqual(after_retract.state_digest, expected_snap.global_state.state_digest)
        self.assertEqual(after_retract.active_count, expected_snap.global_state.active_count)
        self.assertEqual(after_retract.acidity_weighted_micro, expected_snap.global_state.acidity_weighted_micro)

    def test_retraction_underflow_raises_value_error(self) -> None:
        rec = self.ingest.ingest(_sample_readings(1), IngestPolicy(cutoff_day=35)).records[0]
        delta = self.reducer.encode_record_delta(rec)
        empty = self.reducer.empty_accumulator()
        with self.assertRaises(ValueError):
            self.reducer.retract_delta(empty, delta)

    def test_epoch_fence_mismatch_blocks_shard_merge(self) -> None:
        s1 = self.reducer.empty_accumulator("ROW-A", epoch_fence=1)
        s2 = self.reducer.empty_accumulator("ROW-B", epoch_fence=2)
        with self.assertRaises(ValueError):
            self.reducer.merge_accumulators([s1, s2])

    def test_micro_unit_roundtrip_and_zero_attenuation_isolation(self) -> None:
        self.assertEqual(self.reducer.to_micro(1.234567891), 1234567891)
        self.assertAlmostEqual(self.reducer.from_micro(MICRO_SCALE), 1.0, places=12)
        rec = self.ingest.ingest(_sample_readings(1), IngestPolicy(cutoff_day=35)).records[0]
        zero_delta = self.reducer.encode_record_delta(rec, attenuation_weight=0.0)
        self.assertEqual(zero_delta.active_count, 0)
        self.assertEqual(zero_delta.weight_micro, 0)


if __name__ == "__main__":
    unittest.main()
