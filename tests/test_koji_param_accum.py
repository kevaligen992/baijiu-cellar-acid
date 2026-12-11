from __future__ import annotations

import unittest

from baijiu_cellar_acid.ester_acid_align import EsterAcidAlignService
from baijiu_cellar_acid.koji_param_accum import (
    KojiOptimizerConfig,
    KojiParamAccumService,
)
from baijiu_cellar_acid.pit_mash_ingest import (
    IngestPolicy,
    PitMashIngestService,
    PitReading,
)


def _aligned_features(count: int = 12, target_scale: float = 1.0, cellar_age: int = 25):
    ingest = PitMashIngestService()
    align = EsterAcidAlignService()
    readings = [
        PitReading(
            cellar_row_id="ROW-A" if i % 2 == 0 else "ROW-B",
            pit_code=f"PIT-{i:02d}",
            ferment_day=15 + (i % 15),
            sample_seq=i,
            titratable_acidity=2.5 + 0.14 * i,
            ester_ratio=0.5 + 0.02 * i,
            mash_core_temp=29.0 + 0.25 * i,
            moisture_pct=56.0 + 0.2 * i,
            cellar_age_years=cellar_age + (i % 5),
            sample_weight=1.0 + 0.25 * (i % 3),
            target_acid_delta=target_scale * (0.12 + 0.04 * i),
        )
        for i in range(count)
    ]
    batch = ingest.ingest(readings, IngestPolicy(cutoff_day=35))
    return align.align_records(batch.records).features


class TestKojiParamAccum(unittest.TestCase):
    def setUp(self) -> None:
        self.optim = KojiParamAccumService(KojiOptimizerConfig(base_lr=0.08, max_grad_norm=1.2))

    def test_micro_batch_matches_full_batch_update(self) -> None:
        feats = _aligned_features(14)
        w0 = self.optim.initial_weights(revision_id=1, epoch_fence=0)

        full_buf = self.optim.accumulate_micro_batch(self.optim.empty_buffer(w0), w0, feats)
        full_step = self.optim.finalize_step(w0, full_buf)

        mb_buf = self.optim.empty_buffer(w0)
        for idx in range(0, len(feats), 3):
            mb_buf = self.optim.accumulate_micro_batch(mb_buf, w0, feats[idx : idx + 3])
        mb_step = self.optim.finalize_step(w0, mb_buf)

        single_buf = self.optim.empty_buffer(w0)
        for f in feats:
            single_buf = self.optim.accumulate_micro_batch(single_buf, w0, [f])
        single_step = self.optim.finalize_step(w0, single_buf)

        self.assertEqual(full_step.weight_digest, mb_step.weight_digest)
        self.assertEqual(full_step.weight_digest, single_step.weight_digest)
        self.assertEqual(full_step.weights.vector(), mb_step.weights.vector())

    def test_l2_gradient_clipping_caps_large_surge_updates(self) -> None:
        feats = _aligned_features(10, target_scale=40.0)
        w0 = self.optim.initial_weights()
        buf = self.optim.accumulate_micro_batch(self.optim.empty_buffer(w0), w0, feats)
        step = self.optim.finalize_step(w0, buf)
        self.assertTrue(step.was_clipped)
        self.assertGreater(step.raw_grad_norm, 1.2)
        self.assertAlmostEqual(step.clipped_grad_norm, 1.2, places=12)

    def test_cellar_age_decay_reduces_effective_lr_for_older_pits(self) -> None:
        young_feats = _aligned_features(10, cellar_age=5)
        old_feats = _aligned_features(10, cellar_age=80)
        w0 = self.optim.initial_weights()
        young_step = self.optim.finalize_step(
            w0, self.optim.accumulate_micro_batch(self.optim.empty_buffer(w0), w0, young_feats)
        )
        old_step = self.optim.finalize_step(
            w0, self.optim.accumulate_micro_batch(self.optim.empty_buffer(w0), w0, old_feats)
        )
        self.assertGreater(young_step.effective_lr, old_step.effective_lr)

    def test_stale_revision_and_epoch_fence_rejected(self) -> None:
        feats = _aligned_features(6)
        w0 = self.optim.initial_weights(revision_id=3, epoch_fence=2)
        buf = self.optim.empty_buffer(w0)
        with self.assertRaises(ValueError):
            self.optim.accumulate_micro_batch(buf, w0, feats, micro_revision_id=2)
        with self.assertRaises(ValueError):
            self.optim.accumulate_micro_batch(buf, w0, feats, micro_epoch_fence=1)

    def test_merge_buffers_across_row_shards_exact_parity(self) -> None:
        feats = _aligned_features(12)
        w0 = self.optim.initial_weights()
        full_step = self.optim.finalize_step(
            w0, self.optim.accumulate_micro_batch(self.optim.empty_buffer(w0), w0, feats)
        )
        b_a = self.optim.accumulate_micro_batch(
            self.optim.empty_buffer(w0), w0, [f for f in feats if f.cellar_row_id == "ROW-A"]
        )
        b_b = self.optim.accumulate_micro_batch(
            self.optim.empty_buffer(w0), w0, [f for f in feats if f.cellar_row_id == "ROW-B"]
        )
        merged_step = self.optim.finalize_step(w0, self.optim.merge_buffers([b_b, b_a]))
        self.assertEqual(full_step.weight_digest, merged_step.weight_digest)

    def test_refence_after_rollback_advances_fence_and_empty_buffer_noop(self) -> None:
        w0 = self.optim.initial_weights(revision_id=2, epoch_fence=1)
        empty_step = self.optim.finalize_step(w0, self.optim.empty_buffer(w0))
        self.assertEqual(empty_step.weights.vector(), w0.vector())
        self.assertEqual(empty_step.sample_count, 0)

        refenced = self.optim.refence_after_rollback(w0, new_epoch_fence=2)
        self.assertEqual(refenced.epoch_fence, 2)
        self.assertEqual(refenced.revision_id, 3)
        with self.assertRaises(ValueError):
            self.optim.refence_after_rollback(w0, new_epoch_fence=1)


if __name__ == "__main__":
    unittest.main()
