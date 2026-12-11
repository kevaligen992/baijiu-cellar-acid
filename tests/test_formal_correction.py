from __future__ import annotations

import json
import tempfile
import threading
import unittest
from pathlib import Path

from baijiu_cellar_acid.cellar_row_reduce import CellarRowReduceService
from baijiu_cellar_acid.pipeline import CellarFermentPipeline
from baijiu_cellar_acid.pit_mash_ingest import PitReading


def _reading(seq: int, acidity: float | None = None, spoil: bool = False, row: str = "ROW-A") -> dict:
    if spoil:
        acidity = 11.6
        ester, temp = 0.015, 48.5
    else:
        acidity = 2.6 + 0.08 * seq if acidity is None else acidity
        ester, temp = 0.58, 30.5
    return PitReading(
        cellar_row_id=row,
        pit_code=f"PIT-{seq:03d}",
        ferment_day=18,
        sample_seq=seq,
        titratable_acidity=acidity,
        ester_ratio=ester,
        mash_core_temp=temp,
        moisture_pct=57.0,
        cellar_age_years=22,
        sample_weight=1.0,
        target_acid_delta=0.12,
    ).to_dict()


def _batch(start: int, count: int, spoil_idx: int | None = None) -> list[dict]:
    out = []
    for i in range(count):
        seq = start + i
        out.append(_reading(seq, spoil=(spoil_idx is not None and i == spoil_idx)))
    return out


class TestFormalRetractionCorrection(unittest.TestCase):
    def setUp(self) -> None:
        self.pipeline = CellarFermentPipeline(":memory:")

    def tearDown(self) -> None:
        self.pipeline.close()

    def _head_state(self) -> tuple[str, str, int]:
        cur_epoch, _, _ = self.pipeline.db_svc.get_meta()
        ckpt = self.pipeline.db_svc.fetch_epoch_checkpoint(cur_epoch)
        return ckpt.state_digest, ckpt.weight_digest, ckpt.accumulator.active_count

    def test_correction_matches_never_ingested_reference_single_batch(self) -> None:
        readings = _batch(1, 10, spoil_idx=4)
        bad = readings[4]
        self.pipeline.commit_cellar_batch("b1", readings, cutoff_day=35, micro_batch_size=4)

        receipt = self.pipeline.retract_pit(
            bad["cellar_row_id"], bad["pit_code"], bad["ferment_day"], bad["sample_seq"], "retract-1"
        )
        self.assertEqual(receipt["correction_mode"], "formal_replay")
        self.assertFalse(receipt["already_retracted"])
        self.assertEqual(receipt["active_count"], 9)

        reference = CellarFermentPipeline(":memory:")
        try:
            clean = [r for r in readings if r["sample_seq"] != bad["sample_seq"]]
            ref_res = reference.commit_cellar_batch("ref-b1", clean, cutoff_day=35, micro_batch_size=4)
            self.assertEqual(receipt["state_digest"], ref_res["state_digest"])
            self.assertEqual(receipt["weight_digest"], ref_res["weight_digest"])
            self.assertAlmostEqual(receipt["mean_acidity"], ref_res["metrics"]["mean_acidity"], places=12)
            self.assertEqual(receipt["weights"], ref_res["weights"])
        finally:
            reference.close()

    def test_correction_matches_reference_across_multiple_batches(self) -> None:
        b1 = _batch(1, 8)
        b2 = _batch(20, 8, spoil_idx=2)
        b3 = _batch(40, 8)
        bad = b2[2]
        self.pipeline.commit_cellar_batch("b1", b1, cutoff_day=35, micro_batch_size=5)
        self.pipeline.commit_cellar_batch("b2", b2, cutoff_day=35, micro_batch_size=5)
        self.pipeline.commit_cellar_batch("b3", b3, cutoff_day=35, micro_batch_size=5)

        receipt = self.pipeline.retract_pit(
            bad["cellar_row_id"], bad["pit_code"], bad["ferment_day"], bad["sample_seq"], "retract-multi"
        )

        reference = CellarFermentPipeline(":memory:")
        try:
            reference.commit_cellar_batch("ref-b1", b1, cutoff_day=35, micro_batch_size=5)
            clean_b2 = [r for r in b2 if r["sample_seq"] != bad["sample_seq"]]
            reference.commit_cellar_batch("ref-b2", clean_b2, cutoff_day=35, micro_batch_size=5)
            ref_res = reference.commit_cellar_batch("ref-b3", b3, cutoff_day=35, micro_batch_size=5)
            self.assertEqual(receipt["state_digest"], ref_res["state_digest"])
            self.assertEqual(receipt["weight_digest"], ref_res["weight_digest"])
            self.assertEqual(receipt["active_count"], ref_res["active_count"])
        finally:
            reference.close()

    def test_quarantined_pit_is_retractable_and_clears_spoilage_hold(self) -> None:
        readings = _batch(1, 6, spoil_idx=5)
        bad = readings[5]
        commit_res = self.pipeline.commit_cellar_batch("quar-b", readings, cutoff_day=35, micro_batch_size=3)
        self.assertEqual(commit_res["spoilage_summary"]["quarantined_count"], 1)
        bad_key = (bad["cellar_row_id"], bad["pit_code"], bad["ferment_day"], bad["sample_seq"])

        # The isolated pit exists in pit_commits despite its zero-weight delta.
        row = self.pipeline.db_svc._find_committed_pit_row(bad_key)
        self.assertIsNotNone(row)
        self.assertEqual(json.loads(row["delta_json"])["active_count"], 0)
        self.assertIsNotNone(row["reading_json"])

        holds_before = self.pipeline.db_svc.list_spoilage_holds()
        self.assertEqual(len(holds_before), 1)

        receipt = self.pipeline.retract_pit(*bad_key, "retract-quar")
        self.assertEqual(receipt["correction_mode"], "formal_replay")
        self.assertFalse(receipt["already_retracted"])

        holds_after = self.pipeline.db_svc.list_spoilage_holds()
        self.assertEqual(holds_after, ())

        reference = CellarFermentPipeline(":memory:")
        try:
            clean = [r for r in readings if r["sample_seq"] != bad["sample_seq"]]
            ref_res = reference.commit_cellar_batch("ref-quar", clean, cutoff_day=35, micro_batch_size=3)
            self.assertEqual(receipt["state_digest"], ref_res["state_digest"])
            self.assertEqual(receipt["weight_digest"], ref_res["weight_digest"])
        finally:
            reference.close()

    def test_retraction_idempotent_same_key_and_repeated_pit_retraction(self) -> None:
        readings = _batch(1, 7)
        bad = readings[3]
        self.pipeline.commit_cellar_batch("idem-b", readings, cutoff_day=35, micro_batch_size=4)

        r1 = self.pipeline.retract_pit(
            bad["cellar_row_id"], bad["pit_code"], bad["ferment_day"], bad["sample_seq"], "same-key"
        )
        r2 = self.pipeline.retract_pit(
            bad["cellar_row_id"], bad["pit_code"], bad["ferment_day"], bad["sample_seq"], "same-key"
        )
        r3 = self.pipeline.retract_pit(
            bad["cellar_row_id"], bad["pit_code"], bad["ferment_day"], bad["sample_seq"], "different-key"
        )
        self.assertTrue(r2["idempotent_replay"])
        self.assertTrue(r3["already_retracted"])
        self.assertEqual(r1["new_epoch_id"], r2["new_epoch_id"])
        self.assertEqual(r1["state_digest"], r3["state_digest"])
        self.assertEqual(r1["weight_digest"], r3["weight_digest"])

        epochs = self.pipeline.db_svc.list_epochs()
        # Only one correction checkpoint may be created for one pit.
        correction_epochs = [e for e in epochs if e.batch_key in {"same-key", "different-key"}]
        self.assertEqual(len(correction_epochs), 1)

    def test_missing_pit_retraction_still_raises_key_error(self) -> None:
        self.pipeline.commit_cellar_batch("b", _batch(1, 4), cutoff_day=35)
        with self.assertRaises(KeyError):
            self.pipeline.retract_pit("ROW-Z", "NOPE", 1, 999, "missing")

    def test_concurrent_batch_commit_not_blocked_and_excluded_from_correction(self) -> None:
        b1 = _batch(1, 8)
        bad = b1[2]
        self.pipeline.commit_cellar_batch("cb1", b1, cutoff_day=35, micro_batch_size=4)
        later_batch = _batch(60, 6)

        barrier = threading.Event()

        def run_retract() -> None:
            barrier.wait(timeout=2.0)
            self.pipeline.retract_pit(
                bad["cellar_row_id"], bad["pit_code"], bad["ferment_day"], bad["sample_seq"], "retract-conc"
            )

        def run_commit() -> None:
            barrier.wait(timeout=2.0)
            self.pipeline.commit_cellar_batch("cb-later", later_batch, cutoff_day=35, micro_batch_size=4)

        t_ret = threading.Thread(target=run_retract)
        t_com = threading.Thread(target=run_commit)
        t_ret.start()
        t_com.start()
        barrier.set()
        t_ret.join(timeout=10.0)
        t_com.join(timeout=10.0)
        self.assertFalse(t_ret.is_alive())
        self.assertFalse(t_com.is_alive())

        cur_epoch, _, _ = self.pipeline.db_svc.get_meta()
        head = self.pipeline.db_svc.fetch_epoch_checkpoint(cur_epoch)
        reference = CellarFermentPipeline(":memory:")
        try:
            reference.commit_cellar_batch("r1", [r for r in b1 if r["sample_seq"] != bad["sample_seq"]], cutoff_day=35, micro_batch_size=4)
            ref_head = reference.commit_cellar_batch("r2", later_batch, cutoff_day=35, micro_batch_size=4)
            self.assertEqual(head.state_digest, ref_head["state_digest"])
            self.assertEqual(head.weight_digest, ref_head["weight_digest"])
            self.assertEqual(head.accumulator.active_count, ref_head["active_count"])
        finally:
            reference.close()

    def test_crash_between_plan_and_commit_leaves_no_half_state(self) -> None:
        readings = _batch(1, 6)
        bad = readings[1]
        self.pipeline.commit_cellar_batch("crash-b", readings, cutoff_day=35, micro_batch_size=3)
        before_digest, before_weight, _ = self._head_state()

        plan = self.pipeline.db_svc.prepare_retraction(
            bad["cellar_row_id"], bad["pit_code"], bad["ferment_day"], bad["sample_seq"]
        )
        # Simulate process death after planning but before the atomic correction commit.
        del plan
        mid_digest, mid_weight, _ = self._head_state()
        self.assertEqual((mid_digest, mid_weight), (before_digest, before_weight))

        # Recovery: a fresh pipeline over the same file ledger sees the untouched head and
        # can then perform the correction cleanly.
        with tempfile.TemporaryDirectory() as tmpdir:
            db_file = Path(tmpdir) / "ledger.sqlite3"
            persistent = CellarFermentPipeline(db_file)
            try:
                persistent.commit_cellar_batch("persist-b", readings, cutoff_day=35, micro_batch_size=3)
                plan2 = persistent.db_svc.prepare_retraction(
                    bad["cellar_row_id"], bad["pit_code"], bad["ferment_day"], bad["sample_seq"]
                )
                del plan2  # crash again, this time on the persistent ledger
                reopened = CellarFermentPipeline(db_file)
                try:
                    cur_epoch, _, _ = reopened.db_svc.get_meta()
                    self.assertEqual(cur_epoch, 1)
                    receipt = reopened.retract_pit(
                        bad["cellar_row_id"], bad["pit_code"], bad["ferment_day"],
                        bad["sample_seq"], "retract-after-crash",
                    )
                    self.assertEqual(receipt["correction_mode"], "formal_replay")
                    reference = CellarFermentPipeline(":memory:")
                    try:
                        clean = [r for r in readings if r["sample_seq"] != bad["sample_seq"]]
                        ref_res = reference.commit_cellar_batch("ref", clean, cutoff_day=35, micro_batch_size=3)
                        self.assertEqual(receipt["state_digest"], ref_res["state_digest"])
                        self.assertEqual(receipt["weight_digest"], ref_res["weight_digest"])
                    finally:
                        reference.close()
                finally:
                    reopened.close()
            finally:
                persistent.close()

    def test_second_retraction_after_correction_keeps_full_consistency(self) -> None:
        b1 = _batch(1, 6)
        b2 = _batch(20, 6)
        bad1, bad2 = b1[1], b2[4]
        self.pipeline.commit_cellar_batch("s1", b1, cutoff_day=35, micro_batch_size=3)
        self.pipeline.commit_cellar_batch("s2", b2, cutoff_day=35, micro_batch_size=3)

        self.pipeline.retract_pit(
            bad1["cellar_row_id"], bad1["pit_code"], bad1["ferment_day"], bad1["sample_seq"], "ret-1"
        )
        r2 = self.pipeline.retract_pit(
            bad2["cellar_row_id"], bad2["pit_code"], bad2["ferment_day"], bad2["sample_seq"], "ret-2"
        )
        reference = CellarFermentPipeline(":memory:")
        try:
            clean1 = [r for r in b1 if r["sample_seq"] != bad1["sample_seq"]]
            clean2 = [r for r in b2 if r["sample_seq"] != bad2["sample_seq"]]
            reference.commit_cellar_batch("r1", clean1, cutoff_day=35, micro_batch_size=3)
            ref_head = reference.commit_cellar_batch("r2", clean2, cutoff_day=35, micro_batch_size=3)
            self.assertEqual(r2["state_digest"], ref_head["state_digest"])
            self.assertEqual(r2["weight_digest"], ref_head["weight_digest"])
        finally:
            reference.close()

    def test_rollback_after_correction_advances_fences_and_replay_still_aligned(self) -> None:
        b1 = _batch(1, 6)
        bad = b1[2]
        first = self.pipeline.commit_cellar_batch("rb1", b1, cutoff_day=35, micro_batch_size=3)
        self.pipeline.retract_pit(
            bad["cellar_row_id"], bad["pit_code"], bad["ferment_day"], bad["sample_seq"], "rb-ret"
        )
        rb = self.pipeline.rollback_epoch(first["epoch_id"])
        self.assertGreaterEqual(rb["new_epoch_fence"], 1)

        later = _batch(80, 5)
        head_res = self.pipeline.commit_cellar_batch("rb-later", later, cutoff_day=35, micro_batch_size=3)
        reference = CellarFermentPipeline(":memory:")
        try:
            ref1 = reference.commit_cellar_batch("ref-rb1", b1, cutoff_day=35, micro_batch_size=3)
            ref_rb = reference.rollback_epoch(ref1["epoch_id"])
            self.assertEqual(ref_rb["new_epoch_fence"], rb["new_epoch_fence"])
            ref_head = reference.commit_cellar_batch("ref-later", later, cutoff_day=35, micro_batch_size=3)
            self.assertEqual(head_res["state_digest"], ref_head["state_digest"])
            self.assertEqual(head_res["weight_digest"], ref_head["weight_digest"])
        finally:
            reference.close()


class TestFormalCorrectionPerformanceBudget(unittest.TestCase):
    def test_replay_time_and_peak_memory_within_two_times_commit_baseline(self) -> None:
        import time
        import tracemalloc

        n_batches, per_batch = 6, 200
        pipe = CellarFermentPipeline(":memory:")
        batches = [
            pipe.parity_svc.generate_synthetic_readings(per_batch, cutoff_day=40, seed=4000 + i)
            for i in range(n_batches)
        ]
        try:
            for i, readings in enumerate(batches):
                pipe.commit_cellar_batch(f"perf-b{i}", readings, cutoff_day=40, micro_batch_size=16)
            bad_pit = batches[0][7]

            # Baseline: cost of committing all batches from scratch.
            base_pipe = CellarFermentPipeline(":memory:")
            tracemalloc.start()
            tracemalloc.reset_peak()
            base_mem, _ = tracemalloc.get_traced_memory()
            t0 = time.perf_counter()
            try:
                for i, readings in enumerate(batches):
                    base_pipe.commit_cellar_batch(f"base-b{i}", readings, cutoff_day=40, micro_batch_size=16)
                base_elapsed = time.perf_counter() - t0
                _, base_peak = tracemalloc.get_traced_memory()
            finally:
                base_pipe.close()

            tracemalloc.reset_peak()
            corr_mem, _ = tracemalloc.get_traced_memory()
            t0 = time.perf_counter()
            pipe.retract_pit(
                bad_pit.cellar_row_id, bad_pit.pit_code, bad_pit.ferment_day,
                bad_pit.sample_seq, "perf-retract",
            )
            corr_elapsed = time.perf_counter() - t0
            _, corr_peak = tracemalloc.get_traced_memory()
            tracemalloc.stop()
        finally:
            pipe.close()

        self.assertLessEqual(corr_elapsed, 2.0 * base_elapsed)
        self.assertLessEqual(max(0, corr_peak - corr_mem), 2.0 * max(1, base_peak - base_mem) + 64 * 1024)


if __name__ == "__main__":
    unittest.main()
