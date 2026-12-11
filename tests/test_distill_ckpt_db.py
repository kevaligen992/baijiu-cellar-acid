from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from baijiu_cellar_acid.cellar_row_reduce import CellarRowReduceService
from baijiu_cellar_acid.distill_ckpt_db import (
    CommitEpochRequest,
    DistillCkptDbService,
    EpochConflictError,
)
from baijiu_cellar_acid.koji_param_accum import KojiParamAccumService
from baijiu_cellar_acid.pit_mash_ingest import (
    IngestPolicy,
    PitMashIngestService,
    PitReading,
)
from baijiu_cellar_acid.spoilage_gate import SpoilageGateService, SpoilagePolicy


def _build_batch(start_seq: int, count: int, spoil_last: bool = False):
    readings = []
    for i in range(count):
        seq = start_seq + i
        acidity = 11.2 if (spoil_last and i == count - 1) else (2.7 + 0.1 * i)
        readings.append(
            PitReading(
                cellar_row_id="ROW-A" if i % 2 == 0 else "ROW-B",
                pit_code=f"PIT-{seq:02d}",
                ferment_day=20,
                sample_seq=seq,
                titratable_acidity=acidity,
                ester_ratio=0.02 if (spoil_last and i == count - 1) else 0.58,
                mash_core_temp=47.0 if (spoil_last and i == count - 1) else 30.5,
                moisture_pct=57.0,
            )
        )
    return readings


class TestDistillCkptDb(unittest.TestCase):
    def setUp(self) -> None:
        self.ingest = PitMashIngestService()
        self.reducer = CellarRowReduceService()
        self.optim = KojiParamAccumService()
        self.gate = SpoilageGateService()

    def _make_commit_req(
        self,
        batch_key: str,
        start_seq: int,
        expected_epoch_id: int,
        expected_fence: int,
        policy_rev: int = 1,
        base_acc=None,
        spoil_last: bool = False,
    ) -> CommitEpochRequest:
        batch = self.ingest.ingest(_build_batch(start_seq, 4, spoil_last=spoil_last), IngestPolicy(cutoff_day=35))
        gate = SpoilageGateService(SpoilagePolicy(policy_revision=policy_rev, epoch_fence=expected_fence))
        spoil = gate.evaluate_batch(batch.records)
        deltas = tuple(
            self.reducer.encode_record_delta(r, spoil.attenuation_map.get(r.canonical_key, 1.0))
            for r in batch.records
        )
        acc = base_acc or self.reducer.empty_accumulator("global", epoch_fence=expected_fence)
        for d in deltas:
            acc = self.reducer.apply_delta(acc, d)
        weights = self.optim.initial_weights(revision_id=expected_epoch_id + 1, epoch_fence=expected_fence)
        return CommitEpochRequest(
            batch_key=batch_key,
            expected_epoch_id=expected_epoch_id,
            expected_epoch_fence=expected_fence,
            policy_revision=policy_rev,
            accumulator=acc,
            weights=weights,
            pit_deltas=deltas,
            spoilage_decisions=spoil.decisions,
        )

    def test_wal_mode_enabled_for_file_database(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_file = Path(tmpdir) / "cellar_ledger.sqlite3"
            db = DistillCkptDbService(db_file)
            try:
                self.assertEqual(db.journal_mode(), "wal")
                req = self._make_commit_req("wal-b1", 1, 0, 0, spoil_last=True)
                ckpt = db.commit_epoch(req)
                self.assertEqual(ckpt.epoch_id, 1)
                self.assertEqual(len(db.list_spoilage_holds(ckpt.epoch_id)), 1)
            finally:
                db.close()

    def test_idempotent_batch_key_deduplicates_without_double_count(self) -> None:
        db = DistillCkptDbService(":memory:")
        try:
            req = self._make_commit_req("idem-key-1", 1, 0, 0)
            c1 = db.commit_epoch(req)
            c2 = db.commit_epoch(req)
            self.assertFalse(c1.idempotent_replay)
            self.assertTrue(c2.idempotent_replay)
            self.assertEqual(c1.epoch_id, c2.epoch_id)
            self.assertEqual(c1.state_digest, c2.state_digest)
            self.assertEqual(len(db.list_epochs()), 1)
        finally:
            db.close()

    def test_optimistic_concurrency_and_rollback_isolation(self) -> None:
        db = DistillCkptDbService(":memory:")
        try:
            c1 = db.commit_epoch(self._make_commit_req("b1", 1, 0, 0))
            with self.assertRaises(EpochConflictError):
                db.commit_epoch(self._make_commit_req("stale-writer", 10, 0, 0))

            c2 = db.commit_epoch(self._make_commit_req("b2", 10, c1.epoch_id, 0, base_acc=c1.accumulator))
            rb = db.rollback_to_epoch(c1.epoch_id)
            self.assertEqual(rb.target_epoch_id, c1.epoch_id)
            self.assertEqual(rb.rolled_back_epoch_ids, (c2.epoch_id,))
            self.assertEqual(rb.new_epoch_fence, 1)
            self.assertEqual(rb.new_policy_revision, 2)

            # Old fence=0 writer is now isolated and rejected
            with self.assertRaises(EpochConflictError):
                db.commit_epoch(self._make_commit_req("stale-post-rb", 20, c1.epoch_id, 0, base_acc=c1.accumulator))

            # New fence=1 & policy_rev=2 writer succeeds cleanly
            c3 = db.commit_epoch(
                self._make_commit_req("fresh-post-rb", 20, c1.epoch_id, rb.new_epoch_fence, rb.new_policy_revision, rb.restored_accumulator)
            )
            self.assertEqual(c3.epoch_fence, 1)
        finally:
            db.close()

    def test_exact_late_pit_retraction_and_duplicate_retraction_idempotency(self) -> None:
        db = DistillCkptDbService(":memory:")
        try:
            req = self._make_commit_req("retract-src", 1, 0, 0)
            c1 = db.commit_epoch(req)
            target = req.pit_deltas[1]
            expected = self.reducer.retract_delta(c1.accumulator, target)

            rec1 = db.retract_pit_commit(
                target.cellar_row_id, target.pit_code, target.ferment_day, target.sample_seq, "retract-k1"
            )
            self.assertFalse(rec1.already_retracted)
            self.assertEqual(rec1.updated_accumulator.state_digest, expected.state_digest)

            rec2 = db.retract_pit_commit(
                target.cellar_row_id, target.pit_code, target.ferment_day, target.sample_seq, "retract-k2"
            )
            self.assertTrue(rec2.already_retracted)
            self.assertEqual(rec2.updated_accumulator.state_digest, expected.state_digest)
        finally:
            db.close()

    def test_missing_retraction_or_rollback_target_raises_key_error(self) -> None:
        db = DistillCkptDbService(":memory:")
        try:
            db.commit_epoch(self._make_commit_req("b1", 1, 0, 0))
            with self.assertRaises(KeyError):
                db.retract_pit_commit("ROW-Z", "NO-PIT", 1, 999, "bad-ret")
            with self.assertRaises(KeyError):
                db.rollback_to_epoch(99)
        finally:
            db.close()

    def test_list_epochs_filters_rolled_back_when_requested(self) -> None:
        db = DistillCkptDbService(":memory:")
        try:
            c1 = db.commit_epoch(self._make_commit_req("b1", 1, 0, 0))
            db.commit_epoch(self._make_commit_req("b2", 10, c1.epoch_id, 0, base_acc=c1.accumulator))
            db.rollback_to_epoch(c1.epoch_id)
            self.assertEqual(len(db.list_epochs(include_rolled_back=True)), 2)
            self.assertEqual(len(db.list_epochs(include_rolled_back=False)), 1)
        finally:
            db.close()


if __name__ == "__main__":
    unittest.main()
