from __future__ import annotations

import json
import threading
import time
import tracemalloc
from dataclasses import asdict, replace
from pathlib import Path
from typing import Any, Dict, List, Mapping, Sequence, Tuple, Union

from .cellar_row_reduce import CellarAccumulatorState, CellarRowReduceService
from .distill_ckpt_db import (
    CommitEpochRequest,
    DistillCkptDbService,
    EpochCheckpointRecord,
    EpochConflictError,
    RetractionCorrectionRequest,
    RetractionPlan,
    RetractionReceipt,
)
from .ester_acid_align import EsterAcidAlignService
from .ferment_parity import FermentParityService
from .koji_param_accum import AcidityModelWeights, KojiParamAccumService
from .pit_mash_ingest import IngestPolicy, PitMashIngestService, PitReading
from .spoilage_gate import SpoilageGateService, SpoilagePolicy


class CellarFermentPipeline:
    """Coordinated end-to-end mud-pit acidity aggregation, alignment, and WAL checkpoint pipeline."""

    # A retraction commits after a short optimistic validation; concurrent batch commits may
    # advance the head first. This bound keeps the original retract entry self-healing without
    # blocking or delaying normal handoff commits.
    RETRACT_CONFLICT_RETRIES = 8

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self._lock = threading.RLock()
        self.ingest_svc = PitMashIngestService()
        self.align_svc = EsterAcidAlignService()
        self.reduce_svc = CellarRowReduceService()
        self.optim_svc = KojiParamAccumService()
        self.spoilage_svc = SpoilageGateService(SpoilagePolicy(policy_revision=1, epoch_fence=0))
        self.db_svc = DistillCkptDbService(db_path=db_path)
        self.parity_svc = FermentParityService()

        latest = self.db_svc.get_latest_epoch()
        cur_epoch, cur_fence, cur_policy = self.db_svc.get_meta()
        self._accumulator: CellarAccumulatorState = (
            latest.accumulator if latest is not None else self.reduce_svc.empty_accumulator("global", cur_fence)
        )
        self._weights: AcidityModelWeights = (
            latest.weights if latest is not None else self.optim_svc.initial_weights(1, cur_fence)
        )
        self.spoilage_svc.upgrade_policy(SpoilagePolicy(policy_revision=cur_policy, epoch_fence=cur_fence))
        self._current_epoch_id = cur_epoch

    def close(self) -> None:
        self.db_svc.close()

    def commit_cellar_batch(
        self, batch_key: str, raw_readings: Sequence[Union[PitReading, Mapping[str, Any]]],
        cutoff_day: int = 35, micro_batch_size: int = 8,
        expected_epoch_id: int | None = None, policy_revision: int | None = None,
    ) -> Dict[str, Any]:
        with self._lock:
            cur_epoch, cur_fence, active_policy_rev = self.db_svc.get_meta()
            exp_epoch = cur_epoch if expected_epoch_id is None else int(expected_epoch_id)
            req_policy = active_policy_rev if policy_revision is None else int(policy_revision)

            sliced = self.ingest_svc.ingest(raw_readings, IngestPolicy(cutoff_day=cutoff_day), slice_id=batch_key)
            aligned = self.align_svc.align_records(sliced.records)
            spoilage = self.spoilage_svc.evaluate_batch(
                sliced.records, aligned.features, policy=SpoilagePolicy(policy_revision=req_policy, epoch_fence=cur_fence)
            )
            deltas = tuple(
                self.reduce_svc.encode_record_delta(rec, spoilage.attenuation_map.get(rec.canonical_key, 1.0))
                for rec in sliced.records
            )
            # Persist one reading per delta row (same canonical ordering) so the ledger can later
            # reconstruct a formal "as if never sampled" correction via deterministic replay.
            pit_readings = tuple(rec.reading.to_dict() for rec in sliced.records)
            next_acc = self._accumulator
            for delta in deltas:
                next_acc = self.reduce_svc.apply_delta(next_acc, delta)

            buf = self.optim_svc.empty_buffer(self._weights)
            step = max(1, int(micro_batch_size))
            for idx in range(0, len(aligned.features), step):
                buf = self.optim_svc.accumulate_micro_batch(buf, self._weights, aligned.features[idx : idx + step], spoilage.attenuation_map)
            step_receipt = self.optim_svc.finalize_step(self._weights, buf)

            ckpt = self.db_svc.commit_epoch(
                CommitEpochRequest(
                    batch_key, exp_epoch, cur_fence, req_policy, next_acc, step_receipt.weights, deltas,
                    spoilage.decisions, pit_readings=pit_readings, cutoff_day=cutoff_day,
                    micro_batch_size=step,
                )
            )
            if not ckpt.idempotent_replay:
                self._accumulator = ckpt.accumulator
                self._weights = ckpt.weights
                self._current_epoch_id = ckpt.epoch_id

            snap = self.reduce_svc.build_snapshot(ckpt.accumulator, {})
            return {
                "epoch_id": ckpt.epoch_id, "epoch_fence": ckpt.epoch_fence, "batch_key": ckpt.batch_key,
                "status": ckpt.status, "idempotent_replay": ckpt.idempotent_replay,
                "policy_revision": ckpt.policy_revision, "active_count": ckpt.accumulator.active_count,
                "ingest_summary": asdict(sliced.summary),
                "spoilage_summary": {
                    "attenuated_count": spoilage.attenuated_count, "quarantined_count": spoilage.quarantined_count,
                    "median_acidity": spoilage.median_acidity, "mad_acidity": spoilage.mad_acidity,
                },
                "metrics": {
                    "mean_acidity": snap.mean_acidity, "mean_ester_ratio": snap.mean_ester_ratio,
                    "mean_mash_temp": snap.mean_mash_temp, "mean_moisture_pct": snap.mean_moisture_pct,
                    "mean_loss": step_receipt.mean_loss, "was_clipped": step_receipt.was_clipped,
                    "effective_lr": step_receipt.effective_lr,
                },
                "weights": ckpt.weights.to_dict(), "state_digest": ckpt.state_digest, "weight_digest": ckpt.weight_digest,
            }

    def list_epochs(self, include_rolled_back: bool = True) -> Dict[str, Any]:
        with self._lock:
            cur_epoch, cur_fence, cur_policy = self.db_svc.get_meta()
            epochs: Sequence[EpochCheckpointRecord] = self.db_svc.list_epochs(include_rolled_back)
            return {
                "current_epoch_id": cur_epoch, "current_epoch_fence": cur_fence,
                "active_policy_revision": cur_policy, "journal_mode": self.db_svc.journal_mode(),
                "epochs": [
                    {
                        "epoch_id": e.epoch_id, "epoch_fence": e.epoch_fence, "batch_key": e.batch_key,
                        "status": e.status, "policy_revision": e.policy_revision,
                        "active_count": e.accumulator.active_count, "state_digest": e.state_digest,
                        "weight_digest": e.weight_digest, "weights": e.weights.to_dict(),
                    }
                    for e in epochs
                ],
                "spoilage_holds_count": len(self.db_svc.list_spoilage_holds()),
            }

    # ------------------------------------------------------------------
    # Formal retraction correction
    # ------------------------------------------------------------------

    def _replay_epoch_chain(
        self, plan: RetractionPlan,
    ) -> Tuple[CellarAccumulatorState, AcidityModelWeights, Dict[int, Tuple[Any, ...]]]:
        """Deterministically re-runs every committed batch from the source epoch onward as if
        the retracted pit (and any previously retracted pits) had never been ingested."""
        excluded = set(plan.excluded_retracted_keys)
        excluded.add(plan.pit_key)

        # Restore the checkpoint immediately preceding the earliest replayed epoch. When that
        # epoch is the first committed one the chain starts from the empty initial state.
        earliest_replay_epoch = plan.replay_epoch_ids[0]
        prev_epoch_ids = tuple(
            e.epoch_id
            for e in self.db_svc.list_epochs(include_rolled_back=False)
            if e.epoch_id < earliest_replay_epoch
        )
        if prev_epoch_ids:
            base = self.db_svc.fetch_epoch_checkpoint(prev_epoch_ids[-1])
            accumulator = base.accumulator
            weights = base.weights
        else:
            accumulator = self.reduce_svc.empty_accumulator("global", plan.head_epoch_fence)
            weights = self.optim_svc.initial_weights(1, plan.head_epoch_fence)

        rebuilt_holds: Dict[int, Tuple[Any, ...]] = {}
        for epoch_id in plan.replay_epoch_ids:
            replay_input = self.db_svc.fetch_replay_input(epoch_id)
            # Cross a rollback fence: stored checkpoints carry the fence that was active when the
            # epoch originally ran; replay must restamp state exactly as rollback_to_epoch did.
            if replay_input.epoch_fence != weights.epoch_fence:
                accumulator = replace(accumulator, epoch_fence=replay_input.epoch_fence)
                weights = replace(
                    weights, revision_id=weights.revision_id + 1, epoch_fence=replay_input.epoch_fence
                )

            sliced = self.ingest_svc.ingest(
                replay_input.pit_readings,
                IngestPolicy(cutoff_day=replay_input.cutoff_day),
                slice_id=f"replay-epoch-{epoch_id}",
            )
            kept_records = tuple(rec for rec in sliced.records if rec.canonical_key not in excluded)
            aligned = self.align_svc.align_records(kept_records)
            # A fresh gate per epoch honors the exact per-epoch policy/fence without the
            # long-lived service's monotonic fence rejecting historical revisions.
            replay_policy = SpoilagePolicy(
                policy_revision=replay_input.policy_revision, epoch_fence=replay_input.epoch_fence
            )
            spoilage = SpoilageGateService(replay_policy).evaluate_batch(
                kept_records, aligned.features, policy=replay_policy
            )
            for rec in kept_records:
                delta = self.reduce_svc.encode_record_delta(
                    rec, spoilage.attenuation_map.get(rec.canonical_key, 1.0)
                )
                accumulator = self.reduce_svc.apply_delta(accumulator, delta)

            buf = self.optim_svc.empty_buffer(weights)
            step = max(1, replay_input.micro_batch_size)
            for idx in range(0, len(aligned.features), step):
                buf = self.optim_svc.accumulate_micro_batch(
                    buf, weights, aligned.features[idx : idx + step], spoilage.attenuation_map
                )
            step_receipt = self.optim_svc.finalize_step(weights, buf)
            weights = step_receipt.weights
            rebuilt_holds[epoch_id] = spoilage.decisions

        # Final state must be stamped with the head fence observed at planning time.
        if weights.epoch_fence != plan.head_epoch_fence:
            accumulator = replace(accumulator, epoch_fence=plan.head_epoch_fence)
            weights = replace(
                weights, revision_id=weights.revision_id + 1, epoch_fence=plan.head_epoch_fence
            )
        accumulator = replace(accumulator, epoch_fence=plan.head_epoch_fence)
        return accumulator, weights, rebuilt_holds

    def _retract_via_formal_correction(
        self, plan: RetractionPlan, retract_batch_key: str
    ) -> RetractionReceipt:
        # Replay happens outside any DB write transaction so a crash during recomputation leaves
        # the ledger untouched; only the final commit is atomic.
        corrected_acc, corrected_weights, rebuilt_holds = self._replay_epoch_chain(plan)
        request = RetractionCorrectionRequest(
            retract_batch_key=retract_batch_key,
            plan=plan,
            corrected_accumulator=corrected_acc,
            corrected_weights=corrected_weights,
            rebuilt_spoilage_decisions=rebuilt_holds,
            expected_head_epoch_id=plan.expected_head_epoch_id,
            expected_epoch_fence=plan.head_epoch_fence,
        )
        return self.db_svc.commit_retraction_correction(request)

    def retract_pit(self, cellar_row_id: str, pit_code: str, ferment_day: int, sample_seq: int, retract_batch_key: str) -> Dict[str, Any]:
        with self._lock:
            attempt = 0
            while True:
                plan = self.db_svc.prepare_retraction(cellar_row_id, pit_code, int(ferment_day), int(sample_seq))

                # Already retracted: the formal correction checkpoint already exists; return it
                # deterministically instead of double-applying or erroring.
                if plan.already_retracted and plan.prior_correction_epoch_id is not None:
                    prior = self.db_svc.fetch_epoch_checkpoint(plan.prior_correction_epoch_id)
                    self._accumulator = prior.accumulator
                    self._weights = prior.weights
                    self._current_epoch_id = prior.epoch_id
                    snap = self.reduce_svc.build_snapshot(prior.accumulator, {})
                    return {
                        "retracted_epoch_id": plan.source_epoch_id, "new_epoch_id": prior.epoch_id,
                        "epoch_fence": prior.epoch_fence, "pit_key": list(plan.pit_key),
                        "already_retracted": True, "idempotent_replay": True,
                        "correction_mode": "formal_replay",
                        "active_count": prior.accumulator.active_count,
                        "mean_acidity": snap.mean_acidity,
                        "state_digest": prior.state_digest, "weight_digest": prior.weight_digest,
                        "weights": prior.weights.to_dict(),
                    }

                try:
                    if plan.replay_available:
                        receipt = self._retract_via_formal_correction(plan, retract_batch_key)
                    else:
                        # Ledgers written before the correction migration lack replay inputs;
                        # retain the exact integer subtraction fallback for those rows.
                        receipt = self.db_svc.retract_pit_commit(
                            cellar_row_id, pit_code, int(ferment_day), int(sample_seq), retract_batch_key
                        )
                except EpochConflictError:
                    # A concurrent batch commit advanced the head; replan and retry without
                    # blocking the handoff commit that raced us.
                    attempt += 1
                    if attempt >= self.RETRACT_CONFLICT_RETRIES:
                        raise
                    continue

                self._accumulator = receipt.updated_accumulator
                if receipt.corrected_weights is not None:
                    self._weights = receipt.corrected_weights
                self._current_epoch_id = receipt.new_epoch_id
                snap = self.reduce_svc.build_snapshot(receipt.updated_accumulator, {})
                response = {
                    "retracted_epoch_id": receipt.retracted_epoch_id, "new_epoch_id": receipt.new_epoch_id,
                    "epoch_fence": receipt.epoch_fence, "pit_key": list(receipt.pit_key),
                    "already_retracted": receipt.already_retracted,
                    "idempotent_replay": receipt.idempotent_replay,
                    "correction_mode": receipt.correction_mode,
                    "active_count": receipt.updated_accumulator.active_count,
                    "mean_acidity": snap.mean_acidity,
                    "state_digest": receipt.updated_accumulator.state_digest,
                }
                if receipt.corrected_weights is not None:
                    response["weight_digest"] = receipt.corrected_weight_digest
                    response["weights"] = receipt.corrected_weights.to_dict()
                return response

    def rollback_epoch(self, target_epoch_id: int) -> Dict[str, Any]:
        with self._lock:
            receipt = self.db_svc.rollback_to_epoch(int(target_epoch_id))
            self._accumulator = receipt.restored_accumulator
            self._weights = receipt.restored_weights
            self._current_epoch_id = receipt.target_epoch_id
            self.spoilage_svc.upgrade_policy(
                SpoilagePolicy(policy_revision=receipt.new_policy_revision, epoch_fence=receipt.new_epoch_fence)
            )
            return {
                "target_epoch_id": receipt.target_epoch_id,
                "rolled_back_epoch_ids": list(receipt.rolled_back_epoch_ids),
                "new_epoch_fence": receipt.new_epoch_fence, "new_policy_revision": receipt.new_policy_revision,
                "restored_state_digest": receipt.restored_accumulator.state_digest,
                "restored_weights": receipt.restored_weights.to_dict(),
            }

    def load_sample_readings(self, sample_dir: Path | None = None) -> List[Dict[str, Any]]:
        base = sample_dir or (Path(__file__).resolve().parents[2] / "sample_data")
        loaded: List[Dict[str, Any]] = []
        if base.is_dir():
            for path in sorted(base.glob("*.json")):
                payload = json.loads(path.read_text(encoding="utf-8"))
                loaded.extend(payload if isinstance(payload, list) else payload.get("readings", []))
        return loaded or [r.to_dict() for r in self.parity_svc.generate_synthetic_readings(24)]

    def run_demo(self) -> Dict[str, Any]:
        sample_readings = self.load_sample_readings()
        commit_res = self.commit_cellar_batch("demo-cellar-epoch-1", sample_readings, cutoff_day=35, micro_batch_size=6)
        parsed = [self.ingest_svc.parse_reading(item) for item in sample_readings]
        parity = self.parity_svc.verify_parity_suite(parsed, cutoff_day=35, micro_batch_size=6)
        return {
            "service": "baijiu_cellar_acid",
            "demo_commit": commit_res,
            "parity_summary": parity.to_dict(),
            "ledger_state": self.list_epochs(),
        }

    def run_benchmark(self, items: int = 320, batches: int = 4) -> Dict[str, Any]:
        num_batches = max(1, int(batches))
        per_batch = max(4, max(16, int(items)) // num_batches)
        latencies_ms: List[float] = []
        was_tracing = tracemalloc.is_tracing()
        if not was_tracing:
            tracemalloc.start()
        tracemalloc.reset_peak()
        base_mem, _ = tracemalloc.get_traced_memory()
        bench_pipe = CellarFermentPipeline(":memory:")
        t0 = time.perf_counter()
        try:
            for b_idx in range(num_batches):
                readings = self.parity_svc.generate_synthetic_readings(per_batch, cutoff_day=40, seed=9816 + b_idx)
                bt0 = time.perf_counter()
                bench_pipe.commit_cellar_batch(f"bench-epoch-{b_idx}", readings, cutoff_day=40, micro_batch_size=16)
                latencies_ms.append((time.perf_counter() - bt0) * 1000.0)
        finally:
            bench_pipe.close()
        elapsed_s = max(1e-9, time.perf_counter() - t0)
        _, peak_mem = tracemalloc.get_traced_memory()
        if not was_tracing:
            tracemalloc.stop()
        sorted_lat = sorted(latencies_ms)
        processed = per_batch * num_batches
        mem_probe = self.parity_svc.probe_memory_scaling(small_n=80, large_n=320, cutoff_day=40)
        return {
            "items_processed": processed, "batches": num_batches,
            "elapsed_ms": round(elapsed_s * 1000.0, 3),
            "throughput_items_per_sec": round(processed / elapsed_s, 2),
            "p95_ms": round(sorted_lat[min(len(sorted_lat) - 1, int(0.95 * len(sorted_lat)))], 3),
            "peak_memory_kb": round(max(0, peak_mem - base_mem) / 1024.0, 2),
            "memory_scaling": mem_probe.to_dict(),
        }
