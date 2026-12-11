from __future__ import annotations

import gc
import math
import random
import tracemalloc
from typing import Dict, List, Sequence

from baijiu_cellar_acid.cellar_row_reduce import CellarRowReduceService
from baijiu_cellar_acid.distill_ckpt_db import CommitEpochRequest, DistillCkptDbService, EpochConflictError
from baijiu_cellar_acid.ester_acid_align import EsterAcidAlignService
from baijiu_cellar_acid.koji_param_accum import KojiParamAccumService
from baijiu_cellar_acid.pit_mash_ingest import IngestPolicy, PitMashIngestService, PitReading
from baijiu_cellar_acid.spoilage_gate import SpoilageGateService, SpoilagePolicy

from .contracts import FaultReplayReport, MemoryScalingProbe, ParitySuiteReport, TopologyOutcome


class FermentParityService:
    """Verifies topology-invariant reduction, parameter accumulation, memory linearity, and fault containment."""

    def __init__(self) -> None:
        self.ingest_svc = PitMashIngestService()
        self.align_svc = EsterAcidAlignService()
        self.reduce_svc = CellarRowReduceService()
        self.optim_svc = KojiParamAccumService()
        self.spoilage_svc = SpoilageGateService()

    def generate_synthetic_readings(self, count: int, cutoff_day: int = 35, seed: int = 9816) -> List[PitReading]:
        rng = random.Random(seed)
        rows = ("ROW-EAST-1", "ROW-EAST-2", "ROW-WEST-1", "ROW-WEST-2")
        readings: List[PitReading] = []
        for idx in range(count):
            f_day = 1 + (idx % max(1, cutoff_day))
            acidity = round(2.15 + 0.045 * f_day + rng.uniform(-0.22, 0.28), 6)
            ester = round(0.42 + 0.008 * f_day + rng.uniform(-0.05, 0.06), 6)
            temp = round(27.5 + 0.12 * f_day + rng.uniform(-1.1, 1.4), 6)
            moisture = round(56.5 + rng.uniform(-2.5, 2.5), 6)
            target_delta = round(0.08 * acidity - 0.14 * ester + 0.015 * (temp - 30.0), 6)
            readings.append(
                PitReading(
                    cellar_row_id=rows[idx % len(rows)], pit_code=f"PIT-{idx % 16:03d}", ferment_day=f_day,
                    sample_seq=idx, titratable_acidity=acidity, ester_ratio=ester, mash_core_temp=temp,
                    moisture_pct=moisture, cellar_age_years=15 + (idx % 35),
                    sample_weight=round(0.75 + (idx % 5) * 0.25, 4), target_acid_delta=target_delta,
                )
            )
        return readings

    def _run_topology(
        self, topology_name: str, raw_readings: Sequence[PitReading], cutoff_day: int,
        chunk_size: int | None = None, shard_by_row: bool = False,
    ) -> TopologyOutcome:
        slice_batch = self.ingest_svc.ingest(raw_readings, IngestPolicy(cutoff_day=cutoff_day), slice_id=topology_name)
        records = slice_batch.records
        weights = self.optim_svc.initial_weights(revision_id=1, epoch_fence=0)

        if shard_by_row:
            row_batches = self.ingest_svc.partition_by_cellar_row(slice_batch)
            combined_stats = self.align_svc.combine_shard_moments(
                self.align_svc.align_records(rb.records).moment_states for rb in row_batches.values()
            )
            aligned = self.align_svc.align_records(records, external_stats=combined_stats)
            spoilage = self.spoilage_svc.evaluate_batch(records, aligned.features)
            row_accs = [
                self.reduce_svc.reduce_records(rb.records, attenuation_by_key=spoilage.attenuation_map).global_state
                for rb in row_batches.values()
            ]
            reduction = self.reduce_svc.build_snapshot(self.reduce_svc.merge_accumulators(row_accs, "global", 0), {})
            buffers = [
                self.optim_svc.accumulate_micro_batch(
                    self.optim_svc.empty_buffer(weights), weights,
                    [f for f in aligned.features if f.cellar_row_id == rid], attenuation_by_key=spoilage.attenuation_map,
                )
                for rid in sorted(row_batches)
            ]
            receipt = self.optim_svc.finalize_step(weights, self.optim_svc.merge_buffers(buffers))
        elif chunk_size is not None:
            micro_batches = self.ingest_svc.slice_micro_batches(slice_batch, chunk_size)
            combined_stats = self.align_svc.combine_shard_moments(
                self.align_svc.align_records(mb.records).moment_states for mb in micro_batches
            )
            aligned = self.align_svc.align_records(records, external_stats=combined_stats)
            spoilage = self.spoilage_svc.evaluate_batch(records, aligned.features)
            acc = self.reduce_svc.empty_accumulator("global", 0)
            for mb in micro_batches:
                for rec in mb.records:
                    att = spoilage.attenuation_map.get(rec.canonical_key, 1.0)
                    acc = self.reduce_svc.apply_delta(acc, self.reduce_svc.encode_record_delta(rec, att))
            reduction = self.reduce_svc.build_snapshot(acc, {})
            buf = self.optim_svc.empty_buffer(weights)
            for idx in range(0, len(aligned.features), chunk_size):
                buf = self.optim_svc.accumulate_micro_batch(buf, weights, aligned.features[idx : idx + chunk_size], spoilage.attenuation_map)
            receipt = self.optim_svc.finalize_step(weights, buf)
        else:
            aligned = self.align_svc.align_records(records)
            spoilage = self.spoilage_svc.evaluate_batch(records, aligned.features)
            reduction = self.reduce_svc.reduce_records(records, attenuation_by_key=spoilage.attenuation_map)
            buf = self.optim_svc.accumulate_micro_batch(self.optim_svc.empty_buffer(weights), weights, aligned.features, spoilage.attenuation_map)
            receipt = self.optim_svc.finalize_step(weights, buf)

        return TopologyOutcome(
            topology_name=topology_name, active_count=reduction.global_state.active_count,
            mean_acidity=reduction.mean_acidity, acidity_variance=aligned.channel_stats["titratable_acidity"].variance,
            state_digest=reduction.global_state.state_digest, weight_digest=receipt.weight_digest,
            weights_vector=receipt.weights.vector(),
        )

    def verify_parity_suite(
        self, raw_readings: Sequence[PitReading], cutoff_day: int = 35, micro_batch_size: int = 7, seed: int = 9816
    ) -> ParitySuiteReport:
        rng = random.Random(seed)
        shuffled = list(raw_readings)
        rng.shuffle(shuffled)
        padded = list(raw_readings) + list(self.ingest_svc.build_padding_records(6, cutoff_day))
        rng.shuffle(padded)
        outcomes = (
            self._run_topology("full_batch", raw_readings, cutoff_day),
            self._run_topology("single_item", raw_readings, cutoff_day, chunk_size=1),
            self._run_topology("micro_batch", raw_readings, cutoff_day, chunk_size=micro_batch_size),
            self._run_topology("shuffled", shuffled, cutoff_day, chunk_size=micro_batch_size),
            self._run_topology("multi_row_sharded", raw_readings, cutoff_day, shard_by_row=True),
            self._run_topology("padded_idle", padded, cutoff_day, chunk_size=micro_batch_size),
        )
        ref = outcomes[0]
        digest_matches: Dict[str, bool] = {}
        max_mean_diff = max_var_diff = max_weight_diff = 0.0
        for out in outcomes:
            digest_matches[out.topology_name] = (
                out.state_digest == ref.state_digest and out.weight_digest == ref.weight_digest and out.active_count == ref.active_count
            )
            max_mean_diff = max(max_mean_diff, abs(out.mean_acidity - ref.mean_acidity))
            max_var_diff = max(max_var_diff, abs(out.acidity_variance - ref.acidity_variance))
            max_weight_diff = max(max_weight_diff, max(abs(a - b) for a, b in zip(out.weights_vector, ref.weights_vector)))
        all_matched = all(digest_matches.values()) and max_mean_diff <= 1e-12 and max_var_diff <= 1e-10 and max_weight_diff <= 1e-12
        return ParitySuiteReport(all_matched, ref.topology_name, max_mean_diff, max_var_diff, max_weight_diff, digest_matches, outcomes)

    def probe_memory_scaling(self, small_n: int = 120, large_n: int = 480, cutoff_day: int = 40) -> MemoryScalingProbe:
        if small_n <= 0 or large_n <= small_n:
            raise ValueError("Require 0 < small_n < large_n for memory scaling probe")

        def _measure_peak(n: int) -> int:
            gc.collect()
            was_tracing = tracemalloc.is_tracing()
            if not was_tracing:
                tracemalloc.start()
            tracemalloc.reset_peak()
            base_cur, _ = tracemalloc.get_traced_memory()
            readings = self.generate_synthetic_readings(n, cutoff_day=cutoff_day)
            sliced = self.ingest_svc.ingest(readings, IngestPolicy(cutoff_day=cutoff_day))
            aligned = self.align_svc.align_records(sliced.records)
            spoilage = self.spoilage_svc.evaluate_batch(sliced.records, aligned.features)
            _ = self.reduce_svc.reduce_records(sliced.records, attenuation_by_key=spoilage.attenuation_map)
            _, peak = tracemalloc.get_traced_memory()
            if not was_tracing:
                tracemalloc.stop()
            return max(1, peak - base_cur)

        s_bytes, l_bytes = _measure_peak(small_n), _measure_peak(large_n)
        scale_factor = large_n / float(small_n)
        growth_ratio = l_bytes / float(s_bytes)
        bpr = l_bytes / float(large_n)
        return MemoryScalingProbe(small_n, large_n, s_bytes / 1024.0, l_bytes / 1024.0, scale_factor, growth_ratio, bpr, growth_ratio <= scale_factor * 1.85 and math.isfinite(bpr))

    def run_fault_replay(self, sample_count: int = 40, cutoff_day: int = 35) -> FaultReplayReport:
        readings = self.generate_synthetic_readings(sample_count, cutoff_day=cutoff_day)
        parity = self.verify_parity_suite(readings, cutoff_day=cutoff_day)
        db = DistillCkptDbService(":memory:")
        try:
            sliced = self.ingest_svc.ingest(readings, IngestPolicy(cutoff_day=cutoff_day))
            half = len(sliced.records) // 2
            b1_recs, b2_recs = sliced.records[:half], sliced.records[half:]
            al1 = self.align_svc.align_records(b1_recs)
            sp1 = self.spoilage_svc.evaluate_batch(b1_recs, al1.features)
            d1 = tuple(self.reduce_svc.encode_record_delta(r, sp1.attenuation_map.get(r.canonical_key, 1.0)) for r in b1_recs)
            snap1 = self.reduce_svc.reduce_records(b1_recs, sp1.attenuation_map, epoch_fence=0)
            w0 = self.optim_svc.initial_weights(1, 0)
            step1 = self.optim_svc.finalize_step(w0, self.optim_svc.accumulate_micro_batch(self.optim_svc.empty_buffer(w0), w0, al1.features, sp1.attenuation_map))
            req1 = CommitEpochRequest("replay-b1", 0, 0, 1, snap1.global_state, step1.weights, d1, sp1.decisions)
            ckpt1 = db.commit_epoch(req1)
            idem_ok = db.commit_epoch(req1).idempotent_replay

            optimistic_blocked = stale_rev_blocked = stale_pol_blocked = rb_isolated = False
            try:
                db.commit_epoch(CommitEpochRequest("replay-stale", 0, 0, 1, snap1.global_state, step1.weights, d1))
            except EpochConflictError:
                optimistic_blocked = True
            try:
                self.optim_svc.accumulate_micro_batch(self.optim_svc.empty_buffer(step1.weights), step1.weights, al1.features, micro_revision_id=0)
            except ValueError:
                stale_rev_blocked = True

            al2 = self.align_svc.align_records(b2_recs)
            sp2 = self.spoilage_svc.evaluate_batch(b2_recs, al2.features)
            d2 = tuple(self.reduce_svc.encode_record_delta(r, sp2.attenuation_map.get(r.canonical_key, 1.0)) for r in b2_recs)
            acc2 = ckpt1.accumulator
            for delta in d2:
                acc2 = self.reduce_svc.apply_delta(acc2, delta)
            step2 = self.optim_svc.finalize_step(step1.weights, self.optim_svc.accumulate_micro_batch(self.optim_svc.empty_buffer(step1.weights), step1.weights, al2.features, sp2.attenuation_map))
            db.commit_epoch(CommitEpochRequest("replay-b2", ckpt1.epoch_id, 0, 1, acc2, step2.weights, d2, sp2.decisions))

            td = next(d for d in d2 if d.active_count > 0)
            ret = db.retract_pit_commit(td.cellar_row_id, td.pit_code, td.ferment_day, td.sample_seq, "replay-ret-1")
            exp_ret = self.reduce_svc.retract_delta(acc2, td)
            retraction_exact = ret.updated_accumulator.state_digest == exp_ret.state_digest and ret.updated_accumulator.active_count == exp_ret.active_count

            rb = db.rollback_to_epoch(ckpt1.epoch_id)
            gate_rb = SpoilageGateService(SpoilagePolicy(policy_revision=rb.new_policy_revision, epoch_fence=rb.new_epoch_fence))
            try:
                gate_rb.evaluate_batch(b2_recs, policy=SpoilagePolicy(policy_revision=1, epoch_fence=0))
            except ValueError:
                stale_pol_blocked = True
            try:
                self.optim_svc.accumulate_micro_batch(self.optim_svc.empty_buffer(rb.restored_weights), rb.restored_weights, al2.features, micro_epoch_fence=0)
            except ValueError:
                rb_isolated = True

            all_ok = all((parity.all_matched, stale_rev_blocked, stale_pol_blocked, optimistic_blocked, idem_ok, retraction_exact, rb_isolated))
            return FaultReplayReport(parity, stale_rev_blocked, stale_pol_blocked, optimistic_blocked, idem_ok, retraction_exact, rb_isolated, all_ok)
        finally:
            db.close()
