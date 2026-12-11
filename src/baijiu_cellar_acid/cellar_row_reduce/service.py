from __future__ import annotations

import hashlib
from decimal import Decimal, ROUND_HALF_EVEN
from typing import Dict, Iterable, List, Mapping, Sequence, Tuple

from baijiu_cellar_acid.pit_mash_ingest.contracts import MaskedPitRecord

from .contracts import MICRO_SCALE, CellarAccumulatorState, PitMicroDelta, RowReductionSnapshot

_SCALE_DEC = Decimal(MICRO_SCALE)


class CellarRowReduceService:
    """Exact integer micro-unit (1e9) commutative reducer across baijiu cellar rows."""

    def __init__(self, acidity_reference: float = 0.0) -> None:
        self.acidity_reference = float(acidity_reference)

    @staticmethod
    def to_micro(value: float) -> int:
        return int((Decimal(str(value)) * _SCALE_DEC).quantize(Decimal("1"), rounding=ROUND_HALF_EVEN))

    @staticmethod
    def from_micro(micro_value: int) -> float:
        return float(Decimal(micro_value) / _SCALE_DEC)

    @staticmethod
    def compute_digest(
        active_count: int, weight_micro: int, acidity_weighted_micro: int, ester_weighted_micro: int,
        temp_weighted_micro: int, moisture_weighted_micro: int, target_delta_weighted_micro: int, acidity_sq_micro: int,
    ) -> str:
        payload = (
            f"cnt={active_count}|w={weight_micro}|a={acidity_weighted_micro}|"
            f"e={ester_weighted_micro}|t={temp_weighted_micro}|"
            f"m={moisture_weighted_micro}|d={target_delta_weighted_micro}|a2={acidity_sq_micro}"
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    def empty_accumulator(self, scope_id: str = "global", epoch_fence: int = 0) -> CellarAccumulatorState:
        return CellarAccumulatorState(scope_id, epoch_fence, 0, 0, 0, 0, 0, 0, 0, 0, self.compute_digest(0, 0, 0, 0, 0, 0, 0, 0))

    def encode_record_delta(self, record: MaskedPitRecord, attenuation_weight: float = 1.0) -> PitMicroDelta:
        r = record.reading
        if not record.is_effective or record.effective_weight <= 0.0 or attenuation_weight <= 0.0:
            return PitMicroDelta(r.cellar_row_id, r.pit_code, r.ferment_day, r.sample_seq, 0, 0, 0, 0, 0, 0, 0, 0, 0)

        w_dec = Decimal(str(record.effective_weight)) * Decimal(str(attenuation_weight))
        acid_dec = Decimal(str(r.titratable_acidity))
        shifted_acid = acid_dec - Decimal(str(self.acidity_reference))

        def _s(val_dec: Decimal) -> int:
            return int((val_dec * _SCALE_DEC).quantize(Decimal("1"), rounding=ROUND_HALF_EVEN))

        return PitMicroDelta(
            cellar_row_id=r.cellar_row_id, pit_code=r.pit_code, ferment_day=r.ferment_day, sample_seq=r.sample_seq,
            active_count=1, weight_micro=_s(w_dec), acidity_weighted_micro=_s(w_dec * acid_dec),
            ester_weighted_micro=_s(w_dec * Decimal(str(r.ester_ratio))),
            temp_weighted_micro=_s(w_dec * Decimal(str(r.mash_core_temp))),
            moisture_weighted_micro=_s(w_dec * Decimal(str(r.moisture_pct))),
            target_delta_weighted_micro=_s(w_dec * Decimal(str(r.target_acid_delta))),
            acidity_sq_micro=_s(w_dec * shifted_acid * shifted_acid),
            attenuation_micro=self.to_micro(attenuation_weight),
        )

    def apply_delta(self, state: CellarAccumulatorState, delta: PitMicroDelta) -> CellarAccumulatorState:
        active_count = state.active_count + delta.active_count
        weight_micro = state.weight_micro + delta.weight_micro
        acid_micro = state.acidity_weighted_micro + delta.acidity_weighted_micro
        ester_micro = state.ester_weighted_micro + delta.ester_weighted_micro
        temp_micro = state.temp_weighted_micro + delta.temp_weighted_micro
        moist_micro = state.moisture_weighted_micro + delta.moisture_weighted_micro
        target_micro = state.target_delta_weighted_micro + delta.target_delta_weighted_micro
        acid_sq_micro = state.acidity_sq_micro + delta.acidity_sq_micro

        if active_count < 0 or weight_micro < 0:
            raise ValueError(f"Retraction underflow in accumulator {state.scope_id}: active={active_count}, weight={weight_micro}")

        digest = self.compute_digest(active_count, weight_micro, acid_micro, ester_micro, temp_micro, moist_micro, target_micro, acid_sq_micro)
        return CellarAccumulatorState(
            state.scope_id, state.epoch_fence, active_count, weight_micro,
            acid_micro, ester_micro, temp_micro, moist_micro, target_micro, acid_sq_micro, digest,
        )

    def retract_delta(self, state: CellarAccumulatorState, delta: PitMicroDelta) -> CellarAccumulatorState:
        return self.apply_delta(state, delta.negated())

    def merge_accumulators(
        self, states: Iterable[CellarAccumulatorState], scope_id: str = "global", epoch_fence: int | None = None,
    ) -> CellarAccumulatorState:
        state_list = list(states)
        if not state_list:
            return self.empty_accumulator(scope_id=scope_id, epoch_fence=epoch_fence or 0)
        resolved_epoch = state_list[0].epoch_fence if epoch_fence is None else epoch_fence
        for st in state_list:
            if st.epoch_fence != resolved_epoch:
                raise ValueError(f"Epoch fence mismatch during shard merge: expected {resolved_epoch}, got {st.epoch_fence}")

        active_count = sum(st.active_count for st in state_list)
        weight_micro = sum(st.weight_micro for st in state_list)
        acid_micro = sum(st.acidity_weighted_micro for st in state_list)
        ester_micro = sum(st.ester_weighted_micro for st in state_list)
        temp_micro = sum(st.temp_weighted_micro for st in state_list)
        moist_micro = sum(st.moisture_weighted_micro for st in state_list)
        target_micro = sum(st.target_delta_weighted_micro for st in state_list)
        acid_sq_micro = sum(st.acidity_sq_micro for st in state_list)
        digest = self.compute_digest(active_count, weight_micro, acid_micro, ester_micro, temp_micro, moist_micro, target_micro, acid_sq_micro)
        return CellarAccumulatorState(
            scope_id, resolved_epoch, active_count, weight_micro,
            acid_micro, ester_micro, temp_micro, moist_micro, target_micro, acid_sq_micro, digest,
        )

    def reduce_records(
        self, records: Sequence[MaskedPitRecord],
        attenuation_by_key: Mapping[Tuple[str, str, int, int], float] | None = None,
        epoch_fence: int = 0,
    ) -> RowReductionSnapshot:
        global_acc = self.empty_accumulator("global", epoch_fence)
        row_accs: Dict[str, CellarAccumulatorState] = {}
        included_keys: List[Tuple[str, str, int, int]] = []

        for rec in records:
            att = 1.0 if attenuation_by_key is None else float(attenuation_by_key.get(rec.canonical_key, 1.0))
            delta = self.encode_record_delta(rec, attenuation_weight=att)
            if delta.active_count == 0:
                continue
            global_acc = self.apply_delta(global_acc, delta)
            row_id = rec.reading.cellar_row_id
            row_accs[row_id] = self.apply_delta(row_accs.get(row_id, self.empty_accumulator(row_id, epoch_fence)), delta)
            included_keys.append(rec.canonical_key)

        return self.build_snapshot(global_acc, {rid: row_accs[rid] for rid in sorted(row_accs)}, tuple(sorted(included_keys)))

    def build_snapshot(
        self, global_state: CellarAccumulatorState,
        row_states: Mapping[str, CellarAccumulatorState],
        included_keys: Tuple[Tuple[str, str, int, int], ...] = (),
    ) -> RowReductionSnapshot:
        ordered_rows = dict(sorted(row_states.items()))
        if global_state.weight_micro <= 0:
            return RowReductionSnapshot(global_state.epoch_fence, global_state, ordered_rows, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, included_keys)
        w_dec = Decimal(global_state.weight_micro)
        return RowReductionSnapshot(
            epoch_fence=global_state.epoch_fence, global_state=global_state, row_states=ordered_rows,
            mean_acidity=float(Decimal(global_state.acidity_weighted_micro) / w_dec),
            mean_ester_ratio=float(Decimal(global_state.ester_weighted_micro) / w_dec),
            mean_mash_temp=float(Decimal(global_state.temp_weighted_micro) / w_dec),
            mean_moisture_pct=float(Decimal(global_state.moisture_weighted_micro) / w_dec),
            mean_target_delta=float(Decimal(global_state.target_delta_weighted_micro) / w_dec),
            weighted_acidity_second_moment=float(Decimal(global_state.acidity_sq_micro) / w_dec),
            included_keys=included_keys,
        )
