from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping, Tuple

MICRO_SCALE = 1_000_000_000


@dataclass(frozen=True)
class PitMicroDelta:
    cellar_row_id: str
    pit_code: str
    ferment_day: int
    sample_seq: int
    active_count: int
    weight_micro: int
    acidity_weighted_micro: int
    ester_weighted_micro: int
    temp_weighted_micro: int
    moisture_weighted_micro: int
    target_delta_weighted_micro: int
    acidity_sq_micro: int
    attenuation_micro: int

    def negated(self) -> "PitMicroDelta":
        return PitMicroDelta(
            cellar_row_id=self.cellar_row_id,
            pit_code=self.pit_code,
            ferment_day=self.ferment_day,
            sample_seq=self.sample_seq,
            active_count=-self.active_count,
            weight_micro=-self.weight_micro,
            acidity_weighted_micro=-self.acidity_weighted_micro,
            ester_weighted_micro=-self.ester_weighted_micro,
            temp_weighted_micro=-self.temp_weighted_micro,
            moisture_weighted_micro=-self.moisture_weighted_micro,
            target_delta_weighted_micro=-self.target_delta_weighted_micro,
            acidity_sq_micro=-self.acidity_sq_micro,
            attenuation_micro=-self.attenuation_micro,
        )


@dataclass(frozen=True)
class CellarAccumulatorState:
    scope_id: str
    epoch_fence: int
    active_count: int
    weight_micro: int
    acidity_weighted_micro: int
    ester_weighted_micro: int
    temp_weighted_micro: int
    moisture_weighted_micro: int
    target_delta_weighted_micro: int
    acidity_sq_micro: int
    state_digest: str


@dataclass(frozen=True)
class RowReductionSnapshot:
    epoch_fence: int
    global_state: CellarAccumulatorState
    row_states: Mapping[str, CellarAccumulatorState]
    mean_acidity: float
    mean_ester_ratio: float
    mean_mash_temp: float
    mean_moisture_pct: float
    mean_target_delta: float
    weighted_acidity_second_moment: float
    included_keys: Tuple[Tuple[str, str, int, int], ...]
