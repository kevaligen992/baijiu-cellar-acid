from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping, Tuple


@dataclass(frozen=True)
class AlignmentConfig:
    variance_floor: float = 1e-12
    z_clip_limit: float = 12.0
    acid_surge_scale: float = 1.5
    ddof: int = 0


@dataclass(frozen=True)
class ShiftedMomentState:
    channel: str
    count: int
    weight_sum: float
    anchor: float
    shifted_mean: float
    m2: float

    @property
    def mean(self) -> float:
        if self.count == 0 or self.weight_sum <= 0.0:
            return 0.0
        return self.anchor + self.shifted_mean

    def variance(self, ddof: int = 0) -> float:
        if self.count == 0 or self.weight_sum <= 0.0:
            return 0.0
        denom = self.weight_sum - float(ddof)
        if denom <= 0.0:
            return 0.0
        return max(0.0, self.m2 / denom)


@dataclass(frozen=True)
class AlignedChannelStats:
    channel: str
    count: int
    weight_sum: float
    mean: float
    variance: float
    std: float
    status: str


@dataclass(frozen=True)
class AlignedPitFeature:
    cellar_row_id: str
    pit_code: str
    ferment_day: int
    sample_seq: int
    effective_weight: float
    is_effective: bool
    z_acidity: float
    z_ester_ratio: float
    z_mash_temp: float
    z_moisture: float
    acid_surge_confidence: float
    target_acid_delta: float
    cellar_age_years: int


@dataclass(frozen=True)
class AlignmentBatchResult:
    channel_stats: Mapping[str, AlignedChannelStats]
    moment_states: Mapping[str, ShiftedMomentState]
    features: Tuple[AlignedPitFeature, ...]
    active_count: int
    bucket_status: str
