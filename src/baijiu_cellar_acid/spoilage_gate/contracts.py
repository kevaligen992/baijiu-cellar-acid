from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping, Tuple


@dataclass(frozen=True)
class SpoilagePolicy:
    policy_revision: int = 1
    epoch_fence: int = 0
    attenuate_mad_sigma: float = 3.0
    quarantine_mad_sigma: float = 6.0
    quarantine_acidity_cap: float = 8.5
    min_ester_ratio: float = 0.05
    max_mash_temp: float = 45.0
    min_attenuation: float = 0.15
    temperature_scale: float = 1.0


@dataclass(frozen=True)
class PitSpoilageDecision:
    cellar_row_id: str
    pit_code: str
    ferment_day: int
    sample_seq: int
    risk_logit: float
    normalized_risk_prob: float
    robust_sigma: float
    attenuation_weight: float
    quarantined: bool
    decision_label: str
    reason: str

    @property
    def canonical_key(self) -> Tuple[str, str, int, int]:
        return (
            self.cellar_row_id,
            self.pit_code,
            self.ferment_day,
            self.sample_seq,
        )


@dataclass(frozen=True)
class SpoilageGateReport:
    policy_revision: int
    epoch_fence: int
    active_evaluated: int
    attenuated_count: int
    quarantined_count: int
    median_acidity: float
    mad_acidity: float
    decisions: Tuple[PitSpoilageDecision, ...]
    attenuation_map: Mapping[Tuple[str, str, int, int], float]
    quarantined_keys: Tuple[Tuple[str, str, int, int], ...]
