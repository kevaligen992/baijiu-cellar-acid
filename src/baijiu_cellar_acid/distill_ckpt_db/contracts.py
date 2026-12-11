from __future__ import annotations

from dataclasses import dataclass
from typing import Tuple

from baijiu_cellar_acid.cellar_row_reduce.contracts import (
    CellarAccumulatorState,
    PitMicroDelta,
)
from baijiu_cellar_acid.koji_param_accum.contracts import AcidityModelWeights
from baijiu_cellar_acid.spoilage_gate.contracts import PitSpoilageDecision


class EpochConflictError(RuntimeError):
    """Raised when optimistic concurrency or epoch fencing detects a stale writer."""


@dataclass(frozen=True)
class CommitEpochRequest:
    batch_key: str
    expected_epoch_id: int
    expected_epoch_fence: int
    policy_revision: int
    accumulator: CellarAccumulatorState
    weights: AcidityModelWeights
    pit_deltas: Tuple[PitMicroDelta, ...]
    spoilage_decisions: Tuple[PitSpoilageDecision, ...] = ()


@dataclass(frozen=True)
class EpochCheckpointRecord:
    epoch_id: int
    epoch_fence: int
    batch_key: str
    status: str
    policy_revision: int
    accumulator: CellarAccumulatorState
    weights: AcidityModelWeights
    state_digest: str
    weight_digest: str
    idempotent_replay: bool = False


@dataclass(frozen=True)
class SpoilageHoldRecord:
    epoch_id: int
    cellar_row_id: str
    pit_code: str
    ferment_day: int
    sample_seq: int
    decision_label: str
    risk_logit: float
    normalized_risk_prob: float
    attenuation_weight: float
    reason: str
    policy_revision: int


@dataclass(frozen=True)
class RetractionReceipt:
    retracted_epoch_id: int
    new_epoch_id: int
    epoch_fence: int
    pit_key: Tuple[str, str, int, int]
    updated_accumulator: CellarAccumulatorState
    already_retracted: bool = False


@dataclass(frozen=True)
class RollbackIsolationReceipt:
    target_epoch_id: int
    rolled_back_epoch_ids: Tuple[int, ...]
    new_epoch_fence: int
    new_policy_revision: int
    restored_accumulator: CellarAccumulatorState
    restored_weights: AcidityModelWeights
