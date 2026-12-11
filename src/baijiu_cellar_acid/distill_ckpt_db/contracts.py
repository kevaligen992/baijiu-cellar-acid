from __future__ import annotations

from dataclasses import dataclass, field
from typing import Mapping, Tuple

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
    # Deterministic replay inputs. Optional so legacy callers and old ledgers keep working;
    # when supplied the ledger can reconstruct an "as if never sampled" formal correction.
    pit_readings: Tuple[Mapping[str, object], ...] = ()
    cutoff_day: int | None = None
    micro_batch_size: int | None = None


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
    # Formal-correction extensions. ``corrected_weights`` is None on the legacy
    # subtractive path where only the accumulator can be repaired.
    corrected_weights: AcidityModelWeights | None = None
    corrected_weight_digest: str | None = None
    correction_mode: str = "legacy_subtraction"
    idempotent_replay: bool = False
    retract_batch_key: str = ""


@dataclass(frozen=True)
class RollbackIsolationReceipt:
    target_epoch_id: int
    rolled_back_epoch_ids: Tuple[int, ...]
    new_epoch_fence: int
    new_policy_revision: int
    restored_accumulator: CellarAccumulatorState
    restored_weights: AcidityModelWeights


@dataclass(frozen=True)
class ReplayEpochInput:
    """Everything required to deterministically re-run one originally committed batch."""

    epoch_id: int
    epoch_fence: int
    policy_revision: int
    cutoff_day: int
    micro_batch_size: int
    pit_readings: Tuple[Mapping[str, object], ...]


@dataclass(frozen=True)
class RetractionPlan:
    """Pre-computed, transaction-free plan for a formal retraction correction."""

    pit_key: Tuple[str, str, int, int]
    source_commit_id: int
    source_epoch_id: int
    already_retracted: bool
    prior_correction_epoch_id: int | None
    # Head ledger state observed while planning; used for optimistic validation at commit time.
    expected_head_epoch_id: int
    head_epoch_fence: int
    head_policy_revision: int
    # Committed epoch ids that must be replayed from the source epoch up to the head.
    # When ``replay_available`` is False the caller must fall back to legacy subtraction.
    replay_epoch_ids: Tuple[int, ...] = ()
    replay_available: bool = True
    excluded_retracted_keys: Tuple[Tuple[str, str, int, int], ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class RetractionCorrectionRequest:
    """Recomputed correction payload committed atomically as a new checkpoint epoch."""

    retract_batch_key: str
    plan: RetractionPlan
    corrected_accumulator: CellarAccumulatorState
    corrected_weights: AcidityModelWeights
    rebuilt_spoilage_decisions: Mapping[int, Tuple[PitSpoilageDecision, ...]]
    expected_head_epoch_id: int
    expected_epoch_fence: int
