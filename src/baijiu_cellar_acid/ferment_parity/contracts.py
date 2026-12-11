from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Mapping, Tuple


@dataclass(frozen=True)
class TopologyOutcome:
    topology_name: str
    active_count: int
    mean_acidity: float
    acidity_variance: float
    state_digest: str
    weight_digest: str
    weights_vector: Tuple[float, float, float, float, float]


@dataclass(frozen=True)
class ParitySuiteReport:
    all_matched: bool
    reference_topology: str
    max_mean_abs_diff: float
    max_var_abs_diff: float
    max_weight_abs_diff: float
    digest_matches: Mapping[str, bool]
    outcomes: Tuple[TopologyOutcome, ...]

    def to_dict(self) -> dict:
        return {
            "all_matched": self.all_matched,
            "reference_topology": self.reference_topology,
            "max_mean_abs_diff": self.max_mean_abs_diff,
            "max_var_abs_diff": self.max_var_abs_diff,
            "max_weight_abs_diff": self.max_weight_abs_diff,
            "digest_matches": dict(self.digest_matches),
            "topologies": [asdict(o) for o in self.outcomes],
        }


@dataclass(frozen=True)
class MemoryScalingProbe:
    small_n: int
    large_n: int
    small_peak_kb: float
    large_peak_kb: float
    scale_factor: float
    observed_growth_ratio: float
    bytes_per_record_large: float
    is_linear_bound: bool

    def to_dict(self) -> dict:
        return {
            "small_n": self.small_n,
            "large_n": self.large_n,
            "small_peak_kb": round(self.small_peak_kb, 2),
            "large_peak_kb": round(self.large_peak_kb, 2),
            "scale_factor": round(self.scale_factor, 2),
            "observed_growth_ratio": round(self.observed_growth_ratio, 3),
            "bytes_per_record_large": round(self.bytes_per_record_large, 2),
            "is_linear_bound": self.is_linear_bound,
        }


@dataclass(frozen=True)
class FaultReplayReport:
    parity: ParitySuiteReport
    stale_revision_blocked: bool
    stale_policy_blocked: bool
    optimistic_conflict_blocked: bool
    idempotent_replay_verified: bool
    late_retraction_exact: bool
    rollback_isolation_verified: bool
    all_faults_contained: bool

    def to_dict(self) -> dict:
        return {
            "all_faults_contained": self.all_faults_contained,
            "parity": self.parity.to_dict(),
            "fault_checks": {
                "stale_revision_blocked": self.stale_revision_blocked,
                "stale_policy_blocked": self.stale_policy_blocked,
                "optimistic_conflict_blocked": self.optimistic_conflict_blocked,
                "idempotent_replay_verified": self.idempotent_replay_verified,
                "late_retraction_exact": self.late_retraction_exact,
                "rollback_isolation_verified": self.rollback_isolation_verified,
            },
        }
