from __future__ import annotations

from dataclasses import dataclass
from typing import Tuple


@dataclass(frozen=True)
class KojiOptimizerConfig:
    base_lr: float = 0.05
    max_grad_norm: float = 1.5
    l2_penalty: float = 1e-4
    cellar_age_decay: float = 0.008
    step_decay: float = 0.02


@dataclass(frozen=True)
class AcidityModelWeights:
    revision_id: int
    epoch_fence: int
    step_index: int
    w_acidity: float
    w_ester: float
    w_temp: float
    w_moisture: float
    bias: float

    def vector(self) -> Tuple[float, float, float, float, float]:
        return (
            self.w_acidity,
            self.w_ester,
            self.w_temp,
            self.w_moisture,
            self.bias,
        )

    def to_dict(self) -> dict:
        return {
            "revision_id": self.revision_id,
            "epoch_fence": self.epoch_fence,
            "step_index": self.step_index,
            "w_acidity": self.w_acidity,
            "w_ester": self.w_ester,
            "w_temp": self.w_temp,
            "w_moisture": self.w_moisture,
            "bias": self.bias,
        }


@dataclass(frozen=True)
class GradientAccumBuffer:
    revision_id: int
    epoch_fence: int
    micro_batch_count: int
    sample_count: int
    weight_micro: int
    age_weighted_micro: int
    grad_w_acidity_micro: int
    grad_w_ester_micro: int
    grad_w_temp_micro: int
    grad_w_moisture_micro: int
    grad_bias_micro: int
    loss_weighted_micro: int


@dataclass(frozen=True)
class OptimizerStepReceipt:
    weights: AcidityModelWeights
    raw_grad_norm: float
    clipped_grad_norm: float
    was_clipped: bool
    effective_lr: float
    mean_loss: float
    mean_cellar_age: float
    sample_count: int
    micro_batch_count: int
    weight_digest: str
