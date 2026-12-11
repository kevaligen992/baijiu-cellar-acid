from __future__ import annotations

import hashlib
import math
from dataclasses import replace
from decimal import Decimal, ROUND_HALF_EVEN
from typing import Mapping, Sequence, Tuple

from baijiu_cellar_acid.cellar_row_reduce.contracts import MICRO_SCALE
from baijiu_cellar_acid.ester_acid_align.contracts import AlignedPitFeature

from .contracts import AcidityModelWeights, GradientAccumBuffer, KojiOptimizerConfig, OptimizerStepReceipt

_SCALE_DEC = Decimal(MICRO_SCALE)


class KojiParamAccumService:
    """Micro-batch invariant gradient accumulator with L2 clipping, cellar-age decay, and revision fencing."""

    def __init__(self, config: KojiOptimizerConfig | None = None) -> None:
        self.config = config or KojiOptimizerConfig()

    @staticmethod
    def _to_micro(value: Decimal) -> int:
        return int((value * _SCALE_DEC).quantize(Decimal("1"), rounding=ROUND_HALF_EVEN))

    @staticmethod
    def initial_weights(revision_id: int = 1, epoch_fence: int = 0) -> AcidityModelWeights:
        return AcidityModelWeights(revision_id, epoch_fence, 0, 0.18, -0.12, 0.07, 0.04, 0.01)

    @staticmethod
    def empty_buffer(weights: AcidityModelWeights) -> GradientAccumBuffer:
        return GradientAccumBuffer(weights.revision_id, weights.epoch_fence, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)

    @staticmethod
    def weight_digest(weights: AcidityModelWeights) -> str:
        payload = (
            f"rev={weights.revision_id}|ep={weights.epoch_fence}|step={weights.step_index}|"
            f"{weights.w_acidity:.12f}|{weights.w_ester:.12f}|"
            f"{weights.w_temp:.12f}|{weights.w_moisture:.12f}|{weights.bias:.12f}"
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    def predict(self, weights: AcidityModelWeights, feature: AlignedPitFeature) -> float:
        return (
            weights.w_acidity * feature.z_acidity + weights.w_ester * feature.z_ester_ratio
            + weights.w_temp * feature.z_mash_temp + weights.w_moisture * feature.z_moisture + weights.bias
        )

    def accumulate_micro_batch(
        self, buffer: GradientAccumBuffer, weights: AcidityModelWeights,
        features: Sequence[AlignedPitFeature],
        attenuation_by_key: Mapping[Tuple[str, str, int, int], float] | None = None,
        micro_revision_id: int | None = None, micro_epoch_fence: int | None = None,
    ) -> GradientAccumBuffer:
        rev = weights.revision_id if micro_revision_id is None else micro_revision_id
        ep = weights.epoch_fence if micro_epoch_fence is None else micro_epoch_fence
        if rev != buffer.revision_id or rev != weights.revision_id:
            raise ValueError(f"Stale revision fenced out: micro_revision={rev}, active_revision={weights.revision_id}")
        if ep != buffer.epoch_fence or ep != weights.epoch_fence:
            raise ValueError(f"Stale epoch fenced out: micro_epoch={ep}, active_epoch={weights.epoch_fence}")

        w_a, w_e = Decimal(str(weights.w_acidity)), Decimal(str(weights.w_ester))
        w_t, w_m, b = Decimal(str(weights.w_temp)), Decimal(str(weights.w_moisture)), Decimal(str(weights.bias))
        add_samples = add_weight = add_age = add_ga = add_ge = add_gt = add_gm = add_gb = add_loss = 0

        for feat in features:
            if not feat.is_effective or feat.effective_weight <= 0.0:
                continue
            key = (feat.cellar_row_id, feat.pit_code, feat.ferment_day, feat.sample_seq)
            att = 1.0 if attenuation_by_key is None else float(attenuation_by_key.get(key, 1.0))
            if att <= 0.0:
                continue
            weight = Decimal(str(feat.effective_weight)) * Decimal(str(att))
            za, ze = Decimal(str(feat.z_acidity)), Decimal(str(feat.z_ester_ratio))
            zt, zm = Decimal(str(feat.z_mash_temp)), Decimal(str(feat.z_moisture))
            err = (w_a * za + w_e * ze + w_t * zt + w_m * zm + b) - Decimal(str(feat.target_acid_delta))

            add_samples += 1
            add_weight += self._to_micro(weight)
            add_age += self._to_micro(weight * Decimal(feat.cellar_age_years))
            add_ga += self._to_micro(weight * err * za)
            add_ge += self._to_micro(weight * err * ze)
            add_gt += self._to_micro(weight * err * zt)
            add_gm += self._to_micro(weight * err * zm)
            add_gb += self._to_micro(weight * err)
            add_loss += self._to_micro(weight * Decimal("0.5") * err * err)

        return GradientAccumBuffer(
            buffer.revision_id, buffer.epoch_fence, buffer.micro_batch_count + 1,
            buffer.sample_count + add_samples, buffer.weight_micro + add_weight,
            buffer.age_weighted_micro + add_age, buffer.grad_w_acidity_micro + add_ga,
            buffer.grad_w_ester_micro + add_ge, buffer.grad_w_temp_micro + add_gt,
            buffer.grad_w_moisture_micro + add_gm, buffer.grad_bias_micro + add_gb,
            buffer.loss_weighted_micro + add_loss,
        )

    def merge_buffers(self, buffers: Sequence[GradientAccumBuffer]) -> GradientAccumBuffer:
        if not buffers:
            raise ValueError("Cannot merge empty sequence of gradient buffers")
        ref = buffers[0]
        for buf in buffers[1:]:
            if buf.revision_id != ref.revision_id or buf.epoch_fence != ref.epoch_fence:
                raise ValueError(f"Buffer fence mismatch: ({buf.revision_id}, {buf.epoch_fence}) vs ({ref.revision_id}, {ref.epoch_fence})")
        return GradientAccumBuffer(
            ref.revision_id, ref.epoch_fence,
            sum(b.micro_batch_count for b in buffers), sum(b.sample_count for b in buffers),
            sum(b.weight_micro for b in buffers), sum(b.age_weighted_micro for b in buffers),
            sum(b.grad_w_acidity_micro for b in buffers), sum(b.grad_w_ester_micro for b in buffers),
            sum(b.grad_w_temp_micro for b in buffers), sum(b.grad_w_moisture_micro for b in buffers),
            sum(b.grad_bias_micro for b in buffers), sum(b.loss_weighted_micro for b in buffers),
        )

    def finalize_step(self, weights: AcidityModelWeights, buffer: GradientAccumBuffer) -> OptimizerStepReceipt:
        if buffer.revision_id != weights.revision_id or buffer.epoch_fence != weights.epoch_fence:
            raise ValueError(f"Cannot finalize fenced mismatch: buffer=({buffer.revision_id},{buffer.epoch_fence}) vs weights=({weights.revision_id},{weights.epoch_fence})")
        if buffer.weight_micro <= 0 or buffer.sample_count == 0:
            next_w = replace(weights, revision_id=weights.revision_id + 1)
            return OptimizerStepReceipt(next_w, 0.0, 0.0, False, 0.0, 0.0, 0.0, 0, buffer.micro_batch_count, self.weight_digest(next_w))

        w_dec, l2 = Decimal(buffer.weight_micro), self.config.l2_penalty
        ga = float(Decimal(buffer.grad_w_acidity_micro) / w_dec) + l2 * weights.w_acidity
        ge = float(Decimal(buffer.grad_w_ester_micro) / w_dec) + l2 * weights.w_ester
        gt = float(Decimal(buffer.grad_w_temp_micro) / w_dec) + l2 * weights.w_temp
        gm = float(Decimal(buffer.grad_w_moisture_micro) / w_dec) + l2 * weights.w_moisture
        gb = float(Decimal(buffer.grad_bias_micro) / w_dec)

        raw_norm = math.sqrt(ga * ga + ge * ge + gt * gt + gm * gm + gb * gb)
        max_norm = self.config.max_grad_norm
        was_clipped = raw_norm > max_norm and raw_norm > 0.0
        if was_clipped:
            scale = max_norm / raw_norm
            ga, ge, gt, gm, gb = ga * scale, ge * scale, gt * scale, gm * scale, gb * scale
            clipped_norm = max_norm
        else:
            clipped_norm = raw_norm

        mean_age = float(Decimal(buffer.age_weighted_micro) / w_dec)
        effective_lr = (
            self.config.base_lr
            / (1.0 + self.config.cellar_age_decay * max(0.0, mean_age))
            / (1.0 + self.config.step_decay * weights.step_index)
        )
        mean_loss = float(Decimal(buffer.loss_weighted_micro) / w_dec)
        updated = AcidityModelWeights(
            weights.revision_id + 1, weights.epoch_fence, weights.step_index + 1,
            weights.w_acidity - effective_lr * ga, weights.w_ester - effective_lr * ge,
            weights.w_temp - effective_lr * gt, weights.w_moisture - effective_lr * gm,
            weights.bias - effective_lr * gb,
        )
        return OptimizerStepReceipt(
            updated, raw_norm, clipped_norm, was_clipped, effective_lr, mean_loss,
            mean_age, buffer.sample_count, buffer.micro_batch_count, self.weight_digest(updated),
        )

    def refence_after_rollback(self, restored_weights: AcidityModelWeights, new_epoch_fence: int) -> AcidityModelWeights:
        if new_epoch_fence <= restored_weights.epoch_fence:
            raise ValueError(f"Rollback fence must advance strictly: {new_epoch_fence} <= {restored_weights.epoch_fence}")
        return replace(restored_weights, revision_id=restored_weights.revision_id + 1, epoch_fence=new_epoch_fence)
