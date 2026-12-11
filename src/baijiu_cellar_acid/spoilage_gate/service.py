from __future__ import annotations

import math
from typing import Dict, List, Sequence, Tuple

from baijiu_cellar_acid.ester_acid_align.contracts import AlignedPitFeature
from baijiu_cellar_acid.pit_mash_ingest.contracts import MaskedPitRecord

from .contracts import (
    PitSpoilageDecision,
    SpoilageGateReport,
    SpoilagePolicy,
)


class SpoilageGateService:
    """Attenuates and quarantines acetic-spoilage outlier pits with overflow-safe risk scaling."""

    def __init__(self, active_policy: SpoilagePolicy | None = None) -> None:
        self._active_policy = active_policy or SpoilagePolicy()

    @property
    def active_policy(self) -> SpoilagePolicy:
        return self._active_policy

    def upgrade_policy(self, new_policy: SpoilagePolicy) -> SpoilagePolicy:
        if new_policy.policy_revision < self._active_policy.policy_revision:
            raise ValueError(
                f"Cannot downgrade spoilage policy revision: "
                f"{new_policy.policy_revision} < {self._active_policy.policy_revision}"
            )
        if new_policy.epoch_fence < self._active_policy.epoch_fence:
            raise ValueError(
                f"Cannot regress spoilage epoch fence: "
                f"{new_policy.epoch_fence} < {self._active_policy.epoch_fence}"
            )
        self._active_policy = new_policy
        return self._active_policy

    def enforce_policy_fence(self, policy: SpoilagePolicy) -> None:
        if policy.policy_revision < self._active_policy.policy_revision:
            raise ValueError(
                f"Stale spoilage policy rejected: rev={policy.policy_revision} "
                f"< active_rev={self._active_policy.policy_revision}"
            )
        if policy.epoch_fence < self._active_policy.epoch_fence:
            raise ValueError(
                f"Stale spoilage epoch rejected: epoch={policy.epoch_fence} "
                f"< active_epoch={self._active_policy.epoch_fence}"
            )

    @staticmethod
    def _median(values: Sequence[float]) -> float:
        if not values:
            return 0.0
        ordered = sorted(values)
        n = len(ordered)
        mid = n // 2
        if n % 2 == 1:
            return ordered[mid]
        return 0.5 * (ordered[mid - 1] + ordered[mid])

    def robust_location_scale(self, values: Sequence[float]) -> Tuple[float, float]:
        if not values:
            return 0.0, 0.0
        med = self._median(values)
        abs_devs = [abs(v - med) for v in values]
        mad = self._median(abs_devs)
        return med, mad

    def normalize_extreme_risk_scores(
        self,
        logits: Sequence[float],
        temperature: float = 1.0,
    ) -> Tuple[float, ...]:
        """Normalizes arbitrary-magnitude risk logits into a finite probability simplex."""
        if not logits:
            return ()
        temp = max(1e-6, float(temperature))
        scaled = [
            0.0 if not math.isfinite(val) else float(val) / temp
            for val in logits
        ]
        peak = max(scaled)
        shifted = [val - peak for val in scaled]

        # Compute log-normalizer via shifted exponents; values below -745 contribute 0.0 safely.
        exp_terms = [0.0 if diff < -745.0 else math.exp(diff) for diff in shifted]
        denom = sum(exp_terms)
        if denom <= 0.0 or not math.isfinite(denom):
            uniform = 1.0 / len(scaled)
            return tuple(uniform for _ in scaled)
        log_denom = peak + math.log(denom)

        probs: List[float] = []
        for val in scaled:
            log_p = val - log_denom
            probs.append(0.0 if log_p < -745.0 else math.exp(log_p))

        total_p = sum(probs)
        if total_p <= 0.0 or not math.isfinite(total_p):
            uniform = 1.0 / len(scaled)
            return tuple(uniform for _ in scaled)
        return tuple(p / total_p for p in probs)

    def _compute_risk_logit(
        self,
        rec: MaskedPitRecord,
        robust_sigma: float,
        feature: AlignedPitFeature | None,
        policy: SpoilagePolicy,
    ) -> float:
        r = rec.reading
        acidity_excess = max(0.0, r.titratable_acidity - policy.quarantine_acidity_cap)
        ester_deficit = max(0.0, policy.min_ester_ratio - r.ester_ratio)
        temp_excess = max(0.0, r.mash_core_temp - policy.max_mash_temp)
        z_term = 0.0 if feature is None else max(0.0, feature.z_acidity)
        return (
            1.2 * robust_sigma
            + 3.5 * acidity_excess
            + 8.0 * ester_deficit
            + 0.45 * temp_excess
            + 0.35 * z_term
        )

    def evaluate_batch(
        self,
        records: Sequence[MaskedPitRecord],
        features: Sequence[AlignedPitFeature] = (),
        policy: SpoilagePolicy | None = None,
    ) -> SpoilageGateReport:
        active_pol = policy or self._active_policy
        self.enforce_policy_fence(active_pol)

        ordered_records = sorted(records, key=lambda rec: rec.canonical_key)
        feature_map: Dict[Tuple[str, str, int, int], AlignedPitFeature] = {
            (f.cellar_row_id, f.pit_code, f.ferment_day, f.sample_seq): f
            for f in features
        }
        active_records = [rec for rec in ordered_records if rec.is_effective and rec.effective_weight > 0.0]

        if not active_records:
            return SpoilageGateReport(
                policy_revision=active_pol.policy_revision,
                epoch_fence=active_pol.epoch_fence,
                active_evaluated=0,
                attenuated_count=0,
                quarantined_count=0,
                median_acidity=0.0,
                mad_acidity=0.0,
                decisions=(),
                attenuation_map={},
                quarantined_keys=(),
            )

        acid_values = [rec.reading.titratable_acidity for rec in active_records]
        med_acid, mad_acid = self.robust_location_scale(acid_values)
        robust_scale = max(1e-6, 1.4826 * mad_acid)

        raw_logits: List[float] = []
        sigmas: List[float] = []
        for rec in active_records:
            sigma = abs(rec.reading.titratable_acidity - med_acid) / robust_scale if mad_acid > 1e-12 else 0.0
            sigmas.append(sigma)
            raw_logits.append(
                self._compute_risk_logit(
                    rec=rec,
                    robust_sigma=sigma,
                    feature=feature_map.get(rec.canonical_key),
                    policy=active_pol,
                )
            )

        probs = self.normalize_extreme_risk_scores(raw_logits, temperature=active_pol.temperature_scale)

        decisions: List[PitSpoilageDecision] = []
        attenuation_map: Dict[Tuple[str, str, int, int], float] = {}
        quarantined_keys: List[Tuple[str, str, int, int]] = []
        attenuated_count = 0
        quarantined_count = 0

        for rec, sigma, logit, prob in zip(active_records, sigmas, raw_logits, probs):
            r = rec.reading
            hard_quarantine_reasons: List[str] = []
            if r.titratable_acidity > active_pol.quarantine_acidity_cap:
                hard_quarantine_reasons.append("over_acid_cap")
            if r.ester_ratio < active_pol.min_ester_ratio:
                hard_quarantine_reasons.append("ester_collapse")
            if r.mash_core_temp > active_pol.max_mash_temp:
                hard_quarantine_reasons.append("mash_overheat")
            if sigma >= active_pol.quarantine_mad_sigma and r.titratable_acidity > med_acid:
                hard_quarantine_reasons.append("extreme_acid_outlier")

            if hard_quarantine_reasons:
                att_weight = 0.0
                quarantined = True
                label = "quarantined"
                reason = ",".join(hard_quarantine_reasons)
                quarantined_count += 1
                quarantined_keys.append(rec.canonical_key)
            elif sigma >= active_pol.attenuate_mad_sigma and r.titratable_acidity > med_acid:
                span = max(1e-6, active_pol.quarantine_mad_sigma - active_pol.attenuate_mad_sigma)
                frac = min(1.0, (sigma - active_pol.attenuate_mad_sigma) / span)
                att_weight = max(active_pol.min_attenuation, 1.0 - frac * (1.0 - active_pol.min_attenuation))
                quarantined = False
                label = "attenuated"
                reason = "elevated_acetic_drift"
                attenuated_count += 1
            else:
                att_weight = 1.0
                quarantined = False
                label = "normal"
                reason = "within_ferment_band"

            attenuation_map[rec.canonical_key] = att_weight
            decisions.append(
                PitSpoilageDecision(
                    cellar_row_id=r.cellar_row_id,
                    pit_code=r.pit_code,
                    ferment_day=r.ferment_day,
                    sample_seq=r.sample_seq,
                    risk_logit=logit,
                    normalized_risk_prob=prob,
                    robust_sigma=sigma,
                    attenuation_weight=att_weight,
                    quarantined=quarantined,
                    decision_label=label,
                    reason=reason,
                )
            )

        return SpoilageGateReport(
            policy_revision=active_pol.policy_revision,
            epoch_fence=active_pol.epoch_fence,
            active_evaluated=len(active_records),
            attenuated_count=attenuated_count,
            quarantined_count=quarantined_count,
            median_acidity=med_acid,
            mad_acidity=mad_acid,
            decisions=tuple(decisions),
            attenuation_map=attenuation_map,
            quarantined_keys=tuple(quarantined_keys),
        )
