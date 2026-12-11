from __future__ import annotations

import math
from decimal import Decimal, getcontext
from typing import Dict, Iterable, List, Mapping, Sequence, Tuple

from baijiu_cellar_acid.pit_mash_ingest.contracts import MaskedPitRecord

from .contracts import (
    AlignedChannelStats,
    AlignedPitFeature,
    AlignmentBatchResult,
    AlignmentConfig,
    ShiftedMomentState,
)

CHANNELS = ("titratable_acidity", "ester_ratio", "mash_core_temp", "moisture_pct")


class EsterAcidAlignService:
    """Computes shift-invariant centered moments and bounded confidence alignment for mud-pit telemetry."""

    def __init__(self, config: AlignmentConfig | None = None) -> None:
        self.config = config or AlignmentConfig()

    @staticmethod
    def _extract_channel(record: MaskedPitRecord, channel: str) -> float:
        return float(getattr(record.reading, channel))

    @staticmethod
    def empty_state(channel: str) -> ShiftedMomentState:
        return ShiftedMomentState(channel, 0, 0.0, 0.0, 0.0, 0.0)

    def compute_channel_moments(self, records: Sequence[MaskedPitRecord], channel: str) -> ShiftedMomentState:
        active = [rec for rec in records if rec.is_effective and rec.effective_weight > 0.0]
        if not active:
            return self.empty_state(channel)

        active_sorted = sorted(active, key=lambda rec: rec.canonical_key)
        anchor_dec = Decimal(str(self._extract_channel(active_sorted[0], channel)))
        getcontext().prec = 40
        weight_sum_dec = Decimal("0")
        shifted_sum_dec = Decimal("0")
        pairs: List[Tuple[Decimal, Decimal]] = []

        for rec in active_sorted:
            shifted = Decimal(str(self._extract_channel(rec, channel))) - anchor_dec
            w_dec = Decimal(str(rec.effective_weight))
            pairs.append((shifted, w_dec))
            weight_sum_dec += w_dec
            shifted_sum_dec += shifted * w_dec

        if weight_sum_dec <= Decimal("0"):
            return self.empty_state(channel)

        shifted_mean_dec = shifted_sum_dec / weight_sum_dec
        m2_dec = sum(w_dec * (shifted - shifted_mean_dec) ** 2 for shifted, w_dec in pairs)
        return ShiftedMomentState(
            channel=channel, count=len(active_sorted), weight_sum=float(weight_sum_dec),
            anchor=float(anchor_dec), shifted_mean=float(shifted_mean_dec), m2=max(0.0, float(m2_dec)),
        )

    def merge_moment_states(self, left: ShiftedMomentState, right: ShiftedMomentState) -> ShiftedMomentState:
        if left.channel != right.channel:
            raise ValueError(f"Cannot merge mismatched channels: {left.channel} vs {right.channel}")
        if left.count == 0 or left.weight_sum <= 0.0:
            return right
        if right.count == 0 or right.weight_sum <= 0.0:
            return left

        getcontext().prec = 40
        wa, wb = Decimal(str(left.weight_sum)), Decimal(str(right.weight_sum))
        w_total = wa + wb
        anchor = Decimal(str(min(left.anchor, right.anchor)))
        mu_a = (Decimal(str(left.anchor)) - anchor) + Decimal(str(left.shifted_mean))
        mu_b = (Decimal(str(right.anchor)) - anchor) + Decimal(str(right.shifted_mean))
        delta = mu_b - mu_a
        mu_ab = (wa * mu_a + wb * mu_b) / w_total
        m2_ab = Decimal(str(left.m2)) + Decimal(str(right.m2)) + (delta * delta) * (wa * wb) / w_total
        return ShiftedMomentState(
            left.channel, left.count + right.count, float(w_total),
            float(anchor), float(mu_ab), max(0.0, float(m2_ab)),
        )

    def finalize_channel_stats(self, state: ShiftedMomentState) -> AlignedChannelStats:
        if state.count == 0 or state.weight_sum <= 0.0:
            return AlignedChannelStats(state.channel, 0, 0.0, 0.0, 0.0, 0.0, "empty_bucket")
        var = state.variance(ddof=self.config.ddof)
        if not math.isfinite(var) or var <= self.config.variance_floor:
            return AlignedChannelStats(state.channel, state.count, state.weight_sum, state.mean, 0.0, 0.0, "zero_variance")
        return AlignedChannelStats(state.channel, state.count, state.weight_sum, state.mean, var, math.sqrt(var), "ok")

    def stable_surge_confidence(self, raw_logit: float) -> float:
        """Bounded sigmoid confidence in [0.0, 1.0] safe for extreme acid-surge magnitudes."""
        if not math.isfinite(raw_logit):
            return 0.5
        scaled = raw_logit * self.config.acid_surge_scale
        if scaled >= 0.0:
            return 1.0 if scaled > 700.0 else 1.0 / (1.0 + math.exp(-scaled))
        return 0.0 if scaled < -700.0 else math.exp(scaled) / (1.0 + math.exp(scaled))

    def _standardize_value(
        self, value: float, stats: AlignedChannelStats, moment_state: ShiftedMomentState | None = None,
    ) -> float:
        if stats.status != "ok" or stats.std <= 0.0:
            return 0.0
        centered = ((value - moment_state.anchor) - moment_state.shifted_mean) if (moment_state and moment_state.count > 0) else (value - stats.mean)
        raw_z = centered / stats.std
        if not math.isfinite(raw_z):
            return 0.0
        limit = self.config.z_clip_limit
        return max(-limit, min(limit, raw_z))

    def align_records(
        self, records: Sequence[MaskedPitRecord],
        external_stats: Mapping[str, AlignedChannelStats] | None = None,
    ) -> AlignmentBatchResult:
        moment_states: Dict[str, ShiftedMomentState] = {}
        channel_stats: Dict[str, AlignedChannelStats] = {}
        for ch in CHANNELS:
            state = self.compute_channel_moments(records, ch)
            moment_states[ch] = state
            channel_stats[ch] = external_stats[ch] if (external_stats and ch in external_stats) else self.finalize_channel_stats(state)

        features: List[AlignedPitFeature] = []
        active_count = 0
        use_local = external_stats is None

        for rec in sorted(records, key=lambda item: item.canonical_key):
            r = rec.reading
            if not rec.is_effective or rec.effective_weight <= 0.0:
                features.append(
                    AlignedPitFeature(r.cellar_row_id, r.pit_code, r.ferment_day, r.sample_seq, 0.0, False, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, r.cellar_age_years)
                )
                continue
            active_count += 1
            z_acid = self._standardize_value(r.titratable_acidity, channel_stats["titratable_acidity"], moment_states["titratable_acidity"] if use_local else None)
            z_ester = self._standardize_value(r.ester_ratio, channel_stats["ester_ratio"], moment_states["ester_ratio"] if use_local else None)
            z_temp = self._standardize_value(r.mash_core_temp, channel_stats["mash_core_temp"], moment_states["mash_core_temp"] if use_local else None)
            z_moist = self._standardize_value(r.moisture_pct, channel_stats["moisture_pct"], moment_states["moisture_pct"] if use_local else None)
            conf = self.stable_surge_confidence(0.65 * z_acid - 0.35 * z_ester + 0.25 * z_temp)
            features.append(
                AlignedPitFeature(
                    r.cellar_row_id, r.pit_code, r.ferment_day, r.sample_seq, rec.effective_weight, True,
                    z_acid, z_ester, z_temp, z_moist, conf, r.target_acid_delta, r.cellar_age_years,
                )
            )

        bucket_status = (
            "empty_bucket" if active_count == 0
            else ("partial_zero_variance" if any(st.status == "zero_variance" for st in channel_stats.values()) else "ok")
        )
        return AlignmentBatchResult(channel_stats, moment_states, tuple(features), active_count, bucket_status)

    def combine_shard_moments(
        self, shard_results: Iterable[Mapping[str, ShiftedMomentState]],
    ) -> Dict[str, AlignedChannelStats]:
        merged: Dict[str, ShiftedMomentState] = {ch: self.empty_state(ch) for ch in CHANNELS}
        for shard in shard_results:
            for ch in CHANNELS:
                if ch in shard:
                    merged[ch] = self.merge_moment_states(merged[ch], shard[ch])
        return {ch: self.finalize_channel_stats(state) for ch, state in merged.items()}
