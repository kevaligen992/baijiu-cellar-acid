from __future__ import annotations

import hashlib
import math
from typing import Dict, Iterable, List, Mapping, Sequence, Tuple, Union

from .contracts import (
    INACTIVE_PIT_STATUSES,
    IngestPolicy,
    IngestSummary,
    MaskedPitRecord,
    PitReading,
    PitSliceBatch,
)


class PitMashIngestService:
    """Ingests baijiu mud-pit telemetry with causal cutoff and zero-contribution masking."""

    REQUIRED_FIELDS = (
        "cellar_row_id", "pit_code", "ferment_day", "sample_seq",
        "titratable_acidity", "ester_ratio", "mash_core_temp", "moisture_pct",
    )

    def parse_reading(self, raw: Union[PitReading, Mapping[str, object]]) -> PitReading:
        if isinstance(raw, PitReading):
            return raw
        if not isinstance(raw, Mapping):
            raise TypeError(f"Expected PitReading or mapping, got {type(raw).__name__}")
        missing = [k for k in self.REQUIRED_FIELDS if k not in raw]
        if missing:
            raise ValueError(f"Missing required pit telemetry fields: {', '.join(missing)}")
        return PitReading(
            cellar_row_id=str(raw["cellar_row_id"]).strip(),
            pit_code=str(raw["pit_code"]).strip(),
            ferment_day=int(raw["ferment_day"]),
            sample_seq=int(raw["sample_seq"]),
            titratable_acidity=float(raw["titratable_acidity"]),
            ester_ratio=float(raw["ester_ratio"]),
            mash_core_temp=float(raw["mash_core_temp"]),
            moisture_pct=float(raw["moisture_pct"]),
            cellar_age_years=int(raw.get("cellar_age_years", 20)),
            sample_weight=float(raw.get("sample_weight", 1.0)),
            pit_status=str(raw.get("pit_status", "active")).strip().lower(),
            is_padding=bool(raw.get("is_padding", False)),
            target_acid_delta=float(raw.get("target_acid_delta", 0.0)),
        )

    @staticmethod
    def _is_sentinel_or_non_finite(value: float, policy: IngestPolicy) -> bool:
        return (not math.isfinite(value)) or abs(value - policy.sentinel_value) <= policy.sentinel_tolerance

    def evaluate_mask(self, reading: PitReading, policy: IngestPolicy) -> MaskedPitRecord:
        if reading.is_padding:
            return MaskedPitRecord(reading, 0.0, False, "padding_slot")
        if reading.pit_status in INACTIVE_PIT_STATUSES:
            return MaskedPitRecord(reading, 0.0, False, f"inactive_status:{reading.pit_status}")
        if reading.ferment_day > policy.cutoff_day:
            return MaskedPitRecord(reading, 0.0, False, "future_ferment_day")
        if reading.ferment_day < policy.min_ferment_day:
            return MaskedPitRecord(reading, 0.0, False, "pre_ferment_day")
        metrics = (
            reading.titratable_acidity, reading.ester_ratio, reading.mash_core_temp,
            reading.moisture_pct, reading.sample_weight, reading.target_acid_delta,
        )
        if any(self._is_sentinel_or_non_finite(m, policy) for m in metrics):
            return MaskedPitRecord(reading, 0.0, False, "sentinel_or_non_finite")
        if reading.sample_weight <= 0.0:
            return MaskedPitRecord(reading, 0.0, False, "non_positive_weight")
        if not policy.allow_negative_acidity and reading.titratable_acidity < 0.0:
            return MaskedPitRecord(reading, 0.0, False, "negative_acidity")
        return MaskedPitRecord(reading, float(reading.sample_weight), True, "")

    def ingest(
        self, raw_readings: Iterable[Union[PitReading, Mapping[str, object]]],
        policy: IngestPolicy, slice_id: str = "cellar-slice-0",
    ) -> PitSliceBatch:
        parsed = [self.parse_reading(item) for item in raw_readings]
        evaluated: List[MaskedPitRecord] = []
        active_count = masked_count = future_rejected_count = 0
        row_counts: Dict[str, int] = {}

        for reading in parsed:
            masked = self.evaluate_mask(reading, policy)
            if masked.mask_reason == "future_ferment_day":
                future_rejected_count += 1
                if not policy.drop_future_silently:
                    evaluated.append(masked)
                continue
            if masked.is_effective:
                active_count += 1
                row_counts[reading.cellar_row_id] = row_counts.get(reading.cellar_row_id, 0) + 1
            else:
                masked_count += 1
            evaluated.append(masked)

        ordered = tuple(sorted(evaluated, key=lambda rec: rec.canonical_key))
        summary = IngestSummary(
            len(parsed), active_count, masked_count, future_rejected_count,
            policy.cutoff_day, dict(sorted(row_counts.items())),
        )
        return PitSliceBatch(slice_id, policy.cutoff_day, ordered, summary)

    def slice_micro_batches(self, batch: PitSliceBatch, micro_batch_size: int) -> Tuple[PitSliceBatch, ...]:
        if micro_batch_size <= 0:
            raise ValueError("micro_batch_size must be a positive integer")
        if not batch.records:
            return ()
        slices: List[PitSliceBatch] = []
        for idx in range(0, len(batch.records), micro_batch_size):
            chunk = batch.records[idx : idx + micro_batch_size]
            active_chunk = [rec for rec in chunk if rec.is_effective]
            future_chunk = [rec for rec in chunk if rec.mask_reason == "future_ferment_day"]
            row_counts: Dict[str, int] = {}
            for rec in active_chunk:
                rid = rec.reading.cellar_row_id
                row_counts[rid] = row_counts.get(rid, 0) + 1
            summary = IngestSummary(
                len(chunk), len(active_chunk), len(chunk) - len(active_chunk) - len(future_chunk),
                len(future_chunk), batch.cutoff_day, dict(sorted(row_counts.items())),
            )
            slices.append(PitSliceBatch(f"{batch.slice_id}#mb{idx // micro_batch_size}", batch.cutoff_day, chunk, summary))
        return tuple(slices)

    def partition_by_cellar_row(self, batch: PitSliceBatch) -> Dict[str, PitSliceBatch]:
        grouped: Dict[str, List[MaskedPitRecord]] = {}
        for rec in batch.records:
            grouped.setdefault(rec.reading.cellar_row_id, []).append(rec)
        result: Dict[str, PitSliceBatch] = {}
        for row_id in sorted(grouped):
            chunk = tuple(sorted(grouped[row_id], key=lambda rec: rec.canonical_key))
            active = [rec for rec in chunk if rec.is_effective]
            future = [rec for rec in chunk if rec.mask_reason == "future_ferment_day"]
            summary = IngestSummary(
                len(chunk), len(active), len(chunk) - len(active) - len(future),
                len(future), batch.cutoff_day, {row_id: len(active)} if active else {},
            )
            result[row_id] = PitSliceBatch(f"{batch.slice_id}#{row_id}", batch.cutoff_day, chunk, summary)
        return result

    def build_padding_records(self, count: int, cutoff_day: int, cellar_row_id: str = "ROW-PAD") -> Tuple[PitReading, ...]:
        return tuple(
            PitReading(
                cellar_row_id=cellar_row_id, pit_code=f"PAD-{idx:04d}", ferment_day=cutoff_day,
                sample_seq=9000 + idx, titratable_acidity=1e7 + idx * 13.5, ester_ratio=999.9,
                mash_core_temp=85.0, moisture_pct=95.0, cellar_age_years=1, sample_weight=50.0,
                pit_status="idle", is_padding=True, target_acid_delta=1000.0,
            )
            for idx in range(max(0, count))
        )

    def canonical_digest(self, records: Sequence[MaskedPitRecord]) -> str:
        hasher = hashlib.sha256()
        for rec in sorted(records, key=lambda item: item.canonical_key):
            if not rec.is_effective:
                continue
            r = rec.reading
            payload = (
                f"{r.cellar_row_id}|{r.pit_code}|{r.ferment_day}|{r.sample_seq}|"
                f"{r.titratable_acidity:.9f}|{r.ester_ratio:.9f}|"
                f"{r.mash_core_temp:.9f}|{r.moisture_pct:.9f}|{rec.effective_weight:.9f}\n"
            )
            hasher.update(payload.encode("utf-8"))
        return hasher.hexdigest()
