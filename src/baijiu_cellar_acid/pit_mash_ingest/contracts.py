from __future__ import annotations

from dataclasses import dataclass, field
from typing import Mapping, Tuple

DEFAULT_SENTINEL_VALUE = -999.0
INACTIVE_PIT_STATUSES = frozenset({"idle", "maintenance", "sealed_empty", "retired"})


@dataclass(frozen=True)
class PitReading:
    cellar_row_id: str
    pit_code: str
    ferment_day: int
    sample_seq: int
    titratable_acidity: float
    ester_ratio: float
    mash_core_temp: float
    moisture_pct: float
    cellar_age_years: int = 20
    sample_weight: float = 1.0
    pit_status: str = "active"
    is_padding: bool = False
    target_acid_delta: float = 0.0

    def canonical_key(self) -> Tuple[str, str, int, int]:
        return (
            self.cellar_row_id,
            self.pit_code,
            self.ferment_day,
            self.sample_seq,
        )

    def to_dict(self) -> dict:
        return {
            "cellar_row_id": self.cellar_row_id,
            "pit_code": self.pit_code,
            "ferment_day": self.ferment_day,
            "sample_seq": self.sample_seq,
            "titratable_acidity": self.titratable_acidity,
            "ester_ratio": self.ester_ratio,
            "mash_core_temp": self.mash_core_temp,
            "moisture_pct": self.moisture_pct,
            "cellar_age_years": self.cellar_age_years,
            "sample_weight": self.sample_weight,
            "pit_status": self.pit_status,
            "is_padding": self.is_padding,
            "target_acid_delta": self.target_acid_delta,
        }


@dataclass(frozen=True)
class IngestPolicy:
    cutoff_day: int
    min_ferment_day: int = 0
    sentinel_value: float = DEFAULT_SENTINEL_VALUE
    sentinel_tolerance: float = 1e-6
    allow_negative_acidity: bool = False
    drop_future_silently: bool = False


@dataclass(frozen=True)
class MaskedPitRecord:
    reading: PitReading
    effective_weight: float
    is_effective: bool
    mask_reason: str = ""

    @property
    def canonical_key(self) -> Tuple[str, str, int, int]:
        return self.reading.canonical_key()


@dataclass(frozen=True)
class IngestSummary:
    total_input: int
    active_count: int
    masked_count: int
    future_rejected_count: int
    cutoff_day: int
    row_counts: Mapping[str, int] = field(default_factory=dict)


@dataclass(frozen=True)
class PitSliceBatch:
    slice_id: str
    cutoff_day: int
    records: Tuple[MaskedPitRecord, ...]
    summary: IngestSummary
