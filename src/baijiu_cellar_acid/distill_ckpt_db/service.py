from __future__ import annotations

import hashlib
import json
import sqlite3
import time
from dataclasses import asdict, replace
from pathlib import Path
from typing import Optional, Tuple

from baijiu_cellar_acid.cellar_row_reduce.contracts import CellarAccumulatorState, PitMicroDelta
from baijiu_cellar_acid.koji_param_accum.contracts import AcidityModelWeights

from .contracts import (
    CommitEpochRequest,
    EpochCheckpointRecord,
    EpochConflictError,
    ReplayEpochInput,
    RetractionCorrectionRequest,
    RetractionPlan,
    RetractionReceipt,
    RollbackIsolationReceipt,
    SpoilageHoldRecord,
)

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS ledger_meta (
    singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
    current_epoch_id INTEGER NOT NULL,
    current_epoch_fence INTEGER NOT NULL,
    active_policy_revision INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS distill_epochs (
    epoch_id INTEGER PRIMARY KEY AUTOINCREMENT,
    epoch_fence INTEGER NOT NULL,
    batch_key TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL,
    policy_revision INTEGER NOT NULL,
    accumulator_json TEXT NOT NULL,
    weights_json TEXT NOT NULL,
    state_digest TEXT NOT NULL,
    weight_digest TEXT NOT NULL,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS pit_commits (
    commit_id INTEGER PRIMARY KEY AUTOINCREMENT,
    epoch_id INTEGER NOT NULL REFERENCES distill_epochs(epoch_id),
    cellar_row_id TEXT NOT NULL,
    pit_code TEXT NOT NULL,
    ferment_day INTEGER NOT NULL,
    sample_seq INTEGER NOT NULL,
    delta_json TEXT NOT NULL,
    retracted INTEGER NOT NULL DEFAULT 0,
    retracted_at REAL
);
CREATE INDEX IF NOT EXISTS idx_pit_commits_key
    ON pit_commits(cellar_row_id, pit_code, ferment_day, sample_seq, retracted);
CREATE TABLE IF NOT EXISTS spoilage_holds (
    hold_id INTEGER PRIMARY KEY AUTOINCREMENT,
    epoch_id INTEGER NOT NULL REFERENCES distill_epochs(epoch_id),
    cellar_row_id TEXT NOT NULL,
    pit_code TEXT NOT NULL,
    ferment_day INTEGER NOT NULL,
    sample_seq INTEGER NOT NULL,
    decision_label TEXT NOT NULL,
    risk_logit REAL NOT NULL,
    normalized_risk_prob REAL NOT NULL,
    attenuation_weight REAL NOT NULL,
    reason TEXT NOT NULL,
    policy_revision INTEGER NOT NULL
);
"""

# Columns added by the formal-correction migration. Old file databases are upgraded in place.
_EPOCH_ADDED_COLUMNS = (
    ("cutoff_day", "INTEGER"),
    ("micro_batch_size", "INTEGER"),
    ("epoch_kind", "TEXT NOT NULL DEFAULT 'commit'"),
    ("retract_pit_key", "TEXT"),
)
_PIT_ADDED_COLUMNS = (("reading_json", "TEXT"),)


def _pit_key_json(pit_key: Tuple[str, str, int, int]) -> str:
    return json.dumps(list(pit_key), separators=(",", ":"))


class DistillCkptDbService:
    """SQLite WAL checkpoint ledger with BEGIN IMMEDIATE concurrency, dedupe, retraction, and rollback."""

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self.db_path = str(db_path)
        self._conn = sqlite3.connect(self.db_path, isolation_level=None, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA foreign_keys = ON")
        self._conn.execute("PRAGMA busy_timeout = 5000")
        if self.db_path != ":memory:":
            self._conn.execute("PRAGMA journal_mode = WAL")
            self._conn.execute("PRAGMA synchronous = NORMAL")
        self._conn.executescript(_SCHEMA_SQL)
        self._migrate_columns("distill_epochs", _EPOCH_ADDED_COLUMNS)
        self._migrate_columns("pit_commits", _PIT_ADDED_COLUMNS)
        self._conn.execute(
            "INSERT OR IGNORE INTO ledger_meta (singleton_id, current_epoch_id, current_epoch_fence, active_policy_revision) VALUES (1, 0, 0, 1)"
        )

    def _migrate_columns(self, table: str, columns: Tuple[Tuple[str, str], ...]) -> None:
        existing = {row["name"] for row in self._conn.execute(f"PRAGMA table_info({table})").fetchall()}
        for name, decl in columns:
            if name not in existing:
                self._conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {decl}")

    def close(self) -> None:
        self._conn.close()

    def journal_mode(self) -> str:
        row = self._conn.execute("PRAGMA journal_mode").fetchone()
        return str(row[0]).lower() if row else "unknown"

    def get_meta(self) -> Tuple[int, int, int]:
        row = self._conn.execute(
            "SELECT current_epoch_id, current_epoch_fence, active_policy_revision FROM ledger_meta WHERE singleton_id = 1"
        ).fetchone()
        return int(row["current_epoch_id"]), int(row["current_epoch_fence"]), int(row["active_policy_revision"])

    @staticmethod
    def _acc_digest(acc: CellarAccumulatorState) -> str:
        payload = (
            f"cnt={acc.active_count}|w={acc.weight_micro}|a={acc.acidity_weighted_micro}|"
            f"e={acc.ester_weighted_micro}|t={acc.temp_weighted_micro}|"
            f"m={acc.moisture_weighted_micro}|d={acc.target_delta_weighted_micro}|a2={acc.acidity_sq_micro}"
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    @staticmethod
    def _weight_digest(w: AcidityModelWeights) -> str:
        payload = (
            f"rev={w.revision_id}|ep={w.epoch_fence}|step={w.step_index}|"
            f"{w.w_acidity:.12f}|{w.w_ester:.12f}|{w.w_temp:.12f}|{w.w_moisture:.12f}|{w.bias:.12f}"
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    @staticmethod
    def _row_to_checkpoint(row: sqlite3.Row, replay: bool = False) -> EpochCheckpointRecord:
        return EpochCheckpointRecord(
            epoch_id=int(row["epoch_id"]),
            epoch_fence=int(row["epoch_fence"]),
            batch_key=str(row["batch_key"]),
            status=str(row["status"]),
            policy_revision=int(row["policy_revision"]),
            accumulator=CellarAccumulatorState(**json.loads(row["accumulator_json"])),
            weights=AcidityModelWeights(**json.loads(row["weights_json"])),
            state_digest=str(row["state_digest"]),
            weight_digest=str(row["weight_digest"]),
            idempotent_replay=replay,
        )

    def commit_epoch(self, request: CommitEpochRequest) -> EpochCheckpointRecord:
        if not request.batch_key.strip():
            raise ValueError("batch_key must be non-empty")
        replay_readings = tuple(request.pit_readings)
        if replay_readings and len(replay_readings) != len(request.pit_deltas):
            raise ValueError("pit_readings length must match pit_deltas length for deterministic replay storage")
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            existing = self._conn.execute("SELECT * FROM distill_epochs WHERE batch_key = ?", (request.batch_key,)).fetchone()
            if existing is not None:
                self._conn.execute("COMMIT")
                return self._row_to_checkpoint(existing, replay=True)

            cur_epoch, cur_fence, cur_policy = self.get_meta()
            if request.expected_epoch_id != cur_epoch:
                raise EpochConflictError(f"Optimistic conflict: expected epoch {request.expected_epoch_id}, got {cur_epoch}")
            if request.expected_epoch_fence != cur_fence:
                raise EpochConflictError(f"Epoch fence conflict: expected {request.expected_epoch_fence}, got {cur_fence}")
            if request.policy_revision < cur_policy:
                raise EpochConflictError(f"Stale policy revision {request.policy_revision} < active {cur_policy}")
            if request.accumulator.epoch_fence != cur_fence or request.weights.epoch_fence != cur_fence:
                raise EpochConflictError(f"Downstream payload fence mismatch against ledger fence {cur_fence}")

            now_ts = time.time()
            cur = self._conn.execute(
                "INSERT INTO distill_epochs (epoch_fence, batch_key, status, policy_revision, accumulator_json, weights_json, "
                "state_digest, weight_digest, created_at, cutoff_day, micro_batch_size, epoch_kind, retract_pit_key) "
                "VALUES (?, ?, 'committed', ?, ?, ?, ?, ?, ?, ?, ?, 'commit', NULL)",
                (
                    cur_fence, request.batch_key, request.policy_revision,
                    json.dumps(asdict(request.accumulator), sort_keys=True),
                    json.dumps(asdict(request.weights), sort_keys=True),
                    request.accumulator.state_digest, self._weight_digest(request.weights), now_ts,
                    request.cutoff_day, request.micro_batch_size,
                ),
            )
            new_epoch_id = int(cur.lastrowid)
            for idx, delta in enumerate(request.pit_deltas):
                reading_json = None
                if replay_readings:
                    reading_json = json.dumps(dict(replay_readings[idx]), sort_keys=True, ensure_ascii=False)
                # Zero-delta rows (quarantined / fully attenuated pits) are persisted too so that
                # isolated pits remain retractable and replay inputs stay complete.
                self._conn.execute(
                    "INSERT INTO pit_commits (epoch_id, cellar_row_id, pit_code, ferment_day, sample_seq, delta_json, retracted, reading_json) "
                    "VALUES (?, ?, ?, ?, ?, ?, 0, ?)",
                    (
                        new_epoch_id, delta.cellar_row_id, delta.pit_code, delta.ferment_day, delta.sample_seq,
                        json.dumps(asdict(delta), sort_keys=True), reading_json,
                    ),
                )
            for dec in request.spoilage_decisions:
                if dec.decision_label != "normal":
                    self._conn.execute(
                        "INSERT INTO spoilage_holds (epoch_id, cellar_row_id, pit_code, ferment_day, sample_seq, decision_label, risk_logit, normalized_risk_prob, attenuation_weight, reason, policy_revision) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (new_epoch_id, dec.cellar_row_id, dec.pit_code, dec.ferment_day, dec.sample_seq, dec.decision_label, dec.risk_logit, dec.normalized_risk_prob, dec.attenuation_weight, dec.reason, request.policy_revision),
                    )
            self._conn.execute(
                "UPDATE ledger_meta SET current_epoch_id = ?, active_policy_revision = ? WHERE singleton_id = 1",
                (new_epoch_id, max(cur_policy, request.policy_revision)),
            )
            inserted = self._conn.execute("SELECT * FROM distill_epochs WHERE epoch_id = ?", (new_epoch_id,)).fetchone()
            self._conn.execute("COMMIT")
            return self._row_to_checkpoint(inserted, replay=False)
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    # ------------------------------------------------------------------
    # Formal correction support: deterministic replay planning & commit
    # ------------------------------------------------------------------

    @staticmethod
    def _row_pit_key(row: sqlite3.Row) -> Tuple[str, str, int, int]:
        return str(row["cellar_row_id"]), str(row["pit_code"]), int(row["ferment_day"]), int(row["sample_seq"])

    def _find_committed_pit_row(self, pit_key: Tuple[str, str, int, int]) -> Optional[sqlite3.Row]:
        return self._conn.execute(
            "SELECT pc.* FROM pit_commits pc "
            "JOIN distill_epochs de ON de.epoch_id = pc.epoch_id "
            "WHERE pc.cellar_row_id = ? AND pc.pit_code = ? AND pc.ferment_day = ? AND pc.sample_seq = ? AND de.status = 'committed' "
            "ORDER BY pc.commit_id DESC LIMIT 1",
            pit_key,
        ).fetchone()

    def _find_correction_for_pit(self, pit_key: Tuple[str, str, int, int]) -> Optional[sqlite3.Row]:
        return self._conn.execute(
            "SELECT * FROM distill_epochs WHERE epoch_kind = 'correction' AND status = 'committed' AND retract_pit_key = ? "
            "ORDER BY epoch_id DESC LIMIT 1",
            (_pit_key_json(pit_key),),
        ).fetchone()

    def _list_retracted_keys(self) -> Tuple[Tuple[str, str, int, int], ...]:
        rows = self._conn.execute(
            "SELECT DISTINCT cellar_row_id, pit_code, ferment_day, sample_seq FROM pit_commits WHERE retracted = 1"
        ).fetchall()
        return tuple(self._row_pit_key(row) for row in rows)

    def prepare_retraction(
        self, cellar_row_id: str, pit_code: str, ferment_day: int, sample_seq: int
    ) -> RetractionPlan:
        """Read-only planning step; performs no writes so it cannot leave a half-applied state."""
        cur_epoch, cur_fence, cur_policy = self.get_meta()
        if cur_epoch <= 0:
            raise ValueError("Cannot retract pit commit from an empty ledger")
        pit_key = (cellar_row_id, pit_code, int(ferment_day), int(sample_seq))
        pit_row = self._find_committed_pit_row(pit_key)
        if pit_row is None:
            raise KeyError(f"No committed pit record for {pit_key}")
        source_epoch_id = int(pit_row["epoch_id"])

        prior_correction = self._find_correction_for_pit(pit_key)
        already = int(pit_row["retracted"]) == 1
        retracted_keys = self._list_retracted_keys()
        # Replay must also cover the source epochs of previously retracted pits, otherwise an
        # earlier correction would be silently reintroduced by a later replay chain.
        earliest_source_epoch = source_epoch_id
        if retracted_keys:
            earliest_row = self._conn.execute(
                "SELECT MIN(pc.epoch_id) AS min_epoch FROM pit_commits pc "
                "JOIN distill_epochs de ON de.epoch_id = pc.epoch_id "
                "WHERE pc.retracted = 1 AND de.status = 'committed'"
            ).fetchone()
            if earliest_row is not None and earliest_row["min_epoch"] is not None:
                earliest_source_epoch = min(earliest_source_epoch, int(earliest_row["min_epoch"]))
        data_epoch_rows = self._conn.execute(
            "SELECT epoch_id, cutoff_day, micro_batch_size FROM distill_epochs "
            "WHERE status = 'committed' AND epoch_kind = 'commit' AND epoch_id >= ? ORDER BY epoch_id ASC",
            (earliest_source_epoch,),
        ).fetchall()
        replay_epoch_ids = tuple(int(r["epoch_id"]) for r in data_epoch_rows)
        replay_available = all(r["cutoff_day"] is not None and r["micro_batch_size"] is not None for r in data_epoch_rows)
        if replay_available:
            for epoch_id in replay_epoch_ids:
                missing = self._conn.execute(
                    "SELECT 1 FROM pit_commits WHERE epoch_id = ? AND reading_json IS NULL LIMIT 1", (epoch_id,)
                ).fetchone()
                if missing is not None:
                    replay_available = False
                    break
        return RetractionPlan(
            pit_key=pit_key,
            source_commit_id=int(pit_row["commit_id"]),
            source_epoch_id=source_epoch_id,
            already_retracted=already,
            prior_correction_epoch_id=int(prior_correction["epoch_id"]) if prior_correction is not None else None,
            expected_head_epoch_id=cur_epoch,
            head_epoch_fence=cur_fence,
            head_policy_revision=cur_policy,
            replay_epoch_ids=replay_epoch_ids,
            replay_available=replay_available,
            excluded_retracted_keys=retracted_keys,
        )

    def fetch_replay_input(self, epoch_id: int) -> ReplayEpochInput:
        """Streams one epoch's deterministic replay inputs; callers process batches one at a time."""
        epoch_row = self._conn.execute(
            "SELECT epoch_fence, policy_revision, cutoff_day, micro_batch_size FROM distill_epochs WHERE epoch_id = ?",
            (epoch_id,),
        ).fetchone()
        if epoch_row is None:
            raise KeyError(f"Replay epoch {epoch_id} does not exist")
        if epoch_row["cutoff_day"] is None or epoch_row["micro_batch_size"] is None:
            raise ValueError(f"Epoch {epoch_id} predates deterministic-replay storage")
        pit_rows = self._conn.execute(
            "SELECT reading_json FROM pit_commits WHERE epoch_id = ? ORDER BY commit_id ASC", (epoch_id,)
        ).fetchall()
        readings = tuple(json.loads(str(row["reading_json"])) for row in pit_rows)
        return ReplayEpochInput(
            epoch_id=epoch_id,
            epoch_fence=int(epoch_row["epoch_fence"]),
            policy_revision=int(epoch_row["policy_revision"]),
            cutoff_day=int(epoch_row["cutoff_day"]),
            micro_batch_size=int(epoch_row["micro_batch_size"]),
            pit_readings=readings,
        )

    def fetch_epoch_checkpoint(self, epoch_id: int) -> EpochCheckpointRecord:
        row = self._conn.execute("SELECT * FROM distill_epochs WHERE epoch_id = ?", (epoch_id,)).fetchone()
        if row is None:
            raise KeyError(f"Epoch {epoch_id} does not exist")
        return self._row_to_checkpoint(row)

    def commit_retraction_correction(self, request: RetractionCorrectionRequest) -> RetractionReceipt:
        """Atomically applies a recomputed correction; crash-safe via a single SQLite write txn."""
        plan = request.plan
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            cur_epoch, cur_fence, cur_policy = self.get_meta()

            existing = self._conn.execute(
                "SELECT * FROM distill_epochs WHERE batch_key = ?", (request.retract_batch_key,)
            ).fetchone()
            if existing is not None:
                ckpt = self._row_to_checkpoint(existing, replay=True)
                self._conn.execute("COMMIT")
                return RetractionReceipt(
                    retracted_epoch_id=plan.source_epoch_id, new_epoch_id=ckpt.epoch_id, epoch_fence=cur_fence,
                    pit_key=plan.pit_key, updated_accumulator=ckpt.accumulator, already_retracted=True,
                    corrected_weights=ckpt.weights, corrected_weight_digest=ckpt.weight_digest,
                    correction_mode="formal_replay", idempotent_replay=True,
                    retract_batch_key=request.retract_batch_key,
                )

            pit_row = self._find_committed_pit_row(plan.pit_key)
            if pit_row is None or int(pit_row["retracted"]) == 1:
                # A concurrent correction already retracted this pit: surface that correction idempotently.
                prior = self._find_correction_for_pit(plan.pit_key)
                if prior is not None:
                    prior_ckpt = self._row_to_checkpoint(prior)
                    self._conn.execute("COMMIT")
                    return RetractionReceipt(
                        retracted_epoch_id=plan.source_epoch_id, new_epoch_id=prior_ckpt.epoch_id,
                        epoch_fence=cur_fence, pit_key=plan.pit_key,
                        updated_accumulator=prior_ckpt.accumulator, already_retracted=True,
                        corrected_weights=prior_ckpt.weights, corrected_weight_digest=prior_ckpt.weight_digest,
                        correction_mode="formal_replay", idempotent_replay=True,
                        retract_batch_key=request.retract_batch_key,
                    )
                raise EpochConflictError(f"Retraction target {plan.pit_key} changed during correction commit")

            if cur_epoch != request.expected_head_epoch_id or cur_fence != request.expected_epoch_fence:
                raise EpochConflictError(
                    f"Ledger moved between retraction plan and commit: head {cur_epoch}/{cur_fence} "
                    f"vs expected {request.expected_head_epoch_id}/{request.expected_epoch_fence}"
                )
            if request.corrected_accumulator.epoch_fence != cur_fence or request.corrected_weights.epoch_fence != cur_fence:
                raise EpochConflictError("Correction payload fence mismatch against active ledger fence")

            now_ts = time.time()
            self._conn.execute(
                "UPDATE pit_commits SET retracted = 1, retracted_at = ? WHERE commit_id = ?",
                (now_ts, plan.source_commit_id),
            )
            for epoch_id, decisions in request.rebuilt_spoilage_decisions.items():
                self._conn.execute("DELETE FROM spoilage_holds WHERE epoch_id = ?", (epoch_id,))
                policy_rev = cur_policy
                epoch_row = self._conn.execute(
                    "SELECT policy_revision FROM distill_epochs WHERE epoch_id = ?", (epoch_id,)
                ).fetchone()
                if epoch_row is not None:
                    policy_rev = int(epoch_row["policy_revision"])
                for dec in decisions:
                    if dec.decision_label == "normal":
                        continue
                    self._conn.execute(
                        "INSERT INTO spoilage_holds (epoch_id, cellar_row_id, pit_code, ferment_day, sample_seq, decision_label, risk_logit, normalized_risk_prob, attenuation_weight, reason, policy_revision) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (epoch_id, dec.cellar_row_id, dec.pit_code, dec.ferment_day, dec.sample_seq, dec.decision_label, dec.risk_logit, dec.normalized_risk_prob, dec.attenuation_weight, dec.reason, policy_rev),
                    )

            corrected_acc = request.corrected_accumulator
            corrected_w = request.corrected_weights
            cur = self._conn.execute(
                "INSERT INTO distill_epochs (epoch_fence, batch_key, status, policy_revision, accumulator_json, weights_json, "
                "state_digest, weight_digest, created_at, cutoff_day, micro_batch_size, epoch_kind, retract_pit_key) "
                "VALUES (?, ?, 'committed', ?, ?, ?, ?, ?, ?, NULL, NULL, 'correction', ?)",
                (
                    cur_fence, request.retract_batch_key, cur_policy,
                    json.dumps(asdict(corrected_acc), sort_keys=True),
                    json.dumps(asdict(corrected_w), sort_keys=True),
                    corrected_acc.state_digest, self._weight_digest(corrected_w), now_ts,
                    _pit_key_json(plan.pit_key),
                ),
            )
            new_epoch_id = int(cur.lastrowid)
            self._conn.execute("UPDATE ledger_meta SET current_epoch_id = ? WHERE singleton_id = 1", (new_epoch_id,))
            self._conn.execute("COMMIT")
            return RetractionReceipt(
                retracted_epoch_id=plan.source_epoch_id, new_epoch_id=new_epoch_id, epoch_fence=cur_fence,
                pit_key=plan.pit_key, updated_accumulator=corrected_acc, already_retracted=False,
                corrected_weights=corrected_w, corrected_weight_digest=self._weight_digest(corrected_w),
                correction_mode="formal_replay", idempotent_replay=False,
                retract_batch_key=request.retract_batch_key,
            )
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    def retract_pit_commit(self, cellar_row_id: str, pit_code: str, ferment_day: int, sample_seq: int, retract_batch_key: str) -> RetractionReceipt:
        """Legacy exact-subtraction retraction. Kept for ledgers without deterministic replay inputs."""
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            cur_epoch, cur_fence, cur_policy = self.get_meta()
            if cur_epoch <= 0:
                raise ValueError("Cannot retract pit commit from an empty ledger")
            pit_row = self._find_committed_pit_row((cellar_row_id, pit_code, ferment_day, sample_seq))
            if pit_row is None:
                raise KeyError(f"No committed pit record for {(cellar_row_id, pit_code, ferment_day, sample_seq)}")
            latest_row = self._conn.execute("SELECT * FROM distill_epochs WHERE epoch_id = ?", (cur_epoch,)).fetchone()
            latest_acc = CellarAccumulatorState(**json.loads(latest_row["accumulator_json"]))
            latest_weights = AcidityModelWeights(**json.loads(latest_row["weights_json"]))
            if int(pit_row["retracted"]) == 1:
                self._conn.execute("COMMIT")
                return RetractionReceipt(int(pit_row["epoch_id"]), cur_epoch, cur_fence, (cellar_row_id, pit_code, ferment_day, sample_seq), latest_acc, True, latest_weights, self._weight_digest(latest_weights), "legacy_subtraction", False, retract_batch_key)

            delta = PitMicroDelta(**json.loads(pit_row["delta_json"]))
            updated = CellarAccumulatorState(
                scope_id=latest_acc.scope_id, epoch_fence=cur_fence,
                active_count=latest_acc.active_count - delta.active_count,
                weight_micro=latest_acc.weight_micro - delta.weight_micro,
                acidity_weighted_micro=latest_acc.acidity_weighted_micro - delta.acidity_weighted_micro,
                ester_weighted_micro=latest_acc.ester_weighted_micro - delta.ester_weighted_micro,
                temp_weighted_micro=latest_acc.temp_weighted_micro - delta.temp_weighted_micro,
                moisture_weighted_micro=latest_acc.moisture_weighted_micro - delta.moisture_weighted_micro,
                target_delta_weighted_micro=latest_acc.target_delta_weighted_micro - delta.target_delta_weighted_micro,
                acidity_sq_micro=latest_acc.acidity_sq_micro - delta.acidity_sq_micro, state_digest="",
            )
            if updated.active_count < 0 or updated.weight_micro < 0:
                raise ValueError("Retraction would produce negative accumulator state")
            final_acc = replace(updated, state_digest=self._acc_digest(updated))
            now_ts = time.time()
            self._conn.execute("UPDATE pit_commits SET retracted = 1, retracted_at = ? WHERE commit_id = ?", (now_ts, int(pit_row["commit_id"])))
            cur = self._conn.execute(
                "INSERT INTO distill_epochs (epoch_fence, batch_key, status, policy_revision, accumulator_json, weights_json, state_digest, weight_digest, created_at, epoch_kind, retract_pit_key) "
                "VALUES (?, ?, 'committed', ?, ?, ?, ?, ?, ?, 'correction', ?)",
                (cur_fence, retract_batch_key, cur_policy, json.dumps(asdict(final_acc), sort_keys=True), json.dumps(asdict(latest_weights), sort_keys=True), final_acc.state_digest, self._weight_digest(latest_weights), now_ts, _pit_key_json((cellar_row_id, pit_code, ferment_day, sample_seq))),
            )
            new_epoch_id = int(cur.lastrowid)
            self._conn.execute("UPDATE ledger_meta SET current_epoch_id = ? WHERE singleton_id = 1", (new_epoch_id,))
            self._conn.execute("COMMIT")
            return RetractionReceipt(int(pit_row["epoch_id"]), new_epoch_id, cur_fence, (cellar_row_id, pit_code, ferment_day, sample_seq), final_acc, False, latest_weights, self._weight_digest(latest_weights), "legacy_subtraction", False, retract_batch_key)
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    def rollback_to_epoch(self, target_epoch_id: int) -> RollbackIsolationReceipt:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            cur_epoch, cur_fence, cur_policy = self.get_meta()
            target = self._conn.execute("SELECT * FROM distill_epochs WHERE epoch_id = ? AND status = 'committed'", (target_epoch_id,)).fetchone()
            if target is None:
                raise KeyError(f"Target epoch {target_epoch_id} does not exist or is not committed")
            if target_epoch_id > cur_epoch:
                raise ValueError(f"Target epoch {target_epoch_id} exceeds current epoch {cur_epoch}")
            stale_rows = self._conn.execute(
                "SELECT epoch_id FROM distill_epochs WHERE epoch_id > ? AND status = 'committed' ORDER BY epoch_id", (target_epoch_id,)
            ).fetchall()
            rolled_back_ids = tuple(int(r["epoch_id"]) for r in stale_rows)
            if rolled_back_ids:
                self._conn.execute("UPDATE distill_epochs SET status = 'rolled_back' WHERE epoch_id > ? AND status = 'committed'", (target_epoch_id,))
            new_fence = cur_fence + 1
            new_policy_rev = cur_policy + 1
            restored_acc = replace(CellarAccumulatorState(**json.loads(target["accumulator_json"])), epoch_fence=new_fence)
            raw_w = AcidityModelWeights(**json.loads(target["weights_json"]))
            restored_weights = replace(raw_w, revision_id=raw_w.revision_id + 1, epoch_fence=new_fence)
            self._conn.execute(
                "UPDATE ledger_meta SET current_epoch_id = ?, current_epoch_fence = ?, active_policy_revision = ? WHERE singleton_id = 1",
                (target_epoch_id, new_fence, new_policy_rev),
            )
            self._conn.execute("COMMIT")
            return RollbackIsolationReceipt(target_epoch_id, rolled_back_ids, new_fence, new_policy_rev, restored_acc, restored_weights)
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    def get_latest_epoch(self) -> Optional[EpochCheckpointRecord]:
        cur_epoch, _, _ = self.get_meta()
        if cur_epoch <= 0:
            return None
        row = self._conn.execute("SELECT * FROM distill_epochs WHERE epoch_id = ?", (cur_epoch,)).fetchone()
        return self._row_to_checkpoint(row) if row is not None else None

    def list_epochs(self, include_rolled_back: bool = True) -> Tuple[EpochCheckpointRecord, ...]:
        sql = "SELECT * FROM distill_epochs ORDER BY epoch_id ASC" if include_rolled_back else "SELECT * FROM distill_epochs WHERE status = 'committed' ORDER BY epoch_id ASC"
        return tuple(self._row_to_checkpoint(r) for r in self._conn.execute(sql).fetchall())

    def list_spoilage_holds(self, epoch_id: int | None = None) -> Tuple[SpoilageHoldRecord, ...]:
        if epoch_id is None:
            rows = self._conn.execute("SELECT * FROM spoilage_holds ORDER BY hold_id ASC").fetchall()
        else:
            rows = self._conn.execute("SELECT * FROM spoilage_holds WHERE epoch_id = ? ORDER BY hold_id ASC", (epoch_id,)).fetchall()
        return tuple(
            SpoilageHoldRecord(
                int(r["epoch_id"]), str(r["cellar_row_id"]), str(r["pit_code"]), int(r["ferment_day"]), int(r["sample_seq"]),
                str(r["decision_label"]), float(r["risk_logit"]), float(r["normalized_risk_prob"]), float(r["attenuation_weight"]),
                str(r["reason"]), int(r["policy_revision"]),
            )
            for r in rows
        )
