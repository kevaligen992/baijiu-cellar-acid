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
        self._conn.execute(
            "INSERT OR IGNORE INTO ledger_meta (singleton_id, current_epoch_id, current_epoch_fence, active_policy_revision) VALUES (1, 0, 0, 1)"
        )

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
                "INSERT INTO distill_epochs (epoch_fence, batch_key, status, policy_revision, accumulator_json, weights_json, state_digest, weight_digest, created_at) "
                "VALUES (?, ?, 'committed', ?, ?, ?, ?, ?, ?)",
                (
                    cur_fence, request.batch_key, request.policy_revision,
                    json.dumps(asdict(request.accumulator), sort_keys=True),
                    json.dumps(asdict(request.weights), sort_keys=True),
                    request.accumulator.state_digest, self._weight_digest(request.weights), now_ts,
                ),
            )
            new_epoch_id = int(cur.lastrowid)
            for delta in request.pit_deltas:
                if delta.active_count > 0:
                    self._conn.execute(
                        "INSERT INTO pit_commits (epoch_id, cellar_row_id, pit_code, ferment_day, sample_seq, delta_json, retracted) VALUES (?, ?, ?, ?, ?, ?, 0)",
                        (new_epoch_id, delta.cellar_row_id, delta.pit_code, delta.ferment_day, delta.sample_seq, json.dumps(asdict(delta), sort_keys=True)),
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

    def retract_pit_commit(self, cellar_row_id: str, pit_code: str, ferment_day: int, sample_seq: int, retract_batch_key: str) -> RetractionReceipt:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            cur_epoch, cur_fence, cur_policy = self.get_meta()
            if cur_epoch <= 0:
                raise ValueError("Cannot retract pit commit from an empty ledger")
            pit_row = self._conn.execute(
                "SELECT pc.commit_id, pc.epoch_id, pc.delta_json, pc.retracted FROM pit_commits pc "
                "JOIN distill_epochs de ON de.epoch_id = pc.epoch_id "
                "WHERE pc.cellar_row_id = ? AND pc.pit_code = ? AND pc.ferment_day = ? AND pc.sample_seq = ? AND de.status = 'committed' "
                "ORDER BY pc.commit_id DESC LIMIT 1",
                (cellar_row_id, pit_code, ferment_day, sample_seq),
            ).fetchone()
            if pit_row is None:
                raise KeyError(f"No committed pit record for {(cellar_row_id, pit_code, ferment_day, sample_seq)}")
            latest_row = self._conn.execute("SELECT * FROM distill_epochs WHERE epoch_id = ?", (cur_epoch,)).fetchone()
            latest_acc = CellarAccumulatorState(**json.loads(latest_row["accumulator_json"]))
            latest_weights = AcidityModelWeights(**json.loads(latest_row["weights_json"]))
            if int(pit_row["retracted"]) == 1:
                self._conn.execute("COMMIT")
                return RetractionReceipt(int(pit_row["epoch_id"]), cur_epoch, cur_fence, (cellar_row_id, pit_code, ferment_day, sample_seq), latest_acc, True)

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
                "INSERT INTO distill_epochs (epoch_fence, batch_key, status, policy_revision, accumulator_json, weights_json, state_digest, weight_digest, created_at) "
                "VALUES (?, ?, 'committed', ?, ?, ?, ?, ?, ?)",
                (cur_fence, retract_batch_key, cur_policy, json.dumps(asdict(final_acc), sort_keys=True), json.dumps(asdict(latest_weights), sort_keys=True), final_acc.state_digest, self._weight_digest(latest_weights), now_ts),
            )
            new_epoch_id = int(cur.lastrowid)
            self._conn.execute("UPDATE ledger_meta SET current_epoch_id = ? WHERE singleton_id = 1", (new_epoch_id,))
            self._conn.execute("COMMIT")
            return RetractionReceipt(int(pit_row["epoch_id"]), new_epoch_id, cur_fence, (cellar_row_id, pit_code, ferment_day, sample_seq), final_acc, False)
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
