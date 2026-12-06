"""第 2 步：用 SQLite 保存任务，并用状态机管理任务的生命周期。

只跑这一步的测试：
    python3 -m unittest tests.test_store -v

状态机（只允许这几条路）：

    create()          mark_running()           mark_succeeded()
   ────────▶ queued ─────────────────▶ running ─────────────────▶ succeeded
               ▲                          │
               │ requeue()                │ mark_failed()
               │ (attempts < max)         ▼
               └───────────────────── failed

recover_interrupted()：服务重启时，把 queued / running 的任务都改成 failed。
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import time
import uuid
from pathlib import Path

STATES = ("queued", "running", "succeeded", "failed")
RESTART_ERROR = "Service restarted before job completion; retry required"


class JobNotFound(KeyError):
    pass


class DuplicateKeyError(Exception):
    pass


class InvalidTransition(Exception):
    pass


def fingerprint(payload: dict) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class JobStore:
    def __init__(self, path, clock=time.time):
        self.clock = clock
        self.db = sqlite3.connect(str(path), check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        with self.db:
            self.db.execute("""
                CREATE TABLE IF NOT EXISTS jobs (
                    id              TEXT PRIMARY KEY,
                    idempotency_key TEXT NOT NULL UNIQUE,
                    fingerprint     TEXT NOT NULL,
                    payload         TEXT NOT NULL,
                    state           TEXT NOT NULL
                                    CHECK (state IN ('queued','running','succeeded','failed')),
                    attempts        INTEGER NOT NULL DEFAULT 0,
                    max_attempts    INTEGER NOT NULL,
                    created_at      REAL NOT NULL,
                    updated_at      REAL NOT NULL,
                    result          TEXT,
                    error           TEXT
                )""")

    # ---------- 读取 ----------
    def _to_dict(self, row) -> dict:
        return {
            "id": row["id"],
            "idempotency_key": row["idempotency_key"],
            "fingerprint": row["fingerprint"],
            "payload": json.loads(row["payload"]),
            "state": row["state"],
            "attempts": row["attempts"],
            "max_attempts": row["max_attempts"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
            "result": json.loads(row["result"]) if row["result"] is not None else None,
            "error": row["error"],
        }

    def get(self, job_id: str) -> dict:
        row = self.db.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        if row is None:
            raise JobNotFound(job_id)
        return self._to_dict(row)

    def find_by_key(self, key: str):
        row = self.db.execute("SELECT * FROM jobs WHERE idempotency_key = ?", (key,)).fetchone()
        return self._to_dict(row) if row else None

    def counts(self) -> dict:
        result = dict.fromkeys(STATES, 0)
        for state, n in self.db.execute("SELECT state, COUNT(*) FROM jobs GROUP BY state"):
            result[state] = n
        return result

    # ---------- 写入 ----------
    def create(self, payload: dict, idempotency_key: str, max_attempts: int = 3) -> dict:
        if type(max_attempts) is not int or not 1 <= max_attempts <= 5:
            raise ValueError("max_attempts must be an integer from 1 to 5")
        job_id, now = str(uuid.uuid4()), self.clock()
        try:
            with self.db:
                self.db.execute(
                    "INSERT INTO jobs (id, idempotency_key, fingerprint, payload, state, "
                    "max_attempts, created_at, updated_at) VALUES (?, ?, ?, ?, 'queued', ?, ?, ?)",
                    (job_id, idempotency_key, fingerprint(payload),
                     json.dumps(payload, allow_nan=False), max_attempts, now, now))
        except sqlite3.IntegrityError as exc:
            raise DuplicateKeyError(idempotency_key) from exc
        return self.get(job_id)

    def _transition(self, job_id, sql, params):
        """条件更新：WHERE 里同时检查 id 和当前状态，rowcount == 1 才算成功。"""
        with self.db:
            cur = self.db.execute(sql, params)
        if cur.rowcount == 1:
            return self.get(job_id)
        current = self.get(job_id)  # 不存在会抛 JobNotFound
        raise InvalidTransition(f"job {job_id} is {current['state']}")

    def mark_running(self, job_id: str) -> dict:
        return self._transition(
            job_id,
            "UPDATE jobs SET state='running', attempts=attempts+1, updated_at=? "
            "WHERE id=? AND state='queued'",
            (self.clock(), job_id))

    def mark_succeeded(self, job_id: str, result: dict) -> dict:
        encoded = json.dumps(result, allow_nan=False)  # 先序列化，失败就不碰数据库
        return self._transition(
            job_id,
            "UPDATE jobs SET state='succeeded', result=?, error=NULL, updated_at=? "
            "WHERE id=? AND state='running'",
            (encoded, self.clock(), job_id))

    def mark_failed(self, job_id: str, error: str) -> dict:
        return self._transition(
            job_id,
            "UPDATE jobs SET state='failed', error=?, updated_at=? "
            "WHERE id=? AND state='running'",
            (error, self.clock(), job_id))

    def requeue(self, job_id: str) -> dict:
        return self._transition(
            job_id,
            "UPDATE jobs SET state='queued', error=NULL, result=NULL, updated_at=? "
            "WHERE id=? AND state='failed' AND attempts < max_attempts",
            (self.clock(), job_id))

    def recover_interrupted(self) -> int:
        with self.db:
            cur = self.db.execute(
                "UPDATE jobs SET state='failed', error=?, updated_at=? "
                "WHERE state IN ('queued','running')",
                (RESTART_ERROR, self.clock()))
        return cur.rowcount

    def close(self) -> None:
        self.db.close()
