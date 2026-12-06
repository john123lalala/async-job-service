"""第 3 步：后台 worker 线程 + 有界队列。

只跑这一步的测试：
    python3 -m unittest tests.test_engine -v

开始之前先改一行 jobs/store.py（README 里解释了为什么）：
    sqlite3.connect(str(path))  →  sqlite3.connect(str(path), check_same_thread=False)

整体结构：

    submit() ──▶ 写数据库（queued）──▶ pending 队列（容量 queue_size，满了就拒绝）
                                              │
                          ┌───────────────────┴──────────────────┐
                          ▼                                      ▼
                      worker-0                               worker-1   ...（共 workers 个）
              mark_running → 运行 processor → mark_succeeded / mark_failed
"""
from __future__ import annotations

import queue
import threading
import time

from jobs.csv_profile import profile_csv
from jobs.store import JobStore

TERMINAL = ("succeeded", "failed")


class QueueFull(Exception):
    """排队的任务已满（第 4 步会变成 HTTP 429）。"""


class ShuttingDown(Exception):
    """服务正在关闭，不再接收新任务（第 4 步会变成 HTTP 503）。"""


def default_processor(payload: dict) -> dict:
    return profile_csv(payload["csv"])


class JobEngine:
    def __init__(self, store: JobStore, processor=default_processor, workers: int = 2, queue_size: int = 8):
        if workers < 1 or queue_size < 1:
            raise ValueError("workers and queue_size must be at least 1")
        self.store = store
        self.recovered_on_start = store.recover_interrupted()
        self.processor = processor
        self.lock = threading.Lock()          # 保护 store（一条 SQLite 连接）和计数器
        self.pending = queue.Queue(maxsize=queue_size)
        self.active = 0
        self.peak_active = 0
        self.accepting = True
        self.stopping = threading.Event()
        self.threads = [threading.Thread(target=self._worker, name=f"worker-{i}", daemon=True)
                        for i in range(workers)]
        for t in self.threads:
            t.start()

    # ---------- 对外接口 ----------
    def submit(self, payload: dict, key: str, max_attempts: int = 3) -> dict:
        with self.lock:
            if not self.accepting:
                raise ShuttingDown("engine is shutting down")
            if self.pending.full():                      # 先检查再插入，避免留下孤儿行
                raise QueueFull("pending queue is full; retry later")
            job = self.store.create(payload, key, max_attempts)
            self.pending.put_nowait(job["id"])
            return job

    def get(self, job_id: str) -> dict:
        with self.lock:
            return self.store.get(job_id)

    def retry(self, job_id: str) -> dict:
        with self.lock:
            if not self.accepting:
                raise ShuttingDown("engine is shutting down")
            if self.pending.full():
                raise QueueFull("pending queue is full; retry later")
            job = self.store.requeue(job_id)             # 不允许时抛 InvalidTransition / JobNotFound
            self.pending.put_nowait(job_id)
            return job

    def metrics(self) -> dict:
        with self.lock:
            return {
                "states": self.store.counts(),
                "active_workers": self.active,
                "peak_active_workers": self.peak_active,
                "worker_limit": len(self.threads),
                "pending_jobs": self.pending.qsize(),
                "queue_limit": self.pending.maxsize,
            }

    def wait(self, job_id: str, timeout: float = 3.0) -> dict:
        deadline = time.monotonic() + timeout
        while True:
            job = self.get(job_id)
            if job["state"] in TERMINAL:
                return job
            if time.monotonic() > deadline:
                raise TimeoutError(f"job {job_id} still {job['state']}")
            time.sleep(0.01)

    def close(self) -> None:
        with self.lock:
            self.accepting = False
        self.pending.join()          # 等所有已接收的任务跑完
        self.stopping.set()
        for t in self.threads:
            t.join()
        self.store.close()

    # ---------- 后台线程 ----------
    def _worker(self) -> None:
        while not self.stopping.is_set():
            try:
                job_id = self.pending.get(timeout=0.05)
            except queue.Empty:
                continue
            try:
                with self.lock:
                    job = self.store.mark_running(job_id)
                    self.active += 1
                    self.peak_active = max(self.peak_active, self.active)
                try:                                     # 处理任务时不持有锁，多个 worker 才能并行
                    result = self.processor(job["payload"])
                    with self.lock:
                        self.store.mark_succeeded(job_id, result)
                except Exception as exc:
                    with self.lock:
                        self.store.mark_failed(job_id, f"{type(exc).__name__}: {exc}")
                finally:
                    with self.lock:
                        self.active -= 1
            finally:
                self.pending.task_done()
