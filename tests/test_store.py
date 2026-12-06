"""第 2 步的测试：SQLite 持久化 + 任务状态机。

只跑这一步：python3 -m unittest tests.test_store -v
"""
import sqlite3
import tempfile
import unittest
import uuid
from pathlib import Path

from jobs.store import (DuplicateKeyError, InvalidTransition, JobNotFound,
                        JobStore)

PAYLOAD = {"csv": "x\n1\n2\n", "max_attempts": 3}


class FakeClock:
    """可控的时钟：每次调用前进 1 秒，方便检查 updated_at。"""
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        self.now += 1.0
        return self.now


class StoreTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "jobs.sqlite3"
        self.clock = FakeClock()
        self.store = JobStore(self.path, clock=self.clock)

    def tearDown(self):
        self.store.close()
        self.tmp.cleanup()

    def new_job(self, key=None, max_attempts=3, payload=PAYLOAD):
        return self.store.create(payload, key or str(uuid.uuid4()), max_attempts=max_attempts)


class TestCreateAndRead(StoreTestCase):
    def test_create_returns_queued_job(self):
        job = self.new_job(key="k1")
        uuid.UUID(job["id"])  # id 必须是合法的 UUID 字符串
        self.assertEqual(job["state"], "queued")
        self.assertEqual(job["attempts"], 0)
        self.assertEqual(job["max_attempts"], 3)
        self.assertEqual(job["payload"], PAYLOAD)
        self.assertEqual(job["idempotency_key"], "k1")
        self.assertIsNone(job["result"])
        self.assertIsNone(job["error"])
        self.assertEqual(job["created_at"], job["updated_at"])

    def test_get_returns_same_job(self):
        job = self.new_job()
        self.assertEqual(self.store.get(job["id"]), job)

    def test_get_unknown_job_raises(self):
        with self.assertRaises(JobNotFound):
            self.store.get("does-not-exist")

    def test_invalid_max_attempts_rejected(self):
        for bad in (0, 6, "3", 2.5):
            with self.assertRaises(ValueError):
                self.new_job(max_attempts=bad)

    def test_duplicate_idempotency_key_rejected(self):
        self.new_job(key="same")
        with self.assertRaises(DuplicateKeyError):
            self.new_job(key="same")
        self.assertEqual(sum(self.store.counts().values()), 1)  # 没有插入第二行

    def test_find_by_key(self):
        job = self.new_job(key="abc")
        self.assertEqual(self.store.find_by_key("abc")["id"], job["id"])
        self.assertIsNone(self.store.find_by_key("missing"))

    def test_fingerprint_ignores_key_order(self):
        a = self.new_job(payload={"csv": "x\n1\n", "max_attempts": 2})
        b = self.new_job(payload={"max_attempts": 2, "csv": "x\n1\n"})
        c = self.new_job(payload={"csv": "x\n2\n", "max_attempts": 2})
        self.assertEqual(a["fingerprint"], b["fingerprint"])
        self.assertNotEqual(a["fingerprint"], c["fingerprint"])

    def test_counts_include_every_state(self):
        self.new_job()
        self.assertEqual(self.store.counts(),
                         {"queued": 1, "running": 0, "succeeded": 0, "failed": 0})

    def test_job_survives_reopen(self):
        job = self.new_job()
        self.store.close()
        self.store = JobStore(self.path, clock=self.clock)
        self.assertEqual(self.store.get(job["id"])["payload"], PAYLOAD)

    def test_database_rejects_unknown_state(self):
        # CHECK 约束：就算绕过 Python 直接写 SQL，也写不进非法状态
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.db.execute(
                "INSERT INTO jobs (id, idempotency_key, fingerprint, payload, state, "
                "max_attempts, created_at, updated_at) VALUES ('x','y','z','{}','paused',3,0,0)")


class TestStateMachine(StoreTestCase):
    def test_success_path(self):
        job = self.new_job()
        running = self.store.mark_running(job["id"])
        self.assertEqual(running["state"], "running")
        self.assertEqual(running["attempts"], 1)
        done = self.store.mark_succeeded(job["id"], {"row_count": 2})
        self.assertEqual(done["state"], "succeeded")
        self.assertEqual(done["result"], {"row_count": 2})
        self.assertGreater(done["updated_at"], job["updated_at"])

    def test_failure_path(self):
        job = self.new_job()
        self.store.mark_running(job["id"])
        failed = self.store.mark_failed(job["id"], "ValueError: bad csv")
        self.assertEqual(failed["state"], "failed")
        self.assertEqual(failed["error"], "ValueError: bad csv")

    def test_job_cannot_be_started_twice(self):
        # 两个 worker 抢同一个任务时，只能有一个成功
        job = self.new_job()
        self.store.mark_running(job["id"])
        with self.assertRaises(InvalidTransition):
            self.store.mark_running(job["id"])
        self.assertEqual(self.store.get(job["id"])["attempts"], 1)

    def test_cannot_finish_a_job_that_is_not_running(self):
        job = self.new_job()
        with self.assertRaises(InvalidTransition):
            self.store.mark_succeeded(job["id"], {})
        with self.assertRaises(InvalidTransition):
            self.store.mark_failed(job["id"], "x")

    def test_transition_on_unknown_job_raises_not_found(self):
        with self.assertRaises(JobNotFound):
            self.store.mark_running("does-not-exist")

    def test_requeue_failed_job(self):
        job = self.new_job()
        self.store.mark_running(job["id"])
        self.store.mark_failed(job["id"], "boom")
        again = self.store.requeue(job["id"])
        self.assertEqual(again["state"], "queued")
        self.assertIsNone(again["error"])
        self.assertEqual(again["attempts"], 1)  # 重新排队不算一次尝试，真正开始运行才算

    def test_requeue_respects_max_attempts(self):
        job = self.new_job(max_attempts=2)
        for _ in range(2):
            self.store.mark_running(job["id"])
            self.store.mark_failed(job["id"], "boom")
            if self.store.get(job["id"])["attempts"] < 2:
                self.store.requeue(job["id"])
        with self.assertRaises(InvalidTransition):
            self.store.requeue(job["id"])

    def test_cannot_requeue_succeeded_job(self):
        job = self.new_job()
        self.store.mark_running(job["id"])
        self.store.mark_succeeded(job["id"], {"ok": True})
        with self.assertRaises(InvalidTransition):
            self.store.requeue(job["id"])

    def test_result_must_be_strict_json(self):
        job = self.new_job()
        self.store.mark_running(job["id"])
        with self.assertRaises(ValueError):
            self.store.mark_succeeded(job["id"], {"mean": float("nan")})
        self.assertEqual(self.store.get(job["id"])["state"], "running")  # 状态不能被改坏

    def test_recover_interrupted_jobs_after_restart(self):
        queued = self.new_job()
        running = self.new_job()
        done = self.new_job()
        self.store.mark_running(running["id"])
        self.store.mark_running(done["id"])
        self.store.mark_succeeded(done["id"], {"ok": True})
        self.store.close()

        self.store = JobStore(self.path, clock=self.clock)  # 模拟服务重启
        self.assertEqual(self.store.recover_interrupted(), 2)
        for job in (queued, running):
            after = self.store.get(job["id"])
            self.assertEqual(after["state"], "failed")
            self.assertIn("restart", after["error"].lower())
        self.assertEqual(self.store.get(done["id"])["state"], "succeeded")


if __name__ == "__main__":
    unittest.main()
