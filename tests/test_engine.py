"""第 3 步的测试：后台 worker 线程 + 有界队列。

只跑这一步：python3 -m unittest tests.test_engine -v
"""
import tempfile
import threading
import time
import unittest
import uuid
from pathlib import Path

from jobs.engine import JobEngine, QueueFull, ShuttingDown
from jobs.store import DuplicateKeyError, InvalidTransition, JobStore

GOOD = {"csv": "x\n1\n2\n3\n"}
BAD = {"csv": "a,b\n1\n"}          # 第 2 行字段数不对，profile_csv 会抛 ValueError


def wait_until(condition, timeout=3.0):
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError("condition not reached in time")
        time.sleep(0.01)




def store_usable_from_other_thread(path) -> bool:
    """第 3 步的前提：JobStore 要能在 worker 线程里使用。"""
    store, errors = JobStore(path), []

    def use():
        try:
            store.counts()
        except Exception as exc:
            errors.append(exc)

    t = threading.Thread(target=use)
    t.start()
    t.join()
    store.close()
    return not errors


class EngineTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "jobs.sqlite3"
        self.engine = None
        if not store_usable_from_other_thread(Path(self.tmp.name) / "thread_check.sqlite3"):
            self.tmp.cleanup()
            self.fail("JobStore 不能在其他线程里用：先在 jobs/store.py 的 sqlite3.connect(...) "
                      "里加上 check_same_thread=False（见 README 第 3 步）")

    def tearDown(self):
        if self.engine is not None and self.engine.accepting:
            self.engine.close()
        self.tmp.cleanup()

    def make(self, **kwargs):
        self.engine = JobEngine(JobStore(self.path), **kwargs)
        return self.engine

    def submit(self, payload=GOOD, **kwargs):
        return self.engine.submit(payload, str(uuid.uuid4()), **kwargs)


class TestProcessing(EngineTestCase):
    def test_job_runs_to_success(self):
        self.make()
        job = self.submit()
        self.assertEqual(job["state"], "queued")
        done = self.engine.wait(job["id"])
        self.assertEqual(done["state"], "succeeded")
        self.assertEqual(done["attempts"], 1)
        self.assertEqual(done["result"]["row_count"], 3)

    def test_processor_error_marks_job_failed(self):
        self.make()
        done = self.engine.wait(self.submit(BAD)["id"])
        self.assertEqual(done["state"], "failed")
        self.assertTrue(done["error"].startswith("ValueError: "))

    def test_invalid_configuration(self):
        for kwargs in ({"workers": 0}, {"queue_size": 0}):
            with self.assertRaises(ValueError):
                JobEngine(JobStore(self.path), **kwargs)

    def test_duplicate_key_is_rejected(self):
        self.make()
        self.engine.submit(GOOD, "same-key")
        with self.assertRaises(DuplicateKeyError):
            self.engine.submit(GOOD, "same-key")


class TestConcurrency(EngineTestCase):
    def test_workers_run_in_parallel_up_to_the_limit(self):
        release = threading.Event()

        def slow(payload):
            release.wait(timeout=3)
            return {"ok": True}

        self.make(processor=slow, workers=2, queue_size=8)
        jobs = [self.submit() for _ in range(3)]
        wait_until(lambda: self.engine.metrics()["active_workers"] == 2)
        m = self.engine.metrics()
        self.assertEqual(m["pending_jobs"], 1)          # 第 3 个还在排队
        self.assertEqual(m["states"]["running"], 2)
        release.set()
        for job in jobs:
            self.assertEqual(self.engine.wait(job["id"])["state"], "succeeded")
        self.assertEqual(self.engine.metrics()["peak_active_workers"], 2)  # 从没超过 2 个

    def test_full_queue_rejects_without_creating_a_job(self):
        release = threading.Event()
        self.make(processor=lambda p: (release.wait(timeout=3), {"ok": True})[1],
                  workers=1, queue_size=1)
        self.submit()                                   # 被唯一的 worker 拿走，变成 running
        wait_until(lambda: self.engine.metrics()["active_workers"] == 1)
        self.submit()                                   # 占满队列（容量 1）
        with self.assertRaises(QueueFull):
            self.submit()
        self.assertEqual(sum(self.engine.metrics()["states"].values()), 2)  # 被拒的那个没写进数据库
        release.set()

    def test_concurrent_submissions_are_thread_safe(self):
        self.make(workers=3, queue_size=50)
        ids, errors = [], []

        def client():
            try:
                ids.append(self.submit()["id"])
            except Exception as exc:  # 记录下来，主线程统一判断
                errors.append(exc)

        threads = [threading.Thread(target=client) for _ in range(20)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        for job_id in ids:
            self.assertEqual(self.engine.wait(job_id)["state"], "succeeded")
        self.assertEqual(self.engine.metrics()["states"]["succeeded"], 20)


class TestRetry(EngineTestCase):
    def test_retry_after_transient_failure(self):
        calls = {"n": 0}

        def flaky(payload):
            calls["n"] += 1
            if calls["n"] == 1:
                raise RuntimeError("temporary outage")
            return {"ok": True}

        self.make(processor=flaky)
        job = self.submit()
        self.assertEqual(self.engine.wait(job["id"])["state"], "failed")
        self.assertEqual(self.engine.retry(job["id"])["state"], "queued")
        done = self.engine.wait(job["id"])
        self.assertEqual(done["state"], "succeeded")
        self.assertEqual(done["attempts"], 2)

    def test_retry_stops_at_max_attempts(self):
        self.make()
        job = self.submit(BAD, max_attempts=1)
        self.engine.wait(job["id"])
        with self.assertRaises(InvalidTransition):
            self.engine.retry(job["id"])

    def test_cannot_retry_succeeded_job(self):
        self.make()
        job = self.submit()
        self.engine.wait(job["id"])
        with self.assertRaises(InvalidTransition):
            self.engine.retry(job["id"])


class TestShutdown(EngineTestCase):
    def test_close_finishes_accepted_jobs(self):
        self.make(workers=1, queue_size=8)
        ids = [self.submit()["id"] for _ in range(5)]
        self.engine.close()                             # 应该等 5 个任务都跑完再退出
        store = JobStore(self.path)
        try:
            self.assertEqual([store.get(i)["state"] for i in ids], ["succeeded"] * 5)
        finally:
            store.close()

    def test_submit_after_close_is_rejected(self):
        self.make()
        self.engine.close()
        with self.assertRaises(ShuttingDown):
            self.submit()

    def test_metrics_report_limits(self):
        self.make(workers=2, queue_size=4)
        m = self.engine.metrics()
        self.assertEqual(m["worker_limit"], 2)
        self.assertEqual(m["queue_limit"], 4)
        self.assertEqual(set(m["states"]), {"queued", "running", "succeeded", "failed"})


if __name__ == "__main__":
    unittest.main()
