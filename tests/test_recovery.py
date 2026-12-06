"""第 5 步的测试：崩溃重启恢复 + 重试上限 + 并发重复提交。

只跑这一步：python3 -m unittest tests.test_recovery -v
（会用到第 4 步的 submit_job 和 HTTP 服务，第 4 步没做完时一部分测试会报错。）
"""
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
import uuid
from pathlib import Path

from jobs.api import APIError, start_server, submit_job
from jobs.engine import JobEngine
from jobs.store import RESTART_ERROR, InvalidTransition, JobStore

BODY = {"csv": "x\n1\n2\n3\n", "max_attempts": 3}


class RecoveryTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "jobs.sqlite3"
        self.engine = None

    def tearDown(self):
        if self.engine is not None and self.engine.accepting:
            self.engine.close()
        self.tmp.cleanup()

    def leave_behind(self, *, running: bool, max_attempts: int = 3) -> str:
        """模拟上一个进程崩溃：任务停在 queued 或 running，数据库连接直接断开，没有正常关闭。"""
        store = JobStore(self.path)
        job = store.create({"csv": "x\n1\n2\n", "max_attempts": max_attempts},
                           str(uuid.uuid4()), max_attempts=max_attempts)
        if running:
            store.mark_running(job["id"])
        store.close()
        return job["id"]


class TestRestartRecovery(RecoveryTestCase):
    def test_interrupted_jobs_become_failed_on_start(self):
        running = self.leave_behind(running=True)
        queued = self.leave_behind(running=False)
        self.engine = JobEngine(JobStore(self.path))
        self.assertEqual(self.engine.recovered_on_start, 2)
        for job_id in (running, queued):
            job = self.engine.get(job_id)
            self.assertEqual(job["state"], "failed")
            self.assertEqual(job["error"], RESTART_ERROR)

    def test_recovered_job_can_be_retried_to_success(self):
        job_id = self.leave_behind(running=True)
        self.engine = JobEngine(JobStore(self.path))
        self.engine.retry(job_id)
        done = self.engine.wait(job_id)
        self.assertEqual(done["state"], "succeeded")
        self.assertEqual(done["attempts"], 2)       # 被打断的那次也算一次尝试

    def test_job_that_never_started_keeps_its_attempts(self):
        job_id = self.leave_behind(running=False)
        self.engine = JobEngine(JobStore(self.path))
        self.engine.retry(job_id)
        self.assertEqual(self.engine.wait(job_id)["attempts"], 1)

    def test_exhausted_job_cannot_be_retried_after_restart(self):
        job_id = self.leave_behind(running=True, max_attempts=1)
        self.engine = JobEngine(JobStore(self.path))
        with self.assertRaises(InvalidTransition):
            self.engine.retry(job_id)

    def test_finished_jobs_are_untouched_by_restart(self):
        self.engine = JobEngine(JobStore(self.path))
        job, _ = submit_job(self.engine, BODY, "k1")
        self.engine.wait(job["id"])
        self.engine.close()
        self.engine = JobEngine(JobStore(self.path))
        self.assertEqual(self.engine.recovered_on_start, 0)
        self.assertEqual(self.engine.get(job["id"])["state"], "succeeded")

    def test_clean_restart_keeps_idempotency(self):
        # 重启后，同一个 key + 同样内容仍然返回原来的任务，不会重新执行
        self.engine = JobEngine(JobStore(self.path))
        first, _ = submit_job(self.engine, BODY, "k1")
        self.engine.wait(first["id"])
        self.engine.close()
        self.engine = JobEngine(JobStore(self.path))
        again, created = submit_job(self.engine, BODY, "k1")
        self.assertFalse(created)
        self.assertEqual(again["id"], first["id"])


class TestConcurrentDuplicates(RecoveryTestCase):
    def counting_engine(self, **kwargs):
        self.calls = 0
        lock = threading.Lock()

        def processor(payload):
            with lock:
                self.calls += 1
            return {"ok": True}

        self.engine = JobEngine(JobStore(self.path), processor=processor, **kwargs)

    def run_concurrently(self, n, fn):
        barrier, results = threading.Barrier(n), [None] * n

        def worker(i):
            barrier.wait()                            # 让所有线程尽量同一时刻出发
            try:
                results[i] = ("ok", fn(i))
            except Exception as exc:
                results[i] = ("error", exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(n)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        return results

    def test_30_concurrent_duplicates_execute_once(self):
        self.counting_engine(workers=3, queue_size=50)
        results = self.run_concurrently(30, lambda i: submit_job(self.engine, BODY, "same-key"))
        self.assertTrue(all(kind == "ok" for kind, _ in results), results)
        ids = {value[0]["id"] for _, value in results}
        created = [value[1] for _, value in results]
        self.assertEqual(len(ids), 1)                 # 30 个请求拿到的是同一个任务
        self.assertEqual(created.count(True), 1)      # 只有一个是新建的
        job_id = ids.pop()
        self.assertEqual(self.engine.wait(job_id)["state"], "succeeded")
        self.engine.close()
        self.assertEqual(self.calls, 1)               # processor 只执行了一次

    def test_race_between_lookup_and_insert_is_handled(self):
        # 并发竞态不一定每次都能撞上，这里人为制造一次：
        # submit_job 查 key 时还没有任务，但在它插入之前，「另一个请求」抢先插入了同一个 key。
        self.counting_engine()
        real_submit = self.engine.submit

        def racing_submit(payload, key, max_attempts=3):
            real_submit(payload, key, max_attempts)          # 另一个请求抢先完成
            return real_submit(payload, key, max_attempts)   # 本请求再插入，撞上 UNIQUE 约束

        self.engine.submit = racing_submit
        job, created = submit_job(self.engine, BODY, "raced-key")
        self.assertFalse(created)
        self.assertEqual(sum(self.engine.metrics()["states"].values()), 1)

    def test_concurrent_same_key_with_different_bodies(self):
        self.counting_engine(workers=2, queue_size=50)
        results = self.run_concurrently(
            10, lambda i: submit_job(self.engine, {"csv": f"x\n{i}\n"}, "contested-key"))
        winners = [value for kind, value in results if kind == "ok"]
        losers = [value for kind, value in results if kind == "error"]
        self.assertEqual(len(winners), 1)
        self.assertTrue(all(isinstance(e, APIError) and e.status == 409 for e in losers), losers)
        self.assertEqual(sum(self.engine.metrics()["states"].values()), 1)


class TestHTTPAfterRestart(RecoveryTestCase):
    def test_client_sees_restart_error_and_can_retry(self):
        job_id = self.leave_behind(running=True)
        self.engine = JobEngine(JobStore(self.path))
        server, _ = start_server(self.engine, port=0)
        base = f"http://127.0.0.1:{server.server_address[1]}"
        try:
            with urllib.request.urlopen(f"{base}/jobs/{job_id}", timeout=5) as resp:
                job = json.loads(resp.read())
            self.assertEqual(job["state"], "failed")
            self.assertIn("restart", job["error"].lower())
            req = urllib.request.Request(f"{base}/jobs/{job_id}/retry", data=b"", method="POST")
            with urllib.request.urlopen(req, timeout=5) as resp:
                self.assertEqual(resp.status, 202)
            self.assertEqual(self.engine.wait(job_id)["state"], "succeeded")
        finally:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
