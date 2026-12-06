"""第 4 步的测试：HTTP 接口 + Idempotency-Key 幂等提交。

只跑这一步：python3 -m unittest tests.test_api -v
"""
import json
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from jobs.api import APIError, start_server, submit_job, validate_submission
from jobs.engine import JobEngine
from jobs.store import JobStore

BODY = {"csv": "x\n1\n2\n3\n", "max_attempts": 3}
BAD_CSV = {"csv": "a,b\n1\n", "max_attempts": 1}


class TestSubmitLogic(unittest.TestCase):
    """不经过 HTTP，直接测幂等和校验逻辑。"""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.engine = JobEngine(JobStore(Path(self.tmp.name) / "jobs.sqlite3"))

    def tearDown(self):
        if self.engine.accepting:
            self.engine.close()
        self.tmp.cleanup()

    def test_validation_errors_are_400(self):
        for bad in (None, [], {}, {"csv": ""}, {"csv": 123}, {"csv": "x\n1\n", "extra": 1},
                    {"csv": "x\n1\n", "max_attempts": 0}, {"csv": "x\n1\n", "max_attempts": 6},
                    {"csv": "x\n1\n", "max_attempts": "3"}, {"csv": "x" * 1_000_001}):
            with self.assertRaises(APIError) as ctx:
                validate_submission(bad)
            self.assertEqual(ctx.exception.status, 400, bad if not isinstance(bad, dict) else list(bad))

    def test_max_attempts_defaults_to_3(self):
        self.assertEqual(validate_submission({"csv": "x\n1\n"})["max_attempts"], 3)

    def test_bad_idempotency_keys_are_400(self):
        for key in (None, "", "k" * 129):
            with self.assertRaises(APIError) as ctx:
                submit_job(self.engine, BODY, key)
            self.assertEqual(ctx.exception.status, 400)

    def test_new_submission_is_created(self):
        job, created = submit_job(self.engine, BODY, "k1")
        self.assertTrue(created)
        self.assertEqual(job["state"], "queued")

    def test_same_key_same_body_returns_the_original_job(self):
        first, _ = submit_job(self.engine, BODY, "k1")
        self.engine.wait(first["id"])
        again, created = submit_job(self.engine, BODY, "k1")
        self.assertFalse(created)
        self.assertEqual(again["id"], first["id"])
        self.assertEqual(sum(self.engine.metrics()["states"].values()), 1)

    def test_key_order_in_body_does_not_matter(self):
        first, _ = submit_job(self.engine, {"csv": "x\n1\n", "max_attempts": 2}, "k1")
        again, created = submit_job(self.engine, {"max_attempts": 2, "csv": "x\n1\n"}, "k1")
        self.assertFalse(created)
        self.assertEqual(again["id"], first["id"])

    def test_omitted_default_matches_explicit_default(self):
        first, _ = submit_job(self.engine, {"csv": "x\n1\n"}, "k1")
        again, created = submit_job(self.engine, {"csv": "x\n1\n", "max_attempts": 3}, "k1")
        self.assertFalse(created)
        self.assertEqual(again["id"], first["id"])

    def test_same_key_different_body_is_409(self):
        submit_job(self.engine, BODY, "k1")
        with self.assertRaises(APIError) as ctx:
            submit_job(self.engine, {"csv": "x\n9\n"}, "k1")
        self.assertEqual(ctx.exception.status, 409)
        self.assertEqual(sum(self.engine.metrics()["states"].values()), 1)


class HTTPTestCase(unittest.TestCase):
    """启动真正的本地 HTTP 服务（端口随机），用 urllib 发请求。"""

    def start(self, **engine_kwargs):
        self.tmp = tempfile.TemporaryDirectory()
        self.engine = JobEngine(JobStore(Path(self.tmp.name) / "jobs.sqlite3"), **engine_kwargs)
        self.server, _ = start_server(self.engine, port=0)
        self.base = f"http://127.0.0.1:{self.server.server_address[1]}"

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        if self.engine.accepting:
            self.engine.close()
        self.tmp.cleanup()

    def request(self, method, path, body=None, key=None, raw=None):
        data = raw if raw is not None else (None if body is None else json.dumps(body).encode())
        req = urllib.request.Request(self.base + path, data=data, method=method)
        req.add_header("Content-Type", "application/json")
        if key is not None:
            req.add_header("Idempotency-Key", key)
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read()), resp.headers
        except urllib.error.HTTPError as err:
            return err.code, json.loads(err.read()), err.headers

    def poll(self, job_id, timeout=3.0):
        deadline = time.monotonic() + timeout
        while True:
            status, job, _ = self.request("GET", f"/jobs/{job_id}")
            if job["state"] in ("succeeded", "failed"):
                return job
            if time.monotonic() > deadline:
                raise AssertionError(f"job still {job['state']}")
            time.sleep(0.02)


class TestHTTP(HTTPTestCase):
    def setUp(self):
        self.start()

    def test_submit_then_poll_until_done(self):
        status, job, _ = self.request("POST", "/jobs", BODY, key="k1")
        self.assertEqual(status, 202)
        self.assertEqual(set(job), {"id", "state", "attempts", "max_attempts",
                                    "created_at", "updated_at", "result", "error"})  # 不泄露 payload / key / fingerprint
        done = self.poll(job["id"])
        self.assertEqual(done["state"], "succeeded")
        self.assertEqual(done["result"]["row_count"], 3)

    def test_duplicate_submission_returns_200_and_same_job(self):
        _, first, _ = self.request("POST", "/jobs", BODY, key="k1")
        status, again, _ = self.request("POST", "/jobs", BODY, key="k1")
        self.assertEqual(status, 200)
        self.assertEqual(again["id"], first["id"])

    def test_conflicting_submission_returns_409(self):
        self.request("POST", "/jobs", BODY, key="k1")
        status, body, _ = self.request("POST", "/jobs", {"csv": "x\n9\n"}, key="k1")
        self.assertEqual(status, 409)
        self.assertIn("error", body)

    def test_missing_idempotency_key_returns_400(self):
        status, body, _ = self.request("POST", "/jobs", BODY)
        self.assertEqual(status, 400)
        self.assertIn("error", body)

    def test_invalid_json_returns_400(self):
        status, _, _ = self.request("POST", "/jobs", raw=b"{not json", key="k1")
        self.assertEqual(status, 400)

    def test_unknown_job_and_unknown_path_return_404(self):
        self.assertEqual(self.request("GET", "/jobs/00000000-0000-0000-0000-000000000000")[0], 404)
        self.assertEqual(self.request("GET", "/nope")[0], 404)

    def test_retry_failed_job_and_refuse_retrying_succeeded_job(self):
        _, bad, _ = self.request("POST", "/jobs", {"csv": "a,b\n1\n", "max_attempts": 2}, key="bad")
        self.assertEqual(self.poll(bad["id"])["state"], "failed")
        status, retried, _ = self.request("POST", f"/jobs/{bad['id']}/retry")
        self.assertEqual(status, 202)
        self.assertEqual(retried["state"], "queued")
        self.assertEqual(self.poll(bad["id"])["attempts"], 2)
        self.assertEqual(self.request("POST", f"/jobs/{bad['id']}/retry")[0], 409)  # 次数用完

        _, good, _ = self.request("POST", "/jobs", BODY, key="good")
        self.poll(good["id"])
        self.assertEqual(self.request("POST", f"/jobs/{good['id']}/retry")[0], 409)

    def test_health_reports_metrics(self):
        status, body, _ = self.request("GET", "/health")
        self.assertEqual(status, 200)
        self.assertEqual(body["worker_limit"], 2)
        self.assertIn("states", body)


class TestBackpressureAndShutdown(HTTPTestCase):
    def test_full_queue_returns_429_with_retry_after(self):
        release = threading.Event()
        self.start(processor=lambda p: (release.wait(timeout=3), {"ok": True})[1], workers=1, queue_size=1)
        try:
            self.request("POST", "/jobs", BODY, key="a")
            deadline = time.monotonic() + 3
            while self.engine.metrics()["active_workers"] != 1:
                self.assertLess(time.monotonic(), deadline)
                time.sleep(0.01)
            self.request("POST", "/jobs", BODY, key="b")                  # 占满队列
            status, body, headers = self.request("POST", "/jobs", BODY, key="c")
            self.assertEqual(status, 429)
            self.assertEqual(headers["Retry-After"], "1")
            # 已经存在的 key 重复提交，就算队列满了也应该直接返回原任务
            self.assertEqual(self.request("POST", "/jobs", BODY, key="b")[0], 200)
        finally:
            release.set()

    def test_returns_503_when_shutting_down(self):
        self.start()
        self.engine.close()
        status, _, _ = self.request("POST", "/jobs", BODY, key="late")
        self.assertEqual(status, 503)


if __name__ == "__main__":
    unittest.main()
