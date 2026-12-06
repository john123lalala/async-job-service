"""第 4 步：HTTP 接口 + Idempotency-Key 幂等提交。

只跑这一步的测试：
    python3 -m unittest tests.test_api -v
做完以后可以真正启动服务（见 README）：
    python3 -m jobs.api --port 8765

接口：
    POST /jobs              提交任务。请求头必须带 Idempotency-Key，请求体 {"csv": "...", "max_attempts": 3}
                            新任务 → 202；同一个 key + 同样内容 → 200，返回原任务；同一个 key + 不同内容 → 409
    GET  /jobs/<id>         查任务状态 → 200 / 404
    POST /jobs/<id>/retry   重试失败的任务 → 202 / 404 / 409
    GET  /health            运行指标 → 200

异常 → 状态码（README 里有完整对照表）：
    校验失败 400 · 任务不存在 404 · 状态不允许 / key 冲突 409 · 请求体太大 413
    队列满 429（加 Retry-After: 1）· 正在关闭 503 · 其他意外 500
所有响应都是 JSON；出错时是 {"error": "原因"}。
"""
from __future__ import annotations

import argparse
import json
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

from jobs.engine import JobEngine, QueueFull, ShuttingDown
from jobs.store import DuplicateKeyError, InvalidTransition, JobNotFound, JobStore, fingerprint

# ---------- 已经写好的部分 ----------
MAX_CSV_BYTES = 1_000_000
MAX_BODY_BYTES = 2_000_000
PUBLIC_FIELDS = ("id", "state", "attempts", "max_attempts", "created_at", "updated_at", "result", "error")
JOB_PATH = re.compile(r"^/jobs/([0-9a-fA-F-]{1,64})$")
RETRY_PATH = re.compile(r"^/jobs/([0-9a-fA-F-]{1,64})/retry$")


class APIError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status, self.message = status, message


def job_view(job: dict) -> dict:
    return {k: job[k] for k in PUBLIC_FIELDS}


def validate_key(key) -> str:
    if not isinstance(key, str) or not 1 <= len(key) <= 128:
        raise APIError(400, "Idempotency-Key header must contain 1-128 characters")
    return key


def validate_submission(body) -> dict:
    if not isinstance(body, dict) or not set(body) <= {"csv", "max_attempts"} or "csv" not in body:
        raise APIError(400, "Expected a JSON object with csv and optional max_attempts")
    csv_text, attempts = body["csv"], body.get("max_attempts", 3)
    if not isinstance(csv_text, str) or not csv_text or len(csv_text.encode("utf-8")) > MAX_CSV_BYTES:
        raise APIError(400, f"csv must be a nonempty string of at most {MAX_CSV_BYTES} UTF-8 bytes")
    if type(attempts) is not int or not 1 <= attempts <= 5:
        raise APIError(400, "max_attempts must be an integer from 1 to 5")
    return {"csv": csv_text, "max_attempts": attempts}


def _find(engine: JobEngine, key: str):
    with engine.lock:
        return engine.store.find_by_key(key)


def _same_request_or_409(existing: dict, payload: dict) -> dict:
    if existing["fingerprint"] != fingerprint(payload):
        raise APIError(409, "Idempotency-Key already used for a different request")
    return existing


def submit_job(engine: JobEngine, body, key) -> tuple[dict, bool]:
    key = validate_key(key)
    payload = validate_submission(body)
    if not engine.accepting:                      # 关闭后数据库连接也关了，先挡住
        raise APIError(503, "Service is shutting down")
    existing = _find(engine, key)                 # 快路径：重复提交直接返回，不受队列是否已满影响
    if existing:
        return _same_request_or_409(existing, payload), False
    try:
        return engine.submit(payload, key, max_attempts=payload["max_attempts"]), True
    except DuplicateKeyError:                     # 并发时另一个请求抢先插入了同一个 key
        return _same_request_or_409(_find(engine, key), payload), False
    except QueueFull as exc:
        raise APIError(429, str(exc)) from exc
    except ShuttingDown as exc:
        raise APIError(503, str(exc)) from exc


def retry_job(engine: JobEngine, job_id: str) -> dict:
    try:
        return engine.retry(job_id)
    except JobNotFound as exc:
        raise APIError(404, "Job not found") from exc
    except InvalidTransition as exc:
        raise APIError(409, "Only failed jobs with remaining attempts can be retried") from exc
    except QueueFull as exc:
        raise APIError(429, str(exc)) from exc
    except ShuttingDown as exc:
        raise APIError(503, str(exc)) from exc


JOB_PATH = re.compile(r"^/jobs/([0-9a-fA-F-]{1,64})$")
RETRY_PATH = re.compile(r"^/jobs/([0-9a-fA-F-]{1,64})/retry$")


def make_handler(engine: JobEngine):
    class Handler(BaseHTTPRequestHandler):
        def _send(self, status: int, body: dict) -> None:
            data = json.dumps(body, allow_nan=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            if status == 429:
                self.send_header("Retry-After", "1")
            self.end_headers()
            self.wfile.write(data)

        def _read_json(self):
            length = int(self.headers.get("Content-Length") or 0)
            if length > MAX_BODY_BYTES:
                raise APIError(413, "Request body too large")
            try:
                return json.loads(self.rfile.read(length) or b"null")
            except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                raise APIError(400, "Request body must be valid JSON") from exc

        def _handle(self, method: str) -> None:
            path = urlparse(self.path).path
            try:
                if method == "POST" and path == "/jobs":
                    job, created = submit_job(engine, self._read_json(), self.headers.get("Idempotency-Key"))
                    return self._send(202 if created else 200, job_view(job))
                if method == "GET" and path == "/health":
                    return self._send(200, engine.metrics())
                m = JOB_PATH.match(path)
                if method == "GET" and m:
                    try:
                        return self._send(200, job_view(engine.get(m.group(1))))
                    except JobNotFound as exc:
                        raise APIError(404, "Job not found") from exc
                m = RETRY_PATH.match(path)
                if method == "POST" and m:
                    return self._send(202, job_view(retry_job(engine, m.group(1))))
                raise APIError(404, "Not found")
            except APIError as exc:
                self._send(exc.status, {"error": exc.message})
            except Exception:                     # 任何意外都返回 500，而不是直接断开连接
                self._send(500, {"error": "Internal server error"})

        def do_GET(self):
            self._handle("GET")

        def do_POST(self):
            self._handle("POST")

        def log_message(self, *args):  # 测试时不打印访问日志
            pass

    return Handler


def start_server(engine: JobEngine, host: str = "127.0.0.1", port: int = 0):
    server = ThreadingHTTPServer((host, port), make_handler(engine))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, thread


def main() -> None:
    parser = argparse.ArgumentParser(description="Local async CSV profiling service")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--db", default="jobs.sqlite3")
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--queue-size", type=int, default=8)
    args = parser.parse_args()
    engine = JobEngine(JobStore(args.db), workers=args.workers, queue_size=args.queue_size)
    server = ThreadingHTTPServer(("127.0.0.1", args.port), make_handler(engine))
    print(f"Listening on http://127.0.0.1:{args.port}  (Ctrl+C to stop)")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        engine.close()


if __name__ == "__main__":
    main()
