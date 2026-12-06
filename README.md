# Async CSV Job Service

A small, single-process job service written in pure Python (standard library only). Clients submit CSV profiling jobs over an HTTP/JSON API; jobs are persisted in SQLite and processed by a pool of worker threads that pull from a bounded queue.

The workload itself is simple (per-column statistics for a CSV table). The point of the project is the reliability patterns around it: idempotent submission, explicit state transitions, backpressure, bounded retries, crash recovery, and tests that prove each of them.

## Features

- **HTTP/JSON API** built on `http.server`: submit, poll, retry, health.
- **SQLite persistence** with a database-enforced state machine (`queued → running → succeeded / failed`).
- **Atomic state transitions** using conditional updates (`UPDATE ... WHERE id = ? AND state = ?`), so two workers can never start the same job.
- **Bounded worker pool and bounded queue**: when the queue is full, the API returns `429` with `Retry-After`.
- **Idempotency-Key**: the same key with the same body returns the original job (`200`); the same key with a different body returns `409`. Concurrent duplicates are resolved by a `UNIQUE` constraint.
- **Bounded retries** (`max_attempts` from 1 to 5), enforced across restarts.
- **Crash recovery**: on startup, jobs left `queued` or `running` by a crashed process are marked `failed` and become retryable.
- **Graceful shutdown**: stop accepting work, drain accepted jobs, then stop the workers.
- **76 automated tests**, including 30 concurrent duplicate submissions producing exactly one execution, and a deterministic test for the lookup/insert race.

## Architecture

```
 HTTP client
     │  POST /jobs  (Idempotency-Key)
     ▼
 jobs/api.py ──── validate, idempotency check, map errors to status codes
     │
     ▼
 jobs/engine.py ── bounded queue.Queue ──▶ worker threads (N)
     │                                        │ mark_running → process → mark_succeeded / mark_failed
     ▼                                        ▼
 jobs/store.py ─── SQLite: jobs table, CHECK-constrained states, conditional transitions
     │
     ▼
 jobs/csv_profile.py ── the workload: per-column CSV statistics
```

## API

| Method | Path | Result |
|---|---|---|
| `POST` | `/jobs` | `202` new job · `200` duplicate (original job) · `400` invalid body or key · `409` key reused with a different body · `413` body too large · `429` queue full · `503` shutting down |
| `GET` | `/jobs/<id>` | `200` job · `404` not found |
| `POST` | `/jobs/<id>/retry` | `202` re-queued · `404` not found · `409` not failed or attempts exhausted · `429` · `503` |
| `GET` | `/health` | `200` state counts, active/peak workers, queue size and limits |

Request body for `POST /jobs`:

```json
{"csv": "batch,latency\na,10\nb,20\n", "max_attempts": 3}
```

Errors are returned as `{"error": "..."}`.

## Quick start

Requires Python 3.10+. No third-party packages.

```bash
python3 -m jobs.api --port 8765
```

In another terminal:

```bash
curl -X POST localhost:8765/jobs -H "Idempotency-Key: demo-1" \
     -d '{"csv":"batch,latency\na,10\nb,20\nc,\n"}'
curl localhost:8765/jobs/<job-id>
curl localhost:8765/health
```

## Tests

```bash
python3 -m unittest discover -s tests -v
```

| File | Covers |
|---|---|
| `tests/test_csv_profile.py` | CSV parsing, missing / non-numeric / non-finite values, input limits |
| `tests/test_store.py` | Schema constraints, persistence, every allowed and forbidden state transition |
| `tests/test_engine.py` | Parallelism up to the worker limit, queue backpressure, retries, graceful shutdown, thread-safe submission |
| `tests/test_api.py` | Validation, idempotency rules, HTTP status codes, `Retry-After`, 503 during shutdown |
| `tests/test_recovery.py` | Crash recovery, retry limits after restart, 30 concurrent duplicates → one execution, deterministic race test |

## Design notes

- **Compare-and-set instead of read-then-write.** Each transition is a single conditional `UPDATE`; `rowcount == 1` means the transition happened. This removes the window between checking a state and changing it.
- **Two layers of idempotency.** The API looks up the key first (fast path, works even when the queue is full). If two requests race past the lookup, the `UNIQUE` constraint rejects the second insert, and the loser returns the winner's job or a `409`.
- **Recovery marks jobs failed instead of re-running them automatically.** The queue lives in memory, so a crash loses it. Marking interrupted jobs as `failed` makes the loss visible and lets the client decide whether re-running is safe.
- **Lock scope.** One lock guards the shared SQLite connection and counters; the actual processing runs outside the lock so workers execute in parallel.
- **Race conditions are tested deterministically.** Besides a 30-thread stress test, one test forces the lookup/insert race on every run instead of relying on timing.

## Limitations

This is a local, single-process prototype, not a production service:

- One process, an in-memory queue, and one SQLite connection behind a lock. Running several instances against the same database is not supported.
- No authentication, rate limiting, request timeouts, or TLS. The server binds to `127.0.0.1`.
- Retries are manual; there is no automatic backoff.

## Project layout

```
jobs/
  csv_profile.py   per-column CSV statistics
  store.py         SQLite persistence and state machine
  engine.py        bounded queue and worker threads
  api.py           HTTP server, validation, idempotency
tests/             76 unittest tests
```
