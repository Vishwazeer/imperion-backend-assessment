# Test report

Last verified run: **2026-12-02**, clean start (volumes wiped), branch `feat/implementation`.

## Command

```bash
docker compose down -v          # clean slate: no DB volume, no leftover data
cp .env.example .env
docker compose up --build -d
docker compose exec api pytest -v -s
```

## Environment

| item | value |
|---|---|
| host | Windows 11, Docker Desktop, engine 29.10.1 (Linux VM on WSL2), Compose 5.8.1 |
| test runner | inside the `api` container: Python 3.11.18, pytest 8.3.4, pytest-asyncio 0.24.0 |
| services running | `postgres` (PostgreSQL 15.20), `redis` (7.4.12), `mock_services` (mock LLM + CRM), `api` (uvicorn, 1 process), `worker` (Celery 5.4.0, prefork ×4), `beat`; `migrate` exited 0 |
| app libs | FastAPI 0.115.6, SQLAlchemy 2.0.36 (asyncpg 0.30.0), Alembic 1.14.0 |
| LLM | `LLM_PROVIDER=mock` (offline, deterministic) |

## Result

```
collected 81 items
============================= 81 passed in 53.89s ==============================
```

| suite | collected | passed | skipped | failed | errored | kind of evidence |
|---|---|---|---|---|---|---|
| `tests/unit` | 44 | 44 | 0 | 0 | 0 | pure logic. LLM/CRM HTTP faked with `httpx.MockTransport` (**synthetic fixture**) |
| `tests/integration` | 37 | 37 | 0 | 0 | 0 | **live** Postgres, Redis, mock LLM/CRM containers, api process, Celery worker and Beat code path. No DB/Redis mocks |
| **total** | **81** | **81** | 0 | 0 | 0 | |

No tests are skipped in the Docker run. If you run `pytest` on the host *without* the compose stack,
the 37 integration tests skip with the reason `live stack not reachable … run via docker compose`.
The unit tests still run.

## Measurements (printed by the tests with `-s`)

```
[burst n=30] completed in 975 ms; codes={200: 29, 202: 1}
[burst n=50] completed in 543 ms; codes={200: 49, 202: 1}
[edge latency] n=40 p50=19.3ms p95=24.9ms max=124.0ms
```

* **Edge latency** (`test_edge_latency`): 40 sequential signed webhooks, each creating a new lead
  (HMAC + insert + enqueue to Redis), timed on the client with `time.perf_counter()` around each
  `httpx` call. Client and server are both in the Docker network (client in the `api` container
  against uvicorn on localhost:8000). **p50 19.3 ms, p95 24.9 ms**. The test asserts p50 < 50 ms.
  The max of 124 ms was a single outlier.
* **Bursts** (`test_concurrency_burst_30/50`): all N requests are started together with
  `asyncio.gather` from one client against one uvicorn process. The figures are wall time until
  the *last response*, not arrival spread. Every run gave exactly one 202, N−1 × 200, one DB row,
  one `enqueued: true`, one LLM call (mock per-lead counter) and one CRM record (mock per-lead
  delivery ids).
* These numbers come from a developer laptop under Docker Desktop. They don't represent production
  capacity.

## What is *not* proven by this suite

* Real LLM provider behaviour: the OpenAI-compatible adapter path is implemented but no test runs it.
* Real CRM behaviour: the mock CRM's 409-on-repeated-delivery-id is an assumption about downstream
  idempotency.
* SIGKILL of a live worker process: crash scenarios are reproduced by building the exact DB state a
  crash leaves (stale `PENDING`, expired `IN_FLIGHT` lease) and running the real reconcile task in
  the real worker. No process is killed mid-request.
