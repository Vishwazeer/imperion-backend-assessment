# Imperion Lead Ingestion, AI Qualification & CRM Sync Engine

A multi-tenant lead pipeline. Signed webhooks are ingested idempotently. Leads are qualified
asynchronously by an LLM, with strict Pydantic validation, through Celery and Redis. Results are
delivered to each tenant's CRM through a transactional outbox, with retries, reconciliation and
replay. PostgreSQL row-level security isolates tenants.

* Design, RLS, state machine, failure handling and the **legacy audit**: [ARCHITECTURE.md](ARCHITECTURE.md)
* How AI was used, and the defects caught in AI output: [AI_WORKFLOW.md](AI_WORKFLOW.md)
* The original assessment brief: [docs/ASSESSMENT_BRIEF.md](docs/ASSESSMENT_BRIEF.md)

Stack: Python 3.11, FastAPI, PostgreSQL 15 (async SQLAlchemy 2.0 + asyncpg, Alembic), Redis 7,
Celery 5 (worker + beat), Docker Compose.

## Prerequisites

* Docker Engine / Docker Desktop with Compose v2 (`docker compose version`)
* Free ports 8000, 8001, 5432, 6379
* No API keys needed. The default LLM is the offline, deterministic mock.

## Quick start (reviewer flow)

```bash
cp .env.example .env
docker compose up --build -d
docker compose exec api pytest -v
```

`docker compose up` boots `postgres`, `redis` and `mock_services`. Next, the one-shot `migrate`
service runs `alembic upgrade head` and seeds two demo tenants. Only after `migrate` exits
successfully do `api`, `worker` and `beat` start. Nobody touches the database by hand, and the app
never calls `create_all()`.

Check it is up:

```bash
docker compose ps                         # migrate: exited (0); others: running/healthy
curl -s localhost:8000/health/ready       # {"status":"ready","checks":{"postgres":"ok","redis":"ok","celery_worker":"ok (1 worker(s))"}}
```

### Migrations

They run automatically through the `migrate` service. To run them by hand:

```bash
docker compose run --rm migrate alembic upgrade head
docker compose run --rm migrate python -m app.scripts.seed     # idempotent
```

## Trigger a sample webhook

Demo tenant `acme` uses the webhook secret `acme-local-secret` and the API key `acme-local-api-key`
(local-only values from `.env.example`). The signature is HMAC-SHA256 over the **exact raw body bytes**.

```bash
BODY='{"external_lead_id":"demo-1","name":"Ada","company":"Example Ltd","email":"ada@example.com","message":"Urgent: need pricing and a demo","source":{"channel":"web"}}'
SIG=$(printf '%s' "$BODY" | openssl dgst -sha256 -hmac 'acme-local-secret' | sed 's/^.* //')

curl -s -i -X POST localhost:8000/v1/webhooks/acme/leads \
  -H "Content-Type: application/json" -H "X-Imperion-Signature: $SIG" \
  -H "X-Idempotency-Key: demo-1" -H "X-Correlation-ID: demo-corr-1" \
  --data-raw "$BODY"
# 202 {"lead_id":"…","status":"accepted","enqueued":true}   (run again: 200 "duplicate", "enqueued":false)

sleep 6   # the mock CRM returns 503 twice before accepting a delivery id
curl -s -H "X-API-Key: acme-local-api-key" "localhost:8000/v1/leads?status=DISPATCHED&tier=HOT"
curl -s -H "X-API-Key: acme-local-api-key" localhost:8000/v1/leads/<lead_id>
curl -s -X POST -H "X-API-Key: acme-local-api-key" localhost:8000/v1/leads/<lead_id>/replay   # 409 unless DISPATCH_FAILED
```

The same flow in PowerShell, without openssl:

```powershell
$body = '{"external_lead_id":"demo-2","email":"ada@example.com","message":"pricing please"}'
$h = [System.Security.Cryptography.HMACSHA256]::new([Text.Encoding]::UTF8.GetBytes('acme-local-secret'))
$sig = -join ($h.ComputeHash([Text.Encoding]::UTF8.GetBytes($body)) | ForEach-Object { $_.ToString('x2') })
Invoke-RestMethod -Method Post -Uri http://localhost:8000/v1/webhooks/acme/leads -ContentType 'application/json' -Headers @{ 'X-Imperion-Signature' = $sig } -Body $body
```

Follow one lead across services: `docker compose logs api worker | grep demo-corr-1`.

## API

| method / path | auth | result |
|---|---|---|
| `POST /v1/webhooks/{tenant_slug}/leads` | `X-Imperion-Signature` (HMAC-SHA256, hex or `sha256=<hex>`) | 202 new, 200 duplicate, 401 bad/missing signature or unknown tenant, 413 > 64 KB, 422 invalid body |
| `GET /v1/leads?status=&tier=&limit=&offset=` | `X-API-Key` | Your tenant's leads with qualification; offset pagination (`limit` ≤ 100) |
| `GET /v1/leads/{lead_id}` | `X-API-Key` | 404 if the lead is missing **or** belongs to another tenant |
| `POST /v1/leads/{lead_id}/replay` | `X-API-Key` | 202 re-enqueued with the same delivery id; 404 other tenant; 409 nothing failed |
| `GET /health` | none | liveness |
| `GET /health/ready` | none | 200 only if Postgres, Redis **and** ≥ 1 Celery worker respond; otherwise 503 |

Optional headers: `X-Idempotency-Key`, `X-Correlation-ID` (echoed back and propagated to the CRM).

## Configuration

Every key is in [.env.example](.env.example), with safe local defaults. Important ones:

| key | default | meaning |
|---|---|---|
| `DATABASE_URL` | `imperion_app@postgres` | **runtime role** (no superuser, no BYPASSRLS) |
| `MIGRATION_DATABASE_URL` | `imperion@postgres` | owner role; used only for migrations, seeding and test fixtures |
| `LLM_PROVIDER` | `mock` | `openai` uses `OPENAI_API_KEY`, `LLM_BASE_URL`, `LLM_MODEL` (any OpenAI-compatible API) |
| `DISPATCH_MAX_ATTEMPTS` | 5 | CRM attempts before `DISPATCH_FAILED` |
| `RECONCILE_SLA_SECONDS` | 60 | how overdue work must be before the Beat sweep re-enqueues it |
| `RECONCILE_INTERVAL_SECONDS` | 15 | Beat period |

To use a real LLM, set `LLM_PROVIDER=openai` and `OPENAI_API_KEY=…` in `.env` (never commit it), then
run `docker compose up -d`. The test suite assumes the mock.

## Tests

| suite | path | needs | what it proves |
|---|---|---|---|
| unit | `tests/unit` | nothing | HMAC, strict LLM schema, self-correction bound, error classification, backoff, delivery id, payload parsing, JSON log shape. LLM/CRM HTTP is faked with `httpx.MockTransport` (**synthetic fixtures**: adapter logic only, not provider behaviour) |
| integration | `tests/integration` | the running compose stack | everything below, against **live** Postgres, Redis, the mock LLM/CRM containers, the api process and the Celery worker. Nothing is mocked |

```bash
docker compose exec api pytest -v                         # everything
docker compose exec api pytest tests/unit -v              # unit only
docker compose exec api pytest tests/integration -v -s    # integration, printing burst/latency numbers
```

Integration tests talk to the API over real HTTP (`http://localhost:8000` inside the `api`
container) and wait for the real worker to change state. If the stack can't be reached (for example
when running `pytest` on the host without compose), the integration tests are **skipped** and report
the reason.

Integration coverage:

* **Webhook edge**: 401 for missing, wrong or unknown-tenant signatures (nothing persisted); 422 for an
  invalid body; **30-request and 50-request `asyncio.gather` bursts** give exactly one 202, the rest 200,
  1 DB row, 1 enqueue (`enqueued: true` once), 1 LLM call and 1 CRM record; the idempotency key;
  edge latency (40 sequential requests, client-measured p50/p95, asserts p50 < 50 ms).
* **Tenant isolation**: A can't list, fetch (404) or replay (404) B's leads; the runtime role is not
  superuser/BYPASSRLS; a raw session with no context sees 0 rows in every table; inserts without
  context, or with the wrong context, fail RLS; `SET LOCAL` doesn't survive pooled-connection reuse
  (same backend PID); worker code with A's context can't qualify or dispatch B's work.
* **Pipeline and chaos**: HOT/WARM/COLD validated; malformed JSON self-corrected (2 LLM calls);
  persistent malformed JSON and schema violations end in `FAILED_PERMANENT` with diagnostics after
  exactly 2 calls; LLM 503s retried with backoff; CRM 503 storm then recovery (attempt log
  503,503,503,200, one delivery id); exhausted delivery → `DISPATCH_FAILED` → replay → `DISPATCHED`
  with the same delivery id; crash after commit (stale `PENDING`) and crash mid-delivery (expired
  `IN_FLIGHT` lease) recovered by the Beat reconcile task; 8 concurrent dispatchers send once; a
  repeated delivery id creates no duplicate; a repeated sweep is safe; a tenant with no CRM is never
  sent to a shared URL.
* **Legacy and observability**: concurrent legacy calls give 1 row and no IntegrityError; a
  cross-tenant external id gets its own lead; duplicates don't overwrite; `forward_to_crm` sends
  `X-Delivery-ID` and reports the real outcome; `/health/ready` checks all three dependencies; the
  correlation id reaches the CRM on every attempt.

### Test results

See [docs/TEST_REPORT.md](docs/TEST_REPORT.md) for the exact command, environment, counts and the
measured latency from the last verified run.

## Repository layout

```
app/
  api/        webhooks.py (edge), leads.py (tenant API), health.py, deps.py (tenant auth + session)
  core/       logging.py (JSON + context), security.py (HMAC, API key hash), retry.py (backoff)
  services/   legacy_processor.py (audited legacy module), llm.py, qualification.py, delivery.py
  workers/    celery_app.py (config + beat schedule), tasks.py
  scripts/    seed.py (demo tenants)
  config.py, db.py (engine + SET LOCAL tenant context), models.py, schemas.py
alembic/      env.py, versions/0001_initial_schema_rls.py (schema, role, RLS, definer functions)
mock_services/ mock LLM + CRM (deterministic failure triggers, stats endpoints)
tests/unit, tests/integration
```

The starter's flat `app/models.py` and `app/config.py` were kept where they were, instead of moving
them into `app/models/` and `app/core/`.
