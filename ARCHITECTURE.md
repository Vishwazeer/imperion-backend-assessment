# Architecture

Multi-tenant lead ingestion → async LLM qualification → durable CRM delivery.

## 1. System diagram

```mermaid
flowchart LR
    P[Webhook provider] -- "POST /v1/webhooks/{slug}/leads<br/>X-Imperion-Signature (HMAC-SHA256)" --> API
    subgraph api [FastAPI: api]
      API[webhook edge] --> PG
      API -- "enqueue leads.qualify<br/>(tenant_id, lead_id, correlation header)" --> R
      LAPI["GET /v1/leads, GET /v1/leads/{id}<br/>POST /v1/leads/{id}/replay<br/>(X-API-Key)"] --> PG
      H["GET /health/ready"] --> PG & R & W
    end
    R[(Redis broker)] --> W
    subgraph worker [Celery worker]
      W[leads.qualify] -- "LLM call (no DB tx open)" --> LLM[mock LLM / OpenAI-compatible]
      W -- "1 tx: result + outbox row + status" --> PG
      W -- "enqueue outbox.dispatch" --> R
      D[outbox.dispatch] -- "claim (UPDATE..RETURNING)" --> PG
      D -- "POST + X-Delivery-ID + X-Correlation-ID" --> CRM[tenant CRM / mock CRM]
    end
    B[Celery Beat] -- "outbox.reconcile every 15s" --> R
    PG[(PostgreSQL 15<br/>RLS enforced)]
```

ASCII version of the request path:

```
provider ──HMAC──> api ──INSERT..ON CONFLICT──> postgres (lead INGESTED)
                    └──(only if inserted)──> redis ──> worker: LLM ──> postgres (qualification + outbox, DISPATCH_PENDING)
                                                        └──> redis ──> worker: claim outbox ──> CRM ──> postgres (DISPATCHED / retry / DISPATCH_FAILED)
beat ──every 15s──> reconcile: re-enqueue overdue PENDING, expired IN_FLIGHT, stuck INGESTED
```

Services (`docker-compose.yml`): `postgres`, `redis`, `mock_services` (LLM + CRM), `migrate` (one-shot
`alembic upgrade head` + demo tenant seed), `api`, `worker`, `beat`. `api`/`worker`/`beat` start only
after `migrate` completes successfully.

## 2. Database schema

| table | key columns | constraints |
|---|---|---|
| `tenants` | id, slug, name, webhook_secret, api_key_hash (sha256), crm_webhook_url | slug unique, api_key_hash unique |
| `leads` | tenant_id, external_lead_id, idempotency_key, name, company, email, message, source (jsonb), status, correlation_id, last_error, created_at, updated_at | **unique (tenant_id, external_lead_id)**, unique (tenant_id, idempotency_key), status CHECK |
| `lead_notes` | tenant_id, lead_id, content | FK lead |
| `qualification_results` | tenant_id, lead_id, score, tier, intent_category, reasoning(250), llm_attempts | lead_id unique, score 0–100 CHECK, tier CHECK |
| `outbox_events` | tenant_id, lead_id, event_type, delivery_id, target_url, payload, status, attempts, max_attempts, next_attempt_at, locked_until, last_status_code, last_error, correlation_id, delivered_at | unique (lead_id, event_type), delivery_id unique, status CHECK |
| `delivery_attempts` | tenant_id, outbox_id, attempt_no, outcome, status_code, error, duration_ms, created_at | FK outbox |

Every tenant-owned row carries `tenant_id` explicitly (FK to `tenants`, `ON DELETE CASCADE`).
Schema is created only by Alembic (`alembic/versions/0001_initial_schema_rls.py`); the app never calls
`create_all()`.

## 3. Tenant isolation (RLS)

**Two database identities.**

* `imperion` (owner/superuser): used only by Alembic, the seed script and integration-test fixtures
  (`MIGRATION_DATABASE_URL`).
* `imperion_app` (runtime, `DATABASE_URL`): created by migration 0001 as
  `NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE`. It may `SELECT/INSERT/UPDATE` tenant-owned
  tables, only `SELECT` on `tenants`, and has no DDL rights. The test
  `test_runtime_role_cannot_bypass_rls` asserts `rolsuper = rolbypassrls = false`.

**Policies.** RLS is `ENABLE`d and `FORCE`d on all six tables. Each tenant-owned table has

```sql
USING      (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)
WITH CHECK (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)
```

and `tenants` has `USING (id = …)`. With no context the predicate is NULL, so a session sees zero rows
and every insert fails `WITH CHECK`.

**Setting context.** `app/db.py:set_tenant_context` runs `SET LOCAL app.current_tenant_id = '<uuid>'`
(the value is re-parsed as a `uuid.UUID`, so it can't carry SQL). `SET LOCAL` lasts only for the
current transaction, so a pooled connection can't carry one tenant's context into the next checkout.
`test_tenant_context_does_not_leak_across_pooled_connection_reuse` proves this on the same backend
PID. All tenant work goes through `tenant_session(tenant_id)`, which opens the transaction and sets
the context as its first statement.

**Pre-auth lookups.** Before authentication the tenant isn't known, so three `SECURITY DEFINER` SQL
functions (owned by the owner role, `search_path` pinned, `EXECUTE` granted only to `imperion_app`) are
the only cross-tenant reads the runtime role can perform:

| function | returns | used by |
|---|---|---|
| `app_resolve_webhook_tenant(slug)` | tenant_id, webhook_secret | webhook edge (HMAC) |
| `app_resolve_api_tenant(sha256(api_key))` | tenant_id, slug | `get_current_tenant` dependency |
| `app_list_tenant_ids()` | ids | reconciliation sweep (then per-tenant `SET LOCAL`) |

**API layer.** Every `/v1/leads*` route depends on `get_current_tenant` (an `X-API-Key` header is
mandatory; 401 without it). Routes also filter `Lead.tenant_id == tenant_id` as defence in depth.
Cross-tenant ids return **404**, the same response as a random id.

**Workers.** Task payloads are `(tenant_id, lead_id|outbox_id)` strings. Each task opens its own
`tenant_session(tenant_id)`. Nothing comes from request-local state. A task given tenant A's context
and tenant B's lead id sees nothing and does nothing (`test_worker_code_with_tenant_a_context_cannot_touch_tenant_b`).

## 4. Idempotency and concurrency

**Webhook edge** (`app/api/webhooks.py`):

1. Read raw bytes, then enforce a 64 KB limit (413).
2. Resolve the tenant by slug and verify `X-Imperion-Signature` with `hmac.compare_digest` over the
   raw bytes. A missing signature, a wrong one or an unknown tenant all return the same 401, after
   the same HMAC work (a dummy key is used for unknown slugs). The secret is never logged.
3. Parse JSON and validate with Pydantic (422 on failure).
4. `SET LOCAL` tenant, then `INSERT … ON CONFLICT DO NOTHING RETURNING id`.
   Concurrent duplicates block on the unique index, then no-op. Exactly one request gets a row back.
   The rest read the existing id. No `IntegrityError` can be raised, so none can reach a client.
5. Commit. **Only the request that inserted** enqueues `leads.qualify`, so one logical lead produces
   one job. The response is `202 {"enqueued": true}`; duplicates get `200 {"status":"duplicate"}`.
6. `apply_async` (blocking Redis I/O) runs in the threadpool, so the event loop never blocks. If Redis
   is down, the lead is still durable as `INGESTED` and the reconciler re-enqueues it.

`X-Idempotency-Key` is stored and backed by its own unique index `(tenant_id, idempotency_key)`.

**Qualification task:** the second transaction locks the lead (`SELECT … FOR UPDATE`) and proceeds
only if it is still `INGESTED`. `qualification_results.lead_id` and `outbox_events(lead_id, event_type)`
are unique, so a redelivered task can't create a second result or a second delivery.

**Outbox claim** (`app/services/delivery.py:dispatch_outbox`):

```sql
UPDATE outbox_events SET status='IN_FLIGHT', attempts=attempts+1, locked_until=now()+lease
WHERE id=:id AND tenant_id=:t AND (
      (status='PENDING'   AND next_attempt_at <= now())
   OR (status='IN_FLIGHT' AND locked_until   <  now()))     -- expired lease = crashed worker
RETURNING …
```

Postgres serialises concurrent UPDATEs on a row: exactly one dispatcher gets a row and the others get
nothing (`test_concurrent_dispatch_of_same_outbox_sends_once`: 8 concurrent calls, 1 HTTP attempt).
The HTTP call runs **outside** any transaction. The result is written with a **fencing** predicate
`status='IN_FLIGHT' AND attempts=<my attempt>`. If a slow worker's lease expired and another worker
reclaimed the row, the slow worker's late write is discarded (`dispatch.fenced_out`).

Lease: `DISPATCH_LEASE_SECONDS=30`, six times the HTTP bound (`CRM_TIMEOUT_SECONDS=5`), so a live
worker never loses its lease. A crashed worker's claim becomes reclaimable 30 s later.

## 5. State machine and retry policy

```mermaid
stateDiagram-v2
    [*] --> INGESTED: webhook insert
    INGESTED --> DISPATCH_PENDING: valid LLM result + outbox row (one tx)
    INGESTED --> SCORED: valid result, tenant has no CRM URL
    INGESTED --> FAILED_PERMANENT: malformed x2 / permanent 4xx / transient retries exhausted
    DISPATCH_PENDING --> DISPATCHED: CRM 2xx or 409 (already has this X-Delivery-ID)
    DISPATCH_PENDING --> DISPATCH_PENDING: 429/5xx/timeout, attempts < max (backoff)
    DISPATCH_PENDING --> DISPATCH_FAILED: attempts exhausted or non-retryable 4xx
    DISPATCH_FAILED --> DISPATCH_PENDING: POST /v1/leads/{id}/replay (same delivery id)
```

`SCORED` is a committed state, but for tenants with a CRM it never persists on its own: the
qualification result, the outbox row and `DISPATCH_PENDING` are committed atomically. That atomic
commit is the transactional outbox. Outbox rows have their own states:
`PENDING → IN_FLIGHT → DELIVERED | PENDING (retry) | FAILED`.

| failure | classification | handling |
|---|---|---|
| LLM 429/500/502/503/504, timeout, connection error | transient | Celery `retry`, `countdown = backoff(n)`, max `LLM_MAX_TRANSIENT_RETRIES=5`; then `FAILED_PERMANENT` |
| LLM 200 with invalid JSON / schema violation | malformed | re-ask once with the validation error (**max 2 attempts**), then `FAILED_PERMANENT` |
| LLM other 4xx, missing API key | permanent | `FAILED_PERMANENT` immediately |
| CRM 2xx | success | `DISPATCHED` |
| CRM 409 | duplicate ack | `DISPATCHED` (CRM already holds this delivery id) |
| CRM 429/5xx, timeout, connection error | transient | outbox back to `PENDING`, `next_attempt_at = now + backoff(n)`, re-enqueue with countdown; max `DISPATCH_MAX_ATTEMPTS=5` |
| CRM other 4xx | permanent | `DISPATCH_FAILED` immediately |

`backoff(n) = c/2 + uniform(0, c/2)` with `c = min(cap, base·2^(n-1))` (equal jitter). LLM base 1 s,
cap 20 s. CRM base 1 s, cap 8 s.

Strict output contract (`app/schemas.py:Qualification`): `extra="forbid"`, `strict=True`
(`"85"` and `true` are rejected as scores), score 0–100, tier ∈ {HOT, WARM, COLD},
intent_category 1–100 chars, reasoning 1–250 chars. An HTTP 200 alone is never treated as valid.

**Poison messages / DLQ.** The dead-letter is the `FAILED_PERMANENT` lead status, with the
diagnostic in `leads.last_error` (exception class + cause, e.g.
`MalformedLLMOutput: after 2 attempts: schema_violation: score: Input should be less than or equal to 100`).
A dead-lettered task returns normally, so it is acked and never loops. Failed deliveries are
`DISPATCH_FAILED` with `outbox_events.last_status_code/last_error` and one `delivery_attempts` row per
attempt. Operators can find them with

* `GET /v1/leads?status=FAILED_PERMANENT` or `?status=DISPATCH_FAILED` (per tenant), or
* SQL as owner: `SELECT id, tenant_id, last_error FROM leads WHERE status IN ('FAILED_PERMANENT','DISPATCH_FAILED');`
* logs: `event = qualification.dead_lettered | dispatch.failed`.

## 6. Dual-write durability and recovery

Guarantee: **at-least-once delivery to the CRM, made effectively-once by the deterministic
`X-Delivery-ID`** (`uuid5(namespace, "<lead_id>:crm.lead.qualified")`). Every retry, reconciliation
and replay of the same logical delivery sends the same id. The CRM answers a repeated id with 409,
which we record as delivered.

| crash / outage | what is left in the DB | how it recovers |
|---|---|---|
| api dies after commit, before enqueue | lead `INGESTED` | reconciler: `INGESTED` with `updated_at` older than SLA → re-enqueue qualify |
| worker dies during the LLM call | lead `INGESTED`; message unacked (`acks_late`) | Redis redelivers after visibility timeout; the reconciler also catches it |
| worker dies after the outbox commit, before dispatch | outbox `PENDING` | reconciler: `PENDING` overdue by > SLA → re-enqueue (`test_crash_after_commit_before_delivery_is_recovered`) |
| worker dies mid-HTTP | outbox `IN_FLIGHT`, lease running | lease expires → claimable again → same delivery id (`test_crash_during_delivery_lease_expires_and_is_recovered`) |
| CRM 503 storm | outbox `PENDING` with growing `attempts` | backoff retries, then success (`test_crm_503_storm_then_recovery`) or `DISPATCH_FAILED` → replay |
| retry message lost | outbox `PENDING`, `next_attempt_at` in the past | reconciler |

**Reconciliation** (`outbox.reconcile`, Beat every `RECONCILE_INTERVAL_SECONDS=15`):
for each tenant id (from `app_list_tenant_ids()`), inside that tenant's `SET LOCAL` context, it selects

* outbox `PENDING` with `next_attempt_at < now() − RECONCILE_SLA_SECONDS` (default 60 s),
* outbox `IN_FLIGHT` with `locked_until < now()`,
* leads `INGESTED` with `updated_at < now() − SLA` (transient LLM retries touch `updated_at`, so leads
  under active retry aren't re-enqueued),

and enqueues a dispatch or qualify task for each. The sweep only **enqueues**. All mutual exclusion is
in the claim UPDATE, so running it repeatedly or concurrently is safe
(`test_reconcile_is_safe_to_run_repeatedly`: 3 concurrent sweeps, 1 CRM attempt).

**Replay** (`POST /v1/leads/{id}/replay`, tenant-authenticated): an atomic
`UPDATE … SET status='PENDING', attempts=0 WHERE status='FAILED'` (concurrent replays can't
double-reset it). It refreshes `target_url` from the tenant's current CRM URL, commits, *then*
enqueues. Responses: 404 for an unknown or other tenant's lead, 409 if nothing is in `FAILED`.

## 7. Observability

* JSON logs on stdout from api, worker and beat (`app/core/logging.py`). Each line has `timestamp`,
  `level`, `event` (stable dotted names such as `webhook.accepted`, `webhook.duplicate`,
  `webhook.signature_rejected`, `qualification.validated`, `qualification.transient_retry`,
  `qualification.dead_lettered`, `outbox.created`, `dispatch.claimed`, `dispatch.delivered`,
  `dispatch.retry`, `dispatch.failed`, `reconcile.requeued_dispatch`, `reconcile.sweep_done`),
  `correlation_id`, `tenant_id` and `lead_id`.
* Correlation: the `X-Correlation-ID` request header is used if it matches `[A-Za-z0-9._-]{1,100}`;
  otherwise a new id is generated. It is echoed in the response, stored on the lead and outbox row,
  sent as a Celery message header (`headers={"imperion_correlation_id": …}`, re-sent on `retry`; not `correlation_id`, which Celery
  uses internally for the task id), and sent to
  the CRM as `X-Correlation-ID` (`test_correlation_id_propagates_from_webhook_to_crm`).
* Never logged: webhook secrets, API keys, Authorization headers, raw payloads, email/name/message.
  Keys named like secrets are force-redacted by the formatter. Transport errors log only the
  exception class, because the message can embed the URL.
* `GET /health/ready` runs `SELECT 1` as the runtime role, a Redis `PING`, and a Celery
  `control.ping` (≥ 1 worker must reply), each with a 3 s timeout. It returns 503 with per-check
  detail if any check fails.

## 8. Legacy `legacy_processor.py` audit

The module is kept (`app/services/legacy_processor.py`). Its parsing, persistence and forwarding
responsibilities were split into safe functions that the new pipeline calls directly:

| legacy responsibility | now | used by |
|---|---|---|
| payload parsing | `parse_lead_payload` (Pydantic `LeadWebhookPayload`) | webhook edge |
| tenant lookup + lead upsert | `persist_lead_idempotent` in a tenant-scoped tx | webhook edge |
| outbound payload | `build_crm_payload` | qualification (outbox row) |
| CRM forwarding | `forward_to_crm` (async, classified result) | outbox dispatcher |
| `process_legacy_lead_forward(session, tenant_id, raw_payload, correlation_id)` | compatibility wrapper with the **same signature**; persists idempotently, returns `forwarded: False` | old callers |

Defects found (line numbers refer to the starter version, commit `6c09d7d`):

| # | location | defect / why unsafe | impact | correction | evidence |
|---|---|---|---|---|---|
| L1 | `process_legacy_lead_forward` L80-85 | `requests.post` (blocking, 5 s timeout) inside `async def` | Blocks the event loop: under a burst every request on the worker stalls behind the CRM, so a CRM outage becomes an API outage | `forward_to_crm` uses `httpx.AsyncClient`, and forwarding moved off the request path into the worker; `requests` removed from requirements | `test_legacy_forward_sends_delivery_id_and_reports_real_outcome`, unit `test_crm_outcome_classification` |
| L2 | L36-39 | Lead lookup `WHERE external_lead_id = …` **without tenant_id** | Tenant A sending tenant B's external id read B's lead, **overwrote B's name/email/message**, and forwarded B's lead id to A's CRM (cross-tenant read + write) | Insert/lookup scoped by `tenant_id`, plus RLS on `leads` | `test_legacy_duplicate_does_not_overwrite_and_is_tenant_scoped` |
| L3 | L36-51; starter `models.py` | Check-then-insert, and **no unique constraint** on `(tenant_id, external_lead_id)` | Concurrent retries create duplicate leads (and duplicate CRM records). With a constraint added, the loser gets an unhandled `IntegrityError` (500) | Unique constraints plus `INSERT … ON CONFLICT DO NOTHING RETURNING` | `test_legacy_concurrent_calls_create_one_row_without_integrity_errors` (15 concurrent), `test_concurrency_burst_30/50` |
| L4 | L52-56 | A duplicate delivery **updates** the stored lead | Retried or replayed webhooks mutate data, so the result is order-dependent and not idempotent | Conflicts are a no-op; the stored lead is never overwritten | same test as L2 (`name == "B original"`) |
| L5 | L58-60 | `session.commit()` inside the service, then a network call | Takes transaction ownership from the caller, and commits the DB write before the CRM call with nothing durable recording the pending delivery (classic dual write) | Caller owns the transaction. Delivery intent is an outbox row committed with the qualification | recovery tests in `test_pipeline_and_recovery.py` |
| L6 | L62 `lead.notes` | Lazy relationship load after commit in async SQLAlchemy | Implicit IO outside the greenlet raises `MissingGreenlet`, so the function crashes after already committing | Notes loaded by an explicit query in `build_crm_payload`; relationships declared `lazy="raise"` so the mistake can't silently return | every `DISPATCHED` integration test builds this payload |
| L7 | L78-99 | `except Exception` logs a warning and returns `"forwarded": True` regardless | **Silent loss**: a failed delivery is reported as success, nothing retries, and the lead is gone from the CRM | `CrmResult(outcome=delivered/retry/failed)`; outbox retries and `DISPATCH_FAILED` + replay | `test_exhausted_delivery_fails_then_replay_recovers`, unit classification tests |
| L8 | L74-76 | No `X-Delivery-ID` header | The mock CRM rejects every call with 400 (so L7 hid a 100 % failure rate). Against a real CRM, retries would create duplicate records | Deterministic `uuid5` delivery id, reused by every retry and replay; 409 treated as delivered | `test_crm_503_storm_then_recovery`, `test_repeated_delivery_id_does_not_duplicate_downstream` |
| L9 | L34 | `tenant.crm_webhook_url or settings.MOCK_CRM_URL` | A tenant without a CRM has its leads' PII sent to a shared default endpoint | No fallback: the lead stays `SCORED` with no outbox row | `test_tenant_without_crm_stays_scored` |
| L10 | L22-25, L45-48 | Ad-hoc parsing of an already-parsed dict: `str(None)` → `"None"`, no length limits, and the HMAC can't be computed over a dict | Garbage stored, unbounded fields, and signature verification impossible at this layer | Pydantic `LeadWebhookPayload`; HMAC verified on raw bytes at the edge **before** parsing | unit `test_payload_rejects`, `test_signature_rejection` |
| L11 | L89-93 | Logs `exc` text for CRM failures | `requests`/`httpx` messages can include the full URL, including credentials embedded in a tenant CRM URL | Only the exception class is recorded | unit `test_crm_transport_error_is_retry_and_hides_url` |
| L12 | L27-32 | Tenant looked up by id in an unscoped session; `ValueError(f"Unknown tenant: {tenant_id}")` | Under RLS that lookup returns nothing; it also relied on the caller passing a trustworthy id | The wrapper applies `SET LOCAL` for the given tenant itself; tenant resolution happens only at authenticated edges | `test_legacy_*` run as the RLS-bound runtime role |

## 9. Changes to the supplied mock services

`mock_services/main.py` was extended (and is still the only LLM/CRM used by tests):

* The starter's global "every 7th LLM call returns malformed JSON" rule made assertions depend on
  test order. It's now opt-in (`MOCK_LLM_MALFORMED_EVERY`). Failures are triggered per lead by message
  markers: `TRIGGER_MALFORMED_JSON` (always), `TRIGGER_MALFORMED_ONCE`, `TRIGGER_INVALID_SCHEMA`,
  `TRIGGER_LLM_503` (first 2 calls), `TRIGGER_LLM_429` (first call).
* The tier is chosen by keyword so HOT, WARM and COLD are all reachable.
* CRM: default behaviour is unchanged (503, 503, 200, then 409 for a repeated id). `?fail_first=N`
  sets the storm length per tenant URL, `?delay_ms=` adds latency spikes, and
  `MOCK_CRM_RANDOM_503_RATE` enables random 503s. Once a delivery id has synced it always gets 409,
  even if `fail_first` changes later.
* `/mock-llm/stats?lead_id=` and `/mock-crm/stats?lead_id=|delivery_id=` expose exact per-lead
  counts, so tests can assert "1 LLM call, 1 CRM record".

## 10. Known limitations / deferred

* `webhook_secret` is stored in plaintext in `tenants` (it must be recoverable to compute the HMAC).
  Production would keep it in a KMS/secret manager and store only a reference.
* No dedicated broker-level DLQ queue: the dead-letter is the durable `FAILED_PERMANENT` /
  `DISPATCH_FAILED` status in Postgres, which is queryable and replayable.
* A duplicate qualification task delivered concurrently can make a second LLM call (writes stay
  idempotent through the row lock and unique keys). Only one task is ever enqueued per lead, so
  this needs a broker redelivery.
* Pagination is offset-based (allowed by the brief); a keyset cursor would scale better.
* The OpenAI-compatible adapter is implemented but **not exercised by any test** (the suite is
  offline by design).
