# AI-Assisted Engineering Workflow

> **Candidate: read and edit this file before submitting.** The brief requires you to explain and
> defend every line. This file states plainly which parts the AI assistant produced. Add your own
> review findings to §4, and replace §3 with your own sessions if you used others.

## 1. Tools used

| tool | used for |
|---|---|
| Claude Code (desktop app), model Claude Opus 5.5 | reading the brief and starter repo, the design notes in §2, implementation, tests, docs, running the Docker verification |

The whole implementation on branch `feat/implementation` was produced in one Claude Code session.
The brief PDF and starter repository were the inputs. Commits carry a `Co-Authored-By: Claude` trailer.

## 2. Architecture before prompting for code

This design was fixed **before** any implementation code was written, after reading the full brief
and every starter file (including all of `legacy_processor.py`). ARCHITECTURE.md is the expanded
version.

**Schema and ownership.** `tenants` (slug, webhook secret, sha256 of the API key, CRM URL) owns
everything. `leads`, `lead_notes`, `qualification_results`, `outbox_events` and `delivery_attempts`
each carry `tenant_id` explicitly, even where it could be derived through `lead_id`, so a single RLS
predicate applies to every table. Natural keys: `leads (tenant_id, external_lead_id)`,
`leads (tenant_id, idempotency_key)`, `qualification_results (lead_id)`,
`outbox_events (lead_id, event_type)`, `outbox_events (delivery_id)`.

**State transitions.** Lead: `INGESTED → DISPATCH_PENDING → DISPATCHED | DISPATCH_FAILED`, with
`INGESTED → FAILED_PERMANENT` (qualification dead-letter) and `INGESTED → SCORED` (no CRM configured).
Outbox: `PENDING → IN_FLIGHT → DELIVERED | PENDING (retry) | FAILED`. Replay: `FAILED → PENDING`.

**Idempotency and locking.**
* Edge: rely on the unique index, never on a read-then-write check. Use
  `INSERT … ON CONFLICT DO NOTHING RETURNING id`; whoever gets the id back is the only one that enqueues.
* Qualification: `SELECT … FOR UPDATE` on the lead, proceed only from `INGESTED`, unique keys on the
  result and the outbox row.
* Dispatch: claim with one conditional `UPDATE … RETURNING` (PENDING and due, or IN_FLIGHT with an
  expired lease). Make no HTTP call inside a transaction. Write the outcome with a fence on
  `attempts` so a late worker can't overwrite a newer result.

**Transaction boundaries and tenant context.**
* One helper (`tenant_session`) opens a transaction and runs `SET LOCAL app.current_tenant_id`
  first. Nothing tenant-scoped runs outside it.
* Request → task: only `(tenant_id, id)` strings cross the queue, and each task opens its own
  tenant session. The correlation id travels as a Celery header and is also stored on the
  lead/outbox row, so it survives retries and reconciliation.
* The LLM and CRM calls happen *between* transactions, never inside one.

**Outbox, retry, reconciliation.** Qualification result + outbox row + status in one commit. CRM
retries use backoff with jitter and a deterministic `X-Delivery-ID`, where 409 means it was already
delivered. A Beat sweep re-enqueues only overdue work, and the claim UPDATE is the sole mutual
exclusion, so the sweep can run any number of times.

**Security boundaries and failure assumptions.**
* The runtime DB role can't bypass RLS. Pre-auth lookups are narrow `SECURITY DEFINER` functions.
* HMAC is computed over raw bytes with constant-time compare. Unknown tenant and bad signature look
  the same.
* Secrets are never logged.
* Assumptions: Redis can lose an enqueue, a worker can die at any line, the CRM can 503 for minutes
  or accept a request whose response we never see, and the LLM can return HTTP 200 with garbage.

## 3. Session logs

* Main build session (design → implementation → Docker verification):
  [docs/ai-sessions/claude-code-build-session.md](docs/ai-sessions/claude-code-build-session.md).
  This is a **summarized** log. The raw export holds account/machine details, so the candidate should
  export it from the Claude app, redact it, and add it (or a shareable link) next to the summary.

## 4. AI critique and defect-catch log

These are **genuine** defects in code the assistant drafted during this session. Each was found and
fixed before commit or during the verification run. None is invented to meet the count.

### D1 — `hmac.compare_digest` on `str` crashes on attacker-controlled input
* **Suggested:** `hmac.compare_digest(expected_hex, provided_header.lower())`.
* **Why wrong:** given `str` arguments, `compare_digest` raises `TypeError` for non-ASCII
  characters. The header is attacker-controlled, so `X-Imperion-Signature: é…` would turn a clean
  401 into an unhandled 500. That leaks a different behaviour for crafted input, and anyone can
  trigger it.
* **Found by:** reviewing the signature path against "reject missing or invalid signatures with
  401" and asking what an adversarial header could contain.
* **Change:** compare bytes: `compare_digest(expected.encode(), provided.lower().encode("utf-8", "replace"))`.
* **Proof:** `tests/unit/test_security.py::test_non_ascii_header_is_rejected_not_crashing`.

### D2 — Multi-statement SQL in one Alembic `op.execute` under asyncpg
* **Suggested:** one `op.execute("""CREATE FUNCTION a …; CREATE FUNCTION b …; CREATE FUNCTION c …;""")`.
* **Why wrong:** Alembic here runs on an async engine with the asyncpg driver, which sends
  statements as prepared statements. A prepared statement can't contain several commands, so the
  migration would fail on a clean database and break the zero-touch boot.
* **Found by:** reviewing the migration with the driver in mind (the env uses `create_async_engine`).
* **Change:** one `op.execute` per `CREATE FUNCTION` (single `DO $$…$$` blocks are fine, because they
  are one statement).
* **Proof:** the clean-boot `migrate` service exits 0 (`docs/TEST_REPORT.md`); the failure mode was
  reproduced live (see the end of this section).

### D3 — `response.elapsed` used for attempt timing
* **Suggested:** `ms = int(resp.elapsed.total_seconds() * 1000)` in `forward_to_crm`.
* **Why wrong:** `httpx.Response.elapsed` is only set once the transport closes the response. With
  other transports (`MockTransport` here, but also streaming responses) it raises `RuntimeError`. The
  delivery path would crash *after* the CRM accepted the lead, and the result would never be recorded.
* **Found by:** 8 failing unit tests (`test_crm_outcome_classification[*]`) on the first run.
* **Change:** measure with `time.perf_counter()` around the call.
* **Proof:** `tests/unit/test_retry_and_delivery.py` passes (44/44 unit).

### D4 — Replay endpoint enqueued before its transaction committed
* **First draft:** the replay route used the `get_tenant_db` yield dependency, reset the outbox row
  and called `enqueue_dispatch(...)` inside the handler.
* **Why wrong:** a FastAPI yield dependency commits only after the handler returns. A fast worker
  could pick the task up while the row was still `FAILED` in its own snapshot, so the claim would
  fail (`not_claimable`) and the replay would stall until the reconciler's SLA (60 s) passed.
* **Found by:** tracing the transaction boundary of every "write then enqueue" path against the
  rule "enqueue only after commit".
* **Change:** the replay route opens `tenant_session(...)` explicitly, commits, then enqueues.
* **Proof:** `test_exhausted_delivery_fails_then_replay_recovers` reaches `DISPATCHED` right after
  the replay, without waiting for a reconcile sweep.

### D5 — Misleading `queued` flag in the legacy compatibility wrapper
* **Suggested:** return `"queued": created` from `process_legacy_lead_forward`.
* **Why wrong:** the wrapper never enqueues anything. Callers would read `queued: true` and skip
  enqueueing, which loses the lead silently. That is the same class of bug as legacy defect L7
  ("forwarded: True" on failure).
* **Found by:** reviewing the wrapper's return contract against what it actually does.
* **Change:** the flag was removed; the docstring states the caller must enqueue when `created`.
* **Proof:** `test_legacy_concurrent_calls_create_one_row_without_integrity_errors` asserts
  `forwarded is False`; code review.

The following were caught only by running the **live Docker stack**. They show why the integration
suite matters.

### D6 — Celery `correlation_id` header collided with Celery's own message property
* **Suggested:** `apply_async(..., headers={"correlation_id": cid})` and `self.request.get("correlation_id")`.
* **Why wrong:** Celery's message protocol already has a `correlation_id` property, which it sets to
  the **task id**. On the worker, `request.get("correlation_id")` returned the task id, so the CRM
  got a random uuid as `X-Correlation-ID`. Tracing was silently broken; nothing crashed.
* **Found by:** the live integration test
  `test_correlation_id_propagates_from_webhook_to_crm` failed: expected `it-4eb8c82378a9`, got
  `36a964fe-da3a-…`.
* **Change:** a dedicated header name `imperion_correlation_id` (`CID_HEADER` in `app/workers/tasks.py`),
  with a comment explaining the collision.
* **Proof:** the same test passes. Worker logs show `"event": "dispatch.delivered", "correlation_id": "it-…"`.

### D7 — Unpinned transitive dependency broke the worker at boot
* **Suggested:** pin `celery[redis]==5.4.0` and `redis==5.2.1` but not `kombu`.
* **Why wrong:** pip resolved the newest `kombu`, whose Redis transport requires `redis-py>=6.1`.
  The worker died with `VersionMismatch` at startup. The API still booted, so only a deep readiness
  check would notice.
* **Found by:** `/health/ready` returned `{"celery_worker":"error: VersionMismatch"}` on the first
  `docker compose up` (the readiness check did its job), confirmed in `docker compose logs worker`.
* **Change:** pinned `kombu==5.4.2` (the release matching Celery 5.4.0).
* **Proof:** a clean rebuild gives `/health/ready` → `ready`, with 1 worker.

### D8 — Alembic could not import the app package
* **Suggested:** an `alembic.ini` without `prepend_sys_path`.
* **Why wrong:** the `alembic` console script doesn't put the working directory on `sys.path`, so
  `from app.config import settings` in `env.py` failed (`ModuleNotFoundError: No module named 'app'`).
  The `migrate` service exited 1 and api/worker/beat never started.
* **Found by:** the first `docker compose up` (`service "migrate" didn't complete successfully`).
* **Change:** `prepend_sys_path = .` in `alembic.ini`.
* **Proof:** a clean boot gives `migrate` exit 0 (`docs/TEST_REPORT.md`).

### D9 — Test fixtures and tests on different event loops (misleading failures)
* **Suggested:** session-scoped async fixtures (engines, HTTP clients), plus a
  `pytest_collection_modifyitems` hook adding `asyncio(loop_scope="session")` markers to tests.
* **Why wrong:** under `asyncio_mode=auto` the auto-added function-scope marker took precedence,
  so each test ran on its own loop while the fixtures' connections lived on the session loop. That
  produced 14 failures and 8 errors of `RuntimeError: Event loop is closed`, none of them about the
  application. A test suite that fails for infrastructure reasons hides real regressions.
* **Found by:** the first live run; each failing test passed when run on its own.
* **Change:** each integration module declares
  `pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]`; the hook was removed.
* **Proof:** 81/81 pass from a clean start.

D2 was also checked against the live database rather than assumed: running `SELECT 1; SELECT 2;`
through the same async engine raises
`PostgresSyntaxError: cannot insert multiple commands into a prepared statement`.

## 5. How AI output was constrained

* The design (§2) came first. Each prompt named the invariant to keep (for example "only the
  inserting request enqueues", "no HTTP inside a transaction").
* Every enqueue site, transaction boundary and RLS bypass path was reviewed by hand against §2.
* Tests are adversarial and run against live services. No database or Redis mocks are used in the
  integration suite, so a passing test can't come from a mocked happy path.
* Synthetic evidence (`httpx.MockTransport` unit tests, mock LLM/CRM containers) is labelled as
  such in README.md. It doesn't prove the behaviour of real providers.
