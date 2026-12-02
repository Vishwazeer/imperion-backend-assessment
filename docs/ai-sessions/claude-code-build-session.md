# Session log: Claude Code build session (2026-12-02)

> **This is a summary, not a verbatim export.** The raw transcript includes account and machine
> details, so it isn't committed. The full transcript can be exported from the Claude desktop app
> (session menu → Export). Redact it before adding it here, and add a shareable link if you have one.

**Tool:** Claude Code desktop app, model Claude Opus 5.5.
**Candidate prompt (verbatim):** "There's a document with all the project instructions. That is just a
dummy outline of how the project should be. Build the whole project."
plus the style skills `/caveman` (terse replies), `/ponytail` (smallest complete change) and
`/awesome-design-md` (UI design systems; not applicable, there is no UI).

## Timeline

| # | phase | what happened | key decisions / outputs |
|---|---|---|---|
| 1 | read | Read all 15 pages of the brief PDF; cloned the public starter repo with full history; read every starter file, including all of `legacy_processor.py` | Branch `feat/implementation` created on top of the upstream history |
| 2 | design | Wrote the design recorded in AI_WORKFLOW.md §2 before any code: schema/ownership, two DB roles, SET LOCAL + FORCE RLS, SECURITY DEFINER pre-auth lookups, ON CONFLICT ingestion, outbox claim with lease + fencing, uuid5 delivery id, reconcile-only-enqueues | |
| 3 | build | Config, JSON logging, HMAC, models, Alembic migration (role, RLS, functions), legacy refactor, LLM adapter, Celery tasks, outbox dispatcher, API, mocks, compose | Review caught D1 (compare_digest on str), D2 (multi-statement migration), D4 (replay enqueue before commit), D5 (misleading `queued` flag) |
| 4 | unit tests | 44 unit tests; first run 8 failures | D3 (`response.elapsed` under MockTransport) fixed |
| 5 | environment | Docker was missing on the machine. Docker Desktop was installed via winget with the candidate's approval | |
| 6 | live run 1 | `migrate` exited 1 | D8: `prepend_sys_path` missing in alembic.ini |
| 7 | live run 2 | `/health/ready` reported `celery_worker: VersionMismatch` | D7: pinned `kombu==5.4.2` |
| 8 | live run 3 | 14 failed / 8 errors, all "Event loop is closed" | D9: per-module `loop_scope="session"` |
| 9 | live run 4 | 80 passed, 1 failed: the CRM received the Celery task id as the correlation id | D6: dedicated `imperion_correlation_id` header |
| 10 | clean start | `docker compose down -v` → `up --build -d` → `pytest -v -s`: **81 passed** | docs/TEST_REPORT.md |

## Commits produced

Run `git log --oneline upstream..HEAD` (or `git log --oneline 6c09d7d..HEAD`) for the list. Each commit
is one layer: dependencies/config, DB/RLS, core helpers, legacy refactor, worker/outbox, API, mocks,
compose, tests, docs, verification fixes.
