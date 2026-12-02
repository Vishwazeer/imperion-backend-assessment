"""Celery tasks. Payloads are (tenant_id, id) strings only; tenant context is applied
inside each task's own DB transaction, never inherited from the enqueuing request."""
import asyncio
import logging
import uuid
from typing import Any

from celery.signals import task_prerun

from app.config import settings
from app.core.logging import correlation_id_var, lead_id_var, log_event, tenant_id_var
from app.core.retry import backoff_seconds
from app.db import make_worker_sessionmaker
from app.services.delivery import dispatch_outbox, find_stale_work
from app.services.llm import MalformedLLMOutput, PermanentLLMError, TransientLLMError
from app.services.qualification import mark_failed_permanent, record_transient_error, run_qualification
from app.workers.celery_app import celery_app

logger = logging.getLogger(__name__)
# NOT "correlation_id": Celery already uses that message property for the task id, and
# request.get("correlation_id") silently returns the task id instead of our header.
CID_HEADER = "imperion_correlation_id"
_loop: asyncio.AbstractEventLoop | None = None
_sm = None


def _runtime() -> tuple[asyncio.AbstractEventLoop, Any]:
    """One event loop + sessionmaker per worker process (created lazily, i.e. after fork)."""
    global _loop, _sm
    if _loop is None or _loop.is_closed():
        _loop, _sm = asyncio.new_event_loop(), make_worker_sessionmaker()
    return _loop, _sm


def run_async(coro: Any) -> Any:
    return _runtime()[0].run_until_complete(coro)


def sessionmaker() -> Any:
    return _runtime()[1]


@task_prerun.connect
def _bind_log_context(task: Any = None, args: tuple = (), **_: Any) -> None:
    correlation_id_var.set(task.request.get(CID_HEADER) if task else None)
    tenant_id_var.set(args[0] if len(args) > 0 else None)
    lead_id_var.set(None)


def enqueue_qualification(tenant_id: uuid.UUID, lead_id: uuid.UUID, correlation_id: str | None) -> None:
    qualify_lead_task.apply_async(args=[str(tenant_id), str(lead_id)], headers={CID_HEADER: correlation_id})


def enqueue_dispatch(tenant_id: uuid.UUID, outbox_id: uuid.UUID, correlation_id: str | None, countdown: float = 0) -> None:
    dispatch_outbox_task.apply_async(
        args=[str(tenant_id), str(outbox_id)], headers={CID_HEADER: correlation_id}, countdown=countdown
    )


@celery_app.task(bind=True, name="leads.qualify", max_retries=settings.LLM_MAX_TRANSIENT_RETRIES,
                 soft_time_limit=60, time_limit=90)
def qualify_lead_task(self: Any, tenant_id: str, lead_id: str) -> str:
    tid, lid = uuid.UUID(tenant_id), uuid.UUID(lead_id)
    lead_id_var.set(lead_id)
    cid = self.request.get(CID_HEADER)
    sm = sessionmaker()
    try:
        outbox_id = run_async(run_qualification(sm, tid, lid))
    except TransientLLMError as exc:
        if self.request.retries >= self.max_retries:
            run_async(mark_failed_permanent(sm, tid, lid, f"transient_retries_exhausted({self.max_retries}): {exc}"))
            return "failed_permanent"
        delay = backoff_seconds(self.request.retries + 1, settings.LLM_BACKOFF_BASE_SECONDS, settings.LLM_BACKOFF_CAP_SECONDS)
        run_async(record_transient_error(sm, tid, lid, str(exc)))
        log_event(logger, "qualification.transient_retry", logging.WARNING, error=str(exc),
                  retry=self.request.retries + 1, retry_in=round(delay, 2))
        # Re-send the correlation header explicitly; retries must stay traceable.
        raise self.retry(countdown=delay, exc=exc, headers={CID_HEADER: cid})
    except (MalformedLLMOutput, PermanentLLMError) as exc:
        run_async(mark_failed_permanent(sm, tid, lid, f"{type(exc).__name__}: {exc}"))
        return "failed_permanent"
    if outbox_id:
        enqueue_dispatch(tid, outbox_id, cid)
        return "dispatch_enqueued"
    return "noop"


@celery_app.task(bind=True, name="outbox.dispatch", soft_time_limit=30, time_limit=45)
def dispatch_outbox_task(self: Any, tenant_id: str, outbox_id: str) -> str:
    tid, oid = uuid.UUID(tenant_id), uuid.UUID(outbox_id)
    cid = self.request.get(CID_HEADER)
    outcome, delay = run_async(dispatch_outbox(sessionmaker(), tid, oid, cid))
    if outcome == "retry":
        # If this message is lost, the reconciler still finds the overdue PENDING row.
        enqueue_dispatch(tid, oid, cid, countdown=delay or 0)
    return outcome


@celery_app.task(name="outbox.reconcile", soft_time_limit=60, time_limit=90)
def reconcile_task(sla_seconds: int | None = None) -> int:
    sla = settings.RECONCILE_SLA_SECONDS if sla_seconds is None else sla_seconds
    stale = run_async(find_stale_work(sessionmaker(), sla))
    for kind, tid, item_id, cid in stale:
        (enqueue_dispatch if kind == "dispatch" else enqueue_qualification)(tid, item_id, cid)
        log_event(logger, f"reconcile.requeued_{kind}", logging.WARNING, tenant_id=str(tid), item_id=str(item_id))
    log_event(logger, "reconcile.sweep_done", requeued=len(stale), sla_seconds=sla)
    return len(stale)
