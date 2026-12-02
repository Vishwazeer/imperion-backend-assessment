"""Outbox dispatcher, replay and reconciliation.

Claiming: a single conditional UPDATE .. RETURNING moves PENDING (due) or IN_FLIGHT (lease
expired) -> IN_FLIGHT and bumps `attempts`. Postgres row locking makes that UPDATE atomic, so
of N concurrent dispatchers for one outbox row exactly one wins; the rest get no row back.
The HTTP call runs outside any transaction. The outcome is written with a fencing check
(status = IN_FLIGHT AND attempts = <my attempt>) so a worker whose lease expired cannot
overwrite the result of the worker that reclaimed the row.
"""
import logging
import uuid
from datetime import timedelta

import httpx
from sqlalchemy import and_, func, or_, select, text, update
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.config import settings
from app.core.logging import log_event
from app.core.retry import backoff_seconds
from app.db import tenant_session
from app.models import DeliveryAttempt, Lead, LeadStatus, OutboxEvent, OutboxStatus, Tenant
from app.services.legacy_processor import forward_to_crm

logger = logging.getLogger(__name__)


async def dispatch_outbox(
    sm: async_sessionmaker, tenant_id: uuid.UUID, outbox_id: uuid.UUID, correlation_id: str | None = None
) -> tuple[str, float | None]:
    """Returns (outcome, retry_delay). outcome in delivered|retry|failed|not_claimable."""
    now = func.now()
    async with tenant_session(tenant_id, sm) as s:
        ev = (
            await s.execute(
                update(OutboxEvent)
                .where(
                    OutboxEvent.id == outbox_id,
                    OutboxEvent.tenant_id == tenant_id,
                    or_(
                        and_(OutboxEvent.status == OutboxStatus.PENDING, OutboxEvent.next_attempt_at <= now),
                        and_(OutboxEvent.status == OutboxStatus.IN_FLIGHT, OutboxEvent.locked_until < now),
                    ),
                )
                .values(
                    status=OutboxStatus.IN_FLIGHT,
                    attempts=OutboxEvent.attempts + 1,
                    locked_until=now + timedelta(seconds=settings.DISPATCH_LEASE_SECONDS),
                )
                .returning(
                    OutboxEvent.attempts, OutboxEvent.max_attempts, OutboxEvent.target_url, OutboxEvent.payload,
                    OutboxEvent.delivery_id, OutboxEvent.lead_id, OutboxEvent.correlation_id,
                )
                .execution_options(synchronize_session=False)
            )
        ).one_or_none()
    if ev is None:
        log_event(logger, "dispatch.not_claimable", outbox_id=str(outbox_id))
        return "not_claimable", None

    cid = correlation_id or ev.correlation_id
    log_event(logger, "dispatch.claimed", lead_id=str(ev.lead_id), attempt=ev.attempts, delivery_id=str(ev.delivery_id))
    async with httpx.AsyncClient() as client:
        result = await forward_to_crm(client, ev.target_url, ev.payload, ev.delivery_id, cid, settings.CRM_TIMEOUT_SECONDS)

    outcome, delay = result.outcome, None
    if outcome == "retry" and ev.attempts >= ev.max_attempts:
        outcome = "failed"
    fence = and_(
        OutboxEvent.id == outbox_id, OutboxEvent.status == OutboxStatus.IN_FLIGHT, OutboxEvent.attempts == ev.attempts
    )
    async with tenant_session(tenant_id, sm) as s:
        s.add(DeliveryAttempt(
            id=uuid.uuid4(), tenant_id=tenant_id, outbox_id=outbox_id, attempt_no=ev.attempts,
            outcome=outcome, status_code=result.status_code, error=result.error, duration_ms=result.duration_ms,
        ))
        common = {"locked_until": None, "last_status_code": result.status_code, "last_error": result.error}
        if outcome == "delivered":
            values, lead_status = {"status": OutboxStatus.DELIVERED, "delivered_at": func.now()}, LeadStatus.DISPATCHED
        elif outcome == "retry":
            delay = backoff_seconds(ev.attempts, settings.DISPATCH_BACKOFF_BASE_SECONDS, settings.DISPATCH_BACKOFF_CAP_SECONDS)
            values = {"status": OutboxStatus.PENDING, "next_attempt_at": func.now() + timedelta(seconds=delay)}
            lead_status = None
        else:
            values, lead_status = {"status": OutboxStatus.FAILED}, LeadStatus.DISPATCH_FAILED
        won = (await s.execute(update(OutboxEvent).where(fence).values(**common, **values)
                               .execution_options(synchronize_session=False))).rowcount
        if not won:
            log_event(logger, "dispatch.fenced_out", logging.WARNING, lead_id=str(ev.lead_id), attempt=ev.attempts)
            return "not_claimable", None
        if lead_status:
            await s.execute(update(Lead).where(Lead.id == ev.lead_id).values(
                status=lead_status, last_error=None if outcome == "delivered" else result.error))

    level = logging.INFO if outcome == "delivered" else logging.WARNING
    log_event(logger, f"dispatch.{outcome}", level, lead_id=str(ev.lead_id), attempt=ev.attempts,
              status_code=result.status_code, error=result.error, retry_in=delay)
    return outcome, delay


async def replay_failed_delivery(session, tenant_id: uuid.UUID, lead_id: uuid.UUID) -> uuid.UUID | None:
    """Reset a FAILED outbox row to PENDING (same delivery_id). Session is tenant-scoped.

    Returns the outbox id, or None if there is no FAILED delivery for this lead. The
    conditional UPDATE makes concurrent replays safe: only one flips FAILED -> PENDING.
    """
    crm_url = (await session.execute(select(Tenant.crm_webhook_url).where(Tenant.id == tenant_id))).scalar_one()
    outbox_id = (
        await session.execute(
            update(OutboxEvent)
            .where(OutboxEvent.lead_id == lead_id, OutboxEvent.tenant_id == tenant_id,
                   OutboxEvent.status == OutboxStatus.FAILED)
            .values(status=OutboxStatus.PENDING, attempts=0, next_attempt_at=func.now(), locked_until=None,
                    target_url=func.coalesce(crm_url, OutboxEvent.target_url))
            .returning(OutboxEvent.id)
            .execution_options(synchronize_session=False)
        )
    ).scalar_one_or_none()
    if outbox_id:
        await session.execute(update(Lead).where(Lead.id == lead_id).values(status=LeadStatus.DISPATCH_PENDING))
    return outbox_id


async def find_stale_work(sm: async_sessionmaker, sla_seconds: int) -> list[tuple[str, uuid.UUID, uuid.UUID, str | None]]:
    """Reconciliation scan. Returns (kind, tenant_id, id, correlation_id) for work to re-enqueue.

    Runs per tenant WITH tenant context (RLS stays on for the sweeper too). Only the tenant id
    list comes from a SECURITY DEFINER function.
    """
    async with sm() as s:
        tenant_ids = (await s.execute(text("SELECT * FROM app_list_tenant_ids()"))).scalars().all()
    overdue = func.now() - timedelta(seconds=sla_seconds)
    found: list[tuple[str, uuid.UUID, uuid.UUID, str | None]] = []
    for tid in tenant_ids:
        async with tenant_session(tid, sm) as s:
            rows = await s.execute(
                select(OutboxEvent.id, OutboxEvent.correlation_id).where(or_(
                    and_(OutboxEvent.status == OutboxStatus.PENDING, OutboxEvent.next_attempt_at < overdue),
                    and_(OutboxEvent.status == OutboxStatus.IN_FLIGHT, OutboxEvent.locked_until < func.now()),
                )).limit(500)
            )
            found += [("dispatch", tid, r.id, r.correlation_id) for r in rows]
            rows = await s.execute(
                select(Lead.id, Lead.correlation_id)
                .where(Lead.status == LeadStatus.INGESTED, Lead.updated_at < overdue).limit(500)
            )
            found += [("qualify", tid, r.id, r.correlation_id) for r in rows]
    return found
