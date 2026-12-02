"""Qualification step: INGESTED -> (LLM) -> SCORED/DISPATCH_PENDING, or FAILED_PERMANENT.

The LLM call happens OUTSIDE any DB transaction. The result, the outbox row and the lead
status change are then committed in ONE transaction (transactional outbox): either all of
them exist or none do, so a scored lead can never be "lost" between DB and CRM.
"""
import logging
import uuid

import httpx
from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.config import settings
from app.core.logging import log_event
from app.db import tenant_session
from app.models import Lead, LeadStatus, OutboxEvent, QualificationResult, Tenant
from app.services.legacy_processor import build_crm_payload
from app.services.llm import qualify_lead

logger = logging.getLogger(__name__)
DELIVERY_NAMESPACE = uuid.UUID("6f1c1a4e-6a0b-4bfa-9d0c-2f6d4d6c9e11")
EVENT_TYPE = "crm.lead.qualified"


def delivery_id_for(lead_id: uuid.UUID, event_type: str = EVENT_TYPE) -> uuid.UUID:
    """Deterministic: the same logical delivery always gets the same X-Delivery-ID."""
    return uuid.uuid5(DELIVERY_NAMESPACE, f"{lead_id}:{event_type}")


async def run_qualification(sm: async_sessionmaker, tenant_id: uuid.UUID, lead_id: uuid.UUID) -> uuid.UUID | None:
    """Returns the outbox id to dispatch, or None if there is nothing to dispatch.

    Raises TransientLLMError / MalformedLLMOutput / PermanentLLMError for the task to classify.
    """
    async with tenant_session(tenant_id, sm) as s:
        lead = (await s.execute(select(Lead).where(Lead.id == lead_id, Lead.tenant_id == tenant_id))).scalar_one_or_none()
        if lead is None:
            # Unknown id OR another tenant's id: RLS makes both look identical. Nothing to do.
            log_event(logger, "qualification.lead_not_visible", logging.WARNING, lead_id=str(lead_id))
            return None
        if lead.status != LeadStatus.INGESTED:
            log_event(logger, "qualification.skipped_already_processed", status=lead.status)
            return None
        lead_input = {
            "lead_id": str(lead.id),
            "name": lead.name,
            "company": lead.company,
            "email": lead.email,
            "message": lead.message,
            "source": lead.source,
        }

    async with httpx.AsyncClient() as client:
        result, attempts = await qualify_lead(client, lead_input)
    log_event(logger, "qualification.validated", tier=result.tier, score=result.score, llm_attempts=attempts)

    async with tenant_session(tenant_id, sm) as s:
        # Row lock serialises duplicate task deliveries; the loser sees a non-INGESTED status.
        lead = (await s.execute(select(Lead).where(Lead.id == lead_id).with_for_update())).scalar_one_or_none()
        if lead is None or lead.status != LeadStatus.INGESTED:
            return None
        qual = QualificationResult(
            id=uuid.uuid4(), tenant_id=tenant_id, lead_id=lead_id, llm_attempts=attempts, **result.model_dump()
        )
        s.add(qual)
        tenant = (await s.execute(select(Tenant).where(Tenant.id == tenant_id))).scalar_one()
        if not tenant.crm_webhook_url:
            # No CRM configured for this tenant: never fall back to a shared URL (legacy defect L6).
            lead.status = LeadStatus.SCORED
            log_event(logger, "qualification.scored_no_crm")
            return None
        await s.flush()
        outbox_id = (
            await s.execute(
                insert(OutboxEvent)
                .values(
                    id=uuid.uuid4(),
                    tenant_id=tenant_id,
                    lead_id=lead_id,
                    event_type=EVENT_TYPE,
                    delivery_id=delivery_id_for(lead_id),
                    target_url=tenant.crm_webhook_url,
                    payload=await build_crm_payload(s, lead, qual),
                    max_attempts=settings.DISPATCH_MAX_ATTEMPTS,
                    correlation_id=lead.correlation_id,
                )
                .on_conflict_do_nothing()
                .returning(OutboxEvent.id)
            )
        ).scalar_one_or_none()
        lead.status = LeadStatus.DISPATCH_PENDING
        lead.last_error = None
    log_event(logger, "outbox.created", outbox_id=str(outbox_id))
    return outbox_id


async def mark_failed_permanent(sm: async_sessionmaker, tenant_id: uuid.UUID, lead_id: uuid.UUID, error: str) -> None:
    """Dead-letter: keep the lead, flag it, and store an actionable diagnostic."""
    async with tenant_session(tenant_id, sm) as s:
        await s.execute(
            update(Lead)
            .where(Lead.id == lead_id, Lead.status == LeadStatus.INGESTED)
            .values(status=LeadStatus.FAILED_PERMANENT, last_error=error[:2000])
        )
    log_event(logger, "qualification.dead_lettered", logging.ERROR, error=error[:500])


async def record_transient_error(sm: async_sessionmaker, tenant_id: uuid.UUID, lead_id: uuid.UUID, error: str) -> None:
    # Touching updated_at also tells the reconciler this lead is being actively retried.
    async with tenant_session(tenant_id, sm) as s:
        await s.execute(update(Lead).where(Lead.id == lead_id).values(last_error=f"transient: {error}"[:2000]))
