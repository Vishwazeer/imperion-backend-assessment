"""Legacy lead processor — audited and refactored (see ARCHITECTURE.md §7 "Legacy audit").

The original `process_legacy_lead_forward` parsed a payload, looked up the tenant, did a
check-then-insert/update of the lead, committed, and then POSTed to the CRM with a blocking
`requests` call inside `async def`. Its responsibilities are preserved here, split into
safe building blocks that the new architecture uses directly:

* parse_lead_payload       -> used by the webhook edge (app/api/webhooks.py)
* persist_lead_idempotent  -> used by the webhook edge, inside a tenant-scoped transaction
* build_crm_payload        -> used when the outbox row is written (app/services/qualification.py)
* forward_to_crm           -> used by the outbox dispatcher (app/services/delivery.py)

`process_legacy_lead_forward` is kept as a compatibility wrapper with the same signature.
It no longer forwards synchronously: CRM delivery happens only via the durable outbox
after qualification, so the return value reports `forwarded: False` plus `created`.
The caller owns the transaction and must enqueue qualification when `created` is True.
"""
import time
import uuid
from dataclasses import dataclass
from typing import Any, Literal

import httpx
from sqlalchemy import or_, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import set_tenant_context
from app.models import Lead, LeadNote, LeadStatus, QualificationResult
from app.schemas import LeadWebhookPayload

TRANSIENT_STATUS = {429, 500, 502, 503, 504}


def parse_lead_payload(raw_payload: dict[str, Any]) -> LeadWebhookPayload:
    """Validate and normalise. Raises pydantic.ValidationError (a ValueError) on bad input."""
    return LeadWebhookPayload.model_validate(raw_payload)


async def persist_lead_idempotent(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    payload: LeadWebhookPayload,
    idempotency_key: str | None = None,
    correlation_id: str | None = None,
) -> tuple[uuid.UUID, bool]:
    """Insert the lead exactly once per (tenant_id, external_lead_id) / (tenant_id, idempotency_key).

    The session MUST already be inside a transaction with tenant context set. Concurrency safety
    comes from the database: INSERT .. ON CONFLICT DO NOTHING makes concurrent duplicates wait on
    the unique index and then no-op, so no IntegrityError can escape and exactly one caller gets
    `created=True`. Duplicates never overwrite the stored lead.
    """
    stmt = (
        insert(Lead)
        .values(
            id=uuid.uuid4(),
            tenant_id=tenant_id,
            external_lead_id=payload.external_lead_id,
            idempotency_key=idempotency_key,
            name=payload.name,
            company=payload.company,
            email=payload.email,
            message=payload.message,
            source=payload.source,
            status=LeadStatus.INGESTED,
            correlation_id=correlation_id,
        )
        .on_conflict_do_nothing()
        .returning(Lead.id)
    )
    new_id = (await session.execute(stmt)).scalar_one_or_none()
    if new_id is not None:
        return new_id, True

    match = [Lead.external_lead_id == payload.external_lead_id]
    if idempotency_key:
        match.append(Lead.idempotency_key == idempotency_key)
    existing = await session.execute(
        select(Lead.id)
        .where(Lead.tenant_id == tenant_id, or_(*match))
        .order_by((Lead.external_lead_id == payload.external_lead_id).desc())
        .limit(1)
    )
    return existing.scalar_one(), False


async def build_crm_payload(session: AsyncSession, lead: Lead, qualification: QualificationResult) -> dict[str, Any]:
    """Outbound CRM body. Notes are loaded with an explicit query (no async lazy-load)."""
    notes = (
        await session.execute(select(LeadNote.content).where(LeadNote.lead_id == lead.id).order_by(LeadNote.created_at))
    ).scalars().all()
    return {
        "lead_id": str(lead.id),
        "external_lead_id": lead.external_lead_id,
        "tenant_id": str(lead.tenant_id),
        "name": lead.name,
        "company": lead.company,
        "email": lead.email,
        "message": lead.message,
        "notes": list(notes),
        "qualification": {
            "score": qualification.score,
            "tier": qualification.tier,
            "intent_category": qualification.intent_category,
            "reasoning": qualification.reasoning,
        },
    }


@dataclass
class CrmResult:
    outcome: Literal["delivered", "retry", "failed"]
    status_code: int | None = None
    error: str | None = None
    duration_ms: int | None = None


async def forward_to_crm(
    client: httpx.AsyncClient,
    url: str,
    payload: dict[str, Any],
    delivery_id: uuid.UUID,
    correlation_id: str | None,
    timeout: float,
) -> CrmResult:
    """Non-blocking POST with a deterministic X-Delivery-ID. Never raises; classifies the outcome."""
    headers = {"Content-Type": "application/json", "X-Delivery-ID": str(delivery_id)}
    if correlation_id:
        headers["X-Correlation-ID"] = correlation_id
    started = time.perf_counter()
    try:
        resp = await client.post(url, json=payload, headers=headers, timeout=timeout)
    except (httpx.TimeoutException, httpx.TransportError) as exc:
        # Exception type only: str(exc) can embed the URL (and any credentials in it).
        return CrmResult("retry", error=f"transport:{type(exc).__name__}")
    ms = int((time.perf_counter() - started) * 1000)
    if 200 <= resp.status_code < 300:
        return CrmResult("delivered", resp.status_code, duration_ms=ms)
    if resp.status_code == 409:
        # CRM already holds this X-Delivery-ID: a previous attempt landed. Treat as delivered.
        return CrmResult("delivered", 409, error="duplicate_acknowledged", duration_ms=ms)
    if resp.status_code in TRANSIENT_STATUS:
        return CrmResult("retry", resp.status_code, error=f"http_{resp.status_code}", duration_ms=ms)
    return CrmResult("failed", resp.status_code, error=f"http_{resp.status_code}:{resp.text[:200]}", duration_ms=ms)


async def process_legacy_lead_forward(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    raw_payload: dict[str, Any],
    correlation_id: str | None = None,
) -> dict[str, Any]:
    """Compatibility wrapper for old callers. Caller owns the transaction (no commit here)."""
    payload = parse_lead_payload(raw_payload)
    await set_tenant_context(session, tenant_id)
    lead_id, created = await persist_lead_idempotent(session, tenant_id, payload, correlation_id=correlation_id)
    return {
        "lead_id": str(lead_id),
        "external_lead_id": payload.external_lead_id,
        "created": created,
        "forwarded": False,  # delivery now happens only via qualification -> outbox
        "crm_response": None,
    }
