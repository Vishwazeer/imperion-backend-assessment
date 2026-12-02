import uuid
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.concurrency import run_in_threadpool
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.api.deps import get_current_tenant, get_tenant_db
from app.db import tenant_session
from app.models import Lead, LeadStatus, QualificationResult
from app.schemas import LeadOut, LeadPage
from app.services.delivery import replay_failed_delivery
from app.workers.tasks import enqueue_dispatch

router = APIRouter(prefix="/v1/leads")
StatusFilter = Literal[LeadStatus.ALL]  # type: ignore[valid-type]


@router.get("", response_model=LeadPage)
async def list_leads(
    status: StatusFilter | None = None,
    tier: Literal["HOT", "WARM", "COLD"] | None = None,
    limit: int = Query(50, ge=1, le=100),
    offset: int = Query(0, ge=0),
    tenant_id: uuid.UUID = Depends(get_current_tenant),
    db: AsyncSession = Depends(get_tenant_db),
) -> LeadPage:
    # RLS already restricts rows; the explicit tenant_id filter is defence in depth.
    q = select(Lead).where(Lead.tenant_id == tenant_id)
    if status:
        q = q.where(Lead.status == status)
    if tier:
        q = q.join(QualificationResult, QualificationResult.lead_id == Lead.id).where(QualificationResult.tier == tier)
    total = (await db.execute(select(func.count()).select_from(q.subquery()))).scalar_one()
    rows = await db.execute(
        q.options(selectinload(Lead.qualification)).order_by(Lead.created_at.desc(), Lead.id).limit(limit).offset(offset)
    )
    return LeadPage(items=[LeadOut.model_validate(r) for r in rows.scalars()], limit=limit, offset=offset, total=total)


@router.get("/{lead_id}", response_model=LeadOut)
async def get_lead(
    lead_id: uuid.UUID,
    tenant_id: uuid.UUID = Depends(get_current_tenant),
    db: AsyncSession = Depends(get_tenant_db),
) -> LeadOut:
    lead = (
        await db.execute(
            select(Lead).options(selectinload(Lead.qualification)).where(Lead.id == lead_id, Lead.tenant_id == tenant_id)
        )
    ).scalar_one_or_none()
    if lead is None:  # same answer for "does not exist" and "belongs to another tenant"
        raise HTTPException(status_code=404, detail="lead not found")
    return LeadOut.model_validate(lead)


@router.post("/{lead_id}/replay", status_code=202)
async def replay_lead(lead_id: uuid.UUID, tenant_id: uuid.UUID = Depends(get_current_tenant)) -> dict[str, str]:
    # Explicit transaction (not the yield dependency): it must COMMIT before the task is
    # enqueued, otherwise a fast worker could read the row while it is still FAILED.
    async with tenant_session(tenant_id) as db:
        exists = (await db.execute(select(Lead.id).where(Lead.id == lead_id, Lead.tenant_id == tenant_id))).scalar()
        if exists is None:
            raise HTTPException(status_code=404, detail="lead not found")
        outbox_id = await replay_failed_delivery(db, tenant_id, lead_id)
        cid = (await db.execute(select(Lead.correlation_id).where(Lead.id == lead_id))).scalar()
    if outbox_id is None:
        raise HTTPException(status_code=409, detail="no failed delivery to replay for this lead")
    await run_in_threadpool(enqueue_dispatch, tenant_id, outbox_id, cid)
    return {"lead_id": str(lead_id), "outbox_id": str(outbox_id), "status": "replay_enqueued"}
