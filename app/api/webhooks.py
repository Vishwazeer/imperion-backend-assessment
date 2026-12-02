import json
import logging
import time

from fastapi import APIRouter, Header, HTTPException, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse
from sqlalchemy import text

from app.config import settings
from app.core.logging import correlation_id_var, log_event, tenant_id_var
from app.core.security import verify_signature
from app.db import SessionLocal, set_tenant_context
from app.services.legacy_processor import parse_lead_payload, persist_lead_idempotent
from app.workers.tasks import enqueue_qualification

router = APIRouter()
logger = logging.getLogger(__name__)


@router.post("/v1/webhooks/{tenant_slug}/leads")
async def ingest_lead(
    tenant_slug: str,
    request: Request,
    x_imperion_signature: str | None = Header(default=None),
    x_idempotency_key: str | None = Header(default=None, max_length=255),
) -> JSONResponse:
    started = time.perf_counter()
    body = await request.body()  # raw bytes: the HMAC is computed over exactly what was sent
    if len(body) > settings.MAX_WEBHOOK_BODY_BYTES:
        raise HTTPException(status_code=413, detail="payload too large")

    async with SessionLocal() as s, s.begin():
        row = (
            await s.execute(
                text("SELECT tenant_id, webhook_secret FROM app_resolve_webhook_tenant(:slug)"), {"slug": tenant_slug}
            )
        ).one_or_none()
        # Unknown tenant and bad signature return the same 401 after the same HMAC work.
        if not verify_signature(row.webhook_secret if row else None, body, x_imperion_signature):
            log_event(logger, "webhook.signature_rejected", logging.WARNING, tenant_slug=tenant_slug)
            raise HTTPException(status_code=401, detail="invalid signature")
        tenant_id = row.tenant_id
        tenant_id_var.set(str(tenant_id))

        try:
            payload = parse_lead_payload(json.loads(body))
        except ValueError as exc:  # JSONDecodeError and pydantic.ValidationError are both ValueErrors
            log_event(logger, "webhook.payload_invalid", logging.WARNING, error=type(exc).__name__)
            raise HTTPException(status_code=422, detail="invalid lead payload") from None

        await set_tenant_context(s, tenant_id)
        lead_id, created = await persist_lead_idempotent(
            s, tenant_id, payload, x_idempotency_key, correlation_id_var.get()
        )
    # Committed. Only the request that inserted the row enqueues, so one lead => one job.
    enqueued = False
    if created:
        try:
            # apply_async does blocking Redis I/O; keep it off the event loop.
            await run_in_threadpool(enqueue_qualification, tenant_id, lead_id, correlation_id_var.get())
            enqueued = True
        except Exception as exc:  # broker down: lead is durable as INGESTED, the reconciler re-enqueues it
            log_event(logger, "webhook.enqueue_failed", logging.ERROR, lead_id=str(lead_id), error=type(exc).__name__)

    elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
    log_event(logger, "webhook.accepted" if created else "webhook.duplicate", lead_id=str(lead_id), elapsed_ms=elapsed_ms)
    return JSONResponse(
        status_code=202 if created else 200,
        content={"lead_id": str(lead_id), "status": "accepted" if created else "duplicate", "enqueued": enqueued},
    )
