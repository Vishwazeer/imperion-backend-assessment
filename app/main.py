import re
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, Response

from app.api import health, leads, webhooks
from app.config import settings
from app.core.logging import correlation_id_var, lead_id_var, setup_logging, tenant_id_var

# Schema is owned by Alembic (`alembic upgrade head`); the app never calls create_all().
_SAFE_CID = re.compile(r"^[A-Za-z0-9._-]{1,100}$")


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    setup_logging(settings.LOG_LEVEL)
    yield


app = FastAPI(title="Imperion Lead Ingestion & Qualification API", version="1.0.0", lifespan=lifespan)


@app.middleware("http")
async def correlation_middleware(request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Response:
    incoming = request.headers.get("x-correlation-id", "")
    # Reject unsafe values instead of echoing attacker-controlled strings into logs/CRM headers.
    cid = incoming if _SAFE_CID.match(incoming) else uuid.uuid4().hex
    correlation_id_var.set(cid)
    tenant_id_var.set(None)
    lead_id_var.set(None)
    response = await call_next(request)
    response.headers["X-Correlation-ID"] = cid
    return response


app.include_router(health.router)
app.include_router(webhooks.router)
app.include_router(leads.router)
