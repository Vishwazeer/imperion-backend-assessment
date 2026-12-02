import uuid
from collections.abc import AsyncIterator

from fastapi import Depends, Header, HTTPException
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.logging import tenant_id_var
from app.core.security import hash_api_key
from app.db import SessionLocal, tenant_session


async def get_current_tenant(x_api_key: str | None = Header(default=None)) -> uuid.UUID:
    """Mandatory for every tenant-scoped route: resolves the caller's tenant from its API key."""
    if not x_api_key:
        raise HTTPException(status_code=401, detail="missing X-API-Key")
    async with SessionLocal() as s:
        row = (
            await s.execute(text("SELECT tenant_id FROM app_resolve_api_tenant(:h)"), {"h": hash_api_key(x_api_key)})
        ).one_or_none()
    if row is None:
        raise HTTPException(status_code=401, detail="invalid API key")
    tenant_id_var.set(str(row.tenant_id))
    return row.tenant_id


async def get_tenant_db(tenant_id: uuid.UUID = Depends(get_current_tenant)) -> AsyncIterator[AsyncSession]:
    """A transaction with SET LOCAL app.current_tenant_id already applied; RLS does the rest."""
    async with tenant_session(tenant_id) as session:
        yield session
