"""Engine/session factories and the single place tenant context is applied."""
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import settings

engine = create_async_engine(settings.DATABASE_URL, pool_size=20, max_overflow=20, pool_pre_ping=True)
SessionLocal = async_sessionmaker(engine, expire_on_commit=False)


async def set_tenant_context(session: AsyncSession, tenant_id: uuid.UUID) -> None:
    """SET LOCAL scopes the value to the current transaction; it vanishes on COMMIT/ROLLBACK,
    so a pooled connection can never carry one tenant's context into another checkout."""
    tid = uuid.UUID(str(tenant_id))  # re-parse: guarantees a safe literal, never caller-controlled SQL
    await session.execute(text(f"SET LOCAL app.current_tenant_id = '{tid}'"))


@asynccontextmanager
async def tenant_session(tenant_id: uuid.UUID, factory: async_sessionmaker = SessionLocal) -> AsyncIterator[AsyncSession]:
    """One transaction with tenant context applied first. Commits on success, rolls back on error."""
    async with factory() as session, session.begin():
        await set_tenant_context(session, tenant_id)
        yield session


def make_worker_sessionmaker() -> async_sessionmaker:
    # Celery runs each task in its own event loop; pooled asyncpg connections are bound to the
    # loop that created them, so workers use NullPool (fresh connection per session).
    worker_engine = create_async_engine(settings.DATABASE_URL, poolclass=NullPool)
    return async_sessionmaker(worker_engine, expire_on_commit=False)
