"""Integration fixtures: LIVE Postgres, Redis, mock services, API and Celery worker.

Nothing here is mocked. Run inside the compose stack: `docker compose exec api pytest -v`.
If the stack is unreachable the whole integration package is skipped with the reason shown.
"""
import asyncio
import json
import os
import time
import uuid
from dataclasses import dataclass
from urllib.parse import urlsplit

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import settings
from app.core.security import sign
from app.scripts.seed import upsert_tenant

API_URL = os.environ.get("TEST_API_URL", "http://localhost:8000")
_mock = urlsplit(settings.MOCK_CRM_URL)
MOCK_URL = f"{_mock.scheme}://{_mock.netloc}"

# Every integration module declares:
#   pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]
# so tests share the event loop of the session-scoped fixtures (engines, HTTP clients).


@pytest.fixture(scope="session", autouse=True)
def _require_stack():
    try:
        httpx.get(f"{API_URL}/health", timeout=3).raise_for_status()
        httpx.get(f"{MOCK_URL}/mock-crm/stats", timeout=3).raise_for_status()
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"live stack not reachable ({type(exc).__name__}); run via docker compose")
    # `docker compose up -d` returns before the Celery worker has connected; wait for it.
    deadline = time.monotonic() + 90
    while httpx.get(f"{API_URL}/health/ready", timeout=5).status_code != 200:
        if time.monotonic() > deadline:
            pytest.fail(f"stack never became ready: {httpx.get(f'{API_URL}/health/ready', timeout=5).text}")
        time.sleep(1)


@dataclass
class TenantFixture:
    id: uuid.UUID
    slug: str
    secret: str
    api_key: str


@pytest.fixture(scope="session")
async def admin_engine():
    engine = create_async_engine(settings.MIGRATION_DATABASE_URL, poolclass=NullPool)
    yield engine
    await engine.dispose()


@pytest.fixture(scope="session")
async def app_sm():
    """Sessionmaker as the RUNTIME role (imperion_app): RLS applies."""
    engine = create_async_engine(settings.DATABASE_URL, poolclass=NullPool)
    yield async_sessionmaker(engine, expire_on_commit=False)
    await engine.dispose()


@pytest.fixture(scope="session")
async def make_tenant(admin_engine):
    async def _make(crm_url: str | None = settings.MOCK_CRM_URL) -> TenantFixture:
        slug = f"t-{uuid.uuid4().hex[:10]}"
        secret, api_key = uuid.uuid4().hex, uuid.uuid4().hex
        async with admin_engine.begin() as conn:
            tid = await upsert_tenant(conn, slug, slug, secret, api_key, crm_url)
        return TenantFixture(tid, slug, secret, api_key)

    return _make


@pytest.fixture(scope="session")
async def set_tenant_crm(admin_engine):
    async def _set(tenant: TenantFixture, url: str | None) -> None:
        async with admin_engine.begin() as conn:
            await conn.execute(text("UPDATE tenants SET crm_webhook_url = :u WHERE id = :i"), {"u": url, "i": tenant.id})

    return _set


@pytest.fixture(scope="session")
async def http():
    async with httpx.AsyncClient(base_url=API_URL, timeout=30) as client:
        yield client


@pytest.fixture(scope="session")
async def mock():
    async with httpx.AsyncClient(base_url=MOCK_URL, timeout=10) as client:
        yield client


def lead_body(**over) -> dict:
    body = {
        "external_lead_id": f"ext-{uuid.uuid4().hex[:12]}",
        "name": "Test Person",
        "company": "Synthetic Co",
        "email": "person@example.com",
        "message": "Please send pricing for a demo",
        "source": {"channel": "test"},
    }
    body.update(over)
    return body


@pytest.fixture(scope="session")
def post_webhook(http):
    async def _post(tenant: TenantFixture, body: dict, headers: dict | None = None, secret: str | None = None):
        raw = json.dumps(body).encode()
        h = {"Content-Type": "application/json", "X-Imperion-Signature": sign(secret or tenant.secret, raw)}
        h.update(headers or {})
        return await http.post(f"/v1/webhooks/{tenant.slug}/leads", content=raw, headers=h)

    return _post


async def wait_for(predicate, timeout: float = 45, interval: float = 0.25):
    """Poll an async predicate until truthy; returns its value or fails with the last value."""
    deadline, last = time.monotonic() + timeout, None
    while time.monotonic() < deadline:
        last = await predicate()
        if last:
            return last
        await asyncio.sleep(interval)
    pytest.fail(f"condition not met within {timeout}s (last={last!r})")


@pytest.fixture(scope="session")
def lead_status(admin_engine):
    """Read lead state as the owner (test oracle only; app code never uses this role)."""
    async def _status(lead_id) -> dict | None:
        async with admin_engine.connect() as conn:
            row = (await conn.execute(text(
                "SELECT l.status, l.last_error, o.status AS outbox_status, o.attempts, o.delivery_id, o.id AS outbox_id, "
                "q.tier, q.score, q.llm_attempts FROM leads l "
                "LEFT JOIN outbox_events o ON o.lead_id = l.id LEFT JOIN qualification_results q ON q.lead_id = l.id "
                "WHERE l.id = :i"), {"i": str(lead_id)})).mappings().one_or_none()
        return dict(row) if row else None

    return _status


@pytest.fixture(scope="session")
def wait_status(lead_status):
    async def _wait(lead_id, *statuses, timeout: float = 45):
        async def check():
            row = await lead_status(lead_id)
            return row if row and row["status"] in statuses else None
        return await wait_for(check, timeout)

    return _wait
