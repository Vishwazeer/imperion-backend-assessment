"""Provision local demo tenants (idempotent). Runs as the owner role: tenant provisioning is an
admin operation, the runtime app role has no write access to `tenants`.

Usage: python -m app.scripts.seed
"""
import asyncio
import os
import uuid

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import create_async_engine

from app.config import settings
from app.core.security import hash_api_key
from app.models import Tenant


def demo_tenants() -> list[dict[str, str]]:
    crm = settings.MOCK_CRM_URL
    return [
        {"slug": "acme", "name": "Acme Corp", "secret": os.environ.get("DEMO_ACME_WEBHOOK_SECRET", "acme-local-secret"),
         "api_key": os.environ.get("DEMO_ACME_API_KEY", "acme-local-api-key"), "crm": crm},
        {"slug": "globex", "name": "Globex", "secret": os.environ.get("DEMO_GLOBEX_WEBHOOK_SECRET", "globex-local-secret"),
         "api_key": os.environ.get("DEMO_GLOBEX_API_KEY", "globex-local-api-key"), "crm": crm},
    ]


async def upsert_tenant(conn, slug: str, name: str, secret: str, api_key: str, crm: str | None) -> uuid.UUID:
    stmt = insert(Tenant).values(
        id=uuid.uuid4(), slug=slug, name=name, webhook_secret=secret, api_key_hash=hash_api_key(api_key), crm_webhook_url=crm
    )
    stmt = stmt.on_conflict_do_update(
        index_elements=[Tenant.slug],
        set_={"name": name, "webhook_secret": secret, "api_key_hash": hash_api_key(api_key), "crm_webhook_url": crm},
    ).returning(Tenant.id)
    return (await conn.execute(stmt)).scalar_one()


async def main() -> None:
    engine = create_async_engine(settings.MIGRATION_DATABASE_URL)
    async with engine.begin() as conn:
        for t in demo_tenants():
            await upsert_tenant(conn, t["slug"], t["name"], t["secret"], t["api_key"], t["crm"])
            print(f"seeded tenant {t['slug']}")  # never print secrets
    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
