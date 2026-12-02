"""initial schema, app role, row-level security

Revision ID: 0001
Revises:
Create Date: 2026-12-02
"""
import os

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB, UUID

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

APP_ROLE = "imperion_app"
TENANT_OWNED = ("leads", "lead_notes", "qualification_results", "outbox_events", "delivery_attempts")
CURRENT_TENANT = "NULLIF(current_setting('app.current_tenant_id', true), '')::uuid"


def _ts(name: str, nullable: bool = False) -> sa.Column:
    return sa.Column(name, sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=nullable)


def _tenant_fk() -> sa.Column:
    return sa.Column("tenant_id", UUID(as_uuid=True), sa.ForeignKey("tenants.id", ondelete="CASCADE"), nullable=False)


def upgrade() -> None:
    op.create_table(
        "tenants",
        sa.Column("id", UUID(as_uuid=True), primary_key=True),
        sa.Column("slug", sa.String(100), nullable=False, unique=True),
        sa.Column("name", sa.String(255), nullable=False),
        sa.Column("webhook_secret", sa.String(255), nullable=False),
        sa.Column("api_key_hash", sa.String(64), nullable=False, unique=True),
        sa.Column("crm_webhook_url", sa.String(500), nullable=True),
        _ts("created_at"),
    )
    op.create_table(
        "leads",
        sa.Column("id", UUID(as_uuid=True), primary_key=True),
        _tenant_fk(),
        sa.Column("external_lead_id", sa.String(255), nullable=False),
        sa.Column("idempotency_key", sa.String(255), nullable=True),
        sa.Column("name", sa.String(255), nullable=False, server_default=""),
        sa.Column("company", sa.String(255), nullable=False, server_default=""),
        sa.Column("email", sa.String(255), nullable=False),
        sa.Column("message", sa.Text, nullable=False, server_default=""),
        sa.Column("source", JSONB, nullable=False, server_default=sa.text("'{}'::jsonb")),
        sa.Column("status", sa.String(50), nullable=False, server_default="INGESTED"),
        sa.Column("correlation_id", sa.String(100), nullable=True),
        sa.Column("last_error", sa.Text, nullable=True),
        _ts("created_at"),
        _ts("updated_at"),
        sa.UniqueConstraint("tenant_id", "external_lead_id", name="uq_leads_tenant_external"),
        sa.UniqueConstraint("tenant_id", "idempotency_key", name="uq_leads_tenant_idempotency"),
        sa.CheckConstraint(
            "status IN ('INGESTED','SCORED','DISPATCH_PENDING','DISPATCHED','DISPATCH_FAILED','FAILED_PERMANENT')",
            name="ck_leads_status",
        ),
    )
    op.create_index("ix_leads_tenant_id", "leads", ["tenant_id"])
    op.create_index("ix_leads_tenant_status_created", "leads", ["tenant_id", "status", "created_at"])

    op.create_table(
        "lead_notes",
        sa.Column("id", UUID(as_uuid=True), primary_key=True),
        _tenant_fk(),
        sa.Column("lead_id", UUID(as_uuid=True), sa.ForeignKey("leads.id", ondelete="CASCADE"), nullable=False),
        sa.Column("content", sa.Text, nullable=False),
        _ts("created_at"),
    )
    op.create_index("ix_lead_notes_lead_id", "lead_notes", ["lead_id"])

    op.create_table(
        "qualification_results",
        sa.Column("id", UUID(as_uuid=True), primary_key=True),
        _tenant_fk(),
        sa.Column("lead_id", UUID(as_uuid=True), sa.ForeignKey("leads.id", ondelete="CASCADE"), nullable=False, unique=True),
        sa.Column("score", sa.Integer, nullable=False),
        sa.Column("tier", sa.String(10), nullable=False),
        sa.Column("intent_category", sa.String(100), nullable=False),
        sa.Column("reasoning", sa.String(250), nullable=False),
        sa.Column("llm_attempts", sa.Integer, nullable=False, server_default="1"),
        _ts("created_at"),
        sa.CheckConstraint("score BETWEEN 0 AND 100", name="ck_qual_score"),
        sa.CheckConstraint("tier IN ('HOT', 'WARM', 'COLD')", name="ck_qual_tier"),
    )

    op.create_table(
        "outbox_events",
        sa.Column("id", UUID(as_uuid=True), primary_key=True),
        _tenant_fk(),
        sa.Column("lead_id", UUID(as_uuid=True), sa.ForeignKey("leads.id", ondelete="CASCADE"), nullable=False),
        sa.Column("event_type", sa.String(50), nullable=False),
        sa.Column("delivery_id", UUID(as_uuid=True), nullable=False, unique=True),
        sa.Column("target_url", sa.String(500), nullable=False),
        sa.Column("payload", JSONB, nullable=False),
        sa.Column("status", sa.String(20), nullable=False, server_default="PENDING"),
        sa.Column("attempts", sa.Integer, nullable=False, server_default="0"),
        sa.Column("max_attempts", sa.Integer, nullable=False),
        _ts("next_attempt_at"),
        sa.Column("locked_until", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_status_code", sa.Integer, nullable=True),
        sa.Column("last_error", sa.Text, nullable=True),
        sa.Column("correlation_id", sa.String(100), nullable=True),
        _ts("created_at"),
        _ts("updated_at"),
        sa.Column("delivered_at", sa.DateTime(timezone=True), nullable=True),
        sa.UniqueConstraint("lead_id", "event_type", name="uq_outbox_lead_event"),
        sa.CheckConstraint("status IN ('PENDING','IN_FLIGHT','DELIVERED','FAILED')", name="ck_outbox_status"),
    )
    op.create_index("ix_outbox_events_tenant_id", "outbox_events", ["tenant_id"])
    op.create_index("ix_outbox_status_next", "outbox_events", ["status", "next_attempt_at"])

    op.create_table(
        "delivery_attempts",
        sa.Column("id", UUID(as_uuid=True), primary_key=True),
        _tenant_fk(),
        sa.Column("outbox_id", UUID(as_uuid=True), sa.ForeignKey("outbox_events.id", ondelete="CASCADE"), nullable=False),
        sa.Column("attempt_no", sa.Integer, nullable=False),
        sa.Column("outcome", sa.String(20), nullable=False),
        sa.Column("status_code", sa.Integer, nullable=True),
        sa.Column("error", sa.Text, nullable=True),
        sa.Column("duration_ms", sa.Integer, nullable=True),
        _ts("created_at"),
    )
    op.create_index("ix_delivery_attempts_outbox_id", "delivery_attempts", ["outbox_id"])

    # --- Runtime role: no superuser, no BYPASSRLS, no DDL. ---------------------------
    password = os.environ.get("APP_DB_PASSWORD", "imperion_app_local").replace("'", "''")
    op.execute(
        f"""
        DO $$ BEGIN
          IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{APP_ROLE}') THEN
            CREATE ROLE {APP_ROLE} LOGIN NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE PASSWORD '{password}';
          ELSE
            ALTER ROLE {APP_ROLE} LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD '{password}';
          END IF;
        END $$;
        """
    )
    op.execute(f"GRANT USAGE ON SCHEMA public TO {APP_ROLE}")
    # App may read tenants (RLS-filtered to its own row) but never write them.
    op.execute(f"GRANT SELECT ON tenants TO {APP_ROLE}")
    for table in TENANT_OWNED:
        op.execute(f"GRANT SELECT, INSERT, UPDATE ON {table} TO {APP_ROLE}")

    # --- Row-level security, driven by SET LOCAL app.current_tenant_id. ---------------
    # No tenant context => current_setting(..., true) is NULL/'' => predicate is NULL => zero rows.
    op.execute("ALTER TABLE tenants ENABLE ROW LEVEL SECURITY")
    op.execute("ALTER TABLE tenants FORCE ROW LEVEL SECURITY")
    op.execute(f"CREATE POLICY tenant_self ON tenants USING (id = {CURRENT_TENANT})")
    for table in TENANT_OWNED:
        op.execute(f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY")
        op.execute(f"ALTER TABLE {table} FORCE ROW LEVEL SECURITY")
        op.execute(
            f"CREATE POLICY tenant_isolation ON {table} "
            f"USING (tenant_id = {CURRENT_TENANT}) WITH CHECK (tenant_id = {CURRENT_TENANT})"
        )

    # --- Narrow pre-auth lookups (SECURITY DEFINER, owner-executed). ---------------------
    # These are the ONLY cross-tenant reads the app role can perform; each returns at most
    # the fields needed to authenticate one request, never tenant data.
    # One statement per execute(): asyncpg prepares statements and rejects multi-command strings.
    functions = {
        "app_resolve_webhook_tenant(p_slug text) RETURNS TABLE (tenant_id uuid, webhook_secret text)":
            "SELECT id, webhook_secret FROM tenants WHERE slug = p_slug",
        "app_resolve_api_tenant(p_key_hash text) RETURNS TABLE (tenant_id uuid, slug text)":
            "SELECT id, slug FROM tenants WHERE api_key_hash = p_key_hash",
        "app_list_tenant_ids() RETURNS SETOF uuid":
            "SELECT id FROM tenants",
    }
    for signature, body in functions.items():
        op.execute(
            f"CREATE FUNCTION {signature} LANGUAGE sql STABLE SECURITY DEFINER "
            f"SET search_path = public AS $$ {body} $$"
        )
    for fn in ("app_resolve_webhook_tenant(text)", "app_resolve_api_tenant(text)", "app_list_tenant_ids()"):
        op.execute(f"REVOKE ALL ON FUNCTION {fn} FROM PUBLIC")
        op.execute(f"GRANT EXECUTE ON FUNCTION {fn} TO {APP_ROLE}")


def downgrade() -> None:
    for fn in ("app_resolve_webhook_tenant(text)", "app_resolve_api_tenant(text)", "app_list_tenant_ids()"):
        op.execute(f"DROP FUNCTION IF EXISTS {fn}")
    for table in ("delivery_attempts", "outbox_events", "qualification_results", "lead_notes", "leads", "tenants"):
        op.drop_table(table)
    op.execute(f"REVOKE ALL ON SCHEMA public FROM {APP_ROLE}")
