from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Runtime identity: non-superuser, NOBYPASSRLS role created by the first migration.
    DATABASE_URL: str = (
        "postgresql+asyncpg://imperion_app:imperion_app_local@postgres:5432/imperion_leads"
    )
    # Owner/superuser identity: used ONLY by Alembic, tenant provisioning and test fixtures.
    MIGRATION_DATABASE_URL: str = (
        "postgresql+asyncpg://imperion:imperion_secret@postgres:5432/imperion_leads"
    )
    APP_DB_PASSWORD: str = "imperion_app_local"

    REDIS_URL: str = "redis://redis:6379/0"
    MOCK_LLM_URL: str = "http://mock_services:8001/mock-llm/qualify"
    MOCK_CRM_URL: str = "http://mock_services:8001/mock-crm/leads"

    # LLM: "mock" (offline, deterministic) or "openai" (any OpenAI-compatible chat API).
    LLM_PROVIDER: str = "mock"
    OPENAI_API_KEY: str | None = None
    LLM_BASE_URL: str = "https://api.openai.com/v1"
    LLM_MODEL: str = "gpt-4o-mini"
    LLM_TIMEOUT_SECONDS: float = 10.0
    LLM_MAX_TRANSIENT_RETRIES: int = 5
    LLM_BACKOFF_BASE_SECONDS: float = 1.0
    LLM_BACKOFF_CAP_SECONDS: float = 30.0

    CRM_TIMEOUT_SECONDS: float = 5.0
    DISPATCH_MAX_ATTEMPTS: int = 5
    DISPATCH_BACKOFF_BASE_SECONDS: float = 1.0
    DISPATCH_BACKOFF_CAP_SECONDS: float = 8.0
    DISPATCH_LEASE_SECONDS: int = 30

    RECONCILE_INTERVAL_SECONDS: float = 15.0
    RECONCILE_SLA_SECONDS: int = 30

    MAX_WEBHOOK_BODY_BYTES: int = 64 * 1024
    LOG_LEVEL: str = "INFO"


settings = Settings()
