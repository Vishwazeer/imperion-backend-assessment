import uuid
from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


class LeadWebhookPayload(BaseModel):
    """Inbound webhook body. Validated after the HMAC check on the raw bytes."""

    model_config = ConfigDict(extra="ignore", str_strip_whitespace=True)

    external_lead_id: str = Field(min_length=1, max_length=255)
    email: str = Field(min_length=3, max_length=255)
    name: str = Field(default="", max_length=255)
    company: str = Field(default="", max_length=255)
    message: str = Field(default="", max_length=10_000)
    source: dict[str, Any] = Field(default_factory=dict)

    @field_validator("external_lead_id", mode="before")
    @classmethod
    def _coerce_id(cls, v: Any) -> Any:
        # Providers send numeric ids too; normalise so "42" and 42 are the same lead.
        return str(v) if isinstance(v, int) and not isinstance(v, bool) else v

    @field_validator("email")
    @classmethod
    def _email_shape(cls, v: str) -> str:
        local, _, domain = v.partition("@")
        if not local or "." not in domain:
            raise ValueError("invalid email")
        return v.lower()


class Qualification(BaseModel):
    """Strict contract for LLM output. Anything else is rejected, never coerced."""

    model_config = ConfigDict(extra="forbid", strict=True)

    score: int = Field(ge=0, le=100)
    tier: Literal["HOT", "WARM", "COLD"]
    intent_category: str = Field(min_length=1, max_length=100)
    reasoning: str = Field(min_length=1, max_length=250)


class QualificationOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    score: int
    tier: str
    intent_category: str
    reasoning: str
    llm_attempts: int


class LeadOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    external_lead_id: str
    name: str
    company: str
    email: str
    status: str
    last_error: str | None
    created_at: datetime
    updated_at: datetime
    qualification: QualificationOut | None = None


class LeadPage(BaseModel):
    items: list[LeadOut]
    limit: int
    offset: int
    total: int
