"""LLM adapter: mock (offline, default) or any OpenAI-compatible chat-completions API.

Error classes drive retry policy (see ARCHITECTURE.md §5):
  TransientLLMError  -> Celery retry with exponential backoff + jitter
  MalformedLLMOutput -> one self-correction re-ask (max 2 attempts total), then dead-letter
  PermanentLLMError  -> dead-letter immediately
"""
import json
from typing import Any

import httpx
from pydantic import ValidationError

from app.config import settings
from app.schemas import Qualification

TRANSIENT_STATUS = {429, 500, 502, 503, 504}
MAX_SCHEMA_ATTEMPTS = 2

SYSTEM_PROMPT = (
    "You qualify B2B sales leads. Reply with ONLY a JSON object with keys: "
    'score (integer 0-100), tier ("HOT"|"WARM"|"COLD"), intent_category (short string), '
    "reasoning (string, max 250 characters). No prose, no markdown."
)


class TransientLLMError(Exception):
    pass


class PermanentLLMError(Exception):
    pass


class MalformedLLMOutput(Exception):
    pass


def parse_qualification(raw: str) -> Qualification:
    """HTTP 200 proves nothing: decode and validate strictly, or raise MalformedLLMOutput."""
    try:
        obj = json.loads(raw)
    except (json.JSONDecodeError, TypeError) as exc:
        raise MalformedLLMOutput(f"invalid_json: {exc}") from None
    if not isinstance(obj, dict):
        raise MalformedLLMOutput(f"not_an_object: {type(obj).__name__}")
    try:
        return Qualification.model_validate(obj)
    except ValidationError as exc:
        errors = "; ".join(f"{'.'.join(map(str, e['loc']))}: {e['msg']}" for e in exc.errors())
        raise MalformedLLMOutput(f"schema_violation: {errors}") from None


async def _post(client: httpx.AsyncClient, url: str, body: dict[str, Any], headers: dict[str, str]) -> httpx.Response:
    try:
        resp = await client.post(url, json=body, headers=headers, timeout=settings.LLM_TIMEOUT_SECONDS)
    except (httpx.TimeoutException, httpx.TransportError) as exc:
        raise TransientLLMError(f"transport:{type(exc).__name__}") from None
    if resp.status_code in TRANSIENT_STATUS:
        raise TransientLLMError(f"http_{resp.status_code}")
    if resp.status_code >= 400:
        raise PermanentLLMError(f"http_{resp.status_code}")
    return resp


async def _call(client: httpx.AsyncClient, lead: dict[str, Any], correction: str | None) -> str:
    if settings.LLM_PROVIDER == "openai":
        if not settings.OPENAI_API_KEY:
            raise PermanentLLMError("LLM_PROVIDER=openai but OPENAI_API_KEY is not set")
        messages = [
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": json.dumps(lead)},
        ]
        if correction:
            messages.append({"role": "user", "content": f"Your previous reply was invalid ({correction}). Return corrected JSON only."})
        resp = await _post(
            client,
            f"{settings.LLM_BASE_URL.rstrip('/')}/chat/completions",
            {"model": settings.LLM_MODEL, "messages": messages, "response_format": {"type": "json_object"}},
            {"Authorization": f"Bearer {settings.OPENAI_API_KEY}"},
        )
        try:
            return resp.json()["choices"][0]["message"]["content"]
        except (ValueError, KeyError, IndexError, TypeError):
            raise MalformedLLMOutput("provider_envelope_invalid") from None

    body = {**lead, "correction": correction}
    return (await _post(client, settings.MOCK_LLM_URL, body, {})).text


async def qualify_lead(client: httpx.AsyncClient, lead: dict[str, Any]) -> tuple[Qualification, int]:
    """Returns (validated result, attempts used). Self-corrects malformed output at most once."""
    correction: str | None = None
    for attempt in range(1, MAX_SCHEMA_ATTEMPTS + 1):
        raw = await _call(client, lead, correction)
        try:
            return parse_qualification(raw), attempt
        except MalformedLLMOutput as exc:
            correction = str(exc)[:300]
    raise MalformedLLMOutput(f"after {MAX_SCHEMA_ATTEMPTS} attempts: {correction}")
