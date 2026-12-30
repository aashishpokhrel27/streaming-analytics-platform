"""Event schemas: per-type payload validation and schema versioning.

Each event type the platform knows about has a versioned Pydantic model
describing its payload. Producers declare the schema version they used
(`schema_version`, default 1) when they POST an event; the API validates
the payload against that version and stores the version alongside the
event, so consumers and the dashboard can tell which shape a payload has.

Unknown event types are accepted as-is (schemaless fallback): the platform
is generic, and a new producer should not be blocked while its schema is
being registered. Unknown *versions* of a known type are rejected, since
the producer claims a contract the platform cannot check.

Schemas are discoverable: GET /schemas lists every registered type with
its versions and JSON Schema, and GET /schemas/{event_type} returns one
type. Register a new type by adding its payload model to
``SCHEMA_REGISTRY`` below; no other file needs to change.
"""

from typing import Any

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, ConfigDict, Field

router = APIRouter()


class PageViewPayloadV1(BaseModel):
    """A page view: which page was seen, optionally by whom and from where."""

    model_config = ConfigDict(extra="forbid")

    page: str = Field(min_length=1)
    referrer: str | None = None
    user_id: str | None = None


class ClickPayloadV1(BaseModel):
    """A click on a page element."""

    model_config = ConfigDict(extra="forbid")

    element: str = Field(min_length=1)
    page: str | None = None
    user_id: str | None = None


class PurchasePayloadV1(BaseModel):
    """A completed purchase."""

    model_config = ConfigDict(extra="forbid")

    order_id: str = Field(min_length=1)
    amount: float = Field(ge=0)
    currency: str = Field(default="USD", pattern=r"^[A-Z]{3}$")
    items: int | None = Field(default=None, ge=1)


class SignupPayloadV1(BaseModel):
    """A new account signup."""

    model_config = ConfigDict(extra="forbid")

    user_id: str = Field(min_length=1)
    plan: str | None = None
    referral_code: str | None = None


# event_type -> {schema_version: payload model}. Versions are integers
# starting at 1; a new version is a new model class, so old payloads keep
# validating against the version they were sent with.
SCHEMA_REGISTRY: dict[str, dict[int, type[BaseModel]]] = {
    "page_view": {1: PageViewPayloadV1},
    "click": {1: ClickPayloadV1},
    "purchase": {1: PurchasePayloadV1},
    "signup": {1: SignupPayloadV1},
}


class UnknownSchemaVersionError(ValueError):
    """Raised when a known event type is sent with an unregistered version."""

    def __init__(self, event_type: str, schema_version: int):
        self.event_type = event_type
        self.schema_version = schema_version
        self.available_versions = sorted(SCHEMA_REGISTRY[event_type])
        super().__init__(
            f"Unknown schema version {schema_version} for event type "
            f"{event_type!r}; available versions: {self.available_versions}"
        )


def validate_event(
    event_type: str,
    payload: dict[str, Any] | None,
    schema_version: int = 1,
) -> dict[str, Any] | None:
    """Validate (and normalize) one event payload.

    Returns the validated payload with defaults filled in and explicit
    nulls dropped, ready to publish. Unknown event types pass through
    unchanged. Raises :class:`UnknownSchemaVersionError` for a known type
    sent with an unregistered version, and
    :class:`pydantic.ValidationError` when the payload does not match the
    schema for its version.
    """
    versions = SCHEMA_REGISTRY.get(event_type)
    if versions is None:
        return payload
    model = versions.get(schema_version)
    if model is None:
        raise UnknownSchemaVersionError(event_type, schema_version)
    # A missing payload is an empty one: required fields then fail with a
    # clear validation error instead of a confusing None-is-not-a-dict one.
    validated = model.model_validate(payload or {})
    return validated.model_dump(exclude_none=True)


def get_schema(event_type: str) -> dict[str, Any] | None:
    """Return one registered event type with its versions and JSON Schemas,
    or None when the type is not registered."""
    versions = SCHEMA_REGISTRY.get(event_type)
    if versions is None:
        return None
    return {
        "event_type": event_type,
        "versions": {
            str(version): model.model_json_schema()
            for version, model in sorted(versions.items())
        },
    }


def list_schemas() -> list[dict[str, Any]]:
    """Return every registered event type, sorted by name."""
    return [
        schema
        for schema in (get_schema(event_type) for event_type in sorted(SCHEMA_REGISTRY))
        if schema is not None
    ]


@router.get("/schemas")
def list_schemas_endpoint() -> list[dict[str, Any]]:
    """List all registered event schemas with their versions."""
    return list_schemas()


@router.get("/schemas/{event_type}")
def get_schema_endpoint(event_type: str) -> dict[str, Any]:
    """Return the schema versions for one event type."""
    schema = get_schema(event_type)
    if schema is None:
        raise HTTPException(
            status_code=404, detail=f"No schema registered for {event_type!r}"
        )
    return schema


__all__ = [
    "SCHEMA_REGISTRY",
    "UnknownSchemaVersionError",
    "get_schema",
    "list_schemas",
    "router",
    "validate_event",
]
