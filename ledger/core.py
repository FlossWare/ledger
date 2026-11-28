"""Ledger v1 core: record envelope validation and canonical semantics.

Framework-free and dependency-free (stdlib only). Implements the
normative requirements of specification/v1.md sections 4, 5, 9, and 12.
"""
from __future__ import annotations

import json
import re
import uuid
from typing import Any

# Media types (spec 4.2)
MEDIA_RECORD = "application/vnd.flossware.ledger-record.v1+json"
MEDIA_RECORDS = "application/vnd.flossware.ledger-records.v1+json"
MEDIA_APPEND = "application/vnd.flossware.ledger-append.v1+json"
MEDIA_APPEND_RESULT = "application/vnd.flossware.ledger-append-result.v1+json"
MEDIA_EXPORT = "application/vnd.flossware.ledger-export.v1+json"
MEDIA_ERROR = "application/vnd.flossware.ledger-error.v1+json"

_CLIENT_FIELDS = ("record_id", "namespace", "stream_id", "event_type",
                  "event_version", "occurred_at", "payload", "metadata")
_ASSIGNED_FIELDS = ("stream_sequence", "position", "recorded_at")

_RFC3339 = re.compile(
    r"^\d{4}-\d{2}-\d{2}[Tt]\d{2}:\d{2}:\d{2}(\.\d+)?([Zz]|[+-]\d{2}:\d{2})$")


class LedgerError(Exception):
    """Structured error (spec 12): stable code, message, optional details."""

    def __init__(self, code: str, message: str, status: int = 400,
                 details: dict[str, Any] | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.status = status
        self.details = details or {}

    def representation(self) -> dict[str, Any]:
        error: dict[str, Any] = {"code": self.code, "message": self.message}
        if self.details:
            error["details"] = self.details
        return {"error": error}


def _validate_timestamp(value: Any, field: str) -> None:
    if not isinstance(value, str) or not _RFC3339.match(value):
        raise LedgerError("invalid_field", f"{field} must be an RFC 3339 "
                           "date-time with UTC offset", 422,
                           {"field": field})


def validate_append(body: Any) -> dict[str, Any]:
    """Validate a normal append request envelope (spec 5.7, 9).

    Returns the client-supplied immutable fields. Assigned fields
    (position, stream_sequence, recorded_at) MUST NOT be set by clients.
    """
    if not isinstance(body, dict):
        raise LedgerError("invalid_request", "request body must be a JSON object", 400)
    for field in _ASSIGNED_FIELDS:
        if field in body:
            raise LedgerError(
                "assigned_field_set",
                f"{field} is assigned by the ledger and must not be set by clients", 422,
                {"field": field})
    record_id = body.get("record_id")
    if not isinstance(record_id, str):
        raise LedgerError("invalid_field", "record_id must be a string", 422,
                          {"field": "record_id"})
    try:
        uuid.UUID(record_id)
    except ValueError:
        raise LedgerError("invalid_field", "record_id must be a UUID", 422,
                          {"field": "record_id"}) from None
    for field in ("namespace", "stream_id", "event_type"):
        value = body.get(field)
        if not isinstance(value, str) or not value:
            raise LedgerError("invalid_field", f"{field} must be a non-empty string",
                              422, {"field": field})
    event_version = body.get("event_version")
    if isinstance(event_version, bool) or not isinstance(event_version, int) or event_version < 1:
        raise LedgerError("invalid_field", "event_version must be a positive integer",
                          422, {"field": "event_version"})
    _validate_timestamp(body.get("occurred_at"), "occurred_at")
    if "payload" not in body:
        raise LedgerError("invalid_field", "payload is required", 422,
                          {"field": "payload"})
    # payload must be valid JSON value (any type per spec 5.4); it arrived
    # parsed, so structural validation is implicit. Metadata optional object.
    metadata = body.get("metadata", {})
    if not isinstance(metadata, dict):
        raise LedgerError("invalid_field", "metadata must be an object", 422,
                          {"field": "metadata"})
    expected = body.get("expected_stream_sequence")
    if expected is not None and (isinstance(expected, bool)
                                 or not isinstance(expected, int) or expected < 1):
        raise LedgerError("invalid_field",
                          "expected_stream_sequence must be a positive integer", 422,
                          {"field": "expected_stream_sequence"})
    return {
        "record_id": record_id,
        "namespace": body["namespace"],
        "stream_id": body["stream_id"],
        "event_type": body["event_type"],
        "event_version": event_version,
        "occurred_at": body["occurred_at"],
        "payload": body["payload"],
        "metadata": metadata,
    }


def client_content(record: dict[str, Any]) -> str:
    """Canonical serialization of the client-supplied immutable content.

    Used for idempotency: identical record_id + identical content is a
    retry; identical record_id with different content is a 409 conflict.
    """
    return json.dumps({field: record.get(field) for field in _CLIENT_FIELDS},
                      sort_keys=True, separators=(",", ":"))
