"""Ledger v1 SQLite-backed store.

Stdlib-only (sqlite3). Implements append (atomic, idempotent, optimistic
concurrency, batch), ordered reads with opaque pagination cursors,
export, and import with origin-provenance preservation per
specification/v1.md sections 6, 7, 8, 10, 11.

Durability: WAL journal with synchronous=FULL; an append response is
never reported before the record is committed (spec 6.1).
"""
from __future__ import annotations

import base64
import json
import sqlite3
import threading
from datetime import datetime, timezone
from typing import Any

from .core import LedgerError, client_content, validate_append

_SCHEMA = """
CREATE TABLE IF NOT EXISTS ledger_records (
    record_id        TEXT PRIMARY KEY,
    namespace        TEXT NOT NULL,
    stream_id        TEXT NOT NULL,
    stream_sequence  INTEGER NOT NULL,
    position         INTEGER NOT NULL UNIQUE,
    event_type       TEXT NOT NULL,
    event_version    INTEGER NOT NULL,
    occurred_at      TEXT NOT NULL,
    recorded_at      TEXT NOT NULL,
    payload          TEXT NOT NULL,
    metadata         TEXT NOT NULL,
    origin           TEXT,
    client_content   TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS ix_ledger_stream_seq
    ON ledger_records(namespace, stream_id, stream_sequence);
CREATE INDEX IF NOT EXISTS ix_ledger_position
    ON ledger_records(position);
"""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds") \
        .replace("+00:00", "Z")


class SqliteLedgerStore:
    """One logical ledger per instance, backed by one SQLite database."""

    def __init__(self, path: str, ledger_id: str):
        self.path = path
        self.ledger_id = ledger_id
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=FULL")
        with self._lock:
            self._conn.executescript(_SCHEMA)
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # ------------------------------------------------------------- append

    def append(self, body: Any, *,
               expected_stream_sequence: int | None = None) -> dict[str, Any]:
        record = validate_append(body)
        expected = expected_stream_sequence
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT client_content, position FROM ledger_records "
                    "WHERE record_id = ?", (record["record_id"],)).fetchone()
                if row is not None:
                    self._conn.execute("COMMIT")
                    if row[0] == client_content(record):
                        stored = self._by_id(record["record_id"])
                        return {**stored, "_existing": True}
                    raise LedgerError(
                        "record_id_conflict",
                        "The record ID already exists with different content.",
                        409, {"record_id": record["record_id"]})
                current = self._conn.execute(
                    "SELECT COALESCE(MAX(stream_sequence), 0) FROM "
                    "ledger_records WHERE namespace = ? AND stream_id = ?",
                    (record["namespace"], record["stream_id"])).fetchone()[0]
                if expected is not None and current != expected - 1:
                    raise LedgerError(
                        "stream_sequence_conflict",
                        f"expected stream sequence {expected} but the stream "
                        f"is at {current}", 409,
                        {"expected": expected, "current": current})
                position = self._conn.execute(
                    "SELECT COALESCE(MAX(position), 0) FROM ledger_records"
                ).fetchone()[0] + 1
                recorded_at = _now()
                self._conn.execute(
                    "INSERT INTO ledger_records VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (record["record_id"], record["namespace"],
                     record["stream_id"], current + 1, position,
                     record["event_type"], record["event_version"],
                     record["occurred_at"], recorded_at,
                     json.dumps(record["payload"], sort_keys=True),
                     json.dumps(record["metadata"], sort_keys=True),
                     None, client_content(record)))
                result = self._by_id(record["record_id"])
                self._conn.execute("COMMIT")
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise
        # result was read inside the lock: the shared connection is never
        # touched after releasing it (review finding, group 1, 2026-11-28)
        return {**result, "_existing": False}

    def append_batch(self, bodies: list[Any]) -> list[dict[str, Any]]:
        """Atomic batch append (spec 6.4): all records or none."""
        if not isinstance(bodies, list) or not bodies:
            raise LedgerError("invalid_request",
                               "batch must be a non-empty list", 400)
        # Validate every envelope first; nothing is appended on any failure.
        records = [validate_append(body) for body in bodies]
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                position = self._conn.execute(
                    "SELECT COALESCE(MAX(position), 0) FROM ledger_records"
                ).fetchone()[0] + 1
                sequences: dict[tuple[str, str], int] = {}
                for record in records:
                    row = self._conn.execute(
                        "SELECT client_content FROM ledger_records "
                        "WHERE record_id = ?", (record["record_id"],)).fetchone()
                    if row is not None:
                        # Same idempotency rule as append(): identical retry
                        # records are skipped, conflicting content is rejected
                        # (review finding, group 1, 2026-11-28).
                        if row[0] != client_content(record):
                            raise LedgerError(
                                "record_id_conflict",
                                "The record ID already exists with different content.",
                                409, {"record_id": record["record_id"]})
                        continue  # identical retry: already committed
                    key = (record["namespace"], record["stream_id"])
                    if key not in sequences:
                        sequences[key] = self._conn.execute(
                            "SELECT COALESCE(MAX(stream_sequence), 0) FROM "
                            "ledger_records WHERE namespace = ? AND stream_id = ?",
                            key).fetchone()[0]
                    sequences[key] += 1
                    self._conn.execute(
                        "INSERT INTO ledger_records VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (record["record_id"], record["namespace"],
                         record["stream_id"], sequences[key], position,
                         record["event_type"], record["event_version"],
                         record["occurred_at"], _now(),
                         json.dumps(record["payload"], sort_keys=True),
                         json.dumps(record["metadata"], sort_keys=True),
                         None, client_content(record)))
                    position += 1
                self._conn.execute("COMMIT")
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise
            # Results are read inside the lock (group-2 review finding):
            # the shared connection is never touched after its release.
            results = [self._by_id(r["record_id"]) for r in records]
        return results

    # --------------------------------------------------------------- read

    def _row_to_record(self, row: sqlite3.Row) -> dict[str, Any]:
        record = {
            "record_id": row["record_id"], "namespace": row["namespace"],
            "stream_id": row["stream_id"],
            "stream_sequence": row["stream_sequence"],
            "position": row["position"], "event_type": row["event_type"],
            "event_version": row["event_version"],
            "occurred_at": row["occurred_at"], "recorded_at": row["recorded_at"],
            "payload": json.loads(row["payload"]),
            "metadata": json.loads(row["metadata"]),
        }
        if row["origin"]:
            record["origin"] = json.loads(row["origin"])
        return record

    def _by_id(self, record_id: str) -> dict[str, Any]:
        row = self._conn.execute(
            "SELECT * FROM ledger_records WHERE record_id = ?",
            (record_id,)).fetchone()
        if row is None:
            raise LedgerError("record_not_found", "unknown record_id", 404,
                              {"record_id": record_id})
        return self._row_to_record(row)

    def get(self, record_id: str) -> dict[str, Any]:
        with self._lock:
            return self._by_id(record_id)

    @staticmethod
    def _cursor(scope: dict[str, Any], last: int) -> str:
        return base64.urlsafe_b64encode(json.dumps(
            {"scope": scope, "last": last}).encode()).decode().rstrip("=")

    @staticmethod
    def _decode_cursor(token: str, scope: dict[str, Any]) -> int:
        try:
            pad = "=" * (-len(token) % 4)
            data = json.loads(base64.urlsafe_b64decode(token + pad))
        except Exception:
            raise LedgerError("invalid_cursor",
                              "continuation token is not valid", 400) from None
        if data.get("scope") != scope:
            raise LedgerError(
                "cursor_scope_mismatch",
                "continuation token does not match the query scope", 400,
                {"token_scope": data.get("scope"), "query_scope": scope})
        return int(data["last"])

    DEFAULT_LIMIT = 100
    MAX_LIMIT = 1000

    def read_stream(self, namespace: str, stream_id: str, *,
                    after_sequence: int = 0, through_sequence: int | None = None,
                    limit: int | None = None, cursor: str | None = None
                    ) -> dict[str, Any]:
        scope = {"namespace": namespace, "stream_id": stream_id}
        after = after_sequence
        if cursor is not None:
            after = max(after, self._decode_cursor(cursor, scope))
        limit = min(limit or self.DEFAULT_LIMIT, self.MAX_LIMIT)
        query = ("SELECT * FROM ledger_records WHERE namespace = ? AND "
                 "stream_id = ? AND stream_sequence > ?")
        params: list[Any] = [namespace, stream_id, after]
        if through_sequence is not None:
            query += " AND stream_sequence <= ?"
            params.append(through_sequence)
        query += " ORDER BY stream_sequence LIMIT ?"
        params.append(limit + 1)
        with self._lock:
            rows = self._conn.execute(query, params).fetchall()
        more = len(rows) > limit
        rows = rows[:limit]
        records = [self._row_to_record(row) for row in rows]
        out: dict[str, Any] = {"records": records, "more": more}
        if more and rows:
            out["cursor"] = self._cursor(scope, rows[-1]["stream_sequence"])
        return out

    def read_positions(self, *, after_position: int = 0,
                       through_position: int | None = None,
                       limit: int | None = None, cursor: str | None = None
                       ) -> dict[str, Any]:
        scope = {"order": "position"}
        after = after_position
        if cursor is not None:
            after = max(after, self._decode_cursor(cursor, scope))
        limit = min(limit or self.DEFAULT_LIMIT, self.MAX_LIMIT)
        query = "SELECT * FROM ledger_records WHERE position > ?"
        params: list[Any] = [after]
        if through_position is not None:
            query += " AND position <= ?"
            params.append(through_position)
        query += " ORDER BY position LIMIT ?"
        params.append(limit + 1)
        with self._lock:
            rows = self._conn.execute(query, params).fetchall()
        more = len(rows) > limit
        rows = rows[:limit]
        records = [self._row_to_record(row) for row in rows]
        out: dict[str, Any] = {"records": records, "more": more}
        if more and rows:
            out["cursor"] = self._cursor(scope, rows[-1]["position"])
        return out

    # ------------------------------------------------------ export/import

    def export(self, *, namespace: str | None = None,
               stream_id: str | None = None,
               after_position: int = 0) -> dict[str, Any]:
        query = "SELECT * FROM ledger_records WHERE position > ?"
        params: list[Any] = [after_position]
        scope: dict[str, Any] = {"type": "ledger"}
        if namespace is not None:
            query += " AND namespace = ?"
            params.append(namespace)
            scope = {"type": "namespace", "namespace": namespace}
            if stream_id is not None:
                query += " AND stream_id = ?"
                params.append(stream_id)
                scope = {"type": "stream", "namespace": namespace,
                         "stream_id": stream_id}
        query += " ORDER BY position"
        with self._lock:
            rows = self._conn.execute(query, params).fetchall()
        return {
            "format": "flossware-ledger-export",
            "format_version": 1,
            "source_ledger_id": self.ledger_id,
            "exported_at": _now(),
            "scope": scope,
            "records": [self._row_to_record(row) for row in rows],
        }

    def import_records(self, document: Any) -> dict[str, Any]:
        """Import a v1 export document (spec 11).

        Validates the entire document before making anything visible;
        assigns destination-local positions and stream sequences while
        preserving source ordering in `origin`; identical re-import is a
        no-op; conflicting record IDs with different content are rejected.
        """
        if not isinstance(document, dict):
            raise LedgerError("invalid_request",
                               "import body must be an export document", 400)
        if (document.get("format") != "flossware-ledger-export"
                or document.get("format_version") != 1):
            raise LedgerError("unsupported_format",
                              "not a v1 export document", 422)
        source_ledger_id = document.get("source_ledger_id")
        if not isinstance(source_ledger_id, str) or not source_ledger_id:
            raise LedgerError("invalid_field",
                              "source_ledger_id is required", 422)
        records = document.get("records")
        if not isinstance(records, list):
            raise LedgerError("invalid_field", "records must be a list", 422)
        # Pre-validate every record's envelope shape before any write.
        for record in records:
            if not isinstance(record, dict) or not isinstance(
                    record.get("record_id"), str):
                raise LedgerError("invalid_field",
                                   "each record must carry a record_id", 422)
            for field in ("namespace", "stream_id", "event_type",
                          "occurred_at", "recorded_at", "payload"):
                if field not in record:
                    raise LedgerError(
                        "invalid_field",
                        f"imported record missing {field}", 422,
                        {"record_id": record.get("record_id")})
        imported = 0
        skipped = 0
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                for record in records:
                    row = self._conn.execute(
                        "SELECT client_content FROM ledger_records "
                        "WHERE record_id = ?", (record["record_id"],)
                    ).fetchone()
                    # Same canonicalization as core.client_content, with
                    # the same defaults, so a later append retry of an
                    # imported record compares equal content (group-2
                    # verification item).
                    local_content = json.dumps(
                        {field: record.get(field, 1 if field == "event_version"
                                           else {} if field == "metadata" else None)
                         for field in (
                            "record_id", "namespace", "stream_id",
                            "event_type", "event_version", "occurred_at",
                            "payload", "metadata")},
                        sort_keys=True, separators=(",", ":"))
                    if row is not None:
                        if row[0] != local_content:
                            raise LedgerError(
                                "record_id_conflict",
                                "imported record conflicts with existing content",
                                409, {"record_id": record["record_id"]})
                        skipped += 1  # identical re-import: no duplicate
                        continue
                    key = (record["namespace"], record["stream_id"])
                    sequence = self._conn.execute(
                        "SELECT COALESCE(MAX(stream_sequence), 0) FROM "
                        "ledger_records WHERE namespace = ? AND stream_id = ?",
                        key).fetchone()[0] + 1
                    position = self._conn.execute(
                        "SELECT COALESCE(MAX(position), 0) FROM "
                        "ledger_records").fetchone()[0] + 1
                    # Preserve existing (nested) origin; otherwise build it
                    # from this transfer's source context (spec 5.6).
                    origin = record.get("origin")
                    if not isinstance(origin, dict):
                        origin = {
                            "source_ledger_id": source_ledger_id,
                            "source_position": record.get("position"),
                            "source_stream_sequence": record.get("stream_sequence"),
                            "source_recorded_at": record.get("recorded_at"),
                        }
                    self._conn.execute(
                        "INSERT INTO ledger_records VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (record["record_id"], record["namespace"],
                         record["stream_id"], sequence, position,
                         record["event_type"], record.get("event_version", 1),
                         record["occurred_at"], _now(),
                         json.dumps(record["payload"], sort_keys=True),
                         json.dumps(record.get("metadata", {}), sort_keys=True),
                         json.dumps(origin, sort_keys=True), local_content))
                    imported += 1
                self._conn.execute("COMMIT")
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise
        return {"ok": True, "imported": imported, "already_present": skipped}
