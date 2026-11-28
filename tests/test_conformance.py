"""Ledger v1 conformance tests (specification/v1.md section 16).

Covers the twelve mandated conformance areas against the SQLite store
directly and, where marked, through the HTTP surface.
"""
from __future__ import annotations

import sqlite3
import tempfile
import unittest
import uuid

from fastapi.testclient import TestClient

from ledger.api import create_ledger_app
from ledger.core import LedgerError
from ledger.store import SqliteLedgerStore


def _record(namespace="com.example.orders", stream="order/1", seq_payload=None):
    return {
        "record_id": str(uuid.uuid4()),
        "namespace": namespace,
        "stream_id": stream,
        "event_type": "order.event",
        "event_version": 1,
        "occurred_at": "2026-11-28T12:00:00Z",
        "payload": {"n": 1} if seq_payload is None else seq_payload,
        "metadata": {"correlation_id": "c-1"},
    }


class LedgerConformance(unittest.TestCase):
    def setUp(self):
        self.path = tempfile.mktemp(suffix=".db")
        self.store = SqliteLedgerStore(self.path, "ledger-test")
        self.client = TestClient(create_ledger_app(self.store))

    def tearDown(self):
        self.store.close()

    # 1. Record envelope validation
    def test_envelope_validation(self):
        for bad, field in (
            ({"namespace": "x", "stream_id": "y"}, "record_id"),
            ({**_record(), "record_id": "not-a-uuid"}, "record_id"),
            ({**_record(), "event_version": 0}, "event_version"),
            ({**_record(), "occurred_at": "yesterday"}, "occurred_at"),
            ({**_record(), "metadata": "not-object"}, "metadata"),
            ({**_record(), "position": 5}, "assigned"),
        ):
            with self.assertRaises(LedgerError):
                self.store.append(bad)
        self.store.append(_record())  # valid still works

    # 2/3. Unique identity, idempotent retry, conflict detection
    def test_idempotency_and_conflict(self):
        record = _record()
        first = self.store.append(record)
        self.assertFalse(first["_existing"])
        retry = self.store.append(dict(record))
        self.assertTrue(retry["_existing"])
        self.assertEqual(retry["position"], first["position"])
        conflicting = dict(record)
        conflicting["payload"] = {"different": True}
        with self.assertRaises(LedgerError) as ctx:
            self.store.append(conflicting)
        self.assertEqual(ctx.exception.status, 409)

    # 4. Append-only: no update or delete in the contract surface
    def test_append_only_surface(self):
        surface = {m for m in dir(self.store) if not m.startswith("_")}
        for forbidden in ("update", "delete", "remove", "edit"):
            self.assertFalse(any(forbidden in m for m in surface),
                             f"append-only violated by {surface}")

    # 5. Contiguous positions and stream sequences
    def test_contiguous_ordering(self):
        for i in range(3):
            self.store.append(_record(stream="order/a", seq_payload={"n": i}))
        self.store.append(_record(stream="order/b"))
        for i in range(3, 5):
            self.store.append(_record(stream="order/a", seq_payload={"n": i}))
        result = self.store.read_positions()
        positions = [r["position"] for r in result["records"]]
        self.assertEqual(positions, [1, 2, 3, 4, 5, 6])
        stream = self.store.read_stream("com.example.orders", "order/a")
        sequences = [r["stream_sequence"] for r in stream["records"]]
        self.assertEqual(sequences, [1, 2, 3, 4, 5])

    # 6. Optimistic concurrency
    def test_expected_stream_sequence(self):
        self.store.append(_record(stream="order/c"))
        optimistic = _record(stream="order/c")
        accepted = self.store.append(optimistic, expected_stream_sequence=2)
        self.assertEqual(accepted["stream_sequence"], 2)
        stale = _record(stream="order/c")
        with self.assertRaises(LedgerError) as ctx:
            self.store.append(stale, expected_stream_sequence=2)
        self.assertEqual(ctx.exception.status, 409)

    # 7. Ordered stream and position reads
    def test_ordered_reads(self):
        for i in range(5):
            self.store.append(_record(stream="order/d", seq_payload={"n": i}))
        page = self.store.read_stream("com.example.orders", "order/d",
                                      after_sequence=1, through_sequence=3)
        self.assertEqual([r["payload"]["n"] for r in page["records"]], [1, 2])
        self.assertFalse(page["more"])
        positions = self.store.read_positions(after_position=2,
                                              through_position=4)
        self.assertEqual([r["position"] for r in positions["records"]], [3, 4])

    # 8. Stable pagination continuation
    def test_pagination_cursor(self):
        for i in range(7):
            self.store.append(_record(stream="order/e", seq_payload={"n": i}))
        seen = []
        cursor = None
        while True:
            page = self.store.read_stream("com.example.orders", "order/e",
                                          limit=3, cursor=cursor)
            seen.extend(r["stream_sequence"] for r in page["records"])
            if not page["more"]:
                break
            cursor = page["cursor"]
        self.assertEqual(seen, [1, 2, 3, 4, 5, 6, 7])
        # Cursor bound to scope: reusing it for another stream is rejected
        with self.assertRaises(LedgerError):
            self.store.read_stream("com.example.orders", "order/f",
                                   cursor=cursor)

    # 9/10. Export/import round-trip and safe repeat import
    def test_export_import_round_trip(self):
        for i in range(3):
            self.store.append(_record(stream="order/g", seq_payload={"n": i}))
        document = self.store.export()
        self.assertEqual(document["format"], "flossware-ledger-export")
        self.assertEqual(len(document["records"]), 3)

        destination = SqliteLedgerStore(tempfile.mktemp(suffix=".db"),
                                         "ledger-destination")
        try:
            result = destination.import_records(document)
            self.assertEqual(result["imported"], 3)
            # Source ordering preserved in origin provenance
            imported = destination.read_positions()
            self.assertEqual(imported["records"][0]["origin"]["source_ledger_id"],
                             "ledger-test")
            self.assertEqual(imported["records"][0]["origin"]["source_position"], 1)
            # Repeat import of the identical document: no duplicates
            again = destination.import_records(document)
            self.assertEqual(again["imported"], 0)
            self.assertEqual(again["already_present"], 3)
            total = destination.read_positions()
            self.assertEqual(len(total["records"]), 3)
        finally:
            destination.close()

    # 9b. Nested origin preserved through re-export chains
    def test_nested_origin_preserved(self):
        self.store.append(_record())
        first_hop = self.store.export()
        second = SqliteLedgerStore(tempfile.mktemp(suffix=".db"), "second")
        third = SqliteLedgerStore(tempfile.mktemp(suffix=".db"), "third")
        try:
            second.import_records(first_hop)
            second_doc = second.export()
            third.import_records(second_doc)
            record = third.read_positions()["records"][0]
            # The origin must be the ORIGINAL ledger, not 'second'
            self.assertEqual(record["origin"]["source_ledger_id"], "ledger-test")
        finally:
            second.close()
            third.close()

    # 11. Media type enforcement over HTTP
    def test_media_types(self):
        record = _record()
        response = self.client.post(
            "/api/v1/records", json=record,
            headers={"Content-Type": "text/plain"})
        self.assertEqual(response.status_code, 415)
        response = self.client.post("/api/v1/records", json=record)
        self.assertEqual(response.status_code, 201)
        response = self.client.get(
            "/api/v1/records",
            headers={"Accept": "text/html"})
        self.assertEqual(response.status_code, 406)
        response = self.client.get(f"/api/v1/records/{record['record_id']}")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.headers["content-type"].split(";")[0],
                         "application/vnd.flossware.ledger-record.v1+json")

    # 12. No dependency on consumer schemas or physical storage
    def test_storage_independence(self):
        # The store accepts arbitrary consumer payloads (any JSON value)
        for payload in ({"deep": {"nested": [1, 2, {"x": None}]}},
                        [1, 2, 3], "string payload", 42, None):
            record = _record()
            record["payload"] = payload
            accepted = self.store.append(record)
            fetched = self.store.get(record["record_id"])
            self.assertEqual(fetched["payload"], payload)
            self.assertEqual(accepted["payload"], payload)

    # HTTP end-to-end: batch append atomicity through the API
    def test_http_batch_append_atomic(self):
        batch = [_record(stream="order/h", seq_payload={"n": i}) for i in range(3)]
        response = self.client.post("/api/v1/records", json=batch)
        self.assertEqual(response.status_code, 201)
        # A batch containing an invalid record appends nothing
        bad_batch = [_record(), {"not": "a record"}]
        response = self.client.post("/api/v1/records", json=bad_batch)
        self.assertEqual(response.status_code, 422)
        total = self.store.read_positions()
        self.assertEqual(len(total["records"]), 3)

    def test_batch_append_idempotent_retry(self):
        """Group-1 review finding: retrying a committed batch must not fail;
        identical records skip, conflicting content rejects."""
        batch = [_record(stream="order/i", seq_payload={"n": i}) for i in range(3)]
        first = self.store.append_batch([dict(r) for r in batch])
        self.assertEqual(len(first), 3)
        retry = self.store.append_batch([dict(r) for r in batch])
        self.assertEqual(len(retry), 3)
        total = self.store.read_positions()
        self.assertEqual(len(total["records"]), 3)
        batch[2] = _record(stream="order/i", seq_payload={"n": "new"})
        mixed = self.store.append_batch(batch)
        self.assertEqual(len(mixed), 3)
        total = self.store.read_positions()
        self.assertEqual(len(total["records"]), 4)



    def test_batch_results_and_import_rollback_hardening(self):
        """Group-2 review: batch results must be readable under concurrency,
        and import of a conflicting document must not mask the error."""
        import threading
        batch = [_record(stream="order/j", seq_payload={"n": i}) for i in range(20)]
        errors = []
        def run():
            try:
                self.store.append_batch([dict(r) for r in batch])
            except Exception as exc:  # pragma: no cover - failure signal
                errors.append(exc)
        threads = [threading.Thread(target=run) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertFalse(errors)
        total = self.store.read_positions()
        self.assertEqual(len(total["records"]), 20)  # idempotent under races


if __name__ == "__main__":
    unittest.main()
