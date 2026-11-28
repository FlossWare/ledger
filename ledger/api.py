"""Ledger v1 HTTP API adapter (FastAPI).

Exposes the v1 REST surface from specification/v1.md section 10:
append, batch append, get, stream read, position read, export, import.
Media types are enforced per section 4.2 (415/406).

The core and store are stdlib-only; this adapter is the only module
that requires FastAPI, so embedded consumers can use the store
directly without the HTTP surface.
"""
from __future__ import annotations

from typing import Any

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse

from .core import (MEDIA_APPEND, MEDIA_APPEND_RESULT, MEDIA_ERROR,
                   MEDIA_EXPORT, MEDIA_RECORD, MEDIA_RECORDS, LedgerError)
from .store import SqliteLedgerStore


def _error_response(exc: LedgerError) -> JSONResponse:
    return JSONResponse(status_code=exc.status,
                        content=exc.representation(),
                        media_type=MEDIA_ERROR)


def create_ledger_app(store: SqliteLedgerStore) -> FastAPI:
    app = FastAPI(title="FlossWare Ledger", version="1",
                  description="Append-only record ledger (v1 specification).")

    @app.exception_handler(LedgerError)
    async def _ledger_error(request: Request, exc: LedgerError):
        return _error_response(exc)

    def _check_content_type(request: Request) -> None:
        content_type = request.headers.get("content-type", "").split(";")[0].strip()
        if content_type and content_type not in (MEDIA_APPEND, "application/json"):
            raise LedgerError("unsupported_media_type",
                              f"content type {content_type} is not supported", 415)

    def _check_accept(request: Request, allowed: tuple[str, ...]) -> None:
        accept = request.headers.get("accept", "")
        if not accept or "*/*" in accept or "application/*" in accept:
            return
        if not any(value in accept for value in allowed):
            raise LedgerError("not_acceptable",
                              "no acceptable response media type", 406)

    @app.post("/api/v1/records")
    async def append_record(request: Request):
        _check_content_type(request)
        _check_accept(request, (MEDIA_APPEND_RESULT, MEDIA_RECORD))
        body = await request.json()
        if isinstance(body, list):
            # Batch append (spec 6.4): atomic.
            results = store.append_batch(body)
            return JSONResponse(
                status_code=201, media_type=MEDIA_RECORDS,
                content={"ok": True, "records": results})
        expected = body.get("expected_stream_sequence") if isinstance(body, dict) else None
        result = store.append(body, expected_stream_sequence=expected)
        existing = result.pop("_existing", False)
        return JSONResponse(
            status_code=200 if existing else 201,
            media_type=MEDIA_APPEND_RESULT,
            content={"ok": True, "existing": existing, "record": result})

    @app.get("/api/v1/records/{record_id}")
    async def get_record(record_id: str, request: Request):
        _check_accept(request, (MEDIA_RECORD,))
        record = store.get(record_id)
        return JSONResponse(status_code=200, media_type=MEDIA_RECORD,
                            content=record)

    @app.get("/api/v1/records")
    async def read_records(request: Request,
                           namespace: str | None = None,
                           stream_id: str | None = None,
                           after_sequence: int = 0,
                           through_sequence: int | None = None,
                           after_position: int = 0,
                           through_position: int | None = None,
                           limit: int | None = None,
                           cursor: str | None = None):
        _check_accept(request, (MEDIA_RECORDS,))
        if namespace is not None and stream_id is not None:
            result = store.read_stream(
                namespace, stream_id, after_sequence=after_sequence,
                through_sequence=through_sequence, limit=limit, cursor=cursor)
        elif namespace is not None or stream_id is not None:
            raise LedgerError("invalid_request",
                               "namespace and stream_id must be supplied together", 400)
        else:
            result = store.read_positions(
                after_position=after_position,
                through_position=through_position, limit=limit, cursor=cursor)
        return JSONResponse(status_code=200, media_type=MEDIA_RECORDS,
                            content=result)

    @app.get("/api/v1/export")
    async def export_records(request: Request, namespace: str | None = None,
                             stream_id: str | None = None,
                             after_position: int = 0):
        _check_accept(request, (MEDIA_EXPORT,))
        document = store.export(namespace=namespace, stream_id=stream_id,
                                after_position=after_position)
        return JSONResponse(status_code=200, media_type=MEDIA_EXPORT,
                            content=document)

    @app.post("/api/v1/import")
    async def import_records(request: Request):
        _check_content_type(request)
        document = await request.json()
        result = store.import_records(document)
        return JSONResponse(status_code=200, media_type=MEDIA_APPEND_RESULT,
                            content=result)

    return app
