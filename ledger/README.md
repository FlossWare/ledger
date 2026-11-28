# Ledger v1 reference implementation (Python)

Status: v1-conformant. `ledger/core.py` (envelope validation, stdlib-only),
`ledger/store.py` (SQLite-backed store: atomic idempotent appends, optimistic
concurrency, atomic batch, ordered reads with scope-bound cursors, export and
import with nested origin preservation), `ledger/api.py` (FastAPI adapter for
the v1 REST surface with media-type enforcement). Conformance:
`tests/test_conformance.py` covers all twelve mandated areas of spec section 16.
The authoritative contract remains specification/v1.md.
