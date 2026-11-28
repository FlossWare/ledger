# FlossWare Ledger

Ledger is a language-neutral, storage-independent, append-only data ledger for portable records, deterministic replay, validation, versioning, and import/export.

It allows independent projects to preserve canonical history and reconstruct their own persistent state without coupling themselves to Ledger's physical storage or to another project's database schema.

## Project status

**Specification first. No implementation is defined or required yet.**

The authoritative contract is [Ledger v1 Specification](specification/v1.md). The [Architecture Overview](docs/architecture.md) explains the boundaries and design constraints behind that contract.

## Live deployment — stream reference

The live ledger runs at `~/.FlossWare/ledger/` (append-only JSONL; the
data never leaves the machine — prompts and session content are PII).
This table is the operational stream map, maintained alongside the
specification:

| Stream | Producer | One row per | Identity key |
|---|---|---|---|
| `session-events/` | claude-code hooks | session end / hook event | `event_id` |
| `turns/` | claude-transcripts | assistant API response (metadata only) | `event_id` |
| `ops/` | services + ops tooling | operational event | `event_id` |
| `scrape/` | harvest scrapers | fetched document (provenance → corpus record) | `url` |
| `outcomes/` | learning service | task outcome (Thompson reward signal) | `outcome_id` |
| `prompts/` | claude-code hooks | user prompt (mode 0600) | `event_id` |
| `ingest-queue/` | multipass ingestion | queued work item | `item_id` |
| `bulk-ingest/` | bulk_ingest.py | per-item ingest result (ledger dedupe) | `content_sha256` |
| `searches/` | retrieval services | search request/result summary | `event_id` |
| `signals/` | satisfaction / feedback tools | quality signal | `event_id` |
| `reviews/` | CE review CLI | review worker/arbiter invocation + decision | `review_id` |
| `selections/` | Thompson router | model selection decision | `selection_id` |
| `crews/`, `interactions/`, `sweeps/`, `meta/`, `anomalies/`, `tools/` | various | crew runs, cross-session interactions, sweeps, ledger metadata, anomaly detections, tool invocations | per-stream |

Writers append; they do not edit or delete rows. Corrections are new
rows. `event_id`/`url` are identity keys — writers skip rows whose key
already exists. Derived data (indexes, vector stores, manifests) is
never stored here; it is rebuildable from these files.

## Core principles

- The specification is authoritative; implementations conform to it.
- The canonical history is append-only and immutable.
- Reads, replay, validation, and interchange operate on portable records.
- Indexes, caches, materialized views, and projections are derived and rebuildable.
- Consumers own their domain models and reconstructed persistent state.
- Storage engines are implementation details behind a storage adapter.
- API paths use `/api/v1/`; representation media types are independently versioned.
- v1 is one cohesive specification. A breaking contract change requires v2.
- Implementations may be written in different languages. Python is the initial implementation target; Java is a planned implementation target.
- No Kafka dependency, broker requirement, or distributed-infrastructure prerequisite.

## Documentation

- [Ledger v1 Specification](specification/v1.md)
- [Architecture Overview](docs/architecture.md)

## Non-goals

Ledger is not a message broker, workflow engine, distributed log platform, ORM, domain database, or replacement for a consuming project's application model. It does not require consumers to adopt its internal storage schema.

## Implementations

No implementation is part of the initial specification baseline. Implementations will be developed only after the v1 contract has been reviewed and stabilized.

## Realizations

- [ledger-python](https://github.com/FlossWare/ledger-python) — the Python
  language layer: envelope validation, canonical semantics, and the
  storage-agnostic HTTP adapter
- [ledger-python-sqlite](https://github.com/FlossWare/ledger-python-sqlite) —
  SQLite persistence on the Python layer
