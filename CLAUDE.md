# CLAUDE.md

Project guide for AI-assisted development of the **Submission API**.

## Project

Build a Go backend that accepts form submissions, is idempotent under concurrent
load, can be load-tested at 100k requests, and feeds Apache Flink for live
hourly aggregation.

**Current state:** Phases 0–3 complete. Submission API with unit and integration
tests; load tester verified at 100,000 requests (80,000 stored, 20,000
duplicates, 0 failures). Kafka + Flink pipeline verified end to end: hourly
counts per form upserted into PostgreSQL, checkpoints every 10 s, and a
TaskManager restart restored from checkpoint without loss or double counting.
Next: Phase 4, formal crash-recovery testing and hardening.

## Requirements (summary)

1. **Submission API** — `POST /submissions` accepts `form_id`, `idempotency_key`,
   `email`, and `data` (JSON object). Validate required fields and email format.
   Return `400` on invalid input. Persist to a database. The same
   `idempotency_key` must never create duplicate records, even under concurrency.
2. **Retrieval** — `GET /forms/{form_id}/submissions` with pagination, default
   page size 10.
3. **Load testing** — 100,000 POSTs: 80,000 unique + 20,000 duplicates. Report
   actual stored rows, duplicates, errors, duration, and requests/sec. Results
   must be measured, never fabricated.
4. **Live aggregation** — Apache Flink computes submissions per form per hour,
   updating as new submissions arrive, with working crash recovery and
   protection against lost or double-counted data.

## Agreed stack (approved)

- **Go 1.26+**, standard library `net/http` (built-in routing). No web framework.
- **PostgreSQL** — relational source of truth; data integrity via constraints.
- **Apache Kafka** — streaming layer between the API and Flink (events).
- **Apache Flink** via **Flink SQL** — hourly aggregation (simpler than Java).
- **Docker Compose** — reproducible local environment (Postgres, Kafka, Flink).
- **Go load tester** — custom program using goroutines + atomic counters.
- **`pgx`** Postgres driver. Idempotency keys are supplied by clients, so no
  UUID library is needed.
- **`os.Getenv`** for configuration; no hardcoded credentials.

## Architecture (high level)

```
Client → Go API → PostgreSQL (source of truth)
              ↘ Kafka "submissions" topic → Flink → PostgreSQL hourly counts
```

- The API is the only writer to the `submissions` table and publishes one event
  per accepted submission to Kafka.
- Flink consumes events, groups by form per hour, and upserts counts into a
  `submission_hourly_counts` table keyed by `(form_id, hour)`.
- Recovery correctness comes from Flink checkpoints + a Kafka consumer group +
  an idempotent (upsert) sink.

## Engineering rules (non-negotiable)

- Keep the architecture simple and appropriate for the project's scope.
- Prioritize correctness, reliability, readability, maintainability.
- Use database constraints for data integrity (unique keys, NOT NULL, checks).
- Handle errors explicitly; do not swallow them.
- Automated tests for the API (validation + concurrency idempotency).
- Environment variables for all configuration; secrets never hardcoded.
- No unnecessary frameworks, abstractions, or dependencies.
- **Never claim a feature is implemented or tested unless it actually is.**
- **Never fabricate load-test or aggregation results.**

## Working guidelines

The user is new to Go and Flink. When working together:

- Explain new concepts in beginner-friendly language before using them.
- Introduce one technology/idea at a time; don't overwhelm.
- Before implementing, explain *what* it is and *why* we need it.
- After implementing, explain *what changed* and *how it works*.
- Help understand each part deeply enough to explain it clearly to others.
- Work in small, manageable steps — never the whole app in one response.
- Do not move to the next phase until the current phase is understood and
  confirmed as complete.

## Key design decisions (approved)

1. **Streaming source:** API publishes to Kafka. ✅ approved
2. **Flink interface:** Flink SQL. ✅ approved
3. **Idempotency key scope:** globally unique `idempotency_key`. ✅ approved
4. **Duplicate response:** `200` with the existing submission and
   `"created": false`; new submissions return `201` with `"created": true`.
   ✅ approved and implemented

See `docs/implementation-plan.md` for the phased roadmap.
