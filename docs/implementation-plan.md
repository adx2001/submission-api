# Implementation Plan

Phased roadmap. Each phase has a goal, deliverables, and acceptance criteria.
**No phase starts until the previous one is confirmed complete.**

---

## Phase 0 — Environment & repository scaffold ✅ Completed

Set up a reproducible local development environment.

**Goal:** a clean repo where `docker compose up` brings up PostgreSQL and the
project builds/runs.

**Deliverables**
- `git init`, `.gitignore`, `go.mod`.
- `docker-compose.yml` with PostgreSQL.
- `.env.example` (all config as env vars; real `.env` git-ignored).
- Documented commands in the README (no `Makefile`: Make is not installed on
  the development machine).
- Minimal `cmd/api/main.go` that boots and health-checks the DB.

**Delivered**
- Go module on Go 1.25 with `pgx` v5; PostgreSQL 16 in Compose, published on
  host port 5433 because a local PostgreSQL service already occupies 5432.
- `GET /healthz` verifies database connectivity; schema migrations are embedded
  and applied at startup.

**Acceptance criteria**
- `docker compose up -d db` starts Postgres.
- `go build ./...` succeeds; API starts and connects to the DB.

---

## Phase 1 — Submission API (core) ✅ Completed

Implement the two endpoints with data integrity guaranteed by the database.

**Goal:** correct, idempotent, concurrent-safe persistence.

**Deliverables**
- SQL migration for `submissions` table:
  - `id BIGSERIAL PRIMARY KEY`
  - `form_id TEXT NOT NULL`
  - `idempotency_key TEXT NOT NULL UNIQUE`
  - `email TEXT NOT NULL` + email format check
  - `data JSONB NOT NULL`
  - `created_at TIMESTAMPTZ NOT NULL DEFAULT now()`
  - index on `(form_id, created_at, id)` for retrieval.
- `POST /submissions`:
  - validate required fields + email → `400` on invalid input;
  - `INSERT`; on unique-constraint violation return the existing row (idempotent).
- `GET /forms/{form_id}/submissions`:
  - pagination via `page`/`page_size`, default size 10, capped max;
  - ordered by newest first.
- Tests:
  - unit tests for validation;
  - integration test firing N concurrent requests with the same key and
    asserting exactly one row is stored.

**Acceptance criteria**
- Invalid input returns `400`; valid input returns `201`.
- Same key once → one row; N concurrent same-key requests → one row.
- Pagination returns correct pages and defaults to size 10.

**Result:** all criteria met and verified. `go test ./...` passes, including
50 concurrent same-key requests producing exactly one row, and a live `curl`
smoke test of every endpoint.

---

## Phase 2 — Load testing ✅ Completed

Prove the API handles the required volume and reports real numbers.

**Goal:** a reproducible 100k-request run with measured, trustworthy results.

**Deliverables**
- Go load tester (`cmd/loadtest`):
  - 80,000 unique keys + 20,000 keys sent a second time = 100,000 requests;
  - worker pool with goroutines; metrics via `sync/atomic` counters;
  - reports: requests sent, `201` created, duplicate responses, errors,
    total duration, requests/second;
  - queries the DB directly and reports **actual stored row count**.
- Run instructions and a results summary (never fabricated).

**Acceptance criteria**
- `SELECT COUNT(*)` on `submissions` equals 80,000 after a full run.
- Report includes measured duration, RPS, duplicates, and errors.

**Result (measured 2026-11-26, not estimated):** 100,000 requests, 80,000
created, 20,000 duplicates, 0 failures, 59.167 s total, 1,690.1 req/s overall
(1,535.4 req/s for the unique phase, 2,831.8 req/s for the duplicate phase).
Database verification: 80,000 rows stored for the run's form. All checks passed.

---

## Phase 3 — Streaming pipeline (Kafka + Flink) ✅ Completed

Deliver live hourly aggregation.

**Goal:** submission counts per form per hour that update as requests arrive.

**Deliverables**
- Add Kafka to Docker Compose.
- API publishes one event per accepted submission to the `submissions` topic
  (after the DB commit).
- `submission_hourly_counts` table keyed by `(form_id, hour)`.
- Flink SQL job:
  - Kafka source → tumbling 1-hour window grouped by form → upsert sink to Postgres.

**Acceptance criteria**
- Sending new submissions updates the hourly counts table.
- Flink-computed counts match `SELECT COUNT(*) ... GROUP BY form_id, hour`.

**Result (verified 2026-11-26):**
- API publishes only for newly created rows; duplicates return `200` and are
  not published.
- Flink job `hourly-submission-counts` RUNNING; counts upserted into
  `submission_hourly_counts` per form per hour (early fire every 5 s).
- Live checks: `demo-pipeline` 5 → 9 after three new submissions; a duplicate
  did not increment; `demo-other` tracked separately; a 400-request load test
  (300 unique + 100 duplicates) was counted as exactly 300.
- Checkpoints: EXACTLY_ONCE every 10 s to a retained volume; a TaskManager
  restart restored the job and counted a submission sent during downtime
  exactly once (9 → 10).

**Known gaps to address in Phase 4:** no transactional outbox (publish failure
loses an analytics event, logged), no allowed lateness beyond the 5 s
watermark, session-mode job must be resubmitted after a full cluster restart,
and no formal savepoint-restore test yet.

**Implementation notes:** Flink 1.19's JDBC connector cannot write
`TIMESTAMP_LTZ`, so sink timestamps are plain `TIMESTAMP` (UTC). Early fire is
unsupported for window TVFs, so the job uses legacy group-window syntax.

---

## Phase 4 — Crash recovery & exactly-once hardening

Make the pipeline resilient to failure.

**Goal:** demonstrate no lost or double-counted data across a restart.

**Deliverables**
- Enable Flink checkpoints (state backend + checkpoint storage dir).
- Kafka source aligned to checkpoints (consumer group offsets committed with
  checkpoints, not independently).
- Idempotent (upsert) sink keyed by `(form_id, hour)` so reprocessing overwrites
  rather than double-counts.
- A written + demonstrated recovery test: stop Flink mid-stream, restart, verify
  counts are correct (no loss, no double count).

**Acceptance criteria**
- After a forced restart mid-stream, final counts equal the true counts.

---

## Phase 5 — Documentation & polish

**Deliverables**
- Final `README.md` with setup, run, API usage, architecture, testing, and
  design decisions.
- `docs/architecture.md` (or equivalent) explaining idempotency, concurrency,
  load testing, and Flink recovery in depth.

**Acceptance criteria**
- A fresh checkout can be set up and run end-to-end by following the README.
