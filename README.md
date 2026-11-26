# Submission API

A backend service for form submission management and real-time analytics. It
accepts form submissions idempotently, stores them in PostgreSQL, exposes
paginated retrieval, and streams accepted submissions through Kafka into Apache
Flink, which maintains live hourly submission counts per form.

## Status

| Area | State |
|------|-------|
| Submission API (`POST /submissions`) | Implemented and tested |
| Idempotent retries under concurrency | Implemented and tested (50 concurrent requests) |
| Paginated retrieval (`GET /forms/{form_id}/submissions`) | Implemented and tested |
| Load testing (100,000 requests) | Implemented and verified (see [Load testing](#load-testing)) |
| Kafka + Flink hourly aggregation | Implemented and verified (see [Streaming pipeline](#streaming-pipeline-kafka--flink)) |
| Flink checkpoints + TaskManager recovery | Verified (see [Checkpoints and recovery](#checkpoints-and-recovery)) |

See [`docs/implementation-plan.md`](docs/implementation-plan.md) for the roadmap.

### Features

- Idempotent submission ingestion: concurrent retries collapse to one row via
  a database unique constraint.
- Validation with consistent JSON errors: required fields, email format,
  JSON-object payloads, and a 1 MiB body limit.
- Paginated retrieval, newest first, with a total count.
- Automated tests: validation unit tests, HTTP integration tests, concurrency
  idempotency, and publish-once behaviour.
- A load tester that measures throughput and verifies the stored row count
  directly in PostgreSQL.
- Kafka publication only for newly created submissions.
- Flink SQL aggregation of submission counts per form per hour, updating live.
- A checkpointed Flink job with an idempotent upsert sink.
- A one-command local stack via Docker Compose.

## Architecture

```
Client ──→ Go API ──→ PostgreSQL (source of truth: submissions)
                └──→ Kafka "submissions" topic
                          └──→ Flink (hourly windowed count)
                                   └──→ PostgreSQL (submission_hourly_counts)
```

The API is the only writer to the `submissions` table. Duplicate requests are
answered from PostgreSQL and are **not** published to Kafka. Flink consumes the
event stream, counts submissions per form in one-hour windows, and upserts the
results into `submission_hourly_counts`.

### Components

```
cmd/api/                  HTTP server entrypoint (config, DB, routes, graceful shutdown)
cmd/loadtest/             Standalone load tester (HTTP only; verifies stored row counts)
internal/config/          Environment-variable configuration
internal/db/              Connection pool + embedded, idempotent SQL migrations
internal/db/migrations/   Raw submissions table and hourly-count table
internal/events/          Kafka publisher for submission-created events
internal/submission/      Domain model, validation, PostgreSQL store
internal/httpapi/         HTTP handlers, routing, request/response encoding
docker/flink/             Flink image with Kafka + JDBC connectors
docker/postgres/init/     Creates the test database on first container start
flink/sql/                Flink SQL job definition
scripts/                  Helper scripts (submit the Flink job)
```

## Requirements

- Go 1.26 or newer
- Docker Desktop (or Docker Engine) with Compose

## Getting started

```bash
# 1. Create your local environment file
cp .env.example .env

# 2. Start the stack: PostgreSQL, Kafka, Flink, and the SQL Gateway
#    (the first run builds the Flink image, which takes a few minutes)
docker compose up -d --build --wait

# 3. Load environment variables (Git Bash)
set -a; source .env; set +a

# 4a. Run the API
go run ./cmd/api

# 4b. Or build a binary
go build -o bin/api ./cmd/api && ./bin/api
```

Only PostgreSQL is needed for the API and its tests. If Kafka is not running,
set `KAFKA_BROKERS=` (empty) in `.env` to disable event publishing.

On PowerShell, load variables with:

```powershell
Get-Content .env | ForEach-Object {
  if ($_ -match '^\s*([^#][^=]*)=(.*)$') { Set-Item "Env:$($matches[1].Trim())" $matches[2].Trim() }
}
```

The schema is applied automatically at startup. The API listens on
`HTTP_ADDR` (default `:8080`) and logs structured JSON.

> **Port note:** the container publishes PostgreSQL on host port **5433**
> (`POSTGRES_PORT`) because a locally installed PostgreSQL commonly occupies
> 5432. Both URLs in `.env` use 5433.

## API

### Create a submission

`POST /submissions`

```bash
curl -s -X POST http://localhost:8080/submissions \
  -H "Content-Type: application/json" \
  -d '{
    "form_id": "contact",
    "idempotency_key": "4f0c2d1e-...",
    "email": "ada@example.com",
    "data": {"name": "Ada", "message": "hello"}
  }'
```

- **201 Created** — a new submission was stored (`"created": true`).
- **200 OK** — the idempotency key already existed; the original record is
  returned (`"created": false`). Retrying is always safe.
- **400 Bad Request** — missing/invalid fields, malformed JSON, or `data` not
  being a JSON object.
- **413 Payload Too Large** — body exceeds 1 MiB.

Example response:

```json
{
  "id": 1,
  "form_id": "contact",
  "idempotency_key": "4f0c2d1e-...",
  "email": "ada@example.com",
  "data": {"name": "Ada", "message": "hello"},
  "created_at": "2026-11-26T13:34:03.520312+05:30",
  "created": true
}
```

Validation rules:

| Field | Rule |
|-------|------|
| `form_id` | required, trimmed, 1–255 characters |
| `idempotency_key` | required, trimmed, 1–255 characters, globally unique |
| `email` | required, valid address format, max 320 characters |
| `data` | required JSON object (arrays/scalars rejected) |

Errors use a consistent shape:

```json
{"error": "must be a valid email address", "field": "email"}
```

### List a form's submissions

`GET /forms/{form_id}/submissions?page=1&page_size=10`

```bash
curl -s "http://localhost:8080/forms/contact/submissions?page=1&page_size=10"
```

- `page` — 1-based, default `1`.
- `page_size` — default `10`, maximum `100`.
- Results are ordered newest first (`created_at DESC, id DESC`).

```json
{
  "submissions": [ ... ],
  "page": 1,
  "page_size": 10,
  "total": 42
}
```

An unknown form returns an empty `submissions` array with `total: 0`.

### Health

`GET /healthz` returns `{"status":"ok"}` when the database is reachable.

## Configuration

All configuration is read from environment variables. No secrets are committed.

| Variable | Purpose | Default |
|----------|---------|---------|
| `DATABASE_URL` | PostgreSQL connection string for the API | required |
| `HTTP_ADDR` | Listen address | `:8080` |
| `DB_MAX_CONNS` | Maximum pool connections | `10` |
| `POSTGRES_USER` / `POSTGRES_PASSWORD` / `POSTGRES_DB` | Container credentials | `postgres` / `postgres` / `submission_api` |
| `POSTGRES_PORT` | Host port for the container | `5433` |
| `TEST_DATABASE_URL` | Database used by integration tests | — |
| `KAFKA_BROKERS` | Comma-separated brokers; empty disables publishing | — |
| `KAFKA_TOPIC` | Topic for submission-created events | `submissions` |

## Testing

```bash
set -a; source .env; set +a
go test ./...
```

- **Unit tests** (`internal/submission`) cover validation and need no database.
- **Integration tests** (`internal/httpapi`) require `TEST_DATABASE_URL` and are
  skipped when it is unset. They run against a dedicated database that is
  truncated between tests — never point them at development data.

Covered behaviour:

- new submission → `201`, repeated key → `200` with the original record;
- 50 simultaneous requests with one key → exactly one stored row, exactly one
  `201`, the rest `200`;
- invalid email, missing fields, non-object `data`, malformed and trailing JSON
  → `400` with nothing stored;
- default page size 10, custom page sizes, partial last page, page beyond the
  end, unknown form, invalid pagination → `400`.

## Load testing

`cmd/loadtest` is a standalone Go program that drives the running API over
HTTP. It never writes to the database directly, so idempotency, validation, and
connection handling are all exercised exactly as a real client would.

By default it sends exactly **100,000 requests** in two phases:

1. **80,000 unique submissions** — one request per idempotency key;
2. **20,000 duplicate requests** — reusing the first 20,000 keys.

The phases are sequential so that duplicates always arrive after their
originals: phase 2 then deterministically produces `200` responses rather than
racing phase 1.

```bash
# Terminal 1: start the API (see Getting started)
docker compose up -d --wait db
set -a; source .env; set +a
go run ./cmd/api

# Terminal 2: run the full load test
set -a; source .env; set +a
go run ./cmd/loadtest

# Quick smoke run instead
go run ./cmd/loadtest -unique 200 -duplicates 50 -concurrency 20
```

| Flag | Default | Meaning |
|------|---------|---------|
| `-url` | `http://localhost:8080` | API base URL |
| `-unique` | `80000` | unique submissions to create |
| `-duplicates` | `20000` | duplicate requests reusing existing keys |
| `-concurrency` | `50` (`LOADTEST_CONCURRENCY`) | concurrent workers |
| `-form` | `loadtest-<run id>` | form id the run is written under |
| `-timeout` | `30s` | per-request timeout |
| `-database-url` | `DATABASE_URL` | connection used for verification |

Each run generates a unique form id and key prefix, so runs never collide. If
you pass a fixed `-form`, clear previous rows first (see below).

**Memory:** the tool never stores the request set. Each worker generates its
payload on demand from an index, so memory stays constant regardless of the
number of requests. Counters use `sync/atomic`.

**Verification:** after the run, the tool connects to PostgreSQL and counts rows
for the run's `form_id`. It prints `PASS` only if every request completed, the
`201` count equals `-unique`, the `200` count equals `-duplicates`, and stored
rows equal the number of unique submissions. The process exits non-zero if any
check fails.

### Measured result

Recorded on 2026-11-26 (Windows 11, Docker Desktop, PostgreSQL 16 container,
API `DB_MAX_CONNS=10`, concurrency 50, load tester on the same machine):

| Metric | Value |
|--------|-------|
| Requests sent | 100,000 |
| Created (`201`) | 80,000 |
| Duplicates (`200`) | 20,000 |
| Failures | 0 |
| Total duration | 59.167 s |
| Overall throughput | 1,690.1 req/s |
| Phase 1 (unique) | 80,000 requests in 52.104 s — 1,535.4 req/s |
| Phase 2 (duplicates) | 20,000 requests in 7.063 s — 2,831.8 req/s |
| Rows stored for the form | 80,000 |
| Verification | PASS |

These are actual measurements, not estimates; throughput will vary with
hardware, Docker settings, and connection-pool size.

Clean up load-test data:

```bash
docker exec submission-api-db psql -U postgres -d submission_api \
  -c "DELETE FROM submissions WHERE form_id LIKE 'loadtest-%';"
```

## Streaming pipeline (Kafka + Flink)

### How it works

1. The API stores a submission in PostgreSQL. Only when a **new** row is
   created (not a duplicate retry) it publishes one JSON event to the
   `submissions` Kafka topic, keyed by `form_id`.
2. Flink SQL reads the topic, derives event time from `created_at_ms`, assigns
   5-second watermarks, and counts events per **form per one-hour tumbling
   window**.
3. Results are upserted into `submission_hourly_counts`, keyed by
   `(window_start, form_id)`. Early firing emits intermediate counts every
   5 seconds, so an open hour is visible and keeps updating.

Event payload (no email or form data is copied to the stream):

```json
{"submission_id": 100261, "form_id": "demo-pipeline",
 "created_at": "2026-11-26T08:26:18.914Z", "created_at_ms": 1795681578914}
```

### Start the pipeline

```bash
# 1. Stack (PostgreSQL, Kafka + topic, Flink cluster, SQL Gateway)
docker compose up -d --build --wait

# 2. API (publishes to Kafka when KAFKA_BROKERS is set)
set -a; source .env; set +a
go run ./cmd/api

# 3. Submit the Flink SQL job (in another terminal)
bash scripts/submit-flink-job.sh
```

The script fills in database credentials from `.env` and submits
[`flink/sql/hourly_counts.sql`](flink/sql/hourly_counts.sql) through the SQL
Gateway. It prints the Flink job ID.

### Verify

```bash
curl -s -X POST http://localhost:8080/submissions \
  -H "Content-Type: application/json" \
  -d '{"form_id":"demo","idempotency_key":"demo-1","email":"a@example.com","data":{"x":1}}'

# Wait a few seconds for early fire + sink flush, then:
docker exec submission-api-db psql -U postgres -d submission_api -c \
  "SELECT window_start, window_end, form_id, submission_count
   FROM submission_hourly_counts ORDER BY window_start, form_id;"
```

Observed during verification (UTC):

```
    window_start     |     window_end      |    form_id    | submission_count
---------------------+---------------------+---------------+------------------
 2026-11-26 08:00:00 | 2026-11-26 09:00:00 | demo-other    |                2
 2026-11-26 08:00:00 | 2026-11-26 09:00:00 | demo-pipeline |               10
 2026-11-26 08:00:00 | 2026-11-26 09:00:00 | loadtest-...  |              300
```

The `demo-pipeline` count included one duplicate request (answered `200`) and
one submission sent while the TaskManager was down; the `loadtest` form
received 400 requests (300 unique + 100 duplicates) and was counted as 300.
This is direct evidence that duplicates are not published and that no events
were lost or double counted.

Inspect the cluster:

```bash
curl -s http://localhost:8081/jobs/overview          # job states
curl -s http://localhost:8081/jobs/<job-id>/checkpoints
```

The web UI is at http://localhost:8081.

### Checkpoints and recovery

The job runs with `EXACTLY_ONCE` checkpoints every 10 seconds, stored under
`file:///opt/flink/checkpoints` (a Docker named volume) and retained when the
job is cancelled.

A checkpoint captures the Kafka consumer offsets **together with** the window
state (partial counts and timers) and the sink state. If a task fails:

1. Flink restarts the affected tasks and restores the latest completed
   checkpoint, including the exact topic offsets.
2. Kafka replays every event after those offsets, so window state is rebuilt.
3. The JDBC sink upserts on `(window_start, form_id)`, so replayed results
   overwrite the stored row instead of adding to it.

Verified: after `docker compose restart taskmanager`, the job returned to
`RUNNING`, the checkpoint history showed a restore, and a submission sent while
the TaskManager was down was counted exactly once (9 → 10).

If the whole Flink cluster is recreated, the job must be resubmitted (session
mode does not persist job graphs). Because the source starts at the earliest
offset and the sink is an upsert, re-running the job recomputes the same counts
rather than doubling them. Keeping the job running across JobManager restarts
would need application mode or a managed Flink deployment; that is out of scope.

### Pipeline limitations

- **Publishing is best effort.** The event is sent after the database commit.
  If Kafka is unavailable, the row is stored, the failure is logged, and the
  analytics event is lost. A transactional outbox would remove this gap.
- **Early-fire results are partial.** While an hour is open, the stored count
  can lag the true count and then increase; the value is final when the window
  closes and the watermark passes it.
- **5-second watermark.** Events arriving more than 5 seconds late (relative to
  the latest event) are dropped; no allowed lateness is configured.
- **UTC stored without a zone.** `submission_hourly_counts` uses plain
  `TIMESTAMP` columns holding UTC values, because the Flink 1.19 JDBC connector
  cannot write `TIMESTAMP_LTZ`.

## Design decisions

- **Idempotency in the database.** A `UNIQUE` constraint on `idempotency_key`
  is the authoritative guard. The insert uses
  `ON CONFLICT (idempotency_key) DO NOTHING`; when it conflicts, the existing
  row is read back and returned. Concurrent requests serialize on the unique
  index, so exactly one wins regardless of how many API instances run. There is
  no application-level locking and no check-then-insert race.
- **Validation in two layers.** The API returns friendly `400`s; database
  `CHECK` constraints (non-empty values, email format, `jsonb` object) protect
  integrity even if the API is bypassed or changed.
- **Client-supplied idempotency keys.** The client generates and reuses keys,
  so the service does not need a UUID library.
- **Migrations at startup.** Embedded, idempotent SQL files are applied when
  the API starts. This keeps local setup to one command and avoids a separate
  migration tool at this scale. The files use `IF NOT EXISTS` so restarts are
  safe.
- **Errors are explicit.** Every failure path returns a status code and a JSON
  body; storage and server errors are logged server-side without exposing
  internals.
- **Deliberate timeouts and limits.** Read/write/idle timeouts, a 1 MiB body
  limit, and a bounded connection pool keep the service predictable under load.
- **No per-request logging.** Only lifecycle and error events are logged, so the
  hot path stays fast under load.
- **Load testing goes through HTTP.** The tester posts to the public API instead
  of inserting rows directly, so the measured throughput includes validation,
  idempotency handling, and database writes. The database is used only to
  verify the final row count.
- **The load tester is deterministic and constant-memory.** Unique requests are
  sent before duplicates, so duplicate responses are expected rather than
  racy; payloads are generated per request from an index, and a fixed worker
  pool keeps memory flat at 100,000 requests.
- **Pagination by offset.** Simple and sufficient for this dataset; the
  `(form_id, created_at DESC, id DESC)` index supports both the filter and the
  ordering.
- **Kafka is the boundary between serving and analytics.** Publishing is
  synchronous with a 3-second deadline so an event is in Kafka before the
  response is written. Failure is logged but does not fail the request: the
  submission is already committed, and rejecting it would leave a stored row
  that retries can no longer publish.
- **Only new submissions are published.** Duplicates are answered from the
  database and skipped, so downstream counts match the number of stored rows.
- **Minimal event payload.** The event carries no email or form data; the
  aggregation needs only form, time, and identity, and keeping personal data
  out of the stream limits its spread.
- **Messages are keyed by `form_id`.** Events for one form stay ordered within
  a Kafka partition.
- **Upserts make recovery safe.** Checkpoints give the streaming job
  at-least-once source replay; the `(window_start, form_id)` upsert turns that
  into a correct, exactly-once-looking result because replays overwrite rather
  than accumulate.
- **Early fire for live results.** Flink 1.19 does not support early firing for
  window TVFs, so the job uses the legacy group-window syntax, which emits
  partial hourly counts every 5 seconds.
- **Explicit topic creation.** A one-shot `kafka-init` container creates the
  topic with a fixed partition count instead of relying on broker
  auto-creation, which did not trigger in this image.

## Limitations and non-goals

- **No authentication or authorization.** The API is an internal service; put
  it behind an authenticated gateway before exposing it publicly.
- **No TLS.** Terminate TLS at a proxy or load balancer in a real deployment.
- **Offset pagination.** Pages can shift if rows are inserted between requests;
  keyset pagination would make them stable.
- **Best-effort event publication.** A failed Kafka publish is logged but not
  retried; a transactional outbox is the production-grade fix.
- **Session-mode Flink.** After a full cluster restart the SQL job must be
  resubmitted; application mode or a managed Flink deployment would keep it.
- **Local-scale infrastructure.** One PostgreSQL instance, one Kafka broker,
  and one Flink TaskManager — built for reproducibility, not high availability.
- **Late events.** The 5-second watermark drops events that arrive later than
  that; no allowed lateness is configured.
- **Stored personal data.** Submissions include an email address; there is no
  retention policy or deletion endpoint.

## Roadmap

1. **Load testing** ✅ — Go program sending 100,000 requests (80,000 unique +
   20,000 duplicates), reporting measured row counts, throughput, and errors.
2. **Streaming aggregation** ✅ — accepted submissions are published to Kafka;
   Flink SQL computes per-form hourly counts into PostgreSQL.
3. **Recovery hardening** — checkpoints and an idempotent (upsert) sink are in
   place and a TaskManager restart was verified. Remaining: a formal
   end-to-end failure test (full cluster restart, savepoint restore), a
   transactional outbox for publication, and late-event handling.
