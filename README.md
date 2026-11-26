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

## Installation and setup

This section walks through a fresh clone to a running API, a streaming pipeline,
and verified hourly counts. Commands are written for Bash (Git Bash on Windows,
or a Unix shell); PowerShell equivalents are given where they differ. In
Windows PowerShell, `curl` is an alias for `Invoke-WebRequest` — use `curl.exe`
or `Invoke-RestMethod` instead.

### 1. Prerequisites

| Requirement | Notes | Check |
|-------------|-------|-------|
| Go | 1.26 or newer (`go.mod` declares 1.26.0) | `go version` |
| Docker | Docker Desktop (Windows/macOS) or Docker Engine, with Compose v2 or newer | `docker --version`, `docker compose version` |
| Git | Required to clone the repository | `git --version` |
| Bash | Git Bash (installed with Git for Windows) or any Unix Bash — needed only for the Flink job script | `bash --version` |

- On Windows, Docker Desktop must be running with the WSL2 backend.
- No local PostgreSQL, Kafka, or Flink installation is required; everything runs
  in containers.
- These host ports must be free: **5433** (PostgreSQL), **9092** (Kafka),
  **8080** (API), **8081** (Flink UI), **8083** (SQL Gateway).
- The first run needs internet access to pull images and download the pinned
  Flink connector JARs.
- If `go version` is not recognised on Windows, add `C:\Program Files\Go\bin`
  to `PATH` and reopen the terminal.
- On Windows, PowerShell can launch Bash scripts because Git installs
  `bash.exe`; verify with `Get-Command bash`.

### 2. Clone the repository

```bash
git clone https://github.com/adx2001/submission-api.git
cd submission-api
```

All commands below assume the repository root as the working directory.

### 3. Environment configuration

Create the local environment file from the template:

Bash:

```bash
cp .env.example .env
```

PowerShell:

```powershell
Copy-Item .env.example .env
```

`.env` is git-ignored and must never be committed. `.env.example` contains only
local-development defaults.

| Variable | Default | Used by | Purpose |
|----------|---------|---------|---------|
| `POSTGRES_USER` | `postgres` | Compose, Flink script | Database user created in the container |
| `POSTGRES_PASSWORD` | `postgres` | Compose, Flink script | Database password (local development only) |
| `POSTGRES_DB` | `submission_api` | Compose, Flink script | Application database name |
| `POSTGRES_PORT` | `5433` | Compose | Host port mapped to PostgreSQL's 5432 |
| `DATABASE_URL` | `postgres://postgres:postgres@localhost:5433/submission_api?sslmode=disable` | API, load tester | Application database connection |
| `HTTP_ADDR` | `:8080` | API | Listen address |
| `DB_MAX_CONNS` | `10` | API | Maximum pool connections |
| `KAFKA_BROKERS` | `localhost:9092` | API | Brokers for event publishing; empty disables publishing |
| `KAFKA_TOPIC` | `submissions` | API | Topic for submission-created events |
| `TEST_DATABASE_URL` | `.../submission_api_test?sslmode=disable` | Integration tests | Separate database, created by the Postgres init script |

Important:

- Docker Compose reads `.env` automatically for `${...}` substitution.
- The Go API does **not** read `.env`; export the variables into the shell that
  starts it.
- `POSTGRES_PORT` changes only the host port mapping. `DATABASE_URL` and
  `TEST_DATABASE_URL` must point at the same port (5433 by default).
- Integration tests truncate `TEST_DATABASE_URL`. Keep it on the dedicated
  `submission_api_test` database.

Load the variables into the current shell.

Bash / Git Bash:

```bash
set -a
source .env
set +a
```

PowerShell:

```powershell
Get-Content .env | ForEach-Object {
  if ($_ -match '^\s*([^#][^=]*)=(.*)$') {
    Set-Item "Env:$($matches[1].Trim())" $matches[2].Trim()
  }
}
```

`scripts/submit-flink-job.sh` loads `.env` itself; the API, tests, and load
tester need the variables exported as above.

### 4. Start the Docker infrastructure

```bash
docker compose up -d --build --wait
```

This starts PostgreSQL, Kafka, a one-shot Kafka topic initialiser, the Flink
JobManager and TaskManager, and the SQL Gateway.

The first run builds the Flink image `submission-api-flink:1.19.1`, which pulls
the Flink base image and downloads the Kafka/JDBC connectors; this can take
several minutes. Later runs use the cache.

Expected state (`docker compose ps -a`):

- `db` and `kafka` — `Up ... (healthy)`;
- `kafka-init` — `Exited (0)`; it creates the `submissions` topic once and stops;
- `jobmanager`, `taskmanager`, `sql-gateway` — `Up`.

| Service | Host address | Purpose |
|---------|--------------|---------|
| PostgreSQL | `localhost:5433` | Application data and hourly counts |
| Kafka | `localhost:9092` | Submission event stream |
| API | `http://localhost:8080` | HTTP API (started separately in section 5) |
| Flink UI | `http://localhost:8081` | Cluster and job dashboard |
| SQL Gateway | `http://localhost:8083` | Accepts SQL submitted by the job script |

> **Port note:** PostgreSQL is published on host port **5433**
> (`POSTGRES_PORT`) because a locally installed PostgreSQL commonly occupies
> 5432. Both URLs in `.env` use 5433.

### 5. Start the Go API

From the repository root, with the environment loaded (section 3):

```bash
go run ./cmd/api
```

Or build a binary first.

Windows — build the executable:

```bash
go build -o bin/api.exe ./cmd/api
```

Then run it from PowerShell:

```powershell
.\bin\api.exe
```

or from Git Bash:

```bash
./bin/api.exe
```

macOS / Linux:

```bash
go build -o bin/api ./cmd/api
./bin/api
```

The API applies its embedded migrations at startup, creating `submissions` and
`submission_hourly_counts`. **Start the API at least once before submitting the
Flink job**: the job writes to `submission_hourly_counts`, which is created by
these migrations.

Expected startup log lines (JSON):

```json
{"level":"INFO","msg":"kafka publishing enabled","brokers":["localhost:9092"],"topic":"submissions"}
{"level":"INFO","msg":"http server listening","addr":":8080"}
```

Leave the API running and use a second terminal for the remaining steps.

### 6. Submit the Flink streaming job

In a second terminal (the script loads `.env` itself):

```bash
bash scripts/submit-flink-job.sh
```

The same command works from PowerShell when Git's `bash.exe` is on `PATH`:

```powershell
bash scripts/submit-flink-job.sh
```

The script reads `.env`, substitutes the database credentials into
[`flink/sql/hourly_counts.sql`](flink/sql/hourly_counts.sql) so no secrets are
stored in the SQL, and submits the job through the SQL Gateway on port 8083.

Expected output ends with the job ID:

```text
Job ID: 6144342eadd9b59ed43ac61e4386972e
```

Keep this ID for the checkpoint check in section 11. The job runs in the Flink
cluster; closing the terminal does not stop it.

Do not run the script twice against the same cluster — it submits a second job
with the same Kafka consumer group. See [Troubleshooting](#12-troubleshooting).

### 7. Verify each service and the API health endpoint

| Check | Command | Expected |
|-------|---------|----------|
| API health | `curl -s http://localhost:8080/healthz` | `{"status":"ok"}` |
| PostgreSQL | `docker compose ps db` | `Up ... (healthy)` |
| Database accepts connections | `docker compose exec -T db pg_isready -U postgres -d submission_api` | `/run/postgresql:5432 - accepting connections` |
| Kafka | `docker compose ps kafka` | `Up ... (healthy)` |
| Topic exists | `docker compose exec -T kafka sh -c '/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --list'` | includes `submissions` |
| Topic initialiser | `docker compose ps -a kafka-init` | `Exited (0)` |
| Flink cluster | `curl -s http://localhost:8081/overview` | JSON with `"taskmanagers":1` and `"slots-total":4` |
| SQL Gateway | `curl -s http://localhost:8083/v1/info` | `{"productName":"Apache Flink","version":"1.19.1"}` |
| Flink job | `curl -s http://localhost:8081/jobs/overview` | `hourly-submission-counts` in state `RUNNING` |
| Flink UI | open `http://localhost:8081` | Dashboard |

In PowerShell, use `curl.exe` for the curl commands, or
`Invoke-RestMethod http://localhost:8080/healthz`.

Commands in this table that spell out `postgres` / `submission_api` assume the
default `.env` values; substitute your own if you changed them.

> **Git Bash path note:** a container path passed directly to
> `docker compose exec` can be rewritten into a Windows path. The commands above
> wrap container paths in `sh -c '...'`, which avoids the problem. Prefixing a
> command with `MSYS_NO_PATHCONV=1` has the same effect.

### 8. API usage examples

Create a submission (Bash):

```bash
curl -s -X POST http://localhost:8080/submissions \
  -H "Content-Type: application/json" \
  -d '{"form_id":"contact","idempotency_key":"demo-1","email":"ada@example.com","data":{"name":"Ada"}}'
```

Response (`HTTP 201`):

```json
{
  "id": 1,
  "form_id": "contact",
  "idempotency_key": "demo-1",
  "email": "ada@example.com",
  "data": {"name": "Ada"},
  "created_at": "2026-11-26T13:34:03.520312+05:30",
  "created": true
}
```

Send the same request again: the key already exists, so the API returns
`HTTP 200`, `"created": false`, and the originally stored row (same `id`). No
duplicate row is written and no Kafka event is published.

List submissions for a form (default page size 10):

```bash
curl -s "http://localhost:8080/forms/contact/submissions?page=1&page_size=10"
```

```json
{"submissions":[...],"page":1,"page_size":10,"total":1}
```

PowerShell equivalents:

```powershell
$body = @{
  form_id = "contact"
  idempotency_key = "demo-1"
  email = "ada@example.com"
  data = @{ name = "Ada" }
} | ConvertTo-Json

# Create (201); run the same command again for the duplicate case (200)
Invoke-RestMethod -Method Post -Uri http://localhost:8080/submissions `
  -ContentType "application/json" -Body $body

# Paginated retrieval
Invoke-RestMethod "http://localhost:8080/forms/contact/submissions?page=1&page_size=10"
```

Notes:

- `idempotency_key` is globally unique: reuse it for retries, use a new key for
  a new submission.
- `data` must be a JSON object; arrays and scalars are rejected with `400`.
- Missing fields or an invalid email return `400` with
  `{"error":"...","field":"..."}`.

### 9. Running tests

Ensure PostgreSQL is running and load the environment first.

Bash:

```bash
set -a
source .env
set +a
go test ./...
```

PowerShell (after loading the variables as in section 3):

```powershell
go test ./...
```

Expected:

```text
ok  	submission-api/internal/httpapi
ok  	submission-api/internal/submission
```

- Integration tests run only when `TEST_DATABASE_URL` is set; otherwise they are
  skipped.
- The integration tests truncate the test database between tests. Never point
  `TEST_DATABASE_URL` at development data.
- Validation-only unit tests run without a database:
  `go test ./internal/submission`.

### 10. Running the load test

Prerequisites: the API is running and `DATABASE_URL` is exported (the tool
connects to PostgreSQL to verify the stored row count). Kafka is optional; when
`KAFKA_BROKERS` is set, the API also publishes one event per new submission,
which lowers throughput.

```bash
go run ./cmd/loadtest
```

Defaults: 80,000 unique submissions followed by 20,000 duplicate requests
(100,000 total), with 50 concurrent workers. A quick smoke run:

```bash
go run ./cmd/loadtest -unique 200 -duplicates 50 -concurrency 20
```

| Flag | Default | Meaning |
|------|---------|---------|
| `-url` | `http://localhost:8080` | API base URL |
| `-form` | `loadtest-<run id>` | `form_id` used for the run |
| `-unique` | `80000` | Unique submissions to create |
| `-duplicates` | `20000` | Requests that reuse existing keys |
| `-concurrency` | `50` | Concurrent workers (`LOADTEST_CONCURRENCY` also sets the default) |
| `-timeout` | `30s` | Per-request timeout |
| `-database-url` | `DATABASE_URL` | Database used for verification |

Expected output format (values below are from a measured run; throughput varies
by machine and whether Kafka publishing is enabled):

```text
Load test configuration
  target:          http://localhost:8080
  form_id:         loadtest-dn4zl3ypu72s
  concurrency:     50
  unique requests: 80000
  duplicate reqs:  20000
  total requests:  100000

Phase 1 - unique submissions
  attempted:        80000
  created (201):    80000
  duplicates (200): 0
  failures:         0
  duration:         52.104s
  throughput:       1535.4 req/s

Phase 2 - duplicate submissions
  attempted:        20000
  created (201):    0
  duplicates (200): 20000
  failures:         0
  duration:         7.063s
  throughput:       2831.8 req/s

Overall
  attempted:        100000
  created (201):    80000
  duplicates (200): 20000
  failures:         0
  duration:         59.167s
  throughput:       1690.1 req/s

Verification
  [PASS] all requests completed (100000/100000)
  [PASS] no request failures (0 failures)
  [PASS] unique submissions created (80000/80000)
  [PASS] duplicates recognised (20000/20000)
  [PASS] database holds one row per unique submission (80000 stored, 80000 expected)

Result: PASS - stored rows for form "loadtest-dn4zl3ypu72s": 80000
```

The process exits non-zero if any verification check fails. By default each run
uses a unique `form_id`, so repeated runs accumulate rows; verification is
scoped to that run's form. The measured baseline is in the
[Load testing](#load-testing) reference section.

Load-test data can be removed afterwards. This is **destructive**; preview the
row count first:

```bash
# With the environment loaded
docker compose exec -T db psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
  -c "SELECT count(*) FROM submissions WHERE form_id LIKE 'loadtest-%';"

docker compose exec -T db psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
  -c "DELETE FROM submissions WHERE form_id LIKE 'loadtest-%';"
```

This deletes raw rows only; aggregated rows in `submission_hourly_counts` remain.

### 11. Viewing the Flink UI and hourly aggregation results

- **Flink UI:** open `http://localhost:8081`. The job appears as
  `hourly-submission-counts`; its Checkpoints tab shows the checkpoint history
  (the job checkpoints every 10 seconds).
- **Job status:** `curl -s http://localhost:8081/jobs/overview`.
- **Checkpoints:** `curl -s http://localhost:8081/jobs/<job-id>/checkpoints`
  (use the ID printed by the submit script).

Aggregated counts are stored in `submission_hourly_counts`, one row per form per
hour. With the environment loaded (Bash):

```bash
docker compose exec -T db psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c \
  "SELECT window_start, window_end, form_id, submission_count
   FROM submission_hourly_counts
   ORDER BY window_start, form_id;"
```

PowerShell (after loading the variables as in section 3):

```powershell
docker compose exec -T db psql -U $env:POSTGRES_USER -d $env:POSTGRES_DB -c "SELECT window_start, window_end, form_id, submission_count FROM submission_hourly_counts ORDER BY window_start, form_id;"
```

Example after sending submissions:

```text
    window_start     |     window_end      |    form_id    | submission_count
---------------------+---------------------+---------------+------------------
 2026-11-26 08:00:00 | 2026-11-26 09:00:00 | demo-other    |                2
 2026-11-26 08:00:00 | 2026-11-26 09:00:00 | demo-pipeline |               10
```

Details:

- Window boundaries are UTC and stored as `TIMESTAMP` without time zone.
- Early firing updates an open hour every 5 seconds, and the JDBC sink flushes
  every 2 seconds — allow about 10 seconds after a request.
- Only newly created submissions are counted; duplicate requests return `200`
  and do not increment the count.
- The final value for an hour is written when the window closes.

### 12. Troubleshooting

#### Docker is not running

Symptom: `failed to connect to the docker API at npipe:////./pipe/dockerDesktopLinuxEngine`.
Start Docker Desktop and wait until the engine is ready; confirm with
`docker info`.

#### Port already in use

Check the listener: on Windows `netstat -ano | findstr :8080`; on macOS/Linux
`lsof -i :8080`.

- **5433 (PostgreSQL):** change `POSTGRES_PORT` in `.env` and update both
  connection URLs to the same port.
- **8080 (API):** change `HTTP_ADDR` in `.env`, for example `HTTP_ADDR=:8090`.
- **8081 (Flink UI), 8083 (SQL Gateway), 9092 (Kafka):** these mappings are
  fixed in `docker-compose.yml`. Stop the conflicting process or edit the port
  mapping; for Kafka also update `KAFKA_ADVERTISED_LISTENERS` and
  `KAFKA_BROKERS` so the broker advertises the same address.

#### API cannot connect to the database

- `connection refused` / `failed to connect`: wait for `docker compose ps db`
  to show `(healthy)`.
- `password authentication failed`: the credentials in `POSTGRES_*` and inside
  `DATABASE_URL` do not match.
- Check the port: the container is published on **5433**. A locally installed
  PostgreSQL usually listens on 5432 and will reject these credentials.
- Make sure the variables are exported in the terminal that runs the API
  (`echo $DATABASE_URL` in Bash, `$env:DATABASE_URL` in PowerShell). The API
  does not read `.env`.
- `relation "submissions" does not exist`: the API has not run yet; start it so
  the migrations execute.

#### Kafka is not ready

- Wait for `docker compose ps kafka` to show `(healthy)`.
- Confirm the topic initialiser: `docker compose ps -a kafka-init` should show
  `Exited (0)`.
- Re-run the topic list command from section 7.
- An API log line `publish submission event ... UNKNOWN_TOPIC_OR_PARTITION`
  means the topic did not exist when the event was produced. The submission is
  still stored, but that event is not retried.
- The API runs on the host and must use `localhost:9092`; containers use the
  internal address `kafka:29092`. Do not put the internal address in
  `KAFKA_BROKERS` on the host.

#### Flink job submission fails

- Wait until both endpoints respond, then retry:
  `curl -s http://localhost:8081/overview` and
  `curl -s http://localhost:8083/v1/info`.
- Inspect logs: `docker compose logs sql-gateway --tail 100` and
  `docker compose logs jobmanager --tail 100`.
- `Missing .env`: create `.env` (section 3) and run the script from the
  repository root.
- Sink errors about a missing `submission_hourly_counts` table: start the API
  once so migrations create it, then resubmit.
- After changing the Flink image, rebuild and restart:
  `docker compose build jobmanager taskmanager sql-gateway`, then
  `docker compose up -d jobmanager taskmanager sql-gateway`.
- If the job is `FAILED`, open the Flink UI, select the job, and read the
  exception; `docker compose logs taskmanager --tail 100` shows task-side errors.
- The script was run twice: two jobs are consuming the same Kafka group. Cancel
  the extra job in the UI, or run
  `curl -X PATCH "http://localhost:8081/jobs/<job-id>?mode=cancel"`.

#### `go` or `bash` not found

- Windows: add `C:\Program Files\Go\bin` to `PATH`, then open a new terminal.
- Bash: install Git for Windows; PowerShell can then run
  `bash scripts/submit-flink-job.sh`.

### 13. Stopping services

Stop the API with `Ctrl+C` in its terminal.

```bash
# Stop containers but keep all data (restart with: docker compose start)
docker compose stop

# Remove containers and the network; named volumes and their data are kept
docker compose down
```

> **Destructive command.** The following deletes the named volumes — the
> PostgreSQL database (submissions and aggregated counts), Kafka topics and
> events, and Flink checkpoints — and cannot be undone.
>
> ```bash
> docker compose down -v
> ```

- The Flink job runs in session mode and is not persisted. After stopping or
  recreating the Flink cluster, submit it again with
  `bash scripts/submit-flink-job.sh`.
- To cancel only the job while keeping the cluster running, use the Flink UI or
  `curl -X PATCH "http://localhost:8081/jobs/<job-id>?mode=cancel"`.
- Stopping Docker Desktop also stops the containers; named volumes remain until
  they are removed.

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
# Terminal 1: start the API (see Installation and setup)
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

For the complete from-scratch walkthrough, see
[Installation and setup](#installation-and-setup). The short version:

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
