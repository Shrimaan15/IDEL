# Idempotent Double-Entry Ledger & Safe Rollout Engine

A Go and PostgreSQL reference service for auditable money movement and low-risk calculation rollouts. It demonstrates exact minor-unit accounting, atomic idempotent writes, concurrent posting control, and shadow/canary promotion gates.

> **Portfolio/reference project, not a production-ready payment processor.** `X-Client-ID` is an identity assertion, not authentication. Protect the API and rollout controls behind authenticated, authorized infrastructure before exposing it to untrusted callers.

## Architecture

```mermaid
flowchart LR
    Client[Client / replayctl] --> API[HTTP API]
    API --> Validate[Validate currency and balanced postings]
    Validate --> Idem[Idempotency hash, claim, response snapshot]
    Idem --> Tx[PostgreSQL transaction]
    Tx --> Journal[Append-only journal and ledger postings]
    Tx --> Projection[Account balance projection]
    API --> Shadow[Bounded async shadow worker]
    Shadow --> V1[v1 authoritative calculator]
    Shadow --> V2[v2 candidate calculator]
    V1 --> Diff[Deterministic output and invariant diff]
    V2 --> Diff
    Diff --> Evidence[(Persisted rollout evidence)]
    Ops[replayctl / operator] --> Gate[Sample, mismatch, error, latency, audit gate]
    Evidence --> Gate
    Gate --> State[Shadow → canary → promoted / rollback]
    API --> Metrics[Prometheus metrics and structured logs]
```

### Package map

- `internal/domain`: exact money, account/journal models, validation, and typed errors.
- `internal/ledger`: service boundary for account, posting, reversal, and audit operations.
- `internal/idempotency`: canonical JSON/HTTP request hashing and claim-state decisions.
- `internal/storage/postgres`: PostgreSQL repositories, connection pool, and migrations `001`–`005`.
- `internal/rollout`: deterministic posting and fee/split calculators, diffing, sampling, and promotion gates.
- `internal/api` and `internal/telemetry`: HTTP handlers, request IDs, structured errors, and Prometheus instrumentation.
- `cmd/ledgerd`, `cmd/migrate`, `cmd/replayctl`: server, schema migration runner, replay/rollout/load CLI.

## Invariants and failure boundaries

### Ledger correctness

- Monetary values are signed `int64` minor units plus a recognized uppercase ISO-4217 code. New postings must have positive amounts, valid directions, one currency per journal, at least two legs, and exact debit/credit equality. Arithmetic and posting totals detect overflow.
- PostgreSQL independently enforces posting/account/journal currency agreement, positive amounts, append-only postings, and a deferred commit-time journal balance check using `NUMERIC` sums. The same transaction updates the account balance projection; account-type normal balances are checked against raw debit/credit totals.
- Writers acquire account locks in UUID order; canonical journal writes then lock balance rows in UUID order. Reversals append a new compensating journal and retain the original postings. The audit endpoint recomputes journal totals, projections, and global currency totals from postings.

### Idempotency

- The API fingerprints method, normalized path, selected headers, and canonical JSON with SHA-256. Key scope separates posting from reversal operations.
- A committed claim is leased while work runs. A matching completed request replays the stored status, headers, and body; a payload mismatch is rejected. Confirmed rolled-back transient failures release their lease for prompt retry; an ambiguous commit is not treated as safe to repeat.
- The legacy posting endpoint uses an ordered account-row lock at `READ COMMITTED`; canonical posting locks accounts and projections in order. Deadlocks/serialization failures are bounded and surfaced, not reported as success.

### Shadow and promotion

- Shadow requests commit only the primary result. Candidate calculations run asynchronously with a bounded queue and timeout; they cannot write to the live ledger. Deterministic diffs and candidate latency/errors are persisted.
- Candidate assignment and shadow sampling are stable for a request key. Promotion requires minimum evidence, mismatch/error/latency thresholds, and a passing ledger audit. Canary and promotion changes are append-only state transitions; rollback restores the recorded baseline.

## Run locally

Requirements: Go 1.23+ and Docker Compose v2 (`docker-compose` or `docker compose`).

```sh
docker-compose up -d --wait
make migrate-up
make test
make test-race
make vet
make test-integration
DATABASE_URL='postgres://ledger:ledger@localhost:5432/ledger?sslmode=disable' make run
```

The Compose service uses PostgreSQL 16 and local-only credentials. If host port `5432` is already occupied, choose another port:

```sh
POSTGRES_PORT=55434 make db-up
POSTGRES_PORT=55434 DATABASE_URL='postgres://ledger:ledger@localhost:55434/ledger?sslmode=disable' make migrate-up
POSTGRES_PORT=55434 DATABASE_URL='postgres://ledger:ledger@localhost:55434/ledger?sslmode=disable' make test-integration
```

Stop the service with `make db-down`. The API listens on `:8080` by default; `HTTP_ADDR` and `LOG_LEVEL` can be overridden. Run the server with the same `DATABASE_URL` used for migrations.

## HTTP API

Account-scoped calls require `X-Client-ID`. Mutating posting and reversal requests require `Idempotency-Key`. Errors have the shape `{"error":{"code":"...","message":"...","request_id":"..."}}`; the request ID is echoed in `X-Request-ID`.

| Route | Purpose |
|---|---|
| `POST /v1/accounts`, `GET /v1/accounts/{accountID}` | Create and retrieve accounts |
| `GET /v1/accounts/{accountID}/balance` | Read debit/credit totals and projected normal balance |
| `POST /v1/journal-entries` | Canonical journal posting with explicit currency per leg |
| `GET /v1/journal-entries/{entryID}` | Read journal and immutable postings |
| `POST /v1/journal-entries/{entryID}/reverse` | Append a compensating journal |
| `POST /v1/postings` | Compatibility posting endpoint used by the load harness |
| `POST /v1/audit/verify` | Reconcile journals, projections, and currency totals |
| `GET /v1/rollout/status`, `POST /v1/rollout/evaluate` | Inspect and gate rollout transitions |
| `POST /v1/shadow/replay` | Compare paths without a live ledger write |
| `GET /healthz`, `GET /readyz`, `GET /metrics` | Process health, database readiness, Prometheus text metrics |

Metrics include `ledger_http_requests_total`, `ledger_http_request_duration_seconds`, `ledger_posting_latency_seconds`, `ledger_idempotency_outcomes_total`, `ledger_shadow_diffs_total`, and `ledger_invariant_check_failures_total`. Route labels are templates to avoid ID/raw-path cardinality.

## Replay a regression

Generate a deterministic stream with retry duplicates and edge-case amounts, then compare clean v1/v2 output:

```sh
go run ./cmd/replayctl generate --file /tmp/payments.jsonl --events 200 --seed 1 --retry-every 17
go run ./cmd/replayctl settlement-replay --file /tmp/payments.jsonl --candidate v2
```

Reproduce the injected rounding defect. The command prints per-event diffs and a failed gate, then exits nonzero:

```sh
go run ./cmd/replayctl settlement-replay \
  --file /tmp/payments.jsonl --candidate v2-bug-rounding --max-mismatch-rate 0
```

Other regression fixtures are `v2-bug-off-by-one`, `v2-bug-currency`, and `v2-bug-account-mapping`. To persist evidence and include a live ledger audit, add `--database-url "$DATABASE_URL"`.

For the API rollout path, configure `postings` shadow sampling, submit normal posting requests until the evidence threshold is met, and then gate each transition:

```sh
go run ./cmd/replayctl shadow --rollout postings --primary v1 --candidate v2 --sample-rate 1
# Submit normal POST /v1/postings traffic and inspect GET /v1/rollout/status.
go run ./cmd/replayctl canary --rollout postings --from v1 --candidate v2 \
  --traffic-percent 1 --min-samples 100 --max-mismatch-rate 0
go run ./cmd/replayctl promote --rollout postings --candidate v2 \
  --min-samples 100 --max-mismatch-rate 0
go run ./cmd/replayctl rollback --rollout postings --reason operator_requested
```

The registered API paths are `v1` and grouped-posting `v2`; fee/split variants are replay-only.

## Load and verification

The CLI load harness reports throughput and p50/p95/p99 latency, checks balance deltas, and—when a database URL is supplied—verifies exact journal, posting, and completed-idempotency row counts. `chaos` simulates a lost response and retries the same idempotency key; it does not kill PostgreSQL or inject server-side failures.

```sh
DEBIT_ACCOUNT_ID=<uuid> CREDIT_ACCOUNT_ID=<uuid> DATABASE_URL="$DATABASE_URL" \
  REQUESTS=100000 WORKERS=32 bash ./scripts/load-chaos.sh load
DEBIT_ACCOUNT_ID=<uuid> CREDIT_ACCOUNT_ID=<uuid> DATABASE_URL="$DATABASE_URL" \
  REQUESTS=1000 WORKERS=16 CANCEL_EVERY=2 bash ./scripts/load-chaos.sh chaos
```

### Measured smoke run

On 2026-12-12, the live API ran against the repository's PostgreSQL 16 Compose image: Apple Silicon arm64 host, Colima limited to 2 CPUs/4 GiB, Docker Engine 29.5.2, Go 1.27.5. A 200-request workload used 4 workers, one hot debit/credit account pair, and 20 simulated lost responses:

| Result | Measurement |
|---|---:|
| Successful unique postings | 200 / 200 |
| Simulated response losses / cached replays | 20 / 20 |
| Failures / balance drift / duplicate check | 0 / 0 / passed |
| Throughput | 201.2 transactions/s |
| p50 / p95 / p99 latency | 16.1 / 43.0 / 48.5 ms |
| Final ledger audit | balanced, 0 discrepancies |

This is a reproducible smoke measurement, **not** a production capacity claim or a 100k-request result. It includes a small local VM, a hot account pair, and retry overhead. An earlier run exposed repeated PostgreSQL `40001` retries under serializable hot-account writes and a 30-second lease wait; switching that compatibility path to `READ COMMITTED` under deterministic row locks and releasing only confirmed-rolled-back leases removed that stall. Re-run the harness on target hardware before making capacity decisions.

## Tests and operational boundaries

```sh
go test ./...
go test -race ./...
go vet ./...
DATABASE_URL="$DATABASE_URL" go test -tags=integration -race ./tests/integration/...
```

Architecture decisions and the rollback runbook are in [`docs/adr/`](docs/adr/). Before production use, add authenticated caller identity and operator authorization, database role separation, secrets management, backup/restore drills, retention policy, and a tested operational rollback process.
