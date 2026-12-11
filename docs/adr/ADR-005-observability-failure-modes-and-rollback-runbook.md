# ADR-005: Observability, failure modes, and rollback runbook

- Status: Accepted

## Context

An accounting service must make request failures, retries, invariant failures, and rollout decisions diagnosable without exposing sensitive request data or creating unbounded metric cardinality.

## Decision

Use structured `slog` logs with a request ID, JSON error envelopes, Prometheus HTTP/posting latency histograms and outcome counters, and `/healthz`, `/readyz`, and `/metrics`. Keep metric labels to method, route template, status, and bounded outcome/result enums. On a rollout regression, call `POST /v1/rollout/evaluate` with `action: rollback` and a reason, or use `replayctl rollback`; verify the resulting state and audit the ledger.

## Failure handling and operational limits

- Database writes fail closed. Readiness reports PostgreSQL failure; transient posting failures are explicit and retryable only under the idempotency policy.
- Invariant failures require stopping promotion, preserving evidence, and investigating immutable postings versus the balance projection before resuming writes.
- `X-Client-ID` is an identity assertion, not authentication. Expose the service only behind an authenticated/authorized gateway and restrict rollout endpoints to operators.
- Alert on readiness failures, request/posting latency, idempotency conflicts, shadow mismatches, and invariant-check failures. Never label metrics with client IDs, keys, journal IDs, or raw paths.
- Backups, restore drills, credential rotation, retention, alert thresholds, and deployment-specific traffic controls remain operator responsibilities.
