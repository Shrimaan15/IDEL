# ADR-003: Concurrency control and deadlock prevention

- Status: Accepted

## Context

Concurrent transfers can touch overlapping accounts. A lost balance update or a retry loop that hides serialization failures is unacceptable.

## Decision

Legacy batch posting runs at PostgreSQL `READ COMMITTED` and locks every involved account row in ascending UUID order before reading current account totals or writing. Canonical journal posting locks all involved account rows, then all `account_balances` rows, in ascending UUID order before checking status/currency and inserting append-only rows. Both write paths keep ledger changes and idempotency completion in the same transaction. Confirmed deadlock/serialization aborts use bounded retries; a rolled-back transient failure releases its matching idempotency lease for prompt retry.

## Consequences and limits

- The legacy path uses ordered account locks as its serialization mechanism. A hot-account integration test exercises distinct concurrent keys; `READ COMMITTED` avoids serializable predicate-conflict retries after those locks have serialized the writes.
- Lock and statement timeouts are bounded; timeout and retry exhaustion are surfaced as service errors rather than success-shaped responses.
- Every new write path must follow the same lock order and transaction boundary.
- Transactions should remain short; never perform network calls or candidate calculations while holding ledger locks.
- PostgreSQL remains the serialization authority; in-memory locks are not a correctness mechanism.
