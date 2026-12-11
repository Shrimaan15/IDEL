# ADR-002: Idempotency keys, payload hashing, and leases

- Status: Accepted

## Context

Clients retry after timeouts, including when a write may have committed but its response was lost. Concurrent duplicates must not create another journal entry or posting batch.

## Decision

Scope each key to the caller and operation. Compare a SHA-256 fingerprint of canonical request content; for HTTP posting requests this includes method, normalized path, relevant headers, and canonical JSON. A committed `in_progress` lease is claimed atomically, then completed with a response snapshot in the same transaction as the journal mutation. Completed requests replay; key/payload mismatches and active leases conflict. Expired leases can be taken over conditionally.

## Consequences and limits

- Deterministic client failures are terminal; transient infrastructure failures leave the lease to expire. Operators should not delete or rewrite idempotency history to force a retry.
- Keys are caller-scoped, bounded in length, and distinct scopes are used for posting and reversal.
- Reversal idempotency prevents duplicate retries, while a unique `reversal_of` link independently prevents two different keys from reversing the same entry.
- Lease duration and retry budgets are fixed defaults today; clients should honor `Retry-After` and use the same key for the same operation.
