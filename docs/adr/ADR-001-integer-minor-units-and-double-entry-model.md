# ADR-001: Integer minor units and double-entry model

- Status: Accepted

## Context

Binary floating point cannot represent many decimal fractions exactly. Ledger postings must be auditable, currency-specific, and balanced even when calculations or concurrent requests fail.

## Decision

Represent money as signed `int64` minor units plus a validated ISO-4217 currency. A journal contains at least two positive debit/credit legs in one currency, and its debit and credit totals must match. PostgreSQL rechecks journal balance and currency at deferred-constraint time. Postings and journal history are append-only; `account_balances` is a same-transaction, rebuildable projection.

## Consequences and limits

- Fee rounding and currency exponent presentation are explicit application concerns; floating-point money is prohibited.
- Aggregate audit totals use exact numeric/decimal strings because ledger-wide totals can exceed `int64`.
- A database trigger is a final guard, not a substitute for application validation or least-privilege database roles.
- FX requires a separate multi-currency clearing model; one journal cannot mix currencies in this implementation.
