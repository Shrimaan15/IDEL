# ADR-004: Shadow replay and canary promotion gates

- Status: Accepted

## Context

Candidate posting or fee calculations need evidence against the authoritative path before traffic is shifted, without allowing candidate code to mutate live balances.

## Decision

Run candidate calculations as pure transformations in bounded shadow tasks, sample deterministically, compare outputs, and persist immutable diff evidence. Promotion checks a minimum sample count, mismatch/error rates, p99 latency, and a live ledger invariant audit. Canary assignment is stable per request key; rollout transitions are append-only. Rollback restores the baseline captured by the canary transition.

## Consequences and limits

- Shadow capacity is bounded; overload is logged and counted rather than delaying authoritative posting.
- The HTTP posting registry currently routes `v1` and grouped-posting `v2`; fee/split bug variants are replay-only regression fixtures.
- A candidate must be registered before routing can select it. Promotion gates are necessary but do not replace staged deployment, operator review, or a rollback drill.
- A failed ledger audit blocks promotion; shadow diffs never repair or mutate the ledger.
