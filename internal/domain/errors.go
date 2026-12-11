package domain

import "errors"

var (
	ErrInvalidRequest         = errors.New("invalid request")
	ErrInvalidAmount          = errors.New("amount must be positive")
	ErrInvalidCurrency        = errors.New("invalid currency")
	ErrUnbalancedEntry        = errors.New("journal entry is not balanced")
	ErrUnbalancedBatch        = ErrUnbalancedEntry
	ErrCurrencyMismatch       = errors.New("currency mismatch")
	ErrMoneyOverflow          = errors.New("money arithmetic overflows int64")
	ErrAccountNotFound        = errors.New("account not found")
	ErrAccountUnavailable     = ErrAccountNotFound
	ErrAccountInactive        = errors.New("account is not active")
	ErrDuplicateAccountCode   = errors.New("account code already exists")
	ErrJournalEntryNotFound   = errors.New("journal entry not found")
	ErrJournalAlreadyReversed = errors.New("journal entry has already been reversed")
	ErrIdempotencyConflict    = errors.New("idempotency key was used with a different request")
	ErrIdempotencyInFlight    = errors.New("request with this idempotency key is in progress")
	ErrIdempotencyInProgress  = ErrIdempotencyInFlight
	ErrDuplicateExternalRef   = errors.New("external reference already exists")
	ErrRolloutGateFailed      = errors.New("rollout promotion gate failed")
	ErrRolloutConflict        = errors.New("rollout state conflict")
	ErrBalanceOverflow        = errors.New("account balance would exceed int64 minor-unit range")
	ErrInvariantViolation     = errors.New("ledger invariant violation")
	ErrLockTimeout            = errors.New("database lock timeout")
)
