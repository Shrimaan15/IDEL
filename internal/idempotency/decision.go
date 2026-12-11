package idempotency

import (
	"fmt"

	"github.com/Shrimaan15/IDEL/internal/domain"
)

type ClaimAction uint8

const (
	ClaimReplay ClaimAction = iota + 1
	ClaimRecover
)

func EvaluateClaim(storedHash, incomingHash string, state domain.IdempotencyState, leaseActive bool) (ClaimAction, error) {
	if storedHash != incomingHash {
		return 0, domain.ErrIdempotencyConflict
	}
	switch state {
	case domain.IdempotencyCompleted, domain.IdempotencyFailed:
		return ClaimReplay, nil
	case domain.IdempotencyInProgress:
		if leaseActive {
			return 0, domain.ErrIdempotencyInProgress
		}
		return ClaimRecover, nil
	default:
		return 0, fmt.Errorf("unknown idempotency state %q", state)
	}
}

func CanTransition(from, to domain.IdempotencyState) bool {
	if from == "" {
		return to == domain.IdempotencyInProgress
	}
	switch from {
	case domain.IdempotencyInProgress:
		return to == domain.IdempotencyInProgress ||
			to == domain.IdempotencyCompleted ||
			to == domain.IdempotencyFailed
	default:
		return false
	}
}
