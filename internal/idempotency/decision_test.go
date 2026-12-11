package idempotency

import (
	"errors"
	"testing"

	"github.com/Shrimaan15/IDEL/internal/domain"
)

func TestEvaluateClaimCoversReplayConflictAndRecovery(t *testing.T) {
	tests := []struct {
		name        string
		hash        string
		state       domain.IdempotencyState
		leaseActive bool
		wantAction  ClaimAction
		wantError   error
	}{
		{name: "completed replay", hash: "same", state: domain.IdempotencyCompleted, wantAction: ClaimReplay},
		{name: "failed replay", hash: "same", state: domain.IdempotencyFailed, wantAction: ClaimReplay},
		{name: "active lease", hash: "same", state: domain.IdempotencyInProgress, leaseActive: true, wantError: domain.ErrIdempotencyInProgress},
		{name: "stale lease", hash: "same", state: domain.IdempotencyInProgress, wantAction: ClaimRecover},
		{name: "different payload", hash: "other", state: domain.IdempotencyCompleted, wantError: domain.ErrIdempotencyConflict},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			action, err := EvaluateClaim("same", test.hash, test.state, test.leaseActive)
			if !errors.Is(err, test.wantError) {
				t.Fatalf("error = %v, want %v", err, test.wantError)
			}
			if action != test.wantAction {
				t.Fatalf("action = %v, want %v", action, test.wantAction)
			}
		})
	}
}

func TestIdempotencyTransitionsAreTerminalAfterCompletionOrFailure(t *testing.T) {
	if !CanTransition("", domain.IdempotencyInProgress) ||
		!CanTransition(domain.IdempotencyInProgress, domain.IdempotencyCompleted) ||
		!CanTransition(domain.IdempotencyInProgress, domain.IdempotencyFailed) {
		t.Fatal("expected valid idempotency state transition to be allowed")
	}
	if CanTransition(domain.IdempotencyCompleted, domain.IdempotencyInProgress) ||
		CanTransition(domain.IdempotencyFailed, domain.IdempotencyCompleted) {
		t.Fatal("terminal idempotency state must not transition")
	}
}
