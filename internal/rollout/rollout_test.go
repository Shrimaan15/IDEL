package rollout

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/Shrimaan15/IDEL/internal/domain"
)

func TestPromotionGateRequiresSamplesAndThresholds(t *testing.T) {
	gate := Gate{MinimumSamples: 100, MaximumMismatchRate: 0.01, MaximumInvariantFailures: 0}
	result, err := gate.Evaluate(100, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Passed {
		t.Fatalf("expected gate to pass: %+v", result)
	}
	result, err = gate.Evaluate(100, 2, 0)
	if err != nil {
		t.Fatal(err)
	}
	if result.Passed {
		t.Fatalf("expected excessive mismatch rate to fail: %+v", result)
	}
	result, err = gate.Evaluate(99, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if result.Passed {
		t.Fatalf("expected insufficient sample count to fail: %+v", result)
	}
}

func TestTrafficControllerAssignsDeterministically(t *testing.T) {
	controller := TrafficController{CandidatePercent: 35}
	first, err := controller.UsesCandidate("payments-v2", "request-123")
	if err != nil {
		t.Fatal(err)
	}
	second, err := controller.UsesCandidate("payments-v2", "request-123")
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatal("same rollout and request key received different traffic assignments")
	}
	allCandidate, err := (TrafficController{CandidatePercent: 100}).UsesCandidate("rollout", "key")
	if err != nil {
		t.Fatal(err)
	}
	if !allCandidate {
		t.Fatal("100 percent allocation did not select candidate")
	}
}

func TestPathRegistryResolvesRegisteredCandidate(t *testing.T) {
	registry, err := NewRegistry(map[string]Path{
		"v1": DeterministicPath{},
		"v2": GroupedPath{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := registry.Resolve("v2"); err != nil {
		t.Fatal(err)
	}
	if _, err := registry.Resolve("missing"); err == nil {
		t.Fatal("expected missing path to be rejected")
	}
}

func TestGroupedPathMatchesPrimaryOutput(t *testing.T) {
	request := domain.PostRequest{
		Currency: "EUR",
		Entries: []domain.RequestPosting{
			{AccountID: "123e4567-e89b-42d3-a456-426614174000", Direction: domain.Debit, Amount: 25},
			{AccountID: "123e4567-e89b-42d3-a456-426614174000", Direction: domain.Debit, Amount: 75},
			{AccountID: "123e4567-e89b-42d3-a456-426614174001", Direction: domain.Credit, Amount: 100},
		},
	}
	primary, err := (DeterministicPath{}).Evaluate(request)
	if err != nil {
		t.Fatal(err)
	}
	candidate, err := (GroupedPath{}).Evaluate(request)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(primary, candidate) {
		t.Fatalf("primary and candidate diverged: %+v != %+v", primary, candidate)
	}
}

type reroutingPath struct{}

func (reroutingPath) Evaluate(request domain.PostRequest) (Output, error) {
	request.Entries = append([]domain.RequestPosting(nil), request.Entries...)
	request.Entries[0].AccountID = "123e4567-e89b-42d3-a456-426614174002"
	return (GroupedPath{}).Evaluate(request)
}

func TestRunnerDetectsAccountRoutingDiffWithEqualTotals(t *testing.T) {
	registry, err := NewRegistry(map[string]Path{
		"v1": DeterministicPath{},
		"v2": reroutingPath{},
	})
	if err != nil {
		t.Fatal(err)
	}
	runner, err := NewRunner(nil, registry, "v1", "v2")
	if err != nil {
		t.Fatal(err)
	}
	request := domain.PostRequest{
		Currency: "USD",
		Entries: []domain.RequestPosting{
			{AccountID: "123e4567-e89b-42d3-a456-426614174000", Direction: domain.Debit, Amount: 50},
			{AccountID: "123e4567-e89b-42d3-a456-426614174001", Direction: domain.Credit, Amount: 50},
		},
	}
	diff, err := runner.Compare(context.Background(), "routing-v2", request)
	if err != nil {
		t.Fatal(err)
	}
	if diff.Primary.DebitTotal != diff.Candidate.DebitTotal ||
		diff.Primary.CreditTotal != diff.Candidate.CreditTotal {
		t.Fatalf("test setup expected equal totals: %+v", diff)
	}
	if diff.Matched {
		t.Fatal("account rerouting with unchanged totals was not detected")
	}
}

type failingPath struct{}

func (failingPath) Evaluate(domain.PostRequest) (Output, error) {
	return Output{}, errors.New("candidate calculation failed")
}

type recordingReportStore struct {
	diff  Diff
	saves int
}

func (s *recordingReportStore) SaveShadowReport(_ context.Context, diff Diff) error {
	s.diff = diff
	s.saves++
	return nil
}

func TestRunnerPersistsCandidateErrorsAsPromotionEvidence(t *testing.T) {
	registry, err := NewRegistry(map[string]Path{
		"v1": DeterministicPath{},
		"v2": failingPath{},
	})
	if err != nil {
		t.Fatal(err)
	}
	store := &recordingReportStore{}
	runner, err := NewRunner(store, registry, "v1", "v2")
	if err != nil {
		t.Fatal(err)
	}
	request := domain.PostRequest{
		Currency: "USD",
		Entries: []domain.RequestPosting{
			{AccountID: "123e4567-e89b-42d3-a456-426614174000", Direction: domain.Debit, Amount: 10},
			{AccountID: "123e4567-e89b-42d3-a456-426614174001", Direction: domain.Credit, Amount: 10},
		},
	}

	diff, err := runner.Compare(context.Background(), "payments", request)
	if err != nil {
		t.Fatal(err)
	}
	if diff.Matched || diff.InvariantsPass || diff.V2Error == "" || diff.MismatchCount == 0 {
		t.Fatalf("candidate failure was not represented in the diff: %+v", diff)
	}
	if store.saves != 1 || store.diff.V2Error != diff.V2Error {
		t.Fatalf("candidate failure was not persisted: saves=%d stored=%+v", store.saves, store.diff)
	}
}

func TestRolloutStateTransitionsRejectUnsafePromotion(t *testing.T) {
	if !CanTransition(StateCanary, StatePromoted) {
		t.Fatal("canary should be promotable")
	}
	if CanTransition(StateShadow, StatePromoted) {
		t.Fatal("shadow state must not skip the canary gate")
	}
	if CanTransition(StatePromoted, StateCanary) {
		t.Fatal("promotion should require rollback before restarting canary")
	}
}
