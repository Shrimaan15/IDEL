package rollout

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/Shrimaan15/IDEL/internal/domain"
)

func TestFeeSplitPathsCalculateBalancedSettlement(t *testing.T) {
	event := testSettlementEvent()
	v1, err := (FeeSplitV1{}).Calculate(context.Background(), event)
	if err != nil {
		t.Fatal(err)
	}
	v2, err := (FeeSplitV2{}).Calculate(context.Background(), event)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(v1, v2) {
		t.Fatalf("clean v2 differs from v1: v1=%+v v2=%+v", v1, v2)
	}
	if v1.Status != "accepted" || v1.GrossAmountMinor != 10_001 ||
		v1.PlatformFeeMinor != 250 || v1.ProcessingFeeMinor != 320 ||
		v1.ReserveHoldbackMinor != 100 || v1.MerchantNetMinor != 9_331 {
		t.Fatalf("unexpected settlement calculation: %+v", v1)
	}
	if !outputInvariantPass(v1) {
		t.Fatalf("settlement postings are not balanced: %+v", v1.Postings)
	}
}

func TestFeeSplitBugVariantsAreDetected(t *testing.T) {
	tests := []struct {
		name        string
		version     string
		event       SettlementEvent
		wantReason  string
		wantFailure bool
	}{
		{name: "off by one", version: "v2-bug-off-by-one", event: testSettlementEvent()},
		{
			name: "wrong rounding mode", version: "v2-bug-rounding",
			event: func() SettlementEvent {
				event := testSettlementEvent()
				event.GrossAmountMinor = 101
				event.PlatformFeeBPS = 50
				event.ProcessingFeeBPS = 0
				event.ProcessingFeeFixedMinor = 0
				event.ReserveBPS = 0
				return event
			}(),
		},
		{
			name: "missing currency rule", version: "v2-bug-currency",
			event: func() SettlementEvent {
				event := testSettlementEvent()
				event.Currency = "ZZZ"
				return event
			}(),
			wantReason:  "invalid_currency",
			wantFailure: true,
		},
		{name: "wrong account mapping", version: "v2-bug-account-mapping", event: testSettlementEvent()},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			runner := Runner{}
			diff, err := runner.CompareSettlement(context.Background(), "payments", test.version, test.event)
			if err != nil {
				t.Fatal(err)
			}
			if diff.Matched {
				t.Fatal("candidate bug was not detected")
			}
			if diff.MismatchCount == 0 || len(diff.MismatchSamples) == 0 {
				t.Fatalf("diff omitted mismatch details: %+v", diff)
			}
			if test.wantFailure && (diff.InvariantsPass || diff.Primary.Reason != test.wantReason) {
				t.Fatalf("expected currency rule invariant failure, got %+v", diff)
			}
		})
	}
}

func TestSettlementCalculatorRejectsInvalidInputsAndHonorsContext(t *testing.T) {
	event := testSettlementEvent()
	event.GrossAmountMinor = 0
	output, err := (FeeSplitV1{}).Calculate(context.Background(), event)
	if err != nil {
		t.Fatal(err)
	}
	if output.Status != "rejected" || output.Reason != "invalid_gross_amount" {
		t.Fatalf("invalid gross amount was not rejected: %+v", output)
	}

	event = testSettlementEvent()
	event.MerchantAccountID = "not-a-uuid"
	output, err = (FeeSplitV1{}).Calculate(context.Background(), event)
	if err != nil {
		t.Fatal(err)
	}
	if output.Status != "rejected" || output.Reason != "invalid_account_mapping" {
		t.Fatalf("invalid account mapping was not rejected: %+v", output)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := (FeeSplitV2{}).Calculate(ctx, testSettlementEvent()); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled candidate calculation returned %v", err)
	}

	if _, err := NewSettlementCalculator("v2-unknown"); err == nil {
		t.Fatal("unknown candidate version was accepted")
	}
}

func TestOutputInvariantRejectsInvalidPostingAccountID(t *testing.T) {
	output, err := (FeeSplitV1{}).Calculate(context.Background(), testSettlementEvent())
	if err != nil {
		t.Fatal(err)
	}
	output.Postings[0].AccountID = "not-a-uuid"
	if outputInvariantPass(output) {
		t.Fatal("accepted settlement with invalid posting account ID passed invariant check")
	}
}

func TestSampleRateAndCanaryRoutingAreDeterministic(t *testing.T) {
	first, err := ShouldSample("payments", "event-42", 0.4)
	if err != nil {
		t.Fatal(err)
	}
	second, err := ShouldSample("payments", "event-42", 0.4)
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatal("same event received different shadow sampling decision")
	}
	for rate, want := range map[float64]bool{0: false, 1: true} {
		got, err := ShouldSample("payments", "event", rate)
		if err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Fatalf("sampling at rate %v = %t, want %t", rate, got, want)
		}
	}
	if _, err := ShouldSample("payments", "event", 1.1); err == nil {
		t.Fatal("out-of-range sampling rate was accepted")
	}

	registry, err := NewRegistry(map[string]Path{
		"v1": DeterministicPath{},
		"v2": GroupedPath{},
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
			{AccountID: "123e4567-e89b-42d3-a456-426614174000", Direction: domain.Debit, Amount: 3},
			{AccountID: "123e4567-e89b-42d3-a456-426614174000", Direction: domain.Debit, Amount: 4},
			{AccountID: "123e4567-e89b-42d3-a456-426614174001", Direction: domain.Credit, Amount: 7},
		},
	}
	config := domain.RolloutConfig{
		Name: "payments", PrimaryVersion: "v1", CandidateVersion: "v2",
		PromotionStatus: domain.RolloutPromoted,
	}
	version, routed, err := runner.RouteRequest(config, "request-1", request)
	if err != nil {
		t.Fatal(err)
	}
	if version != "v2" || len(routed.Entries) != 2 || routed.Entries[0].Amount != 7 {
		t.Fatalf("promoted candidate did not normalize the posting request: %s %+v", version, routed)
	}
	config.PromotionStatus = domain.RolloutRolledBack
	version, _, err = runner.RouteRequest(config, "request-1", request)
	if err != nil {
		t.Fatal(err)
	}
	if version != "v1" {
		t.Fatalf("rolled-back rollout selected %s, want v1", version)
	}
}

func testSettlementEvent() SettlementEvent {
	return SettlementEvent{
		EventID: "payment-001", IdempotencyKey: "payment-key-001", Currency: "USD",
		GrossAmountMinor: 10_001, PlatformFeeBPS: 250, ProcessingFeeBPS: 300,
		ProcessingFeeFixedMinor: 20, ReserveBPS: 100,
		ClearingAccountID:         "123e4567-e89b-42d3-a456-426614174000",
		MerchantAccountID:         "123e4567-e89b-42d3-a456-426614174001",
		PlatformRevenueAccountID:  "123e4567-e89b-42d3-a456-426614174002",
		ProcessorPayableAccountID: "123e4567-e89b-42d3-a456-426614174003",
		ReserveAccountID:          "123e4567-e89b-42d3-a456-426614174004",
	}
}
