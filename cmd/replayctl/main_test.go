package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Shrimaan15/IDEL/internal/domain"
)

func TestSendWithRetryReplaysAfterSimulatedResponseLoss(t *testing.T) {
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusCreated)
	}))
	defer server.Close()

	request := domain.PostRequest{Currency: "USD"}
	status, err := sendWithRetry(
		server.Client(),
		server.URL,
		"load-test",
		"same-idempotency-key",
		request,
		true,
	)
	if err != nil {
		t.Fatal(err)
	}
	if status != http.StatusCreated || calls.Load() != 2 {
		t.Fatalf("status=%d server calls=%d, want 201 and one retry", status, calls.Load())
	}
}

func TestPercentileValue(t *testing.T) {
	values := []int64{40, 10, 30, 20}
	if got := percentileValue(values, 0.50); got != 20 {
		t.Fatalf("p50 = %d, want 20", got)
	}
	if got := percentileValue(values, 0.99); got != 40 {
		t.Fatalf("p99 = %d, want 40", got)
	}
}

func TestRunShadowRejectsUnregisteredPostingVersionsBeforeConnecting(t *testing.T) {
	tests := []struct {
		name      string
		primary   string
		candidate string
	}{
		{name: "unsupported primary", primary: "v2", candidate: "v2"},
		{name: "unsupported candidate", primary: "v1", candidate: "v2-bug-rounding"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := runShadow([]string{
				"--rollout", "postings",
				"--primary", test.primary,
				"--candidate", test.candidate,
				"--sample-rate", "1",
				"--database-url", "postgres://unreachable",
			})
			if err == nil || !strings.Contains(err.Error(), "supports primary v1 and candidate v2") {
				t.Fatalf("runShadow error = %v, want unsupported posting version error", err)
			}
		})
	}
}
