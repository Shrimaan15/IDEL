//go:build integration

package integration

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Shrimaan15/IDEL/internal/api"
	"github.com/Shrimaan15/IDEL/internal/domain"
	"github.com/Shrimaan15/IDEL/internal/rollout"
	"github.com/Shrimaan15/IDEL/internal/telemetry"
)

func TestCanonicalJournalHTTPAPIAndObservability(t *testing.T) {
	ctx, pool, repository, clientID := newJournalIntegrationStore(t, 30*time.Second)
	debit := createJournalAccount(t, ctx, repository, clientID, "api-debit", domain.AccountAsset)
	credit := createJournalAccount(t, ctx, repository, clientID, "api-credit", domain.AccountLiability)

	registry, err := rollout.NewRegistry(map[string]rollout.Path{
		"v1": rollout.DeterministicPath{},
		"v2": rollout.GroupedPath{},
	})
	if err != nil {
		t.Fatal(err)
	}
	runner, err := rollout.NewRunner(repository, registry, "v1", "v2")
	if err != nil {
		t.Fatal(err)
	}
	handler := api.NewServer(
		repository,
		repository,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		telemetry.NewMetrics(),
		runner,
	).Handler()

	requestBody := []byte(`{"description":"HTTP journal","external_ref":"` + clientID + `:api-journal","postings":[{"account_id":"` + debit.ID + `","direction":"debit","money":{"amount_minor":220,"currency":"USD"}},{"account_id":"` + credit.ID + `","direction":"credit","money":{"amount_minor":220,"currency":"USD"}}]}`)
	first := performJournalRequest(handler, clientID, "api-journal-key", requestBody)
	replay := performJournalRequest(handler, clientID, "api-journal-key", requestBody)
	if first.Code != http.StatusCreated || replay.Code != http.StatusCreated {
		t.Fatalf("journal status codes first=%d replay=%d: %s", first.Code, replay.Code, replay.Body)
	}
	if replay.Header().Get("Idempotency-Replayed") != "true" {
		t.Fatal("journal retry was not marked as replayed")
	}
	var firstEntry, replayEntry domain.JournalEntry
	if err := json.Unmarshal(first.Body.Bytes(), &firstEntry); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(replay.Body.Bytes(), &replayEntry); err != nil {
		t.Fatal(err)
	}
	if firstEntry.ID == "" || replayEntry.ID != firstEntry.ID {
		t.Fatalf("retry returned a different journal entry: first=%+v replay=%+v", firstEntry, replayEntry)
	}

	changed := bytes.ReplaceAll(requestBody, []byte("220"), []byte("221"))
	conflict := performJournalRequest(handler, clientID, "api-journal-key", changed)
	if conflict.Code != http.StatusConflict {
		t.Fatalf("mismatched retry returned %d, want 409: %s", conflict.Code, conflict.Body)
	}

	reverse := performReverseRequest(handler, clientID, firstEntry.ID, "api-reverse-key")
	reverseReplay := performReverseRequest(handler, clientID, firstEntry.ID, "api-reverse-key")
	if reverse.Code != http.StatusCreated || reverseReplay.Code != http.StatusCreated ||
		reverseReplay.Header().Get("Idempotency-Replayed") != "true" {
		t.Fatalf("reversal responses were not idempotent: first=%d replay=%d %s",
			reverse.Code, reverseReplay.Code, reverseReplay.Body)
	}

	read := httptest.NewRequest(http.MethodGet, "/v1/journal-entries/"+firstEntry.ID, nil)
	read.Header.Set("X-Client-ID", clientID)
	readResponse := httptest.NewRecorder()
	handler.ServeHTTP(readResponse, read)
	var fetched domain.JournalEntry
	if readResponse.Code != http.StatusOK || json.Unmarshal(readResponse.Body.Bytes(), &fetched) != nil ||
		fetched.ID != firstEntry.ID || len(fetched.Postings) != 2 {
		t.Fatalf("journal read did not return entry and postings: status=%d body=%s",
			readResponse.Code, readResponse.Body)
	}

	accountRequest := httptest.NewRequest(http.MethodGet, "/v1/accounts/"+debit.ID, nil)
	accountRequest.Header.Set("X-Client-ID", clientID)
	accountResponse := httptest.NewRecorder()
	handler.ServeHTTP(accountResponse, accountRequest)
	var account struct {
		domain.Account
		Balance domain.AccountBalance `json:"balance"`
	}
	if accountResponse.Code != http.StatusOK || json.Unmarshal(accountResponse.Body.Bytes(), &account) != nil ||
		account.Balance.DebitTotalMinor != 220 || account.Balance.CreditTotalMinor != 220 ||
		account.Balance.PostedBalanceMinor != 0 {
		t.Fatalf("account read omitted current balance: status=%d body=%s",
			accountResponse.Code, accountResponse.Body)
	}

	audit := httptest.NewRequest(http.MethodPost, "/v1/audit/verify", nil)
	auditResponse := httptest.NewRecorder()
	handler.ServeHTTP(auditResponse, audit)
	var auditReport domain.LedgerAuditReport
	if auditResponse.Code != http.StatusOK || json.Unmarshal(auditResponse.Body.Bytes(), &auditReport) != nil ||
		!auditReport.Balanced {
		t.Fatalf("ledger audit endpoint failed: status=%d body=%s", auditResponse.Code, auditResponse.Body)
	}

	var journalCount, reversalCount int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*) FILTER (WHERE reversal_of IS NULL),
		       COUNT(*) FILTER (WHERE reversal_of IS NOT NULL)
		FROM journal_entries
		WHERE external_ref = $1 OR reversal_of = $2
	`, clientID+":api-journal", firstEntry.ID).Scan(&journalCount, &reversalCount); err != nil {
		t.Fatal(err)
	}
	if journalCount != 1 || reversalCount != 1 {
		t.Fatalf("idempotent HTTP writes created duplicate rows: journals=%d reversals=%d",
			journalCount, reversalCount)
	}

	metricsRequest := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	metricsResponse := httptest.NewRecorder()
	handler.ServeHTTP(metricsResponse, metricsRequest)
	for _, metric := range []string{
		"ledger_http_request_duration_seconds_bucket",
		"ledger_posting_latency_seconds_bucket",
		`ledger_idempotency_outcomes_total{outcome="hit_replayed"}`,
		"ledger_invariant_check_failures_total",
	} {
		if !strings.Contains(metricsResponse.Body.String(), metric) {
			t.Errorf("metrics endpoint did not expose %q", metric)
		}
	}
}

func performJournalRequest(handler http.Handler, clientID, key string, body []byte) *httptest.ResponseRecorder {
	request := httptest.NewRequest(http.MethodPost, "/v1/journal-entries", bytes.NewReader(body))
	request.Header.Set("X-Client-ID", clientID)
	request.Header.Set("Idempotency-Key", key)
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

func performReverseRequest(handler http.Handler, clientID, entryID, key string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(http.MethodPost, "/v1/journal-entries/"+entryID+"/reverse", nil)
	request.Header.Set("X-Client-ID", clientID)
	request.Header.Set("Idempotency-Key", key)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}
