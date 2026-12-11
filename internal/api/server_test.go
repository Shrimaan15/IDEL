package api

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Shrimaan15/IDEL/internal/domain"
	"github.com/Shrimaan15/IDEL/internal/rollout"
	"github.com/Shrimaan15/IDEL/internal/telemetry"
)

type fakeStore struct {
	postCalls        int
	journalCalls     int
	reversalCalls    int
	transitionCalls  int
	requestHash      string
	journalKey       string
	reversalKey      string
	postErr          error
	createAccountErr error
	journalErr       error
	rolloutErr       error
	account          domain.Account
	journalEntry     domain.JournalEntry
	rolloutConfig    domain.RolloutConfig
	rolloutExists    bool
	evidence         rollout.Evidence
	fromVersion      string
	toVersion        string
}

func (f *fakeStore) CreateAccount(context.Context, string, domain.CreateAccountRequest) (domain.Account, error) {
	return f.account, f.createAccountErr
}

func (f *fakeStore) GetAccount(context.Context, string, string) (domain.Account, error) {
	return f.account, nil
}

func (f *fakeStore) Post(context.Context, string, string, domain.PostRequest) (domain.PostResult, error) {
	f.postCalls++
	return domain.PostResult{
		StatusCode: http.StatusCreated,
		Body:       json.RawMessage(`{"batch_id":"test"}`),
		Replayed:   true,
	}, f.postErr
}

func (f *fakeStore) PostWithRequestHash(ctx context.Context, clientID, key string, req domain.PostRequest, requestHash string) (domain.PostResult, error) {
	f.requestHash = requestHash
	return f.Post(ctx, clientID, key, req)
}

func (f *fakeStore) Balance(context.Context, string, string) (domain.Balance, error) {
	return domain.Balance{}, nil
}

func (f *fakeStore) AccountBalance(context.Context, string, string) (domain.AccountBalance, error) {
	return domain.AccountBalance{AccountID: f.account.ID, Currency: string(f.account.Currency)}, nil
}

func (f *fakeStore) PostJournalEntry(_ context.Context, _ string, command domain.JournalCommand) (domain.JournalEntry, error) {
	f.journalCalls++
	f.journalKey = command.IdempotencyKey
	entry := f.journalEntry
	entry.IdempotencyOutcome = "miss"
	return entry, f.journalErr
}

func (f *fakeStore) ReverseJournalEntry(context.Context, string, string) (domain.JournalEntry, error) {
	return domain.JournalEntry{}, nil
}

func (f *fakeStore) ReverseJournalEntryWithKey(_ context.Context, _, _, key string) (domain.JournalEntry, error) {
	f.reversalCalls++
	f.reversalKey = key
	entry := f.journalEntry
	entry.IdempotencyOutcome = "miss"
	return entry, f.journalErr
}

func (f *fakeStore) GetJournalEntry(context.Context, string, string) (domain.JournalEntry, error) {
	return f.journalEntry, nil
}

func (f *fakeStore) VerifyLedgerInvariants(context.Context) (domain.LedgerAuditReport, error) {
	return domain.LedgerAuditReport{Balanced: true}, nil
}

func (f *fakeStore) Ping(context.Context) error                           { return nil }
func (f *fakeStore) SaveShadowReport(context.Context, rollout.Diff) error { return nil }

func (f *fakeStore) GetRolloutConfig(context.Context, string) (domain.RolloutConfig, bool, error) {
	return f.rolloutConfig, f.rolloutExists, nil
}

func (f *fakeStore) PromotionEvidence(context.Context, string, string) (rollout.Evidence, error) {
	return f.evidence, nil
}

func (f *fakeStore) RecordRolloutTransition(_ context.Context, _ string, from, to, state string, _ any) error {
	f.transitionCalls++
	if f.rolloutErr != nil {
		return f.rolloutErr
	}
	f.fromVersion = from
	f.toVersion = to
	f.rolloutConfig.CandidateVersion = to
	switch state {
	case "canary":
		f.rolloutConfig.PromotionStatus = domain.RolloutCanary
	case "promoted":
		f.rolloutConfig.PromotionStatus = domain.RolloutPromoted
	case "rolled_back":
		f.rolloutConfig.PromotionStatus = domain.RolloutRolledBack
	}
	return nil
}

func (f *fakeStore) RollbackVersions(context.Context, string) (string, string, error) {
	return "v2", "v1", nil
}

func TestPostEndpointReturnsStoredResponseAndReplayHeader(t *testing.T) {
	store := &fakeStore{}
	runner, err := testShadowRunner(store)
	if err != nil {
		t.Fatal(err)
	}
	server := NewServer(
		store,
		store,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		telemetry.NewMetrics(),
		runner,
	)
	request := httptest.NewRequest(http.MethodPost, "/v1/postings", strings.NewReader(
		`{"currency":"USD","entries":[{"account_id":"123e4567-e89b-42d3-a456-426614174000","direction":"debit","amount_minor":5},{"account_id":"123e4567-e89b-42d3-a456-426614174001","direction":"credit","amount_minor":5}]}`,
	))
	request.Header.Set("X-Client-ID", "test-client")
	request.Header.Set("Idempotency-Key", "test-key")
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusCreated {
		t.Fatalf("unexpected status: %d body=%s", response.Code, response.Body)
	}
	if response.Header().Get("Idempotency-Replayed") != "true" {
		t.Fatal("expected replay response header")
	}
	if store.postCalls != 1 {
		t.Fatalf("expected one storage call, got %d", store.postCalls)
	}
	if len(store.requestHash) != 64 {
		t.Fatalf("expected HTTP request fingerprint to be passed to storage, got %q", store.requestHash)
	}
}

func TestPostEndpointRejectsTrailingJSON(t *testing.T) {
	store := &fakeStore{}
	runner, err := testShadowRunner(store)
	if err != nil {
		t.Fatal(err)
	}
	server := NewServer(
		store,
		store,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		telemetry.NewMetrics(),
		runner,
	)
	request := httptest.NewRequest(http.MethodPost, "/v1/postings", strings.NewReader(`{} {}`))
	request.Header.Set("X-Client-ID", "test-client")
	request.Header.Set("Idempotency-Key", "test-key")
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", response.Code)
	}
	if store.postCalls != 0 {
		t.Fatalf("invalid JSON reached storage %d times", store.postCalls)
	}
}

func TestPostEndpointReturnsStructuredIdempotencyConflicts(t *testing.T) {
	tests := []struct {
		name      string
		err       error
		wantCode  string
		wantRetry string
	}{
		{
			name:     "payload mismatch",
			err:      domain.ErrIdempotencyConflict,
			wantCode: "idempotency_key_payload_mismatch",
		},
		{
			name:      "in flight",
			err:       domain.ErrIdempotencyInProgress,
			wantCode:  "idempotency_key_in_flight",
			wantRetry: "1",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store := &fakeStore{postErr: test.err}
			runner, err := testShadowRunner(store)
			if err != nil {
				t.Fatal(err)
			}
			server := NewServer(
				store,
				store,
				slog.New(slog.NewTextHandler(io.Discard, nil)),
				telemetry.NewMetrics(),
				runner,
			)
			request := httptest.NewRequest(http.MethodPost, "/v1/postings", strings.NewReader(
				`{"currency":"USD","entries":[{"account_id":"123e4567-e89b-42d3-a456-426614174000","direction":"debit","amount_minor":5},{"account_id":"123e4567-e89b-42d3-a456-426614174001","direction":"credit","amount_minor":5}]}`,
			))
			request.Header.Set("X-Client-ID", "test-client")
			request.Header.Set("Idempotency-Key", "test-key")
			response := httptest.NewRecorder()
			server.Handler().ServeHTTP(response, request)
			if response.Code != http.StatusConflict {
				t.Fatalf("unexpected status: %d body=%s", response.Code, response.Body)
			}
			var body apiErrorResponse
			if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if body.Error.Code != test.wantCode {
				t.Fatalf("error code = %q, want %q", body.Error.Code, test.wantCode)
			}
			if body.Error.RequestID == "" || body.Error.RequestID != response.Header().Get("X-Request-ID") {
				t.Fatalf("error request ID %q does not match response header %q",
					body.Error.RequestID, response.Header().Get("X-Request-ID"))
			}
			if response.Header().Get("Retry-After") != test.wantRetry {
				t.Fatalf("Retry-After = %q, want %q", response.Header().Get("Retry-After"), test.wantRetry)
			}
		})
	}
}

func TestCreateAccountMapsDuplicateCodeToConflict(t *testing.T) {
	store := &fakeStore{createAccountErr: domain.ErrDuplicateAccountCode}
	runner, err := testShadowRunner(store)
	if err != nil {
		t.Fatal(err)
	}
	server := NewServer(
		store,
		store,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		telemetry.NewMetrics(),
		runner,
	)
	request := httptest.NewRequest(http.MethodPost, "/v1/accounts", strings.NewReader(
		`{"code":"asset:cash:usd","name":"cash","account_type":"asset","currency":"USD"}`,
	))
	request.Header.Set("X-Client-ID", "test-client")
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusConflict {
		t.Fatalf("duplicate account code returned %d, want 409: %s", response.Code, response.Body)
	}
}

func TestGetAccountReturnsAccountDetails(t *testing.T) {
	store := &fakeStore{account: domain.Account{
		ID: "123e4567-e89b-42d3-a456-426614174000", Code: "asset:cash:usd",
		Name: "cash", AccountType: domain.AccountAsset, Currency: "USD", Status: domain.AccountActive,
	}}
	runner, err := testShadowRunner(store)
	if err != nil {
		t.Fatal(err)
	}
	server := NewServer(
		store,
		store,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		telemetry.NewMetrics(),
		runner,
	)
	request := httptest.NewRequest(http.MethodGet, "/v1/accounts/"+store.account.ID, nil)
	request.Header.Set("X-Client-ID", "test-client")
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("account retrieval returned %d: %s", response.Code, response.Body)
	}
	var account domain.Account
	if err := json.Unmarshal(response.Body.Bytes(), &account); err != nil {
		t.Fatal(err)
	}
	if account.Code != store.account.Code || account.AccountType != domain.AccountAsset {
		t.Fatalf("unexpected account response: %+v", account)
	}
	var accountResponse struct {
		Balance domain.AccountBalance `json:"balance"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &accountResponse); err != nil {
		t.Fatal(err)
	}
	if accountResponse.Balance.AccountID != store.account.ID {
		t.Fatalf("account response omitted current balance: %+v", accountResponse)
	}
}

func TestJournalEndpointsUseHeaderIdempotencyKey(t *testing.T) {
	store := &fakeStore{journalEntry: domain.JournalEntry{
		ID: "123e4567-e89b-42d3-a456-426614174010", Currency: "USD",
		Status: domain.JournalPosted,
	}}
	handler := testAPIHandler(t, store)
	post := httptest.NewRequest(http.MethodPost, "/v1/journal-entries", strings.NewReader(
		`{"description":"test","postings":[{"account_id":"123e4567-e89b-42d3-a456-426614174000","direction":"debit","money":{"amount_minor":5,"currency":"USD"}},{"account_id":"123e4567-e89b-42d3-a456-426614174001","direction":"credit","money":{"amount_minor":5,"currency":"USD"}}]}`,
	))
	post.Header.Set("X-Client-ID", "test-client")
	post.Header.Set("Idempotency-Key", "journal-header-key")
	postResponse := httptest.NewRecorder()
	handler.ServeHTTP(postResponse, post)
	if postResponse.Code != http.StatusCreated || store.journalKey != "journal-header-key" {
		t.Fatalf("journal post returned %d and key %q: %s", postResponse.Code, store.journalKey, postResponse.Body)
	}

	reverse := httptest.NewRequest(
		http.MethodPost,
		"/v1/journal-entries/"+store.journalEntry.ID+"/reverse",
		strings.NewReader(""),
	)
	reverse.Header.Set("X-Client-ID", "test-client")
	reverse.Header.Set("Idempotency-Key", "reverse-header-key")
	reverseResponse := httptest.NewRecorder()
	handler.ServeHTTP(reverseResponse, reverse)
	if reverseResponse.Code != http.StatusCreated || store.reversalKey != "reverse-header-key" {
		t.Fatalf("journal reversal returned %d and key %q: %s",
			reverseResponse.Code, store.reversalKey, reverseResponse.Body)
	}

	read := httptest.NewRequest(http.MethodGet, "/v1/journal-entries/"+store.journalEntry.ID, nil)
	read.Header.Set("X-Client-ID", "test-client")
	readResponse := httptest.NewRecorder()
	handler.ServeHTTP(readResponse, read)
	if readResponse.Code != http.StatusOK {
		t.Fatalf("journal retrieval returned %d: %s", readResponse.Code, readResponse.Body)
	}
}

func TestAuditAndRolloutEndpoints(t *testing.T) {
	store := &fakeStore{
		rolloutExists: true,
		rolloutConfig: domain.RolloutConfig{
			Name: "postings", PrimaryVersion: "v1", CandidateVersion: "v2",
			PromotionStatus: domain.RolloutShadowOnly,
		},
		evidence: rollout.Evidence{Samples: 100},
	}
	handler := testAPIHandler(t, store)

	audit := httptest.NewRequest(http.MethodPost, "/v1/audit/verify", strings.NewReader("{}"))
	auditResponse := httptest.NewRecorder()
	handler.ServeHTTP(auditResponse, audit)
	if auditResponse.Code != http.StatusOK {
		t.Fatalf("audit returned %d: %s", auditResponse.Code, auditResponse.Body)
	}

	status := httptest.NewRequest(http.MethodGet, "/v1/rollout/status", nil)
	statusResponse := httptest.NewRecorder()
	handler.ServeHTTP(statusResponse, status)
	if statusResponse.Code != http.StatusOK || !strings.Contains(statusResponse.Body.String(), `"samples":100`) {
		t.Fatalf("rollout status returned %d: %s", statusResponse.Code, statusResponse.Body)
	}

	canary := httptest.NewRequest(http.MethodPost, "/v1/rollout/evaluate", strings.NewReader(
		`{"action":"canary","traffic_percent":10,"minimum_samples":1,"maximum_p99_latency_us":1000}`,
	))
	canaryResponse := httptest.NewRecorder()
	handler.ServeHTTP(canaryResponse, canary)
	if canaryResponse.Code != http.StatusOK || store.rolloutConfig.PromotionStatus != domain.RolloutCanary {
		t.Fatalf("canary action returned %d: %s", canaryResponse.Code, canaryResponse.Body)
	}

	promote := httptest.NewRequest(http.MethodPost, "/v1/rollout/evaluate", strings.NewReader(
		`{"action":"promote","minimum_samples":1,"maximum_p99_latency_us":1000}`,
	))
	promoteResponse := httptest.NewRecorder()
	handler.ServeHTTP(promoteResponse, promote)
	if promoteResponse.Code != http.StatusOK || store.rolloutConfig.PromotionStatus != domain.RolloutPromoted {
		t.Fatalf("promote action returned %d: %s", promoteResponse.Code, promoteResponse.Body)
	}
}

func TestUnknownCandidateIsRejectedButRollbackRemainsAvailable(t *testing.T) {
	store := &fakeStore{
		rolloutExists: true,
		rolloutConfig: domain.RolloutConfig{
			Name: "postings", PrimaryVersion: "v1", CandidateVersion: "unregistered",
			PromotionStatus: domain.RolloutCanary,
		},
	}
	handler := testAPIHandler(t, store)

	evaluate := httptest.NewRequest(http.MethodPost, "/v1/rollout/evaluate",
		strings.NewReader(`{"action":"evaluate"}`))
	evaluateResponse := httptest.NewRecorder()
	handler.ServeHTTP(evaluateResponse, evaluate)
	var errorBody apiErrorResponse
	if err := json.Unmarshal(evaluateResponse.Body.Bytes(), &errorBody); err != nil {
		t.Fatal(err)
	}
	if evaluateResponse.Code != http.StatusBadRequest || errorBody.Error.Code != "unknown_candidate" {
		t.Fatalf("unregistered candidate returned %d: %s", evaluateResponse.Code, evaluateResponse.Body)
	}

	rollback := httptest.NewRequest(http.MethodPost, "/v1/rollout/evaluate",
		strings.NewReader(`{"action":"rollback","reason":"candidate validation regression"}`))
	rollbackResponse := httptest.NewRecorder()
	handler.ServeHTTP(rollbackResponse, rollback)
	if rollbackResponse.Code != http.StatusOK || store.transitionCalls != 1 {
		t.Fatalf("rollback returned %d after invalid candidate config: %s", rollbackResponse.Code, rollbackResponse.Body)
	}
}

func TestRequestIDIsReturnedInStructuredErrors(t *testing.T) {
	store := &fakeStore{}
	handler := testAPIHandler(t, store)
	request := httptest.NewRequest(http.MethodGet, "/does-not-exist", nil)
	request.Header.Set("X-Request-ID", "request-123")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	var body apiErrorResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusNotFound ||
		response.Header().Get("X-Request-ID") != "request-123" ||
		body.Error.RequestID != "request-123" ||
		body.Error.Code != "route_not_found" {
		t.Fatalf("unexpected request-ID error response: code=%d header=%q body=%+v",
			response.Code, response.Header().Get("X-Request-ID"), body)
	}
}

func TestUnsupportedMethodReturnsStructuredError(t *testing.T) {
	handler := testAPIHandler(t, &fakeStore{})
	request := httptest.NewRequest(http.MethodPut, "/v1/accounts/123e4567-e89b-42d3-a456-426614174000", nil)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	var body apiErrorResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if response.Code >= http.StatusBadRequest && body.Error.RequestID == "" {
		t.Fatalf("structured method error omitted request ID: %s", response.Body)
	}
	if response.Code >= http.StatusBadRequest && body.Error.Code == "" {
		t.Fatalf("structured method error omitted code: %s", response.Body)
	}
}

func testAPIHandler(t *testing.T, store *fakeStore) http.Handler {
	t.Helper()
	runner, err := testShadowRunner(store)
	if err != nil {
		t.Fatal(err)
	}
	return NewServer(
		store,
		store,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		telemetry.NewMetrics(),
		runner,
	).Handler()
}

func testShadowRunner(store *fakeStore) (rollout.Runner, error) {
	registry, err := rollout.NewRegistry(map[string]rollout.Path{
		"v1": rollout.DeterministicPath{},
		"v2": rollout.GroupedPath{},
	})
	if err != nil {
		return rollout.Runner{}, err
	}
	return rollout.NewRunner(store, registry, "v1", "v2")
}
