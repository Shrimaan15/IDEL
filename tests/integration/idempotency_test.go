//go:build integration

package integration

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Shrimaan15/IDEL/internal/api"
	"github.com/Shrimaan15/IDEL/internal/domain"
	"github.com/Shrimaan15/IDEL/internal/idempotency"
	"github.com/Shrimaan15/IDEL/internal/ledger"
	"github.com/Shrimaan15/IDEL/internal/rollout"
	"github.com/Shrimaan15/IDEL/internal/storage/postgres"
	"github.com/Shrimaan15/IDEL/internal/telemetry"
)

func TestHTTPIdempotencyCanonicalReplayStoresResponseSnapshot(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()
	pool, repository, clientID := integrationRepository(t, ctx)
	defer pool.Close()
	debitAccount, creditAccount := createIntegrationPostingAccounts(t, ctx, repository, clientID)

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
	server := api.NewServer(
		ledger.NewService(repository),
		repository,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		telemetry.NewMetrics(),
		runner,
	).Handler()

	firstBody := []byte(`{"currency":"USD","entries":[{"account_id":"` + debitAccount.ID + `","direction":"debit","amount_minor":250},{"account_id":"` + creditAccount.ID + `","direction":"credit","amount_minor":250}]}`)
	reorderedBody := []byte(" {\n  \"entries\" : [ { \"amount_minor\":250, \"direction\":\"debit\", \"account_id\":\"" +
		debitAccount.ID + "\" }, {\"amount_minor\":250,\"direction\":\"credit\",\"account_id\":\"" +
		creditAccount.ID + "\"} ], \"currency\" : \"USD\" } ")
	first := performPostingRequest(server, clientID, "canonical-http-replay", firstBody)
	replay := performPostingRequest(server, clientID, "canonical-http-replay", reorderedBody)
	if first.Code != http.StatusCreated || replay.Code != http.StatusCreated {
		t.Fatalf("unexpected response codes: first=%d replay=%d replay body=%s", first.Code, replay.Code, replay.Body)
	}
	if replay.Header().Get("Idempotency-Replayed") != "true" {
		t.Fatal("expected the second HTTP request to be marked as a replay")
	}
	if !bytes.Equal(first.Body.Bytes(), replay.Body.Bytes()) {
		t.Fatalf("replayed response body differs: first=%s replay=%s", first.Body, replay.Body)
	}
	if first.Header().Get("Content-Type") != replay.Header().Get("Content-Type") {
		t.Fatalf("response content type was not replayed: %q != %q",
			first.Header().Get("Content-Type"), replay.Header().Get("Content-Type"))
	}

	changedPayload := []byte(`{"currency":"USD","entries":[{"account_id":"` + debitAccount.ID + `","direction":"debit","amount_minor":251},{"account_id":"` + creditAccount.ID + `","direction":"credit","amount_minor":251}]}`)
	conflict := performPostingRequest(server, clientID, "canonical-http-replay", changedPayload)
	if conflict.Code != http.StatusConflict {
		t.Fatalf("payload mismatch returned %d, want 409: %s", conflict.Code, conflict.Body)
	}

	var batches int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM journal_batches
		WHERE client_id = $1 AND idempotency_key = $2
	`, clientID, "canonical-http-replay").Scan(&batches); err != nil {
		t.Fatal(err)
	}
	if batches != 1 {
		t.Fatalf("expected exactly one journal batch, found %d", batches)
	}
}

func TestStaleIdempotencyLeaseIsRecovered(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()
	pool, repository, clientID := integrationRepository(t, ctx)
	defer pool.Close()
	debitAccount, creditAccount := createIntegrationPostingAccounts(t, ctx, repository, clientID)

	request := domain.PostRequest{
		Currency: "USD",
		Entries: []domain.RequestPosting{
			{AccountID: debitAccount.ID, Direction: domain.Debit, Amount: 75},
			{AccountID: creditAccount.ID, Direction: domain.Credit, Amount: 75},
		},
	}
	requestHash, err := idempotency.HashRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	const key = "recover-expired-lease"
	_, err = pool.Exec(ctx, `
		INSERT INTO idempotency_records
			(client_id, idempotency_key, request_hash, state, owner_token, lease_until)
		VALUES ($1, $2, $3, 'in_progress',
		        '123e4567-e89b-42d3-a456-426614174000', clock_timestamp() - interval '1 second')
	`, clientID, key, requestHash)
	if err != nil {
		t.Fatal(err)
	}

	response, err := repository.Post(ctx, clientID, key, request)
	if err != nil {
		t.Fatal(err)
	}
	if response.Replayed {
		t.Fatal("the recovering request must execute the uncommitted posting")
	}
	if response.StatusCode != http.StatusCreated || response.ResponseHeaders["Content-Type"] != "application/json" {
		t.Fatalf("unexpected recovered response snapshot: %+v", response)
	}

	var recoveryEvents, batches int
	if err := pool.QueryRow(ctx, `
		SELECT
			(SELECT COUNT(*) FROM idempotency_events
			 WHERE client_id = $1 AND idempotency_key = $2 AND reason = 'stale_lease_recovered'),
			(SELECT COUNT(*) FROM journal_batches
			 WHERE client_id = $1 AND idempotency_key = $2)
	`, clientID, key).Scan(&recoveryEvents, &batches); err != nil {
		t.Fatal(err)
	}
	if recoveryEvents != 1 || batches != 1 {
		t.Fatalf("stale lease recovery created %d recovery events and %d batches", recoveryEvents, batches)
	}
}

func TestFailedIdempotencyRequestReplaysStoredResponse(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()
	pool, repository, clientID := integrationRepository(t, ctx)
	defer pool.Close()
	debitAccount, creditAccount := createIntegrationPostingAccounts(t, ctx, repository, clientID)
	if _, err := pool.Exec(ctx, `UPDATE accounts SET status = 'frozen' WHERE id = $1`, debitAccount.ID); err != nil {
		t.Fatal(err)
	}

	request := domain.PostRequest{
		Currency: "USD",
		Entries: []domain.RequestPosting{
			{AccountID: debitAccount.ID, Direction: domain.Debit, Amount: 30},
			{AccountID: creditAccount.ID, Direction: domain.Credit, Amount: 30},
		},
	}
	first, err := repository.Post(ctx, clientID, "terminal-client-failure", request)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := repository.Post(ctx, clientID, "terminal-client-failure", request)
	if err != nil {
		t.Fatal(err)
	}
	if first.StatusCode != http.StatusUnprocessableEntity ||
		replay.StatusCode != first.StatusCode ||
		!replay.Replayed ||
		!bytes.Equal(first.Body, replay.Body) ||
		replay.ResponseHeaders["Content-Type"] != "application/json" {
		t.Fatalf("failed response was not replayed exactly: first=%+v replay=%+v", first, replay)
	}

	var batches int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM journal_batches
		WHERE client_id = $1 AND idempotency_key = $2
	`, clientID, "terminal-client-failure").Scan(&batches); err != nil {
		t.Fatal(err)
	}
	if batches != 0 {
		t.Fatalf("terminal client failure created %d journal batches", batches)
	}
}

func integrationContext(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	if os.Getenv("DATABASE_URL") == "" {
		t.Skip("DATABASE_URL is not set")
	}
	return context.WithTimeout(context.Background(), 30*time.Second)
}

func integrationRepository(t *testing.T, ctx context.Context) (*pgxpool.Pool, *postgres.Repository, string) {
	t.Helper()
	pool, err := postgres.OpenPool(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	return pool, postgres.NewRepository(pool), "integration-" + time.Now().UTC().Format("20060102150405.000000000")
}

func createIntegrationPostingAccounts(t *testing.T, ctx context.Context, repository *postgres.Repository, clientID string) (domain.Account, domain.Account) {
	t.Helper()
	debit, err := repository.CreateAccount(ctx, clientID, domain.CreateAccountRequest{
		Code: clientID + ":cash:usd", Name: "integration debit",
		AccountType: domain.AccountAsset, Currency: "USD",
	})
	if err != nil {
		t.Fatal(err)
	}
	credit, err := repository.CreateAccount(ctx, clientID, domain.CreateAccountRequest{
		Code: clientID + ":payable:usd", Name: "integration credit",
		AccountType: domain.AccountLiability, Currency: "USD",
	})
	if err != nil {
		t.Fatal(err)
	}
	return debit, credit
}

func performPostingRequest(handler http.Handler, clientID, key string, body []byte) *httptest.ResponseRecorder {
	request := httptest.NewRequest(http.MethodPost, "/v1/postings", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json")
	request.Header.Set("X-Client-ID", clientID)
	request.Header.Set("Idempotency-Key", key)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}
