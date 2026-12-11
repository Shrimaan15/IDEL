//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Shrimaan15/IDEL/internal/domain"
	"github.com/Shrimaan15/IDEL/internal/storage/postgres"
)

func TestConcurrentIdempotentPostingCreatesOneLedgerEffect(t *testing.T) {
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		t.Skip("DATABASE_URL is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool, err := postgres.OpenPool(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	repository := postgres.NewRepository(pool)
	clientID := "integration-" + time.Now().UTC().Format("20060102150405.000000000")

	debitAccount, err := repository.CreateAccount(ctx, clientID, domain.CreateAccountRequest{
		Code: clientID + ":cash:usd", Name: "integration debit",
		AccountType: domain.AccountAsset, Currency: "USD",
	})
	if err != nil {
		t.Fatal(err)
	}
	creditAccount, err := repository.CreateAccount(ctx, clientID, domain.CreateAccountRequest{
		Code: clientID + ":payable:usd", Name: "integration credit",
		AccountType: domain.AccountLiability, Currency: "USD",
	})
	if err != nil {
		t.Fatal(err)
	}
	request := domain.PostRequest{
		Currency: "USD",
		Entries: []domain.RequestPosting{
			{AccountID: debitAccount.ID, Direction: domain.Debit, Amount: 250},
			{AccountID: creditAccount.ID, Direction: domain.Credit, Amount: 250},
		},
	}

	const workers = 12
	start := make(chan struct{})
	type outcome struct {
		result domain.PostResult
		err    error
	}
	results := make(chan outcome, workers)
	var group sync.WaitGroup
	for i := 0; i < workers; i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			<-start
			result, err := repository.Post(ctx, clientID, "concurrent-transfer", request)
			results <- outcome{result: result, err: err}
		}()
	}
	close(start)
	group.Wait()
	close(results)

	var batchID string
	for result := range results {
		if result.err != nil {
			if errors.Is(result.err, domain.ErrIdempotencyInProgress) {
				continue
			}
			t.Fatalf("concurrent posting failed: %v", result.err)
		}
		var response domain.PostResponse
		if err := json.Unmarshal(result.result.Body, &response); err != nil {
			t.Fatal(err)
		}
		if batchID == "" {
			batchID = response.BatchID
		} else if batchID != response.BatchID {
			t.Fatalf("idempotent calls returned different batches: %s != %s", batchID, response.BatchID)
		}
	}
	if batchID == "" {
		t.Fatal("no concurrent request completed successfully")
	}

	var debitTotal, debitPosted int64
	if err := pool.QueryRow(ctx, `
		SELECT debit_total_minor, posted_balance_minor
		FROM account_balances WHERE account_id = $1
	`, debitAccount.ID).Scan(&debitTotal, &debitPosted); err != nil {
		t.Fatal(err)
	}
	if debitTotal != 250 || debitPosted != 250 {
		t.Fatalf("unexpected canonical debit projection: total=%d posted=%d", debitTotal, debitPosted)
	}
	var mirroredEntries, mirroredPostings, mirroredIdempotency int
	if err := pool.QueryRow(ctx, `
		SELECT
			(SELECT COUNT(*) FROM journal_entries WHERE id = $1),
			(SELECT COUNT(*) FROM ledger_postings WHERE journal_entry_id = $1),
			(SELECT COUNT(*) FROM idempotency_keys
			 WHERE key = char_length($2)::text || ':' || $2 || 'concurrent-transfer'
			   AND status = 'completed')
	`, batchID, clientID).Scan(&mirroredEntries, &mirroredPostings, &mirroredIdempotency); err != nil {
		t.Fatal(err)
	}
	if mirroredEntries != 1 || mirroredPostings != 2 || mirroredIdempotency != 1 {
		t.Fatalf("canonical compatibility rows missing: journals=%d postings=%d idempotency=%d",
			mirroredEntries, mirroredPostings, mirroredIdempotency)
	}
	assertDatabaseRejectsUnbalancedBatch(t, ctx, pool, clientID, debitAccount.ID)
	assertCanonicalSchemaRejectsUnbalancedEntry(t, ctx, pool, debitAccount.ID, creditAccount.ID)
	assertRolloutSchemaMirrorsLegacyEvents(t, ctx, pool, clientID)

	replay, err := repository.Post(ctx, clientID, "concurrent-transfer", request)
	if err != nil {
		t.Fatal(err)
	}
	if !replay.Replayed {
		t.Fatal("retry did not return the stored response")
	}
	changedRequest := request
	changedRequest.Entries = append([]domain.RequestPosting(nil), request.Entries...)
	changedRequest.Entries[0].Amount++
	changedRequest.Entries[1].Amount++
	if _, err := repository.Post(ctx, clientID, "concurrent-transfer", changedRequest); !errors.Is(err, domain.ErrIdempotencyConflict) {
		t.Fatalf("expected request-hash conflict, got %v", err)
	}
	debitBalance, err := repository.Balance(ctx, clientID, debitAccount.ID)
	if err != nil {
		t.Fatal(err)
	}
	if debitBalance.DebitsMinor != 250 || debitBalance.CreditsMinor != 0 {
		t.Fatalf("unexpected debit account balance: %+v", debitBalance)
	}
	creditBalance, err := repository.Balance(ctx, clientID, creditAccount.ID)
	if err != nil {
		t.Fatal(err)
	}
	if creditBalance.CreditsMinor != 250 || creditBalance.DebitsMinor != 0 {
		t.Fatalf("unexpected credit account balance: %+v", creditBalance)
	}

	maxRequest := domain.PostRequest{
		Currency: "USD",
		Entries: []domain.RequestPosting{
			{AccountID: debitAccount.ID, Direction: domain.Debit, Amount: int64(^uint64(0)>>1) - 250},
			{AccountID: creditAccount.ID, Direction: domain.Credit, Amount: int64(^uint64(0)>>1) - 250},
		},
	}
	if _, err := repository.Post(ctx, clientID, "fill-account-to-limit", maxRequest); err != nil {
		t.Fatal(err)
	}
	overflowRequest := domain.PostRequest{
		Currency: "USD",
		Entries: []domain.RequestPosting{
			{AccountID: debitAccount.ID, Direction: domain.Debit, Amount: 1},
			{AccountID: creditAccount.ID, Direction: domain.Credit, Amount: 1},
		},
	}
	overflowResult, err := repository.Post(ctx, clientID, "overflow-account", overflowRequest)
	if err != nil {
		t.Fatal(err)
	}
	if overflowResult.StatusCode != 422 {
		t.Fatalf("expected balance overflow response 422, got %d", overflowResult.StatusCode)
	}

}

func assertRolloutSchemaMirrorsLegacyEvents(t *testing.T, ctx context.Context, pool *pgxpool.Pool, rolloutName string) {
	t.Helper()
	_, err := pool.Exec(ctx, `
		INSERT INTO shadow_reports (
			report_id, rollout_name, request_hash, primary_output, candidate_output,
			matched, invariants_passed
		)
		VALUES (
			gen_random_uuid(), $1, repeat('a', 64), '{"fee":1}'::JSONB,
			'{"fee":2}'::JSONB, false, true
		)
	`, rolloutName)
	if err != nil {
		t.Fatal(err)
	}

	var sampleCount, mismatchCount, mismatchSamples int
	if err := pool.QueryRow(ctx, `
		SELECT config.sample_count, config.mismatch_count,
		       jsonb_array_length(run.mismatch_samples)
		FROM rollout_configs config
		JOIN shadow_diff_runs run ON run.rollout_config_id = config.id
		WHERE config.rollout_name = $1
	`, rolloutName).Scan(&sampleCount, &mismatchCount, &mismatchSamples); err != nil {
		t.Fatal(err)
	}
	if sampleCount != 1 || mismatchCount != 1 || mismatchSamples != 1 {
		t.Fatalf("unexpected shadow diff projection: samples=%d mismatches=%d mismatch samples=%d",
			sampleCount, mismatchCount, mismatchSamples)
	}

	_, err = pool.Exec(ctx, `
		INSERT INTO rollout_transitions (
			rollout_name, from_version, to_version, state, details
		)
		VALUES ($1, 'v1', 'v2', 'canary', '{"traffic_percent":25}'::JSONB)
	`, rolloutName)
	if err != nil {
		t.Fatal(err)
	}
	var status, primaryVersion, candidateVersion string
	var trafficWeight int
	if err := pool.QueryRow(ctx, `
		SELECT promotion_status, primary_version, candidate_version, canary_traffic_weight
		FROM rollout_configs WHERE rollout_name = $1
	`, rolloutName).Scan(&status, &primaryVersion, &candidateVersion, &trafficWeight); err != nil {
		t.Fatal(err)
	}
	if status != "canary" || primaryVersion != "v1" || candidateVersion != "v2" || trafficWeight != 25 {
		t.Fatalf("unexpected rollout config: status=%q primary=%q candidate=%q weight=%d",
			status, primaryVersion, candidateVersion, trafficWeight)
	}
}

func assertCanonicalSchemaRejectsUnbalancedEntry(t *testing.T, ctx context.Context, pool *pgxpool.Pool, debitAccountID, creditAccountID string) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)

	var journalID string
	if err := tx.QueryRow(ctx, `
		INSERT INTO journal_entries (id, currency)
		VALUES (gen_random_uuid(), 'USD')
		RETURNING id::text
	`).Scan(&journalID); err != nil {
		t.Fatal(err)
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO ledger_postings (journal_entry_id, account_id, direction, amount_minor, currency)
		VALUES
			($1, $2, 'debit', 2, 'USD'),
			($1, $3, 'credit', 1, 'USD')
	`, journalID, debitAccountID, creditAccountID)
	if err != nil {
		t.Fatal(err)
	}
	err = tx.Commit(ctx)
	var postgresError *pgconn.PgError
	if !errors.As(err, &postgresError) || postgresError.Code != "23514" {
		t.Fatalf("expected PostgreSQL check violation for unbalanced canonical journal, got %v", err)
	}
}

func TestConcurrentUniqueLegacyPostingsPreserveBalances(t *testing.T) {
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		t.Skip("DATABASE_URL is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool, err := postgres.OpenPool(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	repository := postgres.NewRepository(pool)
	clientID := "legacy-parallel-" + time.Now().UTC().Format("20060102150405.000000000")

	debitAccount, err := repository.CreateAccount(ctx, clientID, domain.CreateAccountRequest{
		Code: clientID + ":cash:usd", Name: "legacy parallel debit",
		AccountType: domain.AccountAsset, Currency: "USD",
	})
	if err != nil {
		t.Fatal(err)
	}
	creditAccount, err := repository.CreateAccount(ctx, clientID, domain.CreateAccountRequest{
		Code: clientID + ":payable:usd", Name: "legacy parallel credit",
		AccountType: domain.AccountLiability, Currency: "USD",
	})
	if err != nil {
		t.Fatal(err)
	}

	const workers = 16
	start := make(chan struct{})
	errorsByWorker := make(chan error, workers)
	var group sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		group.Add(1)
		go func(worker int) {
			defer group.Done()
			<-start
			request := domain.PostRequest{
				Currency: "USD",
				Entries: []domain.RequestPosting{
					{AccountID: debitAccount.ID, Direction: domain.Debit, Amount: 1},
					{AccountID: creditAccount.ID, Direction: domain.Credit, Amount: 1},
				},
			}
			result, err := repository.Post(ctx, clientID, fmt.Sprintf("parallel-transfer-%d", worker), request)
			if err != nil {
				errorsByWorker <- fmt.Errorf("worker %d: %w", worker, err)
				return
			}
			if result.StatusCode != 201 {
				errorsByWorker <- fmt.Errorf("worker %d returned status %d", worker, result.StatusCode)
			}
		}(worker)
	}
	close(start)
	group.Wait()
	close(errorsByWorker)
	for err := range errorsByWorker {
		t.Error(err)
	}

	debitBalance, err := repository.AccountBalance(ctx, clientID, debitAccount.ID)
	if err != nil {
		t.Fatal(err)
	}
	creditBalance, err := repository.AccountBalance(ctx, clientID, creditAccount.ID)
	if err != nil {
		t.Fatal(err)
	}
	if debitBalance.DebitTotalMinor != workers || creditBalance.CreditTotalMinor != workers {
		t.Fatalf("concurrent posting totals drifted: debit=%d credit=%d want=%d",
			debitBalance.DebitTotalMinor, creditBalance.CreditTotalMinor, workers)
	}
	var batches, entries, completed int
	if err := pool.QueryRow(ctx, `
		SELECT
			(SELECT COUNT(*) FROM journal_batches WHERE client_id = $1),
			(SELECT COUNT(*) FROM ledger_entries entry
			 JOIN journal_batches batch ON batch.id = entry.batch_id WHERE batch.client_id = $1),
			(SELECT COUNT(*) FROM idempotency_records
			 WHERE client_id = $1 AND state = 'completed')
	`, clientID).Scan(&batches, &entries, &completed); err != nil {
		t.Fatal(err)
	}
	if batches != workers || entries != 2*workers || completed != workers {
		t.Fatalf("unexpected concurrent write counts: batches=%d entries=%d completed=%d",
			batches, entries, completed)
	}
	report, err := repository.VerifyLedgerInvariants(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !report.Balanced {
		t.Fatalf("concurrent legacy postings broke ledger invariants: %+v", report.Discrepancies)
	}
}

func assertDatabaseRejectsUnbalancedBatch(t *testing.T, ctx context.Context, pool *pgxpool.Pool, clientID, accountID string) {
	t.Helper()
	key := "direct-unbalanced-" + time.Now().UTC().Format("150405.000000000")
	_, err := pool.Exec(ctx, `
		INSERT INTO idempotency_records
			(client_id, idempotency_key, request_hash, state, owner_token, lease_until)
		VALUES ($1, $2, repeat('a', 64), 'in_progress',
		        '123e4567-e89b-42d3-a456-426614174000', clock_timestamp() + interval '30 seconds')
	`, clientID, key)
	if err != nil {
		t.Fatal(err)
	}
	batchID := "123e4567-e89b-42d3-a456-426614174099"
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, `
		INSERT INTO journal_batches (id, client_id, idempotency_key, currency)
		VALUES ($1, $2, $3, 'USD')
	`, batchID, clientID, key)
	if err != nil {
		t.Fatal(err)
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO ledger_entries (batch_id, account_id, currency, direction, amount_minor)
		VALUES ($1, $2, 'USD', 'debit', 1)
	`, batchID, accountID)
	if err != nil {
		t.Fatal(err)
	}
	err = tx.Commit(ctx)
	var postgresError *pgconn.PgError
	if !errors.As(err, &postgresError) || postgresError.Code != "23514" {
		t.Fatalf("expected PostgreSQL check violation for unbalanced batch, got %v", err)
	}
}
