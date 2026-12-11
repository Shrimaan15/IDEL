//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Shrimaan15/IDEL/internal/domain"
	"github.com/Shrimaan15/IDEL/internal/ledger"
	"github.com/Shrimaan15/IDEL/internal/storage/postgres"
)

func TestJournalPostingReversalAndAudit(t *testing.T) {
	ctx, pool, repository, clientID := newJournalIntegrationStore(t, 30*time.Second)
	service := ledger.NewService(repository)

	debitAccount := createJournalAccount(t, ctx, repository, clientID, "cash", domain.AccountAsset)
	creditAccount := createJournalAccount(t, ctx, repository, clientID, "merchant-payable", domain.AccountLiability)

	if _, err := repository.CreateAccount(ctx, clientID, domain.CreateAccountRequest{
		Code: debitAccount.Code, Name: "duplicate", AccountType: domain.AccountAsset, Currency: "USD",
	}); !errors.Is(err, domain.ErrDuplicateAccountCode) {
		t.Fatalf("duplicate account code error = %v, want conflict", err)
	}

	gotAccount, err := service.GetAccount(ctx, clientID, debitAccount.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gotAccount.Code != debitAccount.Code || gotAccount.AccountType != domain.AccountAsset {
		t.Fatalf("unexpected retrieved account: %+v", gotAccount)
	}

	unbalanced := domain.JournalCommand{
		IdempotencyKey: "unbalanced-journal",
		Postings: []domain.Posting{
			{AccountID: debitAccount.ID, Direction: domain.Debit, Money: domain.Money{AmountMinor: 501, Currency: "USD"}},
			{AccountID: creditAccount.ID, Direction: domain.Credit, Money: domain.Money{AmountMinor: 500, Currency: "USD"}},
		},
	}
	if _, err := service.PostJournalEntry(ctx, clientID, unbalanced); !errors.Is(err, domain.ErrUnbalancedEntry) {
		t.Fatalf("unbalanced journal error = %v, want unbalanced entry", err)
	}

	command := domain.JournalCommand{
		IdempotencyKey: "journal-payment-1",
		ExternalRef:    clientID + ":payment-1",
		Description:    "merchant payment",
		Metadata:       map[string]any{"source": "integration"},
		Postings: []domain.Posting{
			{AccountID: debitAccount.ID, Direction: domain.Debit, Money: domain.Money{AmountMinor: 500, Currency: "USD"}},
			{AccountID: creditAccount.ID, Direction: domain.Credit, Money: domain.Money{AmountMinor: 500, Currency: "USD"}},
		},
	}
	wrongCurrency := command
	wrongCurrency.IdempotencyKey = "journal-wrong-currency"
	wrongCurrency.Postings = append([]domain.Posting(nil), command.Postings...)
	for index := range wrongCurrency.Postings {
		wrongCurrency.Postings[index].Money.Currency = "EUR"
	}
	if _, err := service.PostJournalEntry(ctx, clientID, wrongCurrency); !errors.Is(err, domain.ErrCurrencyMismatch) {
		t.Fatalf("wrong account currency error = %v, want currency mismatch", err)
	}
	missingAccount := command
	missingAccount.IdempotencyKey = "journal-missing-account"
	missingAccount.Postings = append([]domain.Posting(nil), command.Postings...)
	missingAccount.Postings[0].AccountID = "00000000-0000-4000-8000-000000000001"
	if _, err := service.PostJournalEntry(ctx, clientID, missingAccount); !errors.Is(err, domain.ErrAccountNotFound) {
		t.Fatalf("missing account error = %v, want account not found", err)
	}

	entry, err := service.PostJournalEntry(ctx, clientID, command)
	if err != nil {
		t.Fatal(err)
	}
	if entry.ID == "" || entry.Status != domain.JournalPosted || len(entry.Postings) != 2 {
		t.Fatalf("unexpected posted journal entry: %+v", entry)
	}
	replayed, err := service.PostJournalEntry(ctx, clientID, command)
	if err != nil {
		t.Fatal(err)
	}
	if replayed.ID != entry.ID {
		t.Fatalf("idempotent journal retry returned %s, want %s", replayed.ID, entry.ID)
	}
	var claimEvents, completionEvents int
	if err := pool.QueryRow(ctx, `
		SELECT
			COUNT(*) FILTER (WHERE event.from_status IS NULL AND event.to_status = 'in_progress'),
			COUNT(*) FILTER (WHERE event.from_status = 'in_progress' AND event.to_status = 'completed')
		FROM idempotency_key_events event
		JOIN idempotency_keys record ON record.key = event.key
		WHERE record.scope = 'POST /v1/journal-entries'
		  AND convert_from(record.response_body, 'UTF8')::jsonb->>'id' = $1
	`, entry.ID).Scan(&claimEvents, &completionEvents); err != nil {
		t.Fatal(err)
	}
	if claimEvents != 1 || completionEvents != 1 {
		t.Fatalf("idempotency transitions not audited: claims=%d completions=%d", claimEvents, completionEvents)
	}

	duplicateExternalRef := command
	duplicateExternalRef.IdempotencyKey = "journal-payment-duplicate-ref"
	if _, err := service.PostJournalEntry(ctx, clientID, duplicateExternalRef); !errors.Is(err, domain.ErrDuplicateExternalRef) {
		t.Fatalf("duplicate external reference error = %v, want conflict", err)
	}

	if _, err := pool.Exec(ctx, `UPDATE accounts SET status = 'frozen' WHERE id = $1`, debitAccount.ID); err != nil {
		t.Fatal(err)
	}
	inactiveCommand := command
	inactiveCommand.IdempotencyKey = "journal-frozen-account"
	inactiveCommand.ExternalRef = clientID + ":payment-frozen-account"
	if _, err := service.PostJournalEntry(ctx, clientID, inactiveCommand); !errors.Is(err, domain.ErrAccountInactive) {
		t.Fatalf("inactive account error = %v, want account inactive", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE accounts SET status = 'active' WHERE id = $1`, debitAccount.ID); err != nil {
		t.Fatal(err)
	}

	reversal, err := service.ReverseJournalEntry(ctx, clientID, entry.ID)
	if err != nil {
		t.Fatal(err)
	}
	if reversal.ReversalOf != entry.ID || len(reversal.Postings) != 2 {
		t.Fatalf("unexpected reversal entry: %+v", reversal)
	}
	reversedDirections := make(map[string]domain.Direction, len(reversal.Postings))
	for _, posting := range reversal.Postings {
		reversedDirections[posting.AccountID] = posting.Direction
	}
	if reversedDirections[debitAccount.ID] != domain.Credit || reversedDirections[creditAccount.ID] != domain.Debit {
		t.Fatalf("reversal directions do not compensate original postings: %+v", reversal.Postings)
	}
	replayedReversal, err := service.ReverseJournalEntry(ctx, clientID, entry.ID)
	if err != nil {
		t.Fatal(err)
	}
	if replayedReversal.ID != reversal.ID {
		t.Fatalf("repeated reversal returned %s, want original reversal %s", replayedReversal.ID, reversal.ID)
	}

	var originalPostingCount, reversalCount int
	if err := pool.QueryRow(ctx, `
		SELECT
			(SELECT COUNT(*) FROM ledger_postings WHERE journal_entry_id = $1),
			(SELECT COUNT(*) FROM journal_entries WHERE reversal_of = $1)
	`, entry.ID).Scan(&originalPostingCount, &reversalCount); err != nil {
		t.Fatal(err)
	}
	if originalPostingCount != 2 || reversalCount != 1 {
		t.Fatalf("historical journal changed: original postings=%d reversal entries=%d",
			originalPostingCount, reversalCount)
	}

	for _, account := range []domain.Account{debitAccount, creditAccount} {
		balance, err := service.AccountBalance(ctx, clientID, account.ID)
		if err != nil {
			t.Fatal(err)
		}
		if balance.DebitTotalMinor != 500 || balance.CreditTotalMinor != 500 || balance.PostedBalanceMinor != 0 {
			t.Fatalf("account %s did not net to zero after reversal: %+v", account.Code, balance)
		}
	}

	report, err := service.VerifyLedgerInvariants(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !report.Balanced || len(report.Discrepancies) != 0 {
		t.Fatalf("ledger audit failed after reversal: %+v", report)
	}
	if len(report.CurrencyTotals) != 1 ||
		report.CurrencyTotals[0].Currency != "USD" ||
		report.CurrencyTotals[0].DebitTotalMinor != report.CurrencyTotals[0].CreditTotalMinor {
		t.Fatalf("unexpected audit totals: %+v", report.CurrencyTotals)
	}

	if _, err := pool.Exec(ctx, `
		UPDATE account_balances
		SET debit_total_minor = debit_total_minor + 1,
		    posted_balance_minor = posted_balance_minor + 1
		WHERE account_id = $1
	`, debitAccount.ID); err != nil {
		t.Fatal(err)
	}
	corruptReport, err := service.VerifyLedgerInvariants(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if corruptReport.Balanced || len(corruptReport.Discrepancies) == 0 {
		t.Fatalf("audit did not detect a consistent-but-wrong balance projection: %+v", corruptReport)
	}
	if _, err := pool.Exec(ctx, `
		UPDATE account_balances
		SET debit_total_minor = debit_total_minor - 1,
		    posted_balance_minor = posted_balance_minor - 1
		WHERE account_id = $1
	`, debitAccount.ID); err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentOverlappingJournalPostingsPreserveBalances(t *testing.T) {
	ctx, _, repository, clientID := newJournalIntegrationStore(t, 60*time.Second)
	service := ledger.NewService(repository)

	accounts := []domain.Account{
		createJournalAccount(t, ctx, repository, clientID, "asset", domain.AccountAsset),
		createJournalAccount(t, ctx, repository, clientID, "liability", domain.AccountLiability),
		createJournalAccount(t, ctx, repository, clientID, "revenue", domain.AccountRevenue),
	}
	pairs := [][2]int{{0, 1}, {1, 2}, {0, 2}}
	const workers = 48
	start := make(chan struct{})
	errorsByWorker := make(chan error, workers)
	var group sync.WaitGroup
	expectedDebits := make([]int64, len(accounts))
	expectedCredits := make([]int64, len(accounts))

	for worker := 0; worker < workers; worker++ {
		debitIndex, creditIndex := pairs[worker%len(pairs)][0], pairs[worker%len(pairs)][1]
		amount := int64(worker%7 + 1)
		expectedDebits[debitIndex] += amount
		expectedCredits[creditIndex] += amount

		group.Add(1)
		go func(worker int, debitIndex, creditIndex int, amount int64) {
			defer group.Done()
			<-start
			_, err := service.PostJournalEntry(ctx, clientID, domain.JournalCommand{
				IdempotencyKey: fmt.Sprintf("parallel-%d", worker),
				ExternalRef:    fmt.Sprintf("%s:parallel-ref-%d", clientID, worker),
				Description:    "concurrent integration posting",
				Postings: []domain.Posting{
					{AccountID: accounts[debitIndex].ID, Direction: domain.Debit, Money: domain.Money{AmountMinor: amount, Currency: "USD"}},
					{AccountID: accounts[creditIndex].ID, Direction: domain.Credit, Money: domain.Money{AmountMinor: amount, Currency: "USD"}},
				},
			})
			errorsByWorker <- err
		}(worker, debitIndex, creditIndex, amount)
	}
	close(start)
	group.Wait()
	close(errorsByWorker)
	for err := range errorsByWorker {
		if err != nil {
			t.Errorf("concurrent posting failed: %v", err)
		}
	}
	if t.Failed() {
		return
	}

	for index, account := range accounts {
		balance, err := service.AccountBalance(ctx, clientID, account.ID)
		if err != nil {
			t.Fatal(err)
		}
		if balance.DebitTotalMinor != expectedDebits[index] || balance.CreditTotalMinor != expectedCredits[index] {
			t.Fatalf("lost or duplicated updates for %s: got debit=%d credit=%d, want debit=%d credit=%d",
				account.Code, balance.DebitTotalMinor, balance.CreditTotalMinor,
				expectedDebits[index], expectedCredits[index])
		}
	}

	report, err := service.VerifyLedgerInvariants(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !report.Balanced || len(report.Discrepancies) != 0 {
		t.Fatalf("concurrent ledger audit failed: %+v", report)
	}
	if len(report.CurrencyTotals) != 1 ||
		report.CurrencyTotals[0].DebitTotalMinor != report.CurrencyTotals[0].CreditTotalMinor {
		t.Fatalf("concurrent trial balance mismatch: %+v", report.CurrencyTotals)
	}
}

func newJournalIntegrationStore(t *testing.T, timeout time.Duration) (context.Context, *pgxpool.Pool, *postgres.Repository, string) {
	t.Helper()
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		t.Skip("DATABASE_URL is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	t.Cleanup(cancel)
	pool, err := postgres.OpenPool(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	clientID := "journal-integration-" + time.Now().UTC().Format("20060102150405.000000000")
	return ctx, pool, postgres.NewRepository(pool), clientID
}

func createJournalAccount(
	t *testing.T,
	ctx context.Context,
	repository *postgres.Repository,
	clientID, suffix string,
	accountType domain.AccountType,
) domain.Account {
	t.Helper()
	account, err := repository.CreateAccount(ctx, clientID, domain.CreateAccountRequest{
		Code:        clientID + ":" + suffix + ":usd",
		Name:        "integration " + suffix,
		AccountType: accountType,
		Currency:    "USD",
	})
	if err != nil {
		t.Fatal(err)
	}
	return account
}
