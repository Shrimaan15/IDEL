package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/Shrimaan15/IDEL/internal/domain"
)

const journalEntryIdempotencyScope = "POST /v1/journal-entries"
const journalReversalIdempotencyScope = "POST /v1/journal-entries/{id}/reverse"

type lockedAccount struct {
	currency string
	status   domain.AccountStatus
}

type accountAmounts struct {
	debits  int64
	credits int64
}

func (r *Repository) GetAccount(ctx context.Context, clientID, accountID string) (domain.Account, error) {
	if !domain.IsValidUUID(accountID) {
		return domain.Account{}, domain.ErrAccountNotFound
	}
	var account domain.Account
	err := r.pool.QueryRow(ctx, `
		SELECT id::text, code, name, account_type, currency, status
		FROM accounts
		WHERE id = $1 AND owner_client_id = $2
	`, accountID, clientID).Scan(
		&account.ID,
		&account.Code,
		&account.Name,
		&account.AccountType,
		&account.Currency,
		&account.Status,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Account{}, domain.ErrAccountNotFound
	}
	if err != nil {
		return domain.Account{}, fmt.Errorf("query account: %w", err)
	}
	return account, nil
}

func (r *Repository) AccountBalance(ctx context.Context, clientID, accountID string) (domain.AccountBalance, error) {
	if !domain.IsValidUUID(accountID) {
		return domain.AccountBalance{}, domain.ErrAccountNotFound
	}
	var balance domain.AccountBalance
	err := r.pool.QueryRow(ctx, `
		SELECT b.account_id::text, b.currency, b.debit_total_minor,
		       b.credit_total_minor, b.posted_balance_minor, b.version, b.updated_at
		FROM account_balances b
		JOIN accounts a ON a.id = b.account_id
		WHERE b.account_id = $1 AND a.owner_client_id = $2
	`, accountID, clientID).Scan(
		&balance.AccountID,
		&balance.Currency,
		&balance.DebitTotalMinor,
		&balance.CreditTotalMinor,
		&balance.PostedBalanceMinor,
		&balance.Version,
		&balance.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.AccountBalance{}, domain.ErrAccountNotFound
	}
	if err != nil {
		return domain.AccountBalance{}, fmt.Errorf("query account balance projection: %w", err)
	}
	return balance, nil
}

func (r *Repository) GetJournalEntry(ctx context.Context, clientID, journalEntryID string) (domain.JournalEntry, error) {
	if !domain.IsValidUUID(journalEntryID) {
		return domain.JournalEntry{}, domain.ErrJournalEntryNotFound
	}
	var entry domain.JournalEntry
	var metadata []byte
	err := r.pool.QueryRow(ctx, `
		SELECT j.id::text, COALESCE(j.external_ref, ''), COALESCE(j.reversal_of::text, ''),
		       j.description, j.currency, j.status, j.metadata, j.posted_at, j.created_at
		FROM journal_entries j
		WHERE j.id = $1
		  AND EXISTS (
		      SELECT 1
		      FROM ledger_postings p
		      JOIN accounts a ON a.id = p.account_id
		      WHERE p.journal_entry_id = j.id AND a.owner_client_id = $2
		  )
	`, journalEntryID, clientID).Scan(
		&entry.ID,
		&entry.ExternalRef,
		&entry.ReversalOf,
		&entry.Description,
		&entry.Currency,
		&entry.Status,
		&metadata,
		&entry.PostedAt,
		&entry.CreatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.JournalEntry{}, domain.ErrJournalEntryNotFound
	}
	if err != nil {
		return domain.JournalEntry{}, fmt.Errorf("query journal entry: %w", err)
	}
	if err := json.Unmarshal(metadata, &entry.Metadata); err != nil {
		return domain.JournalEntry{}, fmt.Errorf("decode journal metadata: %w", err)
	}

	rows, err := r.pool.Query(ctx, `
		SELECT p.account_id::text, p.direction, p.amount_minor, p.currency
		FROM ledger_postings p
		WHERE p.journal_entry_id = $1
		ORDER BY p.account_id, p.id
	`, journalEntryID)
	if err != nil {
		return domain.JournalEntry{}, fmt.Errorf("query journal postings: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var posting domain.Posting
		if err := rows.Scan(
			&posting.AccountID,
			&posting.Direction,
			&posting.Money.AmountMinor,
			&posting.Money.Currency,
		); err != nil {
			return domain.JournalEntry{}, fmt.Errorf("scan journal posting: %w", err)
		}
		entry.Postings = append(entry.Postings, posting)
	}
	if err := rows.Err(); err != nil {
		return domain.JournalEntry{}, fmt.Errorf("iterate journal postings: %w", err)
	}
	return entry, nil
}

func (r *Repository) PostJournalEntry(ctx context.Context, clientID string, command domain.JournalCommand) (domain.JournalEntry, error) {
	command.IdempotencyKey = strings.TrimSpace(command.IdempotencyKey)
	if strings.TrimSpace(clientID) == "" || len(clientID) > 128 ||
		command.IdempotencyKey == "" || len(command.IdempotencyKey) > 255 {
		return domain.JournalEntry{}, fmt.Errorf("%w: client ID and idempotency key are required", domain.ErrInvalidRequest)
	}
	currency, err := domain.ValidateBalancedPostings(command.Postings)
	if err != nil {
		return domain.JournalEntry{}, err
	}
	command.ExternalRef = strings.TrimSpace(command.ExternalRef)
	requestHash, err := hashJournalCommand(command)
	if err != nil {
		return domain.JournalEntry{}, fmt.Errorf("hash journal command: %w", err)
	}

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return domain.JournalEntry{}, fmt.Errorf("begin journal posting transaction: %w", err)
	}
	defer tx.Rollback(ctx)
	if err := setTransactionTimeouts(ctx, tx); err != nil {
		return domain.JournalEntry{}, err
	}
	claim, err := claimJournalIdempotency(
		ctx, tx, clientID, journalEntryIdempotencyScope, command.IdempotencyKey, requestHash,
	)
	if err != nil {
		return domain.JournalEntry{}, err
	}
	if claim.entry != nil {
		if err := tx.Commit(ctx); err != nil {
			return domain.JournalEntry{}, fmt.Errorf("commit journal idempotency replay: %w", err)
		}
		return *claim.entry, nil
	}

	entry, err := postJournalEntryTx(ctx, tx, clientID, command, currency, "")
	if err != nil {
		return domain.JournalEntry{}, err
	}
	entry.IdempotencyOutcome = claim.outcome
	if err := completeJournalIdempotency(
		ctx, tx, clientID, journalEntryIdempotencyScope, command.IdempotencyKey, requestHash, entry,
	); err != nil {
		return domain.JournalEntry{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.JournalEntry{}, mapJournalWriteError(err)
	}
	return entry, nil
}

func (r *Repository) ReverseJournalEntry(ctx context.Context, clientID, journalEntryID string) (domain.JournalEntry, error) {
	return r.reverseJournalEntry(
		ctx,
		clientID,
		journalEntryID,
		"reverse:"+strings.ToLower(journalEntryID),
		journalReversalIdempotencyScope,
	)
}

func (r *Repository) ReverseJournalEntryWithKey(
	ctx context.Context,
	clientID, journalEntryID, idempotencyKey string,
) (domain.JournalEntry, error) {
	idempotencyKey = strings.TrimSpace(idempotencyKey)
	if idempotencyKey == "" || len(idempotencyKey) > 255 {
		return domain.JournalEntry{}, fmt.Errorf("%w: Idempotency-Key must contain 1 to 255 characters", domain.ErrInvalidRequest)
	}
	return r.reverseJournalEntry(
		ctx, clientID, journalEntryID, idempotencyKey, journalReversalIdempotencyScope,
	)
}

func (r *Repository) reverseJournalEntry(
	ctx context.Context,
	clientID, journalEntryID, idempotencyKey, idempotencyScope string,
) (domain.JournalEntry, error) {
	if !domain.IsValidUUID(journalEntryID) {
		return domain.JournalEntry{}, domain.ErrJournalEntryNotFound
	}
	if strings.TrimSpace(clientID) == "" || len(clientID) > 128 {
		return domain.JournalEntry{}, fmt.Errorf("%w: client ID is required", domain.ErrInvalidRequest)
	}

	command := domain.JournalCommand{
		IdempotencyKey: idempotencyKey,
		ExternalRef:    "reversal:" + strings.ToLower(journalEntryID),
		Description:    "Reversal of journal entry " + strings.ToLower(journalEntryID),
		Metadata:       map[string]any{"reversal_of": strings.ToLower(journalEntryID)},
	}
	requestHash, err := hashReverseCommand(journalEntryID)
	if err != nil {
		return domain.JournalEntry{}, fmt.Errorf("hash reversal command: %w", err)
	}

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return domain.JournalEntry{}, fmt.Errorf("begin journal reversal transaction: %w", err)
	}
	defer tx.Rollback(ctx)
	if err := setTransactionTimeouts(ctx, tx); err != nil {
		return domain.JournalEntry{}, err
	}
	claim, err := claimJournalIdempotency(
		ctx, tx, clientID, idempotencyScope, command.IdempotencyKey, requestHash,
	)
	if err != nil {
		return domain.JournalEntry{}, err
	}
	if claim.entry != nil {
		if err := tx.Commit(ctx); err != nil {
			return domain.JournalEntry{}, fmt.Errorf("commit journal reversal replay: %w", err)
		}
		return *claim.entry, nil
	}

	var original domain.JournalEntry
	var metadata []byte
	err = tx.QueryRow(ctx, `
		SELECT id::text, COALESCE(external_ref, ''), description, currency, status, metadata, posted_at, created_at
		FROM journal_entries
		WHERE id = $1
	`, journalEntryID).Scan(
		&original.ID,
		&original.ExternalRef,
		&original.Description,
		&original.Currency,
		&original.Status,
		&metadata,
		&original.PostedAt,
		&original.CreatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.JournalEntry{}, domain.ErrJournalEntryNotFound
	}
	if err != nil {
		return domain.JournalEntry{}, fmt.Errorf("read journal entry to reverse: %w", err)
	}
	if err := json.Unmarshal(metadata, &original.Metadata); err != nil {
		return domain.JournalEntry{}, fmt.Errorf("decode original journal metadata: %w", err)
	}

	rows, err := tx.Query(ctx, `
		SELECT account_id::text, direction, amount_minor, currency
		FROM ledger_postings
		WHERE journal_entry_id = $1
		ORDER BY account_id, id
	`, journalEntryID)
	if err != nil {
		return domain.JournalEntry{}, fmt.Errorf("read original journal postings: %w", err)
	}
	for rows.Next() {
		var posting domain.Posting
		var direction string
		if err := rows.Scan(&posting.AccountID, &direction, &posting.Money.AmountMinor, &posting.Money.Currency); err != nil {
			rows.Close()
			return domain.JournalEntry{}, fmt.Errorf("scan original journal posting: %w", err)
		}
		posting.Direction = domain.Direction(direction)
		if posting.Direction == domain.Debit {
			posting.Direction = domain.Credit
		} else {
			posting.Direction = domain.Debit
		}
		command.Postings = append(command.Postings, posting)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return domain.JournalEntry{}, fmt.Errorf("iterate original journal postings: %w", err)
	}
	rows.Close()
	if len(command.Postings) < 2 {
		return domain.JournalEntry{}, fmt.Errorf("%w: original journal has fewer than two postings", domain.ErrInvariantViolation)
	}
	currency, err := domain.ValidateBalancedPostings(command.Postings)
	if err != nil {
		return domain.JournalEntry{}, fmt.Errorf("%w: invalid source journal: %v", domain.ErrInvariantViolation, err)
	}
	if currency != original.Currency {
		return domain.JournalEntry{}, fmt.Errorf("%w: source journal currency mismatch", domain.ErrInvariantViolation)
	}

	entry, err := postJournalEntryTx(ctx, tx, clientID, command, currency, original.ID)
	if err != nil {
		return domain.JournalEntry{}, err
	}
	entry.IdempotencyOutcome = claim.outcome
	if err := completeJournalIdempotency(
		ctx, tx, clientID, idempotencyScope, command.IdempotencyKey, requestHash, entry,
	); err != nil {
		return domain.JournalEntry{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.JournalEntry{}, mapJournalWriteError(err)
	}
	return entry, nil
}

func postJournalEntryTx(
	ctx context.Context,
	tx pgx.Tx,
	clientID string,
	command domain.JournalCommand,
	currency string,
	reversalOf string,
) (domain.JournalEntry, error) {
	accountIDs := make([]string, 0, len(command.Postings))
	seen := make(map[string]struct{}, len(command.Postings))
	deltas := make(map[string]accountAmounts, len(command.Postings))
	for _, posting := range command.Postings {
		accountID := strings.ToLower(posting.AccountID)
		if _, ok := seen[accountID]; !ok {
			accountIDs = append(accountIDs, accountID)
			seen[accountID] = struct{}{}
		}
		delta := deltas[accountID]
		if posting.Direction == domain.Debit {
			if posting.Money.AmountMinor > math.MaxInt64-delta.debits {
				return domain.JournalEntry{}, domain.ErrMoneyOverflow
			}
			delta.debits += posting.Money.AmountMinor
		} else {
			if posting.Money.AmountMinor > math.MaxInt64-delta.credits {
				return domain.JournalEntry{}, domain.ErrMoneyOverflow
			}
			delta.credits += posting.Money.AmountMinor
		}
		deltas[accountID] = delta
	}

	accounts, err := lockPostingAccounts(ctx, tx, clientID, accountIDs)
	if err != nil {
		return domain.JournalEntry{}, err
	}
	balances, err := lockPostingBalances(ctx, tx, accountIDs)
	if err != nil {
		return domain.JournalEntry{}, err
	}
	for accountID, delta := range deltas {
		account := accounts[accountID]
		if account.currency != currency {
			return domain.JournalEntry{}, fmt.Errorf("%w: account %s uses %s, journal uses %s",
				domain.ErrCurrencyMismatch, accountID, account.currency, currency)
		}
		balance, ok := balances[accountID]
		if !ok {
			return domain.JournalEntry{}, fmt.Errorf("%w: account %s has no balance projection",
				domain.ErrInvariantViolation, accountID)
		}
		if balance.currency != currency {
			return domain.JournalEntry{}, fmt.Errorf("%w: account balance currency differs for %s",
				domain.ErrInvariantViolation, accountID)
		}
		if account.status != domain.AccountActive {
			return domain.JournalEntry{}, fmt.Errorf("%w: account %s", domain.ErrAccountInactive, accountID)
		}
		if delta.debits > math.MaxInt64-balance.debits || delta.credits > math.MaxInt64-balance.credits {
			return domain.JournalEntry{}, fmt.Errorf("%w: account %s", domain.ErrBalanceOverflow, accountID)
		}
	}

	metadata := command.Metadata
	if metadata == nil {
		metadata = map[string]any{}
	}
	metadataJSON, err := json.Marshal(metadata)
	if err != nil {
		return domain.JournalEntry{}, fmt.Errorf("encode journal metadata: %w", err)
	}
	id, err := newUUID()
	if err != nil {
		return domain.JournalEntry{}, fmt.Errorf("generate journal entry ID: %w", err)
	}
	var reversalValue any
	if reversalOf != "" {
		reversalValue = reversalOf
		var existing string
		err := tx.QueryRow(ctx, `
			SELECT id::text FROM journal_entries WHERE reversal_of = $1
		`, reversalOf).Scan(&existing)
		if err == nil {
			return domain.JournalEntry{}, domain.ErrJournalAlreadyReversed
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return domain.JournalEntry{}, fmt.Errorf("check existing journal reversal: %w", err)
		}
	}

	var entry domain.JournalEntry
	var returnedMetadata []byte
	err = tx.QueryRow(ctx, `
		INSERT INTO journal_entries (id, external_ref, description, currency, metadata, reversal_of)
		VALUES ($1, NULLIF($2, ''), $3, $4, $5::jsonb, $6)
		RETURNING id::text, COALESCE(external_ref, ''), COALESCE(reversal_of::text, ''),
		          description, currency, status, metadata, posted_at, created_at
	`, id, command.ExternalRef, command.Description, currency, string(metadataJSON), reversalValue).Scan(
		&entry.ID,
		&entry.ExternalRef,
		&entry.ReversalOf,
		&entry.Description,
		&entry.Currency,
		&entry.Status,
		&returnedMetadata,
		&entry.PostedAt,
		&entry.CreatedAt,
	)
	if err != nil {
		return domain.JournalEntry{}, mapJournalWriteError(err)
	}
	if err := json.Unmarshal(returnedMetadata, &entry.Metadata); err != nil {
		return domain.JournalEntry{}, fmt.Errorf("decode saved journal metadata: %w", err)
	}

	for _, posting := range command.Postings {
		_, err := tx.Exec(ctx, `
			INSERT INTO ledger_postings (journal_entry_id, account_id, direction, amount_minor, currency)
			VALUES ($1, $2, $3, $4, $5)
		`, entry.ID, posting.AccountID, posting.Direction, posting.Money.AmountMinor, posting.Money.Currency)
		if err != nil {
			return domain.JournalEntry{}, mapJournalWriteError(err)
		}
	}
	entry.Postings = append([]domain.Posting(nil), command.Postings...)
	return entry, nil
}

type lockedBalance struct {
	currency string
	debits   int64
	credits  int64
}

func lockPostingAccounts(ctx context.Context, tx pgx.Tx, clientID string, accountIDs []string) (map[string]lockedAccount, error) {
	rows, err := tx.Query(ctx, `
		SELECT id::text, currency, status
		FROM accounts
		WHERE id = ANY($1::uuid[]) AND owner_client_id = $2
		ORDER BY id
		FOR UPDATE
	`, accountIDs, clientID)
	if err != nil {
		return nil, fmt.Errorf("lock posting accounts: %w", err)
	}
	accounts := make(map[string]lockedAccount, len(accountIDs))
	for rows.Next() {
		var accountID, currency string
		var status domain.AccountStatus
		if err := rows.Scan(&accountID, &currency, &status); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan locked account: %w", err)
		}
		accounts[accountID] = lockedAccount{currency: currency, status: status}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("iterate locked accounts: %w", err)
	}
	rows.Close()
	if len(accounts) != len(accountIDs) {
		return nil, domain.ErrAccountNotFound
	}
	return accounts, nil
}

func lockPostingBalances(ctx context.Context, tx pgx.Tx, accountIDs []string) (map[string]lockedBalance, error) {
	rows, err := tx.Query(ctx, `
		SELECT account_id::text, currency, debit_total_minor, credit_total_minor
		FROM account_balances
		WHERE account_id = ANY($1::uuid[])
		ORDER BY account_id
		FOR UPDATE
	`, accountIDs)
	if err != nil {
		return nil, fmt.Errorf("lock account balance projections: %w", err)
	}
	balances := make(map[string]lockedBalance, len(accountIDs))
	for rows.Next() {
		var accountID string
		var balance lockedBalance
		if err := rows.Scan(&accountID, &balance.currency, &balance.debits, &balance.credits); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan locked account balance: %w", err)
		}
		balances[accountID] = balance
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("iterate locked account balances: %w", err)
	}
	rows.Close()
	return balances, nil
}

type journalIdempotencyClaim struct {
	entry   *domain.JournalEntry
	outcome string
}

func claimJournalIdempotency(
	ctx context.Context,
	tx pgx.Tx,
	clientID, scope, idempotencyKey, requestHash string,
) (journalIdempotencyClaim, error) {
	key := encodeIdempotencyKey(clientID, scope, idempotencyKey)
	insert, err := tx.Exec(ctx, `
		INSERT INTO idempotency_keys (key, scope, request_hash, status, locked_until)
		VALUES ($1, $2, $3, 'in_progress', clock_timestamp() + $4::interval)
		ON CONFLICT (key) DO NOTHING
	`, key, scope, requestHash, idempotencyLease.String())
	if err != nil {
		return journalIdempotencyClaim{}, fmt.Errorf("claim journal idempotency key: %w", err)
	}
	if insert.RowsAffected() == 1 {
		return journalIdempotencyClaim{outcome: "miss"}, nil
	}

	var storedScope, storedHash, status string
	var responseBody []byte
	var active bool
	err = tx.QueryRow(ctx, `
		SELECT scope, request_hash, status, response_body,
		       COALESCE(locked_until > clock_timestamp(), false)
		FROM idempotency_keys
		WHERE key = $1
		FOR UPDATE
	`, key).Scan(&storedScope, &storedHash, &status, &responseBody, &active)
	if err != nil {
		return journalIdempotencyClaim{}, fmt.Errorf("read journal idempotency record: %w", err)
	}
	if storedScope != scope || storedHash != requestHash {
		return journalIdempotencyClaim{}, domain.ErrIdempotencyConflict
	}
	switch status {
	case "completed":
		var entry domain.JournalEntry
		if err := json.Unmarshal(responseBody, &entry); err != nil {
			return journalIdempotencyClaim{}, fmt.Errorf("decode journal idempotency snapshot: %w", err)
		}
		entry.IdempotencyOutcome = "hit_replayed"
		return journalIdempotencyClaim{entry: &entry, outcome: "hit_replayed"}, nil
	case "in_progress":
		if active {
			return journalIdempotencyClaim{}, domain.ErrIdempotencyInFlight
		}
		_, err := tx.Exec(ctx, `
			UPDATE idempotency_keys
			SET locked_until = clock_timestamp() + $2::interval, updated_at = clock_timestamp()
			WHERE key = $1
		`, key, idempotencyLease.String())
		if err != nil {
			return journalIdempotencyClaim{}, fmt.Errorf("recover stale journal idempotency lease: %w", err)
		}
		return journalIdempotencyClaim{outcome: "stale_takeover"}, nil
	case "failed":
		return journalIdempotencyClaim{}, fmt.Errorf("%w: prior journal request failed", domain.ErrInvariantViolation)
	default:
		return journalIdempotencyClaim{}, fmt.Errorf("%w: unknown idempotency state %q", domain.ErrInvariantViolation, status)
	}
}

func completeJournalIdempotency(
	ctx context.Context,
	tx pgx.Tx,
	clientID, scope, idempotencyKey, requestHash string,
	entry domain.JournalEntry,
) error {
	body, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("encode journal idempotency snapshot: %w", err)
	}
	key := encodeIdempotencyKey(clientID, scope, idempotencyKey)
	result, err := tx.Exec(ctx, `
		UPDATE idempotency_keys
		SET status = 'completed', response_code = 201,
		    response_headers = '{"content-type":"application/json"}'::jsonb,
		    response_body = $3, locked_until = NULL, updated_at = clock_timestamp()
		WHERE key = $1 AND request_hash = $2 AND status = 'in_progress'
	`, key, requestHash, body)
	if err != nil {
		return fmt.Errorf("store journal idempotency snapshot: %w", err)
	}
	if result.RowsAffected() != 1 {
		return domain.ErrIdempotencyInFlight
	}
	return nil
}

func hashJournalCommand(command domain.JournalCommand) (string, error) {
	postings := append([]domain.Posting(nil), command.Postings...)
	for index := range postings {
		postings[index].AccountID = strings.ToLower(postings[index].AccountID)
	}
	sort.Slice(postings, func(i, j int) bool {
		if postings[i].AccountID != postings[j].AccountID {
			return postings[i].AccountID < postings[j].AccountID
		}
		if postings[i].Direction != postings[j].Direction {
			return postings[i].Direction < postings[j].Direction
		}
		if postings[i].Money.Currency != postings[j].Money.Currency {
			return postings[i].Money.Currency < postings[j].Money.Currency
		}
		return postings[i].Money.AmountMinor < postings[j].Money.AmountMinor
	})
	payload := struct {
		ExternalRef string           `json:"external_ref,omitempty"`
		Description string           `json:"description"`
		Postings    []domain.Posting `json:"postings"`
		Metadata    map[string]any   `json:"metadata,omitempty"`
	}{
		ExternalRef: command.ExternalRef,
		Description: command.Description,
		Postings:    postings,
		Metadata:    command.Metadata,
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	hash := sha256.Sum256(encoded)
	return hex.EncodeToString(hash[:]), nil
}

func hashReverseCommand(journalEntryID string) (string, error) {
	encoded, err := json.Marshal(struct {
		ReversalOf string `json:"reversal_of"`
	}{ReversalOf: strings.ToLower(journalEntryID)})
	if err != nil {
		return "", err
	}
	hash := sha256.Sum256(encoded)
	return hex.EncodeToString(hash[:]), nil
}

func encodeIdempotencyKey(clientID, scope, idempotencyKey string) string {
	return fmt.Sprintf("journal-v2:%d:%s%d:%s%s", len(clientID), clientID, len(scope), scope, idempotencyKey)
}

func mapJournalWriteError(err error) error {
	var postgresError *pgconn.PgError
	if !errors.As(err, &postgresError) {
		return fmt.Errorf("write journal entry: %w", err)
	}
	switch {
	case postgresError.Code == "23505" && postgresError.ConstraintName == "journal_entries_external_ref_unique":
		return fmt.Errorf("%w: %s", domain.ErrDuplicateExternalRef, postgresError.Detail)
	case postgresError.Code == "23505" && postgresError.ConstraintName == "journal_entries_reversal_of_unique":
		return domain.ErrJournalAlreadyReversed
	case postgresError.Code == "22003":
		return domain.ErrBalanceOverflow
	case postgresError.Code == "23514":
		return fmt.Errorf("%w: %s", domain.ErrInvariantViolation, postgresError.Message)
	case postgresError.Code == "55P03":
		return domain.ErrLockTimeout
	default:
		return fmt.Errorf("write journal entry: %w", err)
	}
}

func (r *Repository) VerifyLedgerInvariants(ctx context.Context) (domain.LedgerAuditReport, error) {
	report := domain.LedgerAuditReport{
		Balanced:       true,
		CurrencyTotals: make([]domain.CurrencyAuditTotal, 0),
		Discrepancies:  make([]domain.AuditDiscrepancy, 0),
	}
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return domain.LedgerAuditReport{}, fmt.Errorf("begin ledger audit snapshot: %w", err)
	}
	defer tx.Rollback(ctx)
	if err := setTransactionTimeouts(ctx, tx); err != nil {
		return domain.LedgerAuditReport{}, err
	}

	if err := auditJournalEntries(ctx, tx, &report); err != nil {
		return domain.LedgerAuditReport{}, err
	}
	if err := auditAccountBalances(ctx, tx, &report); err != nil {
		return domain.LedgerAuditReport{}, err
	}
	if err := auditCurrencyTotals(ctx, tx, &report); err != nil {
		return domain.LedgerAuditReport{}, err
	}
	report.Balanced = len(report.Discrepancies) == 0
	if err := tx.Commit(ctx); err != nil {
		return domain.LedgerAuditReport{}, fmt.Errorf("finish ledger audit snapshot: %w", err)
	}
	return report, nil
}

func auditJournalEntries(ctx context.Context, tx pgx.Tx, report *domain.LedgerAuditReport) error {
	rows, err := tx.Query(ctx, `
		WITH totals AS (
			SELECT j.id, j.currency, COUNT(p.id)::bigint AS posting_count,
			       COALESCE(SUM(p.amount_minor::numeric) FILTER (WHERE p.direction = 'debit'), 0)::text AS debits,
			       COALESCE(SUM(p.amount_minor::numeric) FILTER (WHERE p.direction = 'credit'), 0)::text AS credits,
			       COALESCE(BOOL_OR(p.id IS NOT NULL AND
			           (p.currency <> j.currency OR a.currency <> j.currency)), false) AS currency_mismatch
			FROM journal_entries j
			LEFT JOIN ledger_postings p ON p.journal_entry_id = j.id
			LEFT JOIN accounts a ON a.id = p.account_id
			GROUP BY j.id, j.currency
		)
		SELECT id::text, currency, posting_count, debits, credits, currency_mismatch
		FROM totals
		WHERE posting_count < 2 OR debits::numeric <> credits::numeric OR currency_mismatch
		ORDER BY id
	`)
	if err != nil {
		return fmt.Errorf("query journal invariant audit: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, currency, debitText, creditText string
		var postingCount int64
		var currencyMismatch bool
		if err := rows.Scan(&id, &currency, &postingCount, &debitText, &creditText, &currencyMismatch); err != nil {
			return fmt.Errorf("scan journal invariant audit: %w", err)
		}
		if postingCount < 2 {
			report.Discrepancies = append(report.Discrepancies, domain.AuditDiscrepancy{
				Kind: "journal_posting_count", Currency: currency, JournalEntryID: id,
				Detail: fmt.Sprintf("has %d postings; requires at least two", postingCount),
			})
		}
		if debitText != creditText {
			report.Discrepancies = append(report.Discrepancies, domain.AuditDiscrepancy{
				Kind: "journal_unbalanced", Currency: currency, JournalEntryID: id,
				ActualDebitTotalMinor: debitText, ActualCreditTotalMinor: creditText,
			})
		}
		if currencyMismatch {
			report.Discrepancies = append(report.Discrepancies, domain.AuditDiscrepancy{
				Kind: "journal_currency_mismatch", Currency: currency, JournalEntryID: id,
				Detail: "a posting or account currency differs from the journal currency",
			})
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate journal invariant audit: %w", err)
	}
	return nil
}

func auditAccountBalances(ctx context.Context, tx pgx.Tx, report *domain.LedgerAuditReport) error {
	rows, err := tx.Query(ctx, `
		WITH totals AS (
			SELECT account_id,
			       COALESCE(SUM(amount_minor::numeric) FILTER (WHERE direction = 'debit'), 0) AS debits,
			       COALESCE(SUM(amount_minor::numeric) FILTER (WHERE direction = 'credit'), 0) AS credits
			FROM ledger_postings
			GROUP BY account_id
		), expected AS (
			SELECT a.id, a.currency, a.account_type,
			       COALESCE(t.debits, 0) AS debits,
			       COALESCE(t.credits, 0) AS credits,
			       CASE WHEN a.account_type IN ('asset', 'expense')
			            THEN COALESCE(t.debits, 0) - COALESCE(t.credits, 0)
			            ELSE COALESCE(t.credits, 0) - COALESCE(t.debits, 0) END AS posted
			FROM accounts a
			LEFT JOIN totals t ON t.account_id = a.id
		)
		SELECT e.id::text, e.currency,
		       e.debits::text, e.credits::text, e.posted::text,
		       (b.account_id IS NOT NULL), COALESCE(b.currency, ''),
		       COALESCE(b.debit_total_minor, 0)::text,
		       COALESCE(b.credit_total_minor, 0)::text,
		       COALESCE(b.posted_balance_minor, 0)::text
		FROM expected e
		LEFT JOIN account_balances b ON b.account_id = e.id
		WHERE b.account_id IS NULL
		   OR b.currency <> e.currency
		   OR b.debit_total_minor::numeric <> e.debits
		   OR b.credit_total_minor::numeric <> e.credits
		   OR b.posted_balance_minor::numeric <> e.posted
		ORDER BY e.id
	`)
	if err != nil {
		return fmt.Errorf("query account balance invariant audit: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var accountID, currency, expectedDebitText, expectedCreditText, expectedPostedText string
		var projectionExists bool
		var projectionCurrency, actualDebitText, actualCreditText, actualPostedText string
		if err := rows.Scan(
			&accountID, &currency, &expectedDebitText, &expectedCreditText, &expectedPostedText,
			&projectionExists, &projectionCurrency, &actualDebitText, &actualCreditText, &actualPostedText,
		); err != nil {
			return fmt.Errorf("scan account balance invariant audit: %w", err)
		}
		detail := ""
		if !projectionExists {
			detail = "account balance projection is missing"
		} else if projectionCurrency != currency {
			detail = fmt.Sprintf("projection currency is %s, account currency is %s", projectionCurrency, currency)
		}
		report.Discrepancies = append(report.Discrepancies, domain.AuditDiscrepancy{
			Kind:                       "account_balance_mismatch",
			Currency:                   currency,
			AccountID:                  accountID,
			ExpectedDebitTotalMinor:    expectedDebitText,
			ActualDebitTotalMinor:      actualDebitText,
			ExpectedCreditTotalMinor:   expectedCreditText,
			ActualCreditTotalMinor:     actualCreditText,
			ExpectedPostedBalanceMinor: expectedPostedText,
			ActualPostedBalanceMinor:   actualPostedText,
			Detail:                     detail,
		})
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate account balance invariant audit: %w", err)
	}
	return nil
}

func auditCurrencyTotals(ctx context.Context, tx pgx.Tx, report *domain.LedgerAuditReport) error {
	rows, err := tx.Query(ctx, `
		SELECT currency,
		       COALESCE(SUM(amount_minor::numeric) FILTER (WHERE direction = 'debit'), 0)::text,
		       COALESCE(SUM(amount_minor::numeric) FILTER (WHERE direction = 'credit'), 0)::text
		FROM ledger_postings
		GROUP BY currency
		ORDER BY currency
	`)
	if err != nil {
		return fmt.Errorf("query global currency totals: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var currency, debitText, creditText string
		if err := rows.Scan(&currency, &debitText, &creditText); err != nil {
			return fmt.Errorf("scan global currency totals: %w", err)
		}
		report.CurrencyTotals = append(report.CurrencyTotals, domain.CurrencyAuditTotal{
			Currency: currency, DebitTotalMinor: debitText, CreditTotalMinor: creditText,
		})
		if debitText != creditText {
			report.Discrepancies = append(report.Discrepancies, domain.AuditDiscrepancy{
				Kind: "global_currency_unbalanced", Currency: currency,
				ActualDebitTotalMinor: debitText, ActualCreditTotalMinor: creditText,
			})
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate global currency totals: %w", err)
	}
	return nil
}

func (r *Repository) Balance(ctx context.Context, clientID, accountID string) (domain.Balance, error) {
	balance, err := r.AccountBalance(ctx, clientID, accountID)
	if err != nil {
		return domain.Balance{}, err
	}
	return domain.Balance{
		AccountID:     balance.AccountID,
		Currency:      balance.Currency,
		DebitsMinor:   balance.DebitTotalMinor,
		CreditsMinor:  balance.CreditTotalMinor,
		NetDebitMinor: balance.DebitTotalMinor - balance.CreditTotalMinor,
	}, nil
}
