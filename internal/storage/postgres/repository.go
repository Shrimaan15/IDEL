package postgres

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Shrimaan15/IDEL/internal/domain"
	"github.com/Shrimaan15/IDEL/internal/idempotency"
	"github.com/Shrimaan15/IDEL/internal/rollout"
)

const (
	idempotencyLease = 30 * time.Second
	maxPostAttempts  = 4
)

type Repository struct {
	pool *pgxpool.Pool
}

func NewRepository(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

type StoredResponse = domain.PostResult

func (r *Repository) CreateAccount(ctx context.Context, clientID string, req domain.CreateAccountRequest) (domain.Account, error) {
	if err := domain.ValidateCreateAccountRequest(req); err != nil {
		return domain.Account{}, err
	}
	code := strings.TrimSpace(req.Code)
	name := strings.TrimSpace(req.Name)
	currency, err := domain.ParseCurrency(req.Currency)
	if err != nil {
		return domain.Account{}, fmt.Errorf("%w: %w", domain.ErrInvalidRequest, err)
	}
	id, err := newUUID()
	if err != nil {
		return domain.Account{}, fmt.Errorf("generate account ID: %w", err)
	}
	var account domain.Account
	account.ID = id
	account.Code = code
	account.Name = name
	account.AccountType = req.AccountType
	account.Currency = currency
	err = r.pool.QueryRow(ctx, `
		INSERT INTO accounts (id, owner_client_id, code, name, account_type, currency)
		VALUES ($1, $2, $3, $4, $5, $6)
		RETURNING id::text, code, name, account_type, currency, status
	`, id, clientID, code, name, req.AccountType, currency).Scan(
		&account.ID,
		&account.Code,
		&account.Name,
		&account.AccountType,
		&account.Currency,
		&account.Status,
	)
	if err != nil {
		var postgresError *pgconn.PgError
		if errors.As(err, &postgresError) &&
			postgresError.Code == "23505" &&
			postgresError.ConstraintName == "accounts_code_unique" {
			return domain.Account{}, fmt.Errorf("%w: %s", domain.ErrDuplicateAccountCode, code)
		}
		return domain.Account{}, fmt.Errorf("create account: %w", err)
	}
	return account, nil
}

type claimResult struct {
	ownerToken string
	response   StoredResponse
	replayed   bool
	outcome    string
}

func (r *Repository) Post(ctx context.Context, clientID, key string, req domain.PostRequest) (StoredResponse, error) {
	if err := domain.ValidatePostRequest(req); err != nil {
		return StoredResponse{}, err
	}
	hash, err := idempotency.HashRequest(req)
	if err != nil {
		return StoredResponse{}, fmt.Errorf("hash idempotent request: %w", err)
	}
	return r.postWithRequestHash(ctx, clientID, key, req, hash)
}

func (r *Repository) PostWithRequestHash(ctx context.Context, clientID, key string, req domain.PostRequest, requestHash string) (StoredResponse, error) {
	if err := domain.ValidatePostRequest(req); err != nil {
		return StoredResponse{}, err
	}
	if len(requestHash) != 64 {
		return StoredResponse{}, fmt.Errorf("%w: request hash must be a SHA-256 hex digest", domain.ErrInvalidRequest)
	}
	if _, err := hex.DecodeString(requestHash); err != nil || strings.ToLower(requestHash) != requestHash {
		return StoredResponse{}, fmt.Errorf("%w: request hash must be lowercase hexadecimal", domain.ErrInvalidRequest)
	}
	return r.postWithRequestHash(ctx, clientID, key, req, requestHash)
}

func (r *Repository) postWithRequestHash(ctx context.Context, clientID, key string, req domain.PostRequest, hash string) (StoredResponse, error) {
	claim, err := r.claim(ctx, clientID, key, hash)
	if err != nil {
		if isLockTimeout(err) {
			return StoredResponse{}, domain.ErrLockTimeout
		}
		return StoredResponse{}, err
	}
	if claim.replayed {
		claim.response.Replayed = true
		claim.response.IdempotencyOutcome = claim.outcome
		return claim.response, nil
	}

	for attempt := 0; attempt < maxPostAttempts; attempt++ {
		response, postErr := r.postClaimed(ctx, clientID, key, claim.ownerToken, req)
		if postErr == nil {
			response.IdempotencyOutcome = claim.outcome
			return response, nil
		}
		if isSerializationFailure(postErr) {
			if attempt+1 < maxPostAttempts {
				delay := time.Duration(10*(1<<attempt)) * time.Millisecond
				timer := time.NewTimer(delay)
				select {
				case <-ctx.Done():
					timer.Stop()
					return StoredResponse{}, ctx.Err()
				case <-timer.C:
				}
				continue
			}
			if ctx.Err() == nil {
				if err := r.expireClaim(ctx, clientID, key, claim.ownerToken); err != nil {
					return StoredResponse{}, fmt.Errorf("release retryable serialization failure claim: %w (original error: %v)", err, postErr)
				}
			}
			return StoredResponse{}, fmt.Errorf("posting retries exhausted: %w", postErr)
		}
		if isLockTimeout(postErr) {
			if ctx.Err() == nil {
				if err := r.expireClaim(ctx, clientID, key, claim.ownerToken); err != nil {
					return StoredResponse{}, fmt.Errorf("release retryable lock-timeout claim: %w (original error: %v)", err, postErr)
				}
			}
			return StoredResponse{}, domain.ErrLockTimeout
		}
		var clientError *requestFailure
		if errors.As(postErr, &clientError) {
			body, err := json.Marshal(map[string]string{"error": clientError.Message})
			if err != nil {
				return StoredResponse{}, fmt.Errorf("encode failed posting response: %w", err)
			}
			if err := r.failClaim(ctx, clientID, key, claim.ownerToken, clientError.StatusCode, body); err != nil {
				return StoredResponse{}, fmt.Errorf("persist failed idempotency response: %w (original error: %v)", err, postErr)
			}
			return StoredResponse{
				StatusCode:         clientError.StatusCode,
				Body:               json.RawMessage(body),
				ResponseHeaders:    jsonResponseHeaders(),
				IdempotencyOutcome: claim.outcome,
			}, nil
		}
		return StoredResponse{}, postErr
	}
	return StoredResponse{}, errors.New("posting retry loop exhausted")
}

func (r *Repository) expireClaim(ctx context.Context, clientID, key, token string) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin retryable claim release: %w", err)
	}
	defer tx.Rollback(ctx)
	if err := setTransactionTimeouts(ctx, tx); err != nil {
		return err
	}
	result, err := tx.Exec(ctx, `
		UPDATE idempotency_records
		SET lease_until = clock_timestamp() - interval '1 second',
		    updated_at = clock_timestamp()
		WHERE client_id = $1 AND idempotency_key = $2
		  AND state = 'in_progress' AND owner_token = $3
	`, clientID, key, token)
	if err != nil {
		return fmt.Errorf("expire retryable idempotency lease: %w", err)
	}
	if result.RowsAffected() != 1 {
		return domain.ErrIdempotencyInProgress
	}
	if err := insertIdempotencyEvent(ctx, tx, clientID, key, "in_progress", "in_progress", "retryable_transaction_rolled_back"); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit retryable idempotency lease release: %w", err)
	}
	return nil
}

func (r *Repository) claim(ctx context.Context, clientID, key, requestHash string) (claimResult, error) {
	token, err := newUUID()
	if err != nil {
		return claimResult{}, fmt.Errorf("generate idempotency lease token: %w", err)
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return claimResult{}, fmt.Errorf("begin idempotency claim: %w", err)
	}
	defer tx.Rollback(ctx)
	if err := setTransactionTimeouts(ctx, tx); err != nil {
		return claimResult{}, err
	}

	insert, err := tx.Exec(ctx, `
		INSERT INTO idempotency_records
			(client_id, idempotency_key, request_hash, state, owner_token, lease_until)
		VALUES ($1, $2, $3, 'in_progress', $4, clock_timestamp() + $5::interval)
		ON CONFLICT (client_id, idempotency_key) DO NOTHING
	`, clientID, key, requestHash, token, idempotencyLease.String())
	if err != nil {
		return claimResult{}, fmt.Errorf("claim idempotency key: %w", err)
	}
	if insert.RowsAffected() == 1 {
		if err := insertIdempotencyEvent(ctx, tx, clientID, key, "", "in_progress", "claimed"); err != nil {
			return claimResult{}, err
		}
		if err := tx.Commit(ctx); err != nil {
			return claimResult{}, fmt.Errorf("commit idempotency claim: %w", err)
		}
		return claimResult{ownerToken: token, outcome: "miss"}, nil
	}

	var storedHash, state string
	var leaseActive bool
	var responseStatus *int
	var responseBody, responseHeadersJSON []byte
	err = tx.QueryRow(ctx, `
		SELECT request_hash, state, COALESCE(lease_until > clock_timestamp(), false),
		       response_status, response_body, response_headers
		FROM idempotency_records
		WHERE client_id = $1 AND idempotency_key = $2
		FOR UPDATE
	`, clientID, key).Scan(&storedHash, &state, &leaseActive, &responseStatus, &responseBody, &responseHeadersJSON)
	if err != nil {
		return claimResult{}, fmt.Errorf("read idempotency record: %w", err)
	}
	action, err := idempotency.EvaluateClaim(
		storedHash,
		requestHash,
		domain.IdempotencyState(state),
		leaseActive,
	)
	if err != nil {
		return claimResult{}, err
	}
	if action == idempotency.ClaimReplay {
		if responseStatus == nil {
			return claimResult{}, errors.New("terminal idempotency record has no response status")
		}
		responseHeaders, err := decodeResponseHeaders(responseHeadersJSON)
		if err != nil {
			return claimResult{}, fmt.Errorf("decode stored idempotency response headers: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return claimResult{}, fmt.Errorf("commit idempotency replay: %w", err)
		}
		return claimResult{
			replayed: true,
			outcome:  "hit_replayed",
			response: StoredResponse{
				StatusCode:      *responseStatus,
				Body:            json.RawMessage(responseBody),
				ResponseHeaders: responseHeaders,
			},
		}, nil
	}

	result, err := tx.Exec(ctx, `
		UPDATE idempotency_records
		SET owner_token = $3, lease_until = clock_timestamp() + $4::interval,
		    updated_at = clock_timestamp()
		WHERE client_id = $1 AND idempotency_key = $2
		  AND state = 'in_progress' AND lease_until <= clock_timestamp()
	`, clientID, key, token, idempotencyLease.String())
	if err != nil {
		return claimResult{}, fmt.Errorf("recover stale idempotency lease: %w", err)
	}
	if result.RowsAffected() != 1 {
		return claimResult{}, domain.ErrIdempotencyInProgress
	}
	if err := insertIdempotencyEvent(ctx, tx, clientID, key, "in_progress", "in_progress", "stale_lease_recovered"); err != nil {
		return claimResult{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return claimResult{}, fmt.Errorf("commit stale lease recovery: %w", err)
	}
	return claimResult{ownerToken: token, outcome: "stale_takeover"}, nil
}

func (r *Repository) postClaimed(ctx context.Context, clientID, key, token string, req domain.PostRequest) (StoredResponse, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return StoredResponse{}, fmt.Errorf("begin serializable posting transaction: %w", err)
	}
	defer tx.Rollback(ctx)
	if err := setTransactionTimeouts(ctx, tx); err != nil {
		return StoredResponse{}, err
	}

	var state, currentToken string
	var responseStatus *int
	var responseBody, responseHeadersJSON []byte
	err = tx.QueryRow(ctx, `
		SELECT state, COALESCE(owner_token::text, ''), response_status, response_body, response_headers
		FROM idempotency_records
		WHERE client_id = $1 AND idempotency_key = $2
		FOR UPDATE
	`, clientID, key).Scan(&state, &currentToken, &responseStatus, &responseBody, &responseHeadersJSON)
	if err != nil {
		return StoredResponse{}, fmt.Errorf("lock idempotency record: %w", err)
	}
	if state == string(domain.IdempotencyCompleted) || state == string(domain.IdempotencyFailed) {
		if responseStatus == nil {
			return StoredResponse{}, errors.New("terminal idempotency record has no response status")
		}
		responseHeaders, err := decodeResponseHeaders(responseHeadersJSON)
		if err != nil {
			return StoredResponse{}, fmt.Errorf("decode stored idempotency response headers: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return StoredResponse{}, fmt.Errorf("commit idempotency replay: %w", err)
		}
		return StoredResponse{
			StatusCode:      *responseStatus,
			Body:            json.RawMessage(responseBody),
			ResponseHeaders: responseHeaders,
			Replayed:        true,
		}, nil
	}
	if state != string(domain.IdempotencyInProgress) || currentToken != token {
		return StoredResponse{}, domain.ErrIdempotencyInProgress
	}

	accountIDs := make([]string, 0, len(req.Entries))
	accountSeen := make(map[string]struct{}, len(req.Entries))
	for _, entry := range req.Entries {
		accountID := strings.ToLower(entry.AccountID)
		if _, seen := accountSeen[accountID]; !seen {
			accountIDs = append(accountIDs, accountID)
			accountSeen[accountID] = struct{}{}
		}
	}
	sort.Strings(accountIDs)
	accountCurrencies := make(map[string]string, len(accountIDs))
	for _, accountID := range accountIDs {
		var currency string
		var status domain.AccountStatus
		err := tx.QueryRow(ctx, `
			SELECT currency, status FROM accounts
			WHERE id = $1 AND owner_client_id = $2
			FOR UPDATE
		`, accountID, clientID).Scan(&currency, &status)
		if errors.Is(err, pgx.ErrNoRows) {
			return StoredResponse{}, &requestFailure{StatusCode: 422, Message: domain.ErrAccountUnavailable.Error()}
		}
		if err != nil {
			return StoredResponse{}, fmt.Errorf("verify posting account: %w", err)
		}
		if status != domain.AccountActive {
			return StoredResponse{}, &requestFailure{StatusCode: 422, Message: domain.ErrAccountInactive.Error()}
		}
		accountCurrencies[accountID] = currency
	}
	type accountDelta struct {
		debits  int64
		credits int64
	}
	deltas := make(map[string]accountDelta, len(accountIDs))
	for _, entry := range req.Entries {
		accountID := strings.ToLower(entry.AccountID)
		if accountCurrencies[accountID] != req.Currency {
			return StoredResponse{}, &requestFailure{StatusCode: 422, Message: domain.ErrCurrencyMismatch.Error()}
		}
		delta := deltas[accountID]
		if entry.Direction == domain.Debit {
			delta.debits += entry.Amount
		} else {
			delta.credits += entry.Amount
		}
		deltas[accountID] = delta
	}
	for _, accountID := range accountIDs {
		var currentDebits, currentCredits int64
		err := tx.QueryRow(ctx, `
			SELECT COALESCE(SUM(amount_minor) FILTER (WHERE direction = 'debit'), 0),
			       COALESCE(SUM(amount_minor) FILTER (WHERE direction = 'credit'), 0)
			FROM ledger_entries WHERE account_id = $1
		`, accountID).Scan(&currentDebits, &currentCredits)
		if err != nil {
			return StoredResponse{}, fmt.Errorf("read account totals before posting: %w", err)
		}
		delta := deltas[accountID]
		if currentDebits > math.MaxInt64-delta.debits ||
			currentCredits > math.MaxInt64-delta.credits {
			return StoredResponse{}, &requestFailure{StatusCode: 422, Message: domain.ErrBalanceOverflow.Error()}
		}
	}

	batchID, err := newUUID()
	if err != nil {
		return StoredResponse{}, fmt.Errorf("generate journal batch ID: %w", err)
	}
	var createdAt time.Time
	err = tx.QueryRow(ctx, `
		INSERT INTO journal_batches (id, client_id, idempotency_key, currency)
		VALUES ($1, $2, $3, $4)
		RETURNING created_at
	`, batchID, clientID, key, req.Currency).Scan(&createdAt)
	if err != nil {
		return StoredResponse{}, fmt.Errorf("create journal batch: %w", err)
	}
	for _, entry := range req.Entries {
		_, err := tx.Exec(ctx, `
			INSERT INTO ledger_entries (batch_id, account_id, currency, direction, amount_minor)
			VALUES ($1, $2, $3, $4, $5)
		`, batchID, entry.AccountID, req.Currency, entry.Direction, entry.Amount)
		if err != nil {
			return StoredResponse{}, fmt.Errorf("insert ledger entry: %w", err)
		}
	}
	response := domain.PostResponse{
		BatchID:    batchID,
		Currency:   req.Currency,
		EntryCount: len(req.Entries),
		CreatedAt:  createdAt.UTC().Format(time.RFC3339Nano),
	}
	body, err := json.Marshal(response)
	if err != nil {
		return StoredResponse{}, fmt.Errorf("encode posting response: %w", err)
	}
	responseHeaders := jsonResponseHeaders()
	headersJSON, err := json.Marshal(responseHeaders)
	if err != nil {
		return StoredResponse{}, fmt.Errorf("encode posting response headers: %w", err)
	}
	result, err := tx.Exec(ctx, `
		UPDATE idempotency_records
		SET state = 'completed', owner_token = NULL, lease_until = NULL,
		    response_status = 201, response_headers = $3::jsonb, response_body = $4,
		    updated_at = clock_timestamp()
		WHERE client_id = $1 AND idempotency_key = $2 AND owner_token = $5
	`, clientID, key, string(headersJSON), body, token)
	if err != nil {
		return StoredResponse{}, fmt.Errorf("complete idempotency record: %w", err)
	}
	if result.RowsAffected() != 1 {
		return StoredResponse{}, domain.ErrIdempotencyInProgress
	}
	if err := insertIdempotencyEvent(ctx, tx, clientID, key, "in_progress", "completed", "posting_committed"); err != nil {
		return StoredResponse{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		if isInvariantViolation(err) {
			return StoredResponse{}, &requestFailure{StatusCode: 422, Message: domain.ErrInvariantViolation.Error()}
		}
		return StoredResponse{}, fmt.Errorf("commit ledger posting: %w", err)
	}
	return StoredResponse{
		StatusCode:      201,
		Body:            body,
		ResponseHeaders: responseHeaders,
	}, nil
}

type requestFailure struct {
	StatusCode int
	Message    string
}

func (e *requestFailure) Error() string { return e.Message }

func jsonResponseHeaders() map[string]string {
	return map[string]string{"Content-Type": "application/json"}
}

func decodeResponseHeaders(encoded []byte) (map[string]string, error) {
	var headers map[string]string
	if err := json.Unmarshal(encoded, &headers); err != nil {
		return nil, err
	}
	if headers == nil {
		headers = make(map[string]string)
	}
	return headers, nil
}

func (r *Repository) failClaim(ctx context.Context, clientID, key, token string, status int, body []byte) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin idempotency failure transaction: %w", err)
	}
	defer tx.Rollback(ctx)
	if err := setTransactionTimeouts(ctx, tx); err != nil {
		return err
	}
	responseHeaders, err := json.Marshal(jsonResponseHeaders())
	if err != nil {
		return fmt.Errorf("encode failed response headers: %w", err)
	}
	result, err := tx.Exec(ctx, `
		UPDATE idempotency_records
		SET state = 'failed', owner_token = NULL, lease_until = NULL,
		    response_status = $4, response_headers = $5::jsonb, response_body = $6,
		    updated_at = clock_timestamp()
		WHERE client_id = $1 AND idempotency_key = $2
		  AND state = 'in_progress' AND owner_token = $3
	`, clientID, key, token, status, string(responseHeaders), body)
	if err != nil {
		return fmt.Errorf("mark idempotency request failed: %w", err)
	}
	if result.RowsAffected() != 1 {
		return domain.ErrIdempotencyInProgress
	}
	if err := insertIdempotencyEvent(ctx, tx, clientID, key, "in_progress", "failed", "deterministic_request_failure"); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit idempotency failure: %w", err)
	}
	return nil
}

func insertIdempotencyEvent(ctx context.Context, tx pgx.Tx, clientID, key, fromState, toState, reason string) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO idempotency_events (client_id, idempotency_key, from_state, to_state, reason)
		VALUES ($1, $2, NULLIF($3, ''), $4, $5)
	`, clientID, key, fromState, toState, reason)
	if err != nil {
		return fmt.Errorf("write idempotency audit event: %w", err)
	}
	return nil
}

func setTransactionTimeouts(ctx context.Context, tx pgx.Tx) error {
	if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout = '2s'`); err != nil {
		return fmt.Errorf("set transaction lock timeout: %w", err)
	}
	if _, err := tx.Exec(ctx, `SET LOCAL statement_timeout = '15s'`); err != nil {
		return fmt.Errorf("set transaction statement timeout: %w", err)
	}
	return nil
}

func (r *Repository) Ping(ctx context.Context) error {
	if err := r.pool.Ping(ctx); err != nil {
		return fmt.Errorf("ping PostgreSQL: %w", err)
	}
	return nil
}

func (r *Repository) SaveShadowReport(ctx context.Context, diff rollout.Diff) error {
	id, err := newUUID()
	if err != nil {
		return fmt.Errorf("generate shadow report ID: %w", err)
	}
	primary, err := json.Marshal(diff.Primary)
	if err != nil {
		return fmt.Errorf("encode primary shadow output: %w", err)
	}
	candidate, err := json.Marshal(diff.Candidate)
	if err != nil {
		return fmt.Errorf("encode candidate shadow output: %w", err)
	}
	summary, err := json.Marshal(map[string]any{
		"mismatch_samples": diff.MismatchSamples,
		"mismatch_count":   diff.MismatchCount,
		"v2_error":         diff.V2Error,
	})
	if err != nil {
		return fmt.Errorf("encode shadow diff summary: %w", err)
	}
	_, err = r.pool.Exec(ctx, `
		INSERT INTO shadow_reports
			(report_id, rollout_name, request_hash, primary_output, candidate_output,
			 matched, invariants_passed, candidate_version, event_id, v2_latency_us,
			 v2_error, mismatch_count, diff_summary)
		VALUES ($1, $2, $3, $4::jsonb, $5::jsonb, $6, $7, $8, $9, $10, NULLIF($11, ''), $12, $13::jsonb)
	`, id, diff.RolloutName, diff.RequestHash, string(primary), string(candidate),
		diff.Matched, diff.InvariantsPass, diff.CandidateVersion, diff.EventID,
		diff.V2LatencyUS, diff.V2Error, diff.MismatchCount, string(summary))
	if err != nil {
		return fmt.Errorf("persist shadow report: %w", err)
	}
	return nil
}

func (r *Repository) PromotionEvidence(ctx context.Context, rolloutName, candidateVersion string) (rollout.Evidence, error) {
	var evidence rollout.Evidence
	err := r.pool.QueryRow(ctx, `
		SELECT COUNT(*)::bigint,
		       COUNT(*) FILTER (WHERE NOT run.matched)::bigint,
		       COUNT(*) FILTER (WHERE NOT run.invariants_passed)::bigint,
		       COUNT(*) FILTER (WHERE run.v2_error IS NOT NULL AND btrim(run.v2_error) <> '')::bigint,
		       COALESCE(percentile_disc(0.99) WITHIN GROUP (ORDER BY run.v2_latency_us), 0)::bigint
		FROM shadow_diff_runs AS run
		JOIN rollout_configs AS config ON config.id = run.rollout_config_id
		WHERE config.rollout_name = $1 AND run.candidate_version = $2
	`, rolloutName, candidateVersion).Scan(
		&evidence.Samples,
		&evidence.Mismatches,
		&evidence.InvariantFailures,
		&evidence.Errors,
		&evidence.P99LatencyUS,
	)
	if err != nil {
		return rollout.Evidence{}, fmt.Errorf("query rollout evidence: %w", err)
	}
	return evidence, nil
}

func (r *Repository) GetRolloutConfig(ctx context.Context, rolloutName string) (domain.RolloutConfig, bool, error) {
	var config domain.RolloutConfig
	err := r.pool.QueryRow(ctx, `
		SELECT id::text, rollout_name, primary_version, candidate_version,
		       shadow_sampling_rate::double precision, canary_traffic_weight,
		       promotion_status, sample_count, mismatch_count, invariant_failure_count
		FROM rollout_configs
		WHERE rollout_name = $1
	`, rolloutName).Scan(
		&config.ID,
		&config.Name,
		&config.PrimaryVersion,
		&config.CandidateVersion,
		&config.ShadowSamplingRate,
		&config.CanaryTrafficWeight,
		&config.PromotionStatus,
		&config.SampleCount,
		&config.MismatchCount,
		&config.InvariantFailureCount,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.RolloutConfig{}, false, nil
	}
	if err != nil {
		return domain.RolloutConfig{}, false, fmt.Errorf("get rollout config: %w", err)
	}
	return config, true, nil
}

func (r *Repository) RollbackVersions(ctx context.Context, rolloutName string) (string, string, error) {
	config, exists, err := r.GetRolloutConfig(ctx, rolloutName)
	if err != nil {
		return "", "", err
	}
	if !exists {
		return "", "", fmt.Errorf("rollout %q does not exist", rolloutName)
	}
	switch config.PromotionStatus {
	case domain.RolloutShadowOnly:
		return config.PrimaryVersion, config.PrimaryVersion, nil
	case domain.RolloutCanary, domain.RolloutPromoted:
		var restoreVersion string
		err := r.pool.QueryRow(ctx, `
			SELECT from_version
			FROM rollout_transitions
			WHERE rollout_name = $1 AND state = 'canary' AND from_version IS NOT NULL
			ORDER BY transition_id DESC
			LIMIT 1
		`, rolloutName).Scan(&restoreVersion)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return "", "", fmt.Errorf("%w: rollout %q has no canary baseline", domain.ErrRolloutConflict, rolloutName)
			}
			return "", "", fmt.Errorf("load rollback target: %w", err)
		}
		return config.CandidateVersion, restoreVersion, nil
	case domain.RolloutRolledBack:
		return "", "", fmt.Errorf("%w: rollout %q is already rolled back", domain.ErrRolloutConflict, rolloutName)
	default:
		return "", "", fmt.Errorf("rollout %q has invalid state %q", rolloutName, config.PromotionStatus)
	}
}

func (r *Repository) RecordRolloutTransition(ctx context.Context, name, fromVersion, toVersion, state string, details any) error {
	if strings.TrimSpace(name) == "" || len(name) > 128 ||
		strings.TrimSpace(toVersion) == "" || len(toVersion) > 64 {
		return errors.New("rollout name and target version are required and must be within length limits")
	}
	switch state {
	case "shadow", "canary", "promoted", "rolled_back":
	default:
		return fmt.Errorf("invalid rollout state %q", state)
	}
	payload, err := json.Marshal(details)
	if err != nil {
		return fmt.Errorf("encode rollout transition details: %w", err)
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin rollout transition: %w", err)
	}
	defer tx.Rollback(ctx)
	if err := setTransactionTimeouts(ctx, tx); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, name); err != nil {
		return fmt.Errorf("lock rollout transition: %w", err)
	}
	var currentVersion, currentState string
	err = tx.QueryRow(ctx, `
		SELECT to_version, state FROM rollout_transitions
		WHERE rollout_name = $1
		ORDER BY transition_id DESC
		LIMIT 1
	`, name).Scan(&currentVersion, &currentState)
	hasCurrent := err == nil
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("read current rollout state: %w", err)
	}
	if hasCurrent {
		if fromVersion != currentVersion {
			return fmt.Errorf("%w: current=%s requested_from=%s", domain.ErrRolloutConflict, currentVersion, fromVersion)
		}
		if !rollout.CanTransition(rollout.State(currentState), rollout.State(state)) {
			return fmt.Errorf("%w: invalid transition %s -> %s", domain.ErrRolloutConflict, currentState, state)
		}
	} else if state != "shadow" && state != "canary" {
		return fmt.Errorf("%w: rollout %q must enter shadow or canary before %s", domain.ErrRolloutConflict, name, state)
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO rollout_transitions (rollout_name, from_version, to_version, state, details)
		VALUES ($1, NULLIF($2, ''), $3, $4, $5::jsonb)
	`, name, fromVersion, toVersion, state, string(payload))
	if err != nil {
		return fmt.Errorf("record rollout transition: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit rollout transition: %w", err)
	}
	return nil
}

func isSerializationFailure(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	return pgErr.Code == "40001" || pgErr.Code == "40P01"
}

func isInvariantViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23514"
}

func isLockTimeout(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "55P03"
}

func newUUID() (string, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", err
	}
	id[6] = (id[6] & 0x0f) | 0x40
	id[8] = (id[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", id[0:4], id[4:6], id[6:8], id[8:10], id[10:16]), nil
}
