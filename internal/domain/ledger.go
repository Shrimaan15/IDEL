package domain

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"
)

type Direction string

const (
	Debit  Direction = "debit"
	Credit Direction = "credit"
)

type AccountType string

const (
	AccountAsset     AccountType = "asset"
	AccountLiability AccountType = "liability"
	AccountEquity    AccountType = "equity"
	AccountRevenue   AccountType = "revenue"
	AccountExpense   AccountType = "expense"
)

type AccountStatus string

const (
	AccountActive AccountStatus = "active"
	AccountFrozen AccountStatus = "frozen"
	AccountClosed AccountStatus = "closed"
)

type Account struct {
	ID          string        `json:"id"`
	Code        string        `json:"code"`
	Name        string        `json:"name"`
	AccountType AccountType   `json:"account_type"`
	Currency    Currency      `json:"currency"`
	Status      AccountStatus `json:"status"`
}

type CreateAccountRequest struct {
	Code        string      `json:"code"`
	Name        string      `json:"name"`
	AccountType AccountType `json:"account_type"`
	Currency    string      `json:"currency"`
}

type Posting struct {
	AccountID string    `json:"account_id"`
	Direction Direction `json:"direction"`
	Money     Money     `json:"money"`
}

type RequestPosting struct {
	AccountID string    `json:"account_id"`
	Direction Direction `json:"direction"`
	Amount    int64     `json:"amount_minor"`
}

type PostRequest struct {
	Currency string           `json:"currency"`
	Entries  []RequestPosting `json:"entries"`
}

type JournalCommand struct {
	IdempotencyKey string         `json:"idempotency_key"`
	ExternalRef    string         `json:"external_ref,omitempty"`
	Description    string         `json:"description"`
	Postings       []Posting      `json:"postings"`
	Metadata       map[string]any `json:"metadata,omitempty"`
}

type JournalStatus string

const (
	JournalPosted   JournalStatus = "posted"
	JournalReversed JournalStatus = "reversed"
)

type JournalEntry struct {
	ID                 string         `json:"id"`
	ExternalRef        string         `json:"external_ref,omitempty"`
	ReversalOf         string         `json:"reversal_of,omitempty"`
	Description        string         `json:"description"`
	Currency           string         `json:"currency"`
	Status             JournalStatus  `json:"status"`
	Metadata           map[string]any `json:"metadata"`
	Postings           []Posting      `json:"postings"`
	PostedAt           time.Time      `json:"posted_at"`
	CreatedAt          time.Time      `json:"created_at"`
	IdempotencyOutcome string         `json:"-"`
}

type AccountBalance struct {
	AccountID          string    `json:"account_id"`
	Currency           string    `json:"currency"`
	DebitTotalMinor    int64     `json:"debit_total_minor"`
	CreditTotalMinor   int64     `json:"credit_total_minor"`
	PostedBalanceMinor int64     `json:"posted_balance_minor"`
	Version            int64     `json:"version"`
	UpdatedAt          time.Time `json:"updated_at"`
}

// CurrencyAuditTotal stores exact decimal totals because ledger-wide sums can exceed int64.
type CurrencyAuditTotal struct {
	Currency         string `json:"currency"`
	DebitTotalMinor  string `json:"debit_total_minor"`
	CreditTotalMinor string `json:"credit_total_minor"`
}

type AuditDiscrepancy struct {
	Kind                       string `json:"kind"`
	Currency                   string `json:"currency,omitempty"`
	JournalEntryID             string `json:"journal_entry_id,omitempty"`
	AccountID                  string `json:"account_id,omitempty"`
	ExpectedDebitTotalMinor    string `json:"expected_debit_total_minor,omitempty"`
	ActualDebitTotalMinor      string `json:"actual_debit_total_minor,omitempty"`
	ExpectedCreditTotalMinor   string `json:"expected_credit_total_minor,omitempty"`
	ActualCreditTotalMinor     string `json:"actual_credit_total_minor,omitempty"`
	ExpectedPostedBalanceMinor string `json:"expected_posted_balance_minor,omitempty"`
	ActualPostedBalanceMinor   string `json:"actual_posted_balance_minor,omitempty"`
	Detail                     string `json:"detail,omitempty"`
}

type LedgerAuditReport struct {
	Balanced       bool                 `json:"balanced"`
	CurrencyTotals []CurrencyAuditTotal `json:"currency_totals"`
	Discrepancies  []AuditDiscrepancy   `json:"discrepancies"`
}

type RolloutStatus string

const (
	RolloutShadowOnly RolloutStatus = "shadow_only"
	RolloutCanary     RolloutStatus = "canary"
	RolloutPromoted   RolloutStatus = "promoted"
	RolloutRolledBack RolloutStatus = "rolled_back"
)

type RolloutConfig struct {
	ID                    string        `json:"id"`
	Name                  string        `json:"name"`
	PrimaryVersion        string        `json:"primary_version"`
	CandidateVersion      string        `json:"candidate_version"`
	ShadowSamplingRate    float64       `json:"shadow_sampling_rate"`
	CanaryTrafficWeight   int           `json:"canary_traffic_weight"`
	PromotionStatus       RolloutStatus `json:"promotion_status"`
	SampleCount           int64         `json:"sample_count"`
	MismatchCount         int64         `json:"mismatch_count"`
	InvariantFailureCount int64         `json:"invariant_failure_count"`
}

type ShadowDiffRun struct {
	ID               string         `json:"id"`
	RolloutConfigID  string         `json:"rollout_config_id"`
	RequestHash      string         `json:"request_hash"`
	PrimaryOutput    map[string]any `json:"primary_output"`
	CandidateOutput  map[string]any `json:"candidate_output"`
	Matched          bool           `json:"matched"`
	InvariantsPassed bool           `json:"invariants_passed"`
	MismatchCount    int64          `json:"mismatch_count"`
	CreatedAt        time.Time      `json:"created_at"`
}

type PostResponse struct {
	BatchID    string `json:"batch_id"`
	Currency   string `json:"currency"`
	EntryCount int    `json:"entry_count"`
	CreatedAt  string `json:"created_at"`
}

type PostResult struct {
	StatusCode         int               `json:"status_code"`
	Body               json.RawMessage   `json:"body"`
	ResponseHeaders    map[string]string `json:"response_headers,omitempty"`
	Replayed           bool              `json:"replayed"`
	IdempotencyOutcome string            `json:"-"`
}

type Balance struct {
	AccountID     string `json:"account_id"`
	Currency      string `json:"currency"`
	DebitsMinor   int64  `json:"debits_minor"`
	CreditsMinor  int64  `json:"credits_minor"`
	NetDebitMinor int64  `json:"net_debit_minor"`
}

func ValidateCreateAccountRequest(req CreateAccountRequest) error {
	if code := strings.TrimSpace(req.Code); code == "" || len(code) > 255 {
		return fmt.Errorf("%w: account code must contain 1 to 255 characters", ErrInvalidRequest)
	}
	if name := strings.TrimSpace(req.Name); name == "" || len(name) > 200 {
		return fmt.Errorf("%w: account name must contain 1 to 200 characters", ErrInvalidRequest)
	}
	switch req.AccountType {
	case AccountAsset, AccountLiability, AccountEquity, AccountRevenue, AccountExpense:
	default:
		return fmt.Errorf("%w: invalid account type %q", ErrInvalidRequest, req.AccountType)
	}
	if _, err := ParseCurrency(req.Currency); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidRequest, err)
	}
	return nil
}

func ValidatePostRequest(req PostRequest) error {
	if len(req.Entries) > 1000 {
		return fmt.Errorf("%w: entries must contain no more than 1000 postings", ErrInvalidRequest)
	}
	postings := make([]Posting, 0, len(req.Entries))
	for i, entry := range req.Entries {
		if !validUUID(entry.AccountID) {
			return fmt.Errorf("%w: entries[%d].account_id must be a UUID", ErrInvalidRequest, i)
		}
		postings = append(postings, Posting{
			AccountID: entry.AccountID,
			Direction: entry.Direction,
			Money:     Money{AmountMinor: entry.Amount, Currency: req.Currency},
		})
	}
	if _, err := ValidateBalancedPostings(postings); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidRequest, err)
	}
	return nil
}

func ValidateBalancedPostings(postings []Posting) (string, error) {
	if len(postings) < 2 {
		return "", fmt.Errorf("%w: at least two postings are required", ErrInvalidRequest)
	}
	currency := ""
	var debits, credits int64
	for index, posting := range postings {
		if !validUUID(posting.AccountID) {
			return "", fmt.Errorf("%w: postings[%d].account_id must be a UUID", ErrInvalidRequest, index)
		}
		if !posting.Money.IsPositive() {
			return "", fmt.Errorf("%w: postings[%d]", ErrInvalidAmount, index)
		}
		parsedCurrency, err := ParseCurrency(posting.Money.Currency)
		if err != nil {
			return "", fmt.Errorf("%w: postings[%d]: %v", ErrInvalidCurrency, index, err)
		}
		if currency == "" {
			currency = parsedCurrency
		} else if currency != parsedCurrency {
			return "", fmt.Errorf("%w: journal entries must use one currency", ErrCurrencyMismatch)
		}

		var total *int64
		switch posting.Direction {
		case Debit:
			total = &debits
		case Credit:
			total = &credits
		default:
			return "", fmt.Errorf("%w: postings[%d] has invalid direction", ErrInvalidRequest, index)
		}
		if posting.Money.AmountMinor > math.MaxInt64-*total {
			return "", ErrMoneyOverflow
		}
		*total += posting.Money.AmountMinor
	}
	if debits != credits {
		return "", ErrUnbalancedEntry
	}
	return currency, nil
}

func IsValidUUID(value string) bool {
	return validUUID(value)
}

func validUUID(value string) bool {
	if len(value) != 36 || value[8] != '-' || value[13] != '-' || value[18] != '-' || value[23] != '-' {
		return false
	}
	for index := 0; index < len(value); index++ {
		if index == 8 || index == 13 || index == 18 || index == 23 {
			continue
		}
		character := value[index]
		if !((character >= '0' && character <= '9') ||
			(character >= 'a' && character <= 'f') ||
			(character >= 'A' && character <= 'F')) {
			return false
		}
	}
	version := value[14]
	if version < '1' || version > '8' {
		return false
	}
	variant := value[19]
	return variant == '8' || variant == '9' ||
		variant == 'a' || variant == 'A' || variant == 'b' || variant == 'B'
}
