package domain

import (
	"errors"
	"math"
	"strings"
	"testing"
)

func TestValidatePostRequestRequiresBalancedPositiveAmounts(t *testing.T) {
	valid := PostRequest{
		Currency: "INR",
		Entries: []RequestPosting{
			{AccountID: "123e4567-e89b-42d3-a456-426614174000", Direction: Debit, Amount: 250},
			{AccountID: "123e4567-e89b-42d3-a456-426614174001", Direction: Credit, Amount: 250},
		},
	}
	if err := ValidatePostRequest(valid); err != nil {
		t.Fatalf("valid balanced request rejected: %v", err)
	}
	valid.Entries[1].Amount = 249
	if err := ValidatePostRequest(valid); !errors.Is(err, ErrUnbalancedBatch) {
		t.Fatalf("expected unbalanced error, got %v", err)
	}
	valid.Entries[1].Amount = 250
	valid.Entries[0].Amount = 0
	if err := ValidatePostRequest(valid); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("expected invalid amount error, got %v", err)
	}
}

func TestValidatePostRequestRejectsInvalidCurrencyAndOverflow(t *testing.T) {
	req := PostRequest{
		Currency: "usd",
		Entries: []RequestPosting{
			{AccountID: "123e4567-e89b-42d3-a456-426614174000", Direction: Debit, Amount: 1},
			{AccountID: "123e4567-e89b-42d3-a456-426614174001", Direction: Credit, Amount: 1},
		},
	}
	if err := ValidatePostRequest(req); !errors.Is(err, ErrInvalidRequest) || !strings.Contains(err.Error(), "currency") {
		t.Fatalf("expected currency validation error, got %v", err)
	}
	req.Currency = "USD"
	req.Entries[0].Amount = math.MaxInt64
	req.Entries = append(req.Entries, RequestPosting{
		AccountID: "123e4567-e89b-42d3-a456-426614174002", Direction: Debit, Amount: 1,
	})
	if err := ValidatePostRequest(req); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("expected overflow/imbalance validation error, got %v", err)
	}
}

func TestParseCurrencyRejectsUnknownISOCode(t *testing.T) {
	if _, err := ParseCurrency("ZZZ"); err == nil {
		t.Fatal("expected unknown currency code to be rejected")
	}
}

func TestValidateCreateAccountRequestRequiresExplicitAccountDetails(t *testing.T) {
	valid := CreateAccountRequest{
		Code: "asset:cash:usd", Name: "cash", AccountType: AccountAsset, Currency: "USD",
	}
	if err := ValidateCreateAccountRequest(valid); err != nil {
		t.Fatalf("valid account request rejected: %v", err)
	}

	tests := []CreateAccountRequest{
		{Name: "cash", AccountType: AccountAsset, Currency: "USD"},
		{Code: "asset:cash:usd", Name: "cash", Currency: "USD"},
		{Code: "asset:cash:usd", Name: "cash", AccountType: AccountAsset, Currency: "usd"},
	}
	for _, test := range tests {
		if err := ValidateCreateAccountRequest(test); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("invalid account request error = %v, want invalid request", err)
		}
	}
}

func TestValidateBalancedPostings(t *testing.T) {
	const debitAccount = "123e4567-e89b-42d3-a456-426614174000"
	const creditAccount = "123e4567-e89b-42d3-a456-426614174001"
	tests := []struct {
		name      string
		postings  []Posting
		wantError error
	}{
		{
			name: "balanced",
			postings: []Posting{
				{AccountID: debitAccount, Direction: Debit, Money: Money{AmountMinor: 101, Currency: "USD"}},
				{AccountID: creditAccount, Direction: Credit, Money: Money{AmountMinor: 101, Currency: "USD"}},
			},
		},
		{
			name: "unbalanced by one minor unit",
			postings: []Posting{
				{AccountID: debitAccount, Direction: Debit, Money: Money{AmountMinor: 101, Currency: "USD"}},
				{AccountID: creditAccount, Direction: Credit, Money: Money{AmountMinor: 100, Currency: "USD"}},
			},
			wantError: ErrUnbalancedEntry,
		},
		{
			name: "zero amount",
			postings: []Posting{
				{AccountID: debitAccount, Direction: Debit, Money: Money{AmountMinor: 0, Currency: "USD"}},
				{AccountID: creditAccount, Direction: Credit, Money: Money{AmountMinor: 0, Currency: "USD"}},
			},
			wantError: ErrInvalidAmount,
		},
		{
			name: "negative amount",
			postings: []Posting{
				{AccountID: debitAccount, Direction: Debit, Money: Money{AmountMinor: -1, Currency: "USD"}},
				{AccountID: creditAccount, Direction: Credit, Money: Money{AmountMinor: -1, Currency: "USD"}},
			},
			wantError: ErrInvalidAmount,
		},
		{name: "empty postings", wantError: ErrInvalidRequest},
		{
			name: "single posting",
			postings: []Posting{
				{AccountID: debitAccount, Direction: Debit, Money: Money{AmountMinor: 1, Currency: "USD"}},
			},
			wantError: ErrInvalidRequest,
		},
		{
			name: "mixed currencies",
			postings: []Posting{
				{AccountID: debitAccount, Direction: Debit, Money: Money{AmountMinor: 100, Currency: "USD"}},
				{AccountID: creditAccount, Direction: Credit, Money: Money{AmountMinor: 100, Currency: "EUR"}},
			},
			wantError: ErrCurrencyMismatch,
		},
		{
			name: "sum overflow",
			postings: []Posting{
				{AccountID: debitAccount, Direction: Debit, Money: Money{AmountMinor: math.MaxInt64, Currency: "USD"}},
				{AccountID: debitAccount, Direction: Debit, Money: Money{AmountMinor: 1, Currency: "USD"}},
				{AccountID: creditAccount, Direction: Credit, Money: Money{AmountMinor: math.MaxInt64, Currency: "USD"}},
			},
			wantError: ErrMoneyOverflow,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			currency, err := ValidateBalancedPostings(test.postings)
			if !errors.Is(err, test.wantError) {
				t.Fatalf("error = %v, want %v", err, test.wantError)
			}
			if test.wantError == nil && currency != "USD" {
				t.Fatalf("currency = %q, want USD", currency)
			}
		})
	}
}
