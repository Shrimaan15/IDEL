package domain

import (
	"errors"
	"math"
	"testing"
)

func TestMoneyArithmeticAndPredicates(t *testing.T) {
	left := Money{AmountMinor: 125, Currency: "USD"}
	right := Money{AmountMinor: 75, Currency: "USD"}

	sum, err := left.Add(right)
	if err != nil {
		t.Fatal(err)
	}
	if sum.AmountMinor != 200 || sum.Currency != "USD" {
		t.Fatalf("unexpected sum: %+v", sum)
	}
	difference, err := left.Sub(right)
	if err != nil {
		t.Fatal(err)
	}
	if difference.AmountMinor != 50 || difference.Currency != "USD" {
		t.Fatalf("unexpected difference: %+v", difference)
	}
	negative, err := left.Negate()
	if err != nil {
		t.Fatal(err)
	}
	if negative.AmountMinor != -125 || negative.IsPositive() || negative.IsZero() {
		t.Fatalf("unexpected negation: %+v", negative)
	}
	if !(Money{AmountMinor: 0, Currency: "EUR"}).IsZero() {
		t.Fatal("zero-valued money was not recognized")
	}
	if !(Money{AmountMinor: 1, Currency: "EUR"}).IsPositive() {
		t.Fatal("positive money was not recognized")
	}
}

func TestMoneyArithmeticRejectsCurrencyMismatch(t *testing.T) {
	usd := Money{AmountMinor: 10, Currency: "USD"}
	eur := Money{AmountMinor: 10, Currency: "EUR"}
	if _, err := usd.Add(eur); !errors.Is(err, ErrCurrencyMismatch) {
		t.Fatalf("Add error = %v, want currency mismatch", err)
	}
	if _, err := usd.Sub(eur); !errors.Is(err, ErrCurrencyMismatch) {
		t.Fatalf("Sub error = %v, want currency mismatch", err)
	}
}

func TestMoneyArithmeticDetectsInt64Overflow(t *testing.T) {
	tests := []struct {
		name  string
		left  Money
		right *Money
		op    func(Money, Money) (Money, error)
	}{
		{
			name:  "addition positive overflow",
			left:  Money{AmountMinor: math.MaxInt64, Currency: "USD"},
			right: &Money{AmountMinor: 1, Currency: "USD"},
			op:    func(left, right Money) (Money, error) { return left.Add(right) },
		},
		{
			name:  "addition negative overflow",
			left:  Money{AmountMinor: math.MinInt64, Currency: "USD"},
			right: &Money{AmountMinor: -1, Currency: "USD"},
			op:    func(left, right Money) (Money, error) { return left.Add(right) },
		},
		{
			name:  "subtraction negative overflow",
			left:  Money{AmountMinor: math.MinInt64, Currency: "USD"},
			right: &Money{AmountMinor: 1, Currency: "USD"},
			op:    func(left, right Money) (Money, error) { return left.Sub(right) },
		},
		{
			name:  "subtraction positive overflow",
			left:  Money{AmountMinor: math.MaxInt64, Currency: "USD"},
			right: &Money{AmountMinor: -1, Currency: "USD"},
			op:    func(left, right Money) (Money, error) { return left.Sub(right) },
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := test.op(test.left, *test.right); !errors.Is(err, ErrMoneyOverflow) {
				t.Fatalf("error = %v, want money overflow", err)
			}
		})
	}

	if _, err := (Money{AmountMinor: math.MinInt64, Currency: "USD"}).Negate(); !errors.Is(err, ErrMoneyOverflow) {
		t.Fatalf("Negate error = %v, want money overflow", err)
	}
}
