package domain

import (
	"fmt"
	"math"
	"strings"

	"golang.org/x/text/currency"
)

type Currency = string

func ParseCurrency(code string) (Currency, error) {
	if code != strings.ToUpper(code) {
		return "", fmt.Errorf("%w: currency code must use uppercase ISO-4217 notation", ErrInvalidCurrency)
	}
	unit, err := currency.ParseISO(code)
	if err != nil {
		return "", fmt.Errorf("%w: currency must be a recognized ISO-4217 code: %v", ErrInvalidCurrency, err)
	}
	return unit.String(), nil
}

type Money struct {
	AmountMinor int64  `json:"amount_minor"`
	Currency    string `json:"currency"`
}

func (m Money) Add(other Money) (Money, error) {
	if m.Currency != other.Currency {
		return Money{}, ErrCurrencyMismatch
	}
	if _, err := ParseCurrency(m.Currency); err != nil {
		return Money{}, err
	}
	if (other.AmountMinor > 0 && m.AmountMinor > math.MaxInt64-other.AmountMinor) ||
		(other.AmountMinor < 0 && m.AmountMinor < math.MinInt64-other.AmountMinor) {
		return Money{}, ErrMoneyOverflow
	}
	return Money{AmountMinor: m.AmountMinor + other.AmountMinor, Currency: m.Currency}, nil
}

func (m Money) Sub(other Money) (Money, error) {
	if m.Currency != other.Currency {
		return Money{}, ErrCurrencyMismatch
	}
	if _, err := ParseCurrency(m.Currency); err != nil {
		return Money{}, err
	}
	if (other.AmountMinor > 0 && m.AmountMinor < math.MinInt64+other.AmountMinor) ||
		(other.AmountMinor < 0 && m.AmountMinor > math.MaxInt64+other.AmountMinor) {
		return Money{}, ErrMoneyOverflow
	}
	return Money{AmountMinor: m.AmountMinor - other.AmountMinor, Currency: m.Currency}, nil
}

func (m Money) Negate() (Money, error) {
	if _, err := ParseCurrency(m.Currency); err != nil {
		return Money{}, err
	}
	if m.AmountMinor == math.MinInt64 {
		return Money{}, ErrMoneyOverflow
	}
	return Money{AmountMinor: -m.AmountMinor, Currency: m.Currency}, nil
}

func (m Money) IsPositive() bool {
	return m.AmountMinor > 0
}

func (m Money) IsZero() bool {
	return m.AmountMinor == 0
}
