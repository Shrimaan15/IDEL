package rollout

import (
	"context"
	"fmt"
	"math"
	"math/big"
	"strings"

	"github.com/Shrimaan15/IDEL/internal/domain"
)

type SettlementEvent struct {
	EventID                   string `json:"event_id"`
	IdempotencyKey            string `json:"idempotency_key,omitempty"`
	Currency                  string `json:"currency"`
	GrossAmountMinor          int64  `json:"gross_amount_minor"`
	PlatformFeeBPS            int64  `json:"platform_fee_bps"`
	ProcessingFeeBPS          int64  `json:"processing_fee_bps"`
	ProcessingFeeFixedMinor   int64  `json:"processing_fee_fixed_minor"`
	ReserveBPS                int64  `json:"reserve_bps"`
	ClearingAccountID         string `json:"clearing_account_id"`
	MerchantAccountID         string `json:"merchant_account_id"`
	PlatformRevenueAccountID  string `json:"platform_revenue_account_id"`
	ProcessorPayableAccountID string `json:"processor_payable_account_id"`
	ReserveAccountID          string `json:"reserve_account_id"`
}

type CandidateBug string

const (
	BugNone           CandidateBug = ""
	BugOffByOne       CandidateBug = "off-by-one"
	BugWrongRounding  CandidateBug = "wrong-rounding"
	BugCurrencyRule   CandidateBug = "missing-currency-rule"
	BugAccountMapping CandidateBug = "wrong-account-mapping"
)

type SettlementCalculator interface {
	Calculate(context.Context, SettlementEvent) (Output, error)
}

type FeeSplitV1 struct{}

func (FeeSplitV1) Calculate(ctx context.Context, event SettlementEvent) (Output, error) {
	return calculateSettlement(ctx, event, BugNone, false)
}

type FeeSplitV2 struct {
	Bug CandidateBug
}

func (v FeeSplitV2) Calculate(ctx context.Context, event SettlementEvent) (Output, error) {
	if v.Bug != BugNone && v.Bug != BugOffByOne && v.Bug != BugWrongRounding &&
		v.Bug != BugCurrencyRule && v.Bug != BugAccountMapping {
		return Output{}, fmt.Errorf("unknown candidate bug %q", v.Bug)
	}
	return calculateSettlement(ctx, event, v.Bug, true)
}

func NewSettlementCalculator(version string) (SettlementCalculator, error) {
	switch version {
	case "v1":
		return FeeSplitV1{}, nil
	case "v2", "v2-clean":
		return FeeSplitV2{}, nil
	case "v2-bug-off-by-one":
		return FeeSplitV2{Bug: BugOffByOne}, nil
	case "v2-bug-rounding":
		return FeeSplitV2{Bug: BugWrongRounding}, nil
	case "v2-bug-currency":
		return FeeSplitV2{Bug: BugCurrencyRule}, nil
	case "v2-bug-account-mapping":
		return FeeSplitV2{Bug: BugAccountMapping}, nil
	default:
		return nil, fmt.Errorf("unknown settlement candidate version %q", version)
	}
}

func calculateSettlement(ctx context.Context, event SettlementEvent, bug CandidateBug, candidate bool) (Output, error) {
	if err := ctx.Err(); err != nil {
		return Output{}, err
	}
	output := Output{Currency: event.Currency, Status: "rejected"}
	if strings.TrimSpace(event.EventID) == "" {
		output.Reason = "missing_event_id"
		return output, nil
	}
	if candidate && bug == BugCurrencyRule {
		if !isUpperCurrencyCode(event.Currency) {
			output.Reason = "invalid_currency"
			return output, nil
		}
	} else if _, err := domain.ParseCurrency(event.Currency); err != nil {
		output.Reason = "invalid_currency"
		return output, nil
	}
	if event.GrossAmountMinor <= 0 {
		output.Reason = "invalid_gross_amount"
		return output, nil
	}
	if event.PlatformFeeBPS < 0 || event.PlatformFeeBPS > 10_000 ||
		event.ProcessingFeeBPS < 0 || event.ProcessingFeeBPS > 10_000 ||
		event.ReserveBPS < 0 || event.ReserveBPS > 10_000 ||
		event.ProcessingFeeFixedMinor < 0 {
		output.Reason = "invalid_fee_configuration"
		return output, nil
	}
	if event.ClearingAccountID == "" || event.MerchantAccountID == "" ||
		event.PlatformRevenueAccountID == "" || event.ProcessorPayableAccountID == "" ||
		event.ReserveAccountID == "" {
		output.Reason = "missing_account_mapping"
		return output, nil
	}
	for _, accountID := range []string{
		event.ClearingAccountID,
		event.MerchantAccountID,
		event.PlatformRevenueAccountID,
		event.ProcessorPayableAccountID,
		event.ReserveAccountID,
	} {
		if !domain.IsValidUUID(accountID) {
			output.Reason = "invalid_account_mapping"
			return output, nil
		}
	}

	rounding := roundingHalfUp
	if candidate && bug == BugWrongRounding {
		rounding = roundingFloor
	}
	platformFee, err := feeForRate(event.GrossAmountMinor, event.PlatformFeeBPS, rounding)
	if err != nil {
		output.Reason = "fee_overflow"
		return output, nil
	}
	processingFee, err := feeForRate(event.GrossAmountMinor, event.ProcessingFeeBPS, rounding)
	if err != nil {
		output.Reason = "fee_overflow"
		return output, nil
	}
	processingFee, ok := checkedAdd(processingFee, event.ProcessingFeeFixedMinor)
	if !ok {
		output.Reason = "fee_overflow"
		return output, nil
	}
	reserve, err := feeForRate(event.GrossAmountMinor, event.ReserveBPS, rounding)
	if err != nil {
		output.Reason = "fee_overflow"
		return output, nil
	}
	deductions, ok := checkedAdd(platformFee, processingFee)
	if ok {
		deductions, ok = checkedAdd(deductions, reserve)
	}
	if !ok || deductions > event.GrossAmountMinor {
		output.Reason = "fees_exceed_gross"
		return output, nil
	}
	merchantNet := event.GrossAmountMinor - deductions
	if candidate && bug == BugOffByOne && merchantNet > 0 {
		platformFee++
		merchantNet--
	}

	platformAccount := event.PlatformRevenueAccountID
	if candidate && bug == BugAccountMapping {
		platformAccount = event.ProcessorPayableAccountID
	}
	postings := []domain.RequestPosting{
		{AccountID: event.ClearingAccountID, Direction: domain.Debit, Amount: event.GrossAmountMinor},
	}
	appendCredit := func(accountID string, amount int64) {
		if amount > 0 {
			postings = append(postings, domain.RequestPosting{
				AccountID: accountID, Direction: domain.Credit, Amount: amount,
			})
		}
	}
	appendCredit(event.MerchantAccountID, merchantNet)
	appendCredit(platformAccount, platformFee)
	appendCredit(event.ProcessorPayableAccountID, processingFee)
	appendCredit(event.ReserveAccountID, reserve)

	output.Status = "accepted"
	output.Reason = "settled"
	output.GrossAmountMinor = event.GrossAmountMinor
	output.PlatformFeeMinor = platformFee
	output.ProcessingFeeMinor = processingFee
	output.ReserveHoldbackMinor = reserve
	output.MerchantNetMinor = merchantNet
	output.Postings = postings
	output.EntryCount = len(postings)
	output.DebitTotal = event.GrossAmountMinor
	output.CreditTotal = event.GrossAmountMinor
	accounts := make(map[string]accountTotals, len(postings))
	for _, posting := range postings {
		account := accounts[posting.AccountID]
		account.AccountID = posting.AccountID
		if posting.Direction == domain.Debit {
			account.DebitsMinor = posting.Amount
		} else {
			account.CreditsMinor, ok = checkedAdd(account.CreditsMinor, posting.Amount)
			if !ok {
				return Output{}, domain.ErrMoneyOverflow
			}
		}
		accounts[posting.AccountID] = account
	}
	output.PostingFingerprint, err = fingerprintAccounts(accounts)
	if err != nil {
		return Output{}, err
	}
	return output, nil
}

type roundingMode uint8

const (
	roundingFloor roundingMode = iota
	roundingHalfUp
)

func feeForRate(amount, basisPoints int64, mode roundingMode) (int64, error) {
	numerator := new(big.Int).Mul(big.NewInt(amount), big.NewInt(basisPoints))
	denominator := big.NewInt(10_000)
	quotient, remainder := new(big.Int), new(big.Int)
	quotient.QuoRem(numerator, denominator, remainder)
	if mode == roundingHalfUp && new(big.Int).Lsh(remainder, 1).Cmp(denominator) >= 0 {
		quotient.Add(quotient, big.NewInt(1))
	}
	if !quotient.IsInt64() {
		return 0, domain.ErrMoneyOverflow
	}
	return quotient.Int64(), nil
}

func checkedAdd(left, right int64) (int64, bool) {
	if (right > 0 && left > math.MaxInt64-right) ||
		(right < 0 && left < math.MinInt64-right) {
		return 0, false
	}
	return left + right, true
}

func isUpperCurrencyCode(code string) bool {
	if len(code) != 3 {
		return false
	}
	for _, character := range code {
		if character < 'A' || character > 'Z' {
			return false
		}
	}
	return true
}
