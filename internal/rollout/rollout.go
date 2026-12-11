package rollout

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/Shrimaan15/IDEL/internal/domain"
	"github.com/Shrimaan15/IDEL/internal/idempotency"
)

type Output struct {
	Currency             string                  `json:"currency"`
	Status               string                  `json:"status,omitempty"`
	Reason               string                  `json:"reason,omitempty"`
	GrossAmountMinor     int64                   `json:"gross_amount_minor,omitempty"`
	PlatformFeeMinor     int64                   `json:"platform_fee_minor,omitempty"`
	ProcessingFeeMinor   int64                   `json:"processing_fee_minor,omitempty"`
	ReserveHoldbackMinor int64                   `json:"reserve_holdback_minor,omitempty"`
	MerchantNetMinor     int64                   `json:"merchant_net_minor,omitempty"`
	DebitTotal           int64                   `json:"debit_total_minor"`
	CreditTotal          int64                   `json:"credit_total_minor"`
	EntryCount           int                     `json:"entry_count"`
	PostingFingerprint   string                  `json:"posting_fingerprint"`
	Postings             []domain.RequestPosting `json:"postings,omitempty"`
}

type accountTotals struct {
	AccountID    string `json:"account_id"`
	DebitsMinor  int64  `json:"debits_minor"`
	CreditsMinor int64  `json:"credits_minor"`
}

type State string

const (
	StateShadow     State = "shadow"
	StateCanary     State = "canary"
	StatePromoted   State = "promoted"
	StateRolledBack State = "rolled_back"
)

func CanTransition(from, to State) bool {
	switch from {
	case StateShadow:
		return to == StateShadow || to == StateCanary || to == StateRolledBack
	case StateCanary:
		return to == StatePromoted || to == StateRolledBack
	case StatePromoted:
		return to == StateRolledBack
	case StateRolledBack:
		return to == StateShadow || to == StateCanary
	default:
		return false
	}
}

type Path interface {
	Evaluate(domain.PostRequest) (Output, error)
}

type Registry struct {
	paths map[string]Path
}

type TrafficController struct {
	CandidatePercent uint8
}

func (c TrafficController) UsesCandidate(rolloutName, requestKey string) (bool, error) {
	if c.CandidatePercent > 100 {
		return false, errors.New("candidate traffic percentage must be between 0 and 100")
	}
	if rolloutName == "" || requestKey == "" {
		return false, errors.New("rollout name and request key are required for stable traffic assignment")
	}
	sum := sha256.Sum256([]byte(rolloutName + "\x00" + requestKey))
	bucket := binary.BigEndian.Uint64(sum[:8]) % 100
	return bucket < uint64(c.CandidatePercent), nil
}

func ShouldSample(rolloutName, eventID string, sampleRate float64) (bool, error) {
	if rolloutName == "" || eventID == "" || math.IsNaN(sampleRate) ||
		math.IsInf(sampleRate, 0) || sampleRate < 0 || sampleRate > 1 {
		return false, errors.New("rollout, event ID, and a sample rate between 0 and 1 are required")
	}
	if sampleRate == 0 {
		return false, nil
	}
	if sampleRate == 1 {
		return true, nil
	}
	sum := sha256.Sum256([]byte(rolloutName + "\x00" + eventID))
	bucket := binary.BigEndian.Uint64(sum[:8])
	return float64(bucket)/float64(math.MaxUint64) < sampleRate, nil
}

func NewRegistry(paths map[string]Path) (Registry, error) {
	if len(paths) == 0 {
		return Registry{}, errors.New("at least one candidate path is required")
	}
	registered := make(map[string]Path, len(paths))
	for name, path := range paths {
		if name == "" || path == nil {
			return Registry{}, errors.New("path names and implementations are required")
		}
		registered[name] = path
	}
	return Registry{paths: registered}, nil
}

func (r Registry) Resolve(name string) (Path, error) {
	path, exists := r.paths[name]
	if !exists {
		return nil, fmt.Errorf("rollout path %q is not registered", name)
	}
	return path, nil
}

type RequestTransformer interface {
	Transform(domain.PostRequest) (domain.PostRequest, error)
}

type DeterministicPath struct{}

func (DeterministicPath) Transform(req domain.PostRequest) (domain.PostRequest, error) {
	if err := domain.ValidatePostRequest(req); err != nil {
		return domain.PostRequest{}, err
	}
	req.Entries = append([]domain.RequestPosting(nil), req.Entries...)
	return req, nil
}

func (DeterministicPath) Evaluate(req domain.PostRequest) (Output, error) {
	if err := domain.ValidatePostRequest(req); err != nil {
		return Output{}, err
	}
	output := Output{Currency: req.Currency, EntryCount: len(req.Entries)}
	accounts := make(map[string]accountTotals, len(req.Entries))
	for _, entry := range req.Entries {
		account := accounts[entry.AccountID]
		account.AccountID = entry.AccountID
		if entry.Direction == domain.Debit {
			var ok bool
			output.DebitTotal, ok = checkedAdd(output.DebitTotal, entry.Amount)
			if !ok {
				return Output{}, domain.ErrMoneyOverflow
			}
			account.DebitsMinor, ok = checkedAdd(account.DebitsMinor, entry.Amount)
			if !ok {
				return Output{}, domain.ErrMoneyOverflow
			}
		} else {
			var ok bool
			output.CreditTotal, ok = checkedAdd(output.CreditTotal, entry.Amount)
			if !ok {
				return Output{}, domain.ErrMoneyOverflow
			}
			account.CreditsMinor, ok = checkedAdd(account.CreditsMinor, entry.Amount)
			if !ok {
				return Output{}, domain.ErrMoneyOverflow
			}
		}
		accounts[entry.AccountID] = account
	}
	fingerprint, err := fingerprintAccounts(accounts)
	if err != nil {
		return Output{}, err
	}
	output.PostingFingerprint = fingerprint
	return output, nil
}

type GroupedPath struct{}

func (GroupedPath) Transform(req domain.PostRequest) (domain.PostRequest, error) {
	if err := domain.ValidatePostRequest(req); err != nil {
		return domain.PostRequest{}, err
	}
	type postingKey struct {
		accountID string
		direction domain.Direction
	}
	grouped := make(map[postingKey]int64, len(req.Entries))
	for _, entry := range req.Entries {
		key := postingKey{accountID: entry.AccountID, direction: entry.Direction}
		amount, ok := checkedAdd(grouped[key], entry.Amount)
		if !ok {
			return domain.PostRequest{}, domain.ErrMoneyOverflow
		}
		grouped[key] = amount
	}
	keys := make([]postingKey, 0, len(grouped))
	for key := range grouped {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].accountID != keys[j].accountID {
			return keys[i].accountID < keys[j].accountID
		}
		return keys[i].direction < keys[j].direction
	})
	normalized := domain.PostRequest{Currency: req.Currency}
	for _, key := range keys {
		normalized.Entries = append(normalized.Entries, domain.RequestPosting{
			AccountID: key.accountID,
			Direction: key.direction,
			Amount:    grouped[key],
		})
	}
	return normalized, nil
}

func (GroupedPath) Evaluate(req domain.PostRequest) (Output, error) {
	if err := domain.ValidatePostRequest(req); err != nil {
		return Output{}, err
	}
	type postingKey struct {
		accountID string
		direction domain.Direction
	}
	grouped := make(map[postingKey]int64, len(req.Entries))
	for _, entry := range req.Entries {
		key := postingKey{accountID: entry.AccountID, direction: entry.Direction}
		amount, ok := checkedAdd(grouped[key], entry.Amount)
		if !ok {
			return Output{}, domain.ErrMoneyOverflow
		}
		grouped[key] = amount
	}
	output := Output{Currency: req.Currency, EntryCount: len(req.Entries)}
	accounts := make(map[string]accountTotals, len(grouped))
	for key, amount := range grouped {
		account := accounts[key.accountID]
		account.AccountID = key.accountID
		if key.direction == domain.Debit {
			var ok bool
			output.DebitTotal, ok = checkedAdd(output.DebitTotal, amount)
			if !ok {
				return Output{}, domain.ErrMoneyOverflow
			}
			account.DebitsMinor, ok = checkedAdd(account.DebitsMinor, amount)
			if !ok {
				return Output{}, domain.ErrMoneyOverflow
			}
		} else {
			var ok bool
			output.CreditTotal, ok = checkedAdd(output.CreditTotal, amount)
			if !ok {
				return Output{}, domain.ErrMoneyOverflow
			}
			account.CreditsMinor, ok = checkedAdd(account.CreditsMinor, amount)
			if !ok {
				return Output{}, domain.ErrMoneyOverflow
			}
		}
		accounts[key.accountID] = account
	}
	fingerprint, err := fingerprintAccounts(accounts)
	if err != nil {
		return Output{}, err
	}
	output.PostingFingerprint = fingerprint
	return output, nil
}

func fingerprintAccounts(accounts map[string]accountTotals) (string, error) {
	accountIDs := make([]string, 0, len(accounts))
	for accountID := range accounts {
		accountIDs = append(accountIDs, accountID)
	}
	sort.Strings(accountIDs)
	ordered := make([]accountTotals, 0, len(accountIDs))
	for _, accountID := range accountIDs {
		ordered = append(ordered, accounts[accountID])
	}
	payload, err := json.Marshal(ordered)
	if err != nil {
		return "", fmt.Errorf("encode shadow account outputs: %w", err)
	}
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:]), nil
}

type Diff struct {
	RunID            string           `json:"run_id,omitempty"`
	RolloutName      string           `json:"rollout_name"`
	CandidateVersion string           `json:"candidate_version"`
	EventID          string           `json:"event_id"`
	RequestHash      string           `json:"request_hash"`
	Primary          Output           `json:"primary"`
	Candidate        Output           `json:"candidate"`
	Matched          bool             `json:"matched"`
	InvariantsPass   bool             `json:"invariants_pass"`
	MismatchCount    int64            `json:"mismatch_count"`
	MismatchSamples  []MismatchSample `json:"mismatch_samples"`
	V2LatencyUS      int64            `json:"v2_latency_us"`
	V2Error          string           `json:"v2_error,omitempty"`
}

type MismatchSample struct {
	Field     string `json:"field"`
	Primary   string `json:"primary"`
	Candidate string `json:"candidate"`
}

type ReportStore interface {
	SaveShadowReport(context.Context, Diff) error
}

type Runner struct {
	Store            ReportStore
	Primary          Path
	Candidate        Path
	CandidateVersion string
	CandidateTimeout time.Duration
	registry         Registry
}

func NewRunner(store ReportStore, registry Registry, primaryName, candidateName string) (Runner, error) {
	primary, err := registry.Resolve(primaryName)
	if err != nil {
		return Runner{}, err
	}
	candidate, err := registry.Resolve(candidateName)
	if err != nil {
		return Runner{}, err
	}
	return Runner{
		Store:            store,
		Primary:          primary,
		Candidate:        candidate,
		CandidateVersion: candidateName,
		CandidateTimeout: 2 * time.Second,
		registry:         registry,
	}, nil
}

func (r Runner) SupportsPath(pathName string) bool {
	_, err := r.registry.Resolve(pathName)
	return err == nil
}

func (r Runner) Compare(ctx context.Context, rolloutName string, req domain.PostRequest) (Diff, error) {
	return r.CompareWithCandidate(ctx, rolloutName, r.CandidateVersion, req, "")
}

func (r Runner) CompareWithCandidate(ctx context.Context, rolloutName, candidateVersion string, req domain.PostRequest, eventID string) (Diff, error) {
	if r.Primary == nil || r.Candidate == nil {
		return Diff{}, errors.New("both primary and candidate paths are required")
	}
	candidatePath := r.Candidate
	if candidateVersion == "" {
		candidateVersion = r.CandidateVersion
	}
	if candidateVersion != r.CandidateVersion {
		resolved, err := r.registry.Resolve(candidateVersion)
		if err != nil {
			return Diff{}, err
		}
		candidatePath = resolved
	}
	hash, err := idempotency.HashRequest(req)
	if err != nil {
		return Diff{}, fmt.Errorf("hash shadow request: %w", err)
	}
	if eventID == "" {
		eventID = hash
	}
	primary, err := r.Primary.Evaluate(req)
	if err != nil {
		return Diff{}, fmt.Errorf("evaluate primary path: %w", err)
	}
	started := time.Now()
	candidate, candidateErr := candidatePath.Evaluate(req)
	latencyUS := time.Since(started).Microseconds()
	v2Error := ""
	if candidateErr != nil {
		v2Error = candidateErr.Error()
		candidate = Output{Currency: req.Currency, Status: "error", Reason: "candidate_error"}
	}
	diff := Diff{
		RolloutName:      rolloutName,
		CandidateVersion: candidateVersion,
		EventID:          eventID,
		RequestHash:      hash,
		Primary:          primary,
		Candidate:        candidate,
		Matched:          candidateErr == nil && reflect.DeepEqual(primary, candidate),
		V2LatencyUS:      latencyUS,
		V2Error:          v2Error,
		InvariantsPass: candidateErr == nil && primary.DebitTotal == primary.CreditTotal &&
			candidate.DebitTotal == candidate.CreditTotal,
	}
	diff.MismatchSamples, err = compareOutputs(primary, candidate)
	if err != nil {
		return Diff{}, err
	}
	if candidateErr != nil {
		diff.MismatchSamples = append(diff.MismatchSamples, MismatchSample{
			Field: "candidate_error", Primary: "none", Candidate: v2Error,
		})
	}
	diff.MismatchCount = int64(len(diff.MismatchSamples))
	if r.Store != nil {
		if err := r.Store.SaveShadowReport(ctx, diff); err != nil {
			return Diff{}, fmt.Errorf("persist shadow report: %w", err)
		}
	}
	return diff, nil
}

func (r Runner) CompareSettlement(ctx context.Context, rolloutName, candidateVersion string, event SettlementEvent) (Diff, error) {
	if strings.TrimSpace(rolloutName) == "" {
		return Diff{}, errors.New("rollout name is required")
	}
	primaryCalculator := SettlementCalculator(FeeSplitV1{})
	candidateCalculator, err := NewSettlementCalculator(candidateVersion)
	if err != nil {
		return Diff{}, err
	}
	if event.EventID == "" {
		event.EventID = event.IdempotencyKey
	}
	payload, err := json.Marshal(event)
	if err != nil {
		return Diff{}, fmt.Errorf("encode settlement event: %w", err)
	}
	hash := sha256.Sum256(payload)
	requestHash := hex.EncodeToString(hash[:])
	if event.EventID == "" {
		event.EventID = requestHash
	}
	primary, err := primaryCalculator.Calculate(ctx, event)
	if err != nil {
		return Diff{}, fmt.Errorf("evaluate v1 settlement: %w", err)
	}

	timeout := r.CandidateTimeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	candidateCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	type candidateResult struct {
		output  Output
		err     error
		latency time.Duration
	}
	resultChannel := make(chan candidateResult, 1)
	go func() {
		started := time.Now()
		output, calculationErr := candidateCalculator.Calculate(candidateCtx, event)
		resultChannel <- candidateResult{output: output, err: calculationErr, latency: time.Since(started)}
	}()

	var candidate Output
	var candidateErr error
	var latencyUS int64
	select {
	case result := <-resultChannel:
		candidate = result.output
		candidateErr = result.err
		latencyUS = result.latency.Microseconds()
	case <-candidateCtx.Done():
		candidateErr = candidateCtx.Err()
		latencyUS = timeout.Microseconds()
		candidate = Output{Currency: event.Currency, Status: "error", Reason: "candidate_timeout"}
	}
	v2Error := ""
	if candidateErr != nil {
		v2Error = candidateErr.Error()
		candidate = Output{Currency: event.Currency, Status: "error", Reason: "candidate_error"}
	}
	diff := Diff{
		RolloutName:      rolloutName,
		CandidateVersion: candidateVersion,
		EventID:          event.EventID,
		RequestHash:      requestHash,
		Primary:          primary,
		Candidate:        candidate,
		Matched:          candidateErr == nil && reflect.DeepEqual(primary, candidate),
		InvariantsPass:   outputInvariantPass(primary) && candidateErr == nil && outputInvariantPass(candidate),
		V2LatencyUS:      latencyUS,
		V2Error:          v2Error,
	}
	diff.MismatchSamples, err = compareOutputs(primary, candidate)
	if err != nil {
		return Diff{}, err
	}
	if candidateErr != nil {
		diff.MismatchSamples = append(diff.MismatchSamples, MismatchSample{
			Field: "candidate_error", Primary: "none", Candidate: v2Error,
		})
	}
	diff.MismatchCount = int64(len(diff.MismatchSamples))
	if r.Store != nil {
		if err := r.Store.SaveShadowReport(ctx, diff); err != nil {
			return Diff{}, fmt.Errorf("persist settlement shadow report: %w", err)
		}
	}
	return diff, nil
}

func compareOutputs(primary, candidate Output) ([]MismatchSample, error) {
	samples := make([]MismatchSample, 0)
	comparisons := []struct {
		field              string
		primary, candidate any
	}{
		{"currency", primary.Currency, candidate.Currency},
		{"status", primary.Status, candidate.Status},
		{"reason", primary.Reason, candidate.Reason},
		{"gross_amount_minor", primary.GrossAmountMinor, candidate.GrossAmountMinor},
		{"platform_fee_minor", primary.PlatformFeeMinor, candidate.PlatformFeeMinor},
		{"processing_fee_minor", primary.ProcessingFeeMinor, candidate.ProcessingFeeMinor},
		{"reserve_holdback_minor", primary.ReserveHoldbackMinor, candidate.ReserveHoldbackMinor},
		{"merchant_net_minor", primary.MerchantNetMinor, candidate.MerchantNetMinor},
		{"debit_total_minor", primary.DebitTotal, candidate.DebitTotal},
		{"credit_total_minor", primary.CreditTotal, candidate.CreditTotal},
		{"entry_count", primary.EntryCount, candidate.EntryCount},
		{"posting_fingerprint", primary.PostingFingerprint, candidate.PostingFingerprint},
		{"postings", primary.Postings, candidate.Postings},
	}
	for _, comparison := range comparisons {
		if reflect.DeepEqual(comparison.primary, comparison.candidate) {
			continue
		}
		primaryJSON, err := json.Marshal(comparison.primary)
		if err != nil {
			return nil, fmt.Errorf("encode primary %s diff value: %w", comparison.field, err)
		}
		candidateJSON, err := json.Marshal(comparison.candidate)
		if err != nil {
			return nil, fmt.Errorf("encode candidate %s diff value: %w", comparison.field, err)
		}
		samples = append(samples, MismatchSample{
			Field: comparison.field, Primary: string(primaryJSON), Candidate: string(candidateJSON),
		})
	}
	return samples, nil
}

func outputInvariantPass(output Output) bool {
	if output.Status != "accepted" {
		return true
	}
	if _, err := domain.ParseCurrency(output.Currency); err != nil ||
		output.DebitTotal != output.CreditTotal || len(output.Postings) < 2 {
		return false
	}
	var debits, credits int64
	for _, posting := range output.Postings {
		if !domain.IsValidUUID(posting.AccountID) || posting.Amount <= 0 {
			return false
		}
		switch posting.Direction {
		case domain.Debit:
			var ok bool
			debits, ok = checkedAdd(debits, posting.Amount)
			if !ok {
				return false
			}
		case domain.Credit:
			var ok bool
			credits, ok = checkedAdd(credits, posting.Amount)
			if !ok {
				return false
			}
		default:
			return false
		}
	}
	return debits == credits
}

func (r Runner) RouteRequest(config domain.RolloutConfig, requestKey string, req domain.PostRequest) (string, domain.PostRequest, error) {
	if config.CanaryTrafficWeight < 0 || config.CanaryTrafficWeight > 100 {
		return "", domain.PostRequest{}, errors.New("canary traffic weight must be between 0 and 100")
	}
	primaryVersion := config.PrimaryVersion
	if primaryVersion == "" {
		primaryVersion = "v1"
	}
	candidateVersion := config.CandidateVersion
	if candidateVersion == "" {
		candidateVersion = r.CandidateVersion
	}
	selectedVersion := primaryVersion
	switch config.PromotionStatus {
	case domain.RolloutShadowOnly, domain.RolloutRolledBack:
	case domain.RolloutCanary:
		useCandidate, err := (TrafficController{CandidatePercent: uint8(config.CanaryTrafficWeight)}).
			UsesCandidate(config.Name, requestKey)
		if err != nil {
			return "", domain.PostRequest{}, err
		}
		if useCandidate {
			selectedVersion = candidateVersion
		}
	case domain.RolloutPromoted:
		selectedVersion = candidateVersion
	default:
		return "", domain.PostRequest{}, fmt.Errorf("unknown rollout status %q", config.PromotionStatus)
	}
	selectedPath, err := r.registry.Resolve(selectedVersion)
	if err != nil {
		return "", domain.PostRequest{}, err
	}
	transformer, ok := selectedPath.(RequestTransformer)
	if !ok {
		return "", domain.PostRequest{}, fmt.Errorf("rollout path %q cannot transform posting requests", selectedVersion)
	}
	transformed, err := transformer.Transform(req)
	if err != nil {
		return "", domain.PostRequest{}, fmt.Errorf("route posting through %s: %w", selectedVersion, err)
	}
	return selectedVersion, transformed, nil
}

type Gate struct {
	MinimumSamples           int64
	MaximumMismatchRate      float64
	MaximumInvariantFailures int64
	MaximumP99LatencyUS      int64
	MaximumErrorRate         float64
}

type Evidence struct {
	Samples           int64 `json:"samples"`
	Mismatches        int64 `json:"mismatches"`
	InvariantFailures int64 `json:"invariant_failures"`
	Errors            int64 `json:"errors"`
	P99LatencyUS      int64 `json:"p99_latency_us"`
}

type GateResult struct {
	Passed            bool    `json:"passed"`
	Samples           int64   `json:"samples"`
	Mismatches        int64   `json:"mismatches"`
	InvariantFailures int64   `json:"invariant_failures"`
	MismatchRate      float64 `json:"mismatch_rate"`
	Errors            int64   `json:"errors"`
	ErrorRate         float64 `json:"error_rate"`
	P99LatencyUS      int64   `json:"p99_latency_us"`
	LedgerBalanced    bool    `json:"ledger_balanced"`
}

func (g Gate) Evaluate(samples, mismatches, invariantFailures int64) (GateResult, error) {
	return g.EvaluateEvidence(Evidence{
		Samples: samples, Mismatches: mismatches, InvariantFailures: invariantFailures,
	}, true)
}

func (g Gate) EvaluateEvidence(evidence Evidence, ledgerBalanced bool) (GateResult, error) {
	if evidence.Samples < 0 || evidence.Mismatches < 0 || evidence.InvariantFailures < 0 ||
		evidence.Errors < 0 || evidence.P99LatencyUS < 0 ||
		evidence.Mismatches > evidence.Samples ||
		evidence.InvariantFailures > evidence.Samples ||
		evidence.Errors > evidence.Samples ||
		g.MinimumSamples < 1 ||
		math.IsNaN(g.MaximumMismatchRate) || math.IsInf(g.MaximumMismatchRate, 0) ||
		g.MaximumMismatchRate < 0 || g.MaximumMismatchRate > 1 ||
		g.MaximumInvariantFailures < 0 || g.MaximumP99LatencyUS < 0 ||
		math.IsNaN(g.MaximumErrorRate) || math.IsInf(g.MaximumErrorRate, 0) ||
		g.MaximumErrorRate < 0 || g.MaximumErrorRate > 1 {
		return GateResult{}, errors.New("invalid promotion gate inputs")
	}
	mismatchRate := float64(0)
	errorRate := float64(0)
	if evidence.Samples > 0 {
		mismatchRate = float64(evidence.Mismatches) / float64(evidence.Samples)
		errorRate = float64(evidence.Errors) / float64(evidence.Samples)
	}
	result := GateResult{
		Samples:           evidence.Samples,
		Mismatches:        evidence.Mismatches,
		InvariantFailures: evidence.InvariantFailures,
		MismatchRate:      mismatchRate,
		Errors:            evidence.Errors,
		ErrorRate:         errorRate,
		P99LatencyUS:      evidence.P99LatencyUS,
		LedgerBalanced:    ledgerBalanced,
	}
	result.Passed = evidence.Samples >= g.MinimumSamples &&
		mismatchRate <= g.MaximumMismatchRate &&
		evidence.InvariantFailures <= g.MaximumInvariantFailures &&
		errorRate <= g.MaximumErrorRate &&
		(g.MaximumP99LatencyUS == 0 || evidence.P99LatencyUS <= g.MaximumP99LatencyUS) &&
		ledgerBalanced
	return result, nil
}

type EvidenceProvider interface {
	PromotionEvidence(context.Context, string, string) (Evidence, error)
}

type LedgerAuditor interface {
	VerifyLedgerInvariants(context.Context) (domain.LedgerAuditReport, error)
}

func EvaluatePromotionGate(ctx context.Context, provider EvidenceProvider, auditor LedgerAuditor,
	rolloutName, candidateVersion string, policy Gate,
) (GateResult, error) {
	if provider == nil || auditor == nil {
		return GateResult{}, errors.New("promotion evidence provider and ledger auditor are required")
	}
	evidence, err := provider.PromotionEvidence(ctx, rolloutName, candidateVersion)
	if err != nil {
		return GateResult{}, fmt.Errorf("load promotion evidence: %w", err)
	}
	audit, err := auditor.VerifyLedgerInvariants(ctx)
	if err != nil {
		return GateResult{}, fmt.Errorf("verify ledger before promotion: %w", err)
	}
	return policy.EvaluateEvidence(evidence, audit.Balanced)
}
