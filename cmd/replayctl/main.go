package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Shrimaan15/IDEL/internal/domain"
	"github.com/Shrimaan15/IDEL/internal/rollout"
	"github.com/Shrimaan15/IDEL/internal/storage/postgres"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: replayctl <generate|settlement-replay|replay|shadow|canary|promote|rollback|load|chaos> [flags]")
	}
	switch args[0] {
	case "generate":
		return runGenerate(args[1:])
	case "settlement-replay":
		return runSettlementReplay(args[1:])
	case "replay":
		return runReplay(args[1:])
	case "shadow":
		return runShadow(args[1:])
	case "canary":
		return runCanary(args[1:])
	case "promote":
		return runPromote(args[1:])
	case "rollback":
		return runRollback(args[1:])
	case "load", "chaos":
		return runLoad(args[0] == "chaos", args[1:])
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func runReplay(args []string) error {
	flags := flag.NewFlagSet("replay", flag.ContinueOnError)
	filePath := flags.String("file", "", "newline-delimited PostRequest JSON file")
	name := flags.String("rollout", "local-replay", "rollout name recorded in each diff")
	minSamples := flags.Int64("min-samples", 1, "minimum samples required by the gate")
	maxMismatchRate := flags.Float64("max-mismatch-rate", 0, "maximum allowed mismatch ratio")
	maxInvariantFailures := flags.Int64("max-invariant-failures", 0, "maximum allowed invariant failures")
	maxP99LatencyUS := flags.Int64("max-p99-latency-us", 500_000, "maximum candidate p99 latency in microseconds")
	maxErrorRate := flags.Float64("max-error-rate", 0, "maximum candidate error ratio")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *filePath == "" {
		return errors.New("replay requires --file")
	}
	file, err := os.Open(*filePath)
	if err != nil {
		return fmt.Errorf("open replay file: %w", err)
	}
	defer file.Close()

	registry, err := rollout.NewRegistry(map[string]rollout.Path{
		"v1": rollout.DeterministicPath{},
		"v2": rollout.GroupedPath{},
	})
	if err != nil {
		return err
	}
	runner, err := rollout.NewRunner(nil, registry, "v1", "v2")
	if err != nil {
		return err
	}
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 4096), 2<<20)
	encoder := json.NewEncoder(os.Stdout)
	evidence := rollout.Evidence{}
	latencies := make([]int64, 0)
	line := 0
	for scanner.Scan() {
		line++
		if len(bytes.TrimSpace(scanner.Bytes())) == 0 {
			continue
		}
		var request domain.PostRequest
		if err := json.Unmarshal(scanner.Bytes(), &request); err != nil {
			return fmt.Errorf("decode replay line %d: %w", line, err)
		}
		diff, err := runner.Compare(context.Background(), *name, request)
		if err != nil {
			return fmt.Errorf("evaluate replay line %d: %w", line, err)
		}
		evidence.Samples++
		if !diff.Matched {
			evidence.Mismatches++
		}
		if !diff.InvariantsPass {
			evidence.InvariantFailures++
		}
		if diff.V2Error != "" {
			evidence.Errors++
		}
		latencies = append(latencies, diff.V2LatencyUS)
		if err := encoder.Encode(diff); err != nil {
			return fmt.Errorf("write replay diff: %w", err)
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read replay file: %w", err)
	}
	evidence.P99LatencyUS = percentile99(latencies)
	policy := rollout.Gate{
		MinimumSamples:           *minSamples,
		MaximumMismatchRate:      *maxMismatchRate,
		MaximumInvariantFailures: *maxInvariantFailures,
		MaximumP99LatencyUS:      *maxP99LatencyUS,
		MaximumErrorRate:         *maxErrorRate,
	}
	gate, err := policy.EvaluateEvidence(evidence, true)
	if err != nil {
		return err
	}
	if err := json.NewEncoder(os.Stdout).Encode(map[string]any{
		"promotion_gate": gate,
		"ledger_audit":   "not_checked_offline",
	}); err != nil {
		return fmt.Errorf("write replay gate: %w", err)
	}
	if !gate.Passed {
		return errors.New("replay promotion gate failed")
	}
	return nil
}

func runGenerate(args []string) error {
	flags := flag.NewFlagSet("generate", flag.ContinueOnError)
	filePath := flags.String("file", "-", "output NDJSON file or - for stdout")
	count := flags.Int("events", 100, "number of generated payment events")
	retryEvery := flags.Int("retry-every", 17, "repeat a previous idempotency key every N events; 0 disables retries")
	seed := flags.Int64("seed", 1, "deterministic event generation seed")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *count < 1 || *count > 100_000 || *retryEvery < 0 {
		return errors.New("generate requires events between 1 and 100000 and retry-every >= 0")
	}
	events := generateSettlementEvents(*count, *retryEvery, *seed)
	var output io.Writer = os.Stdout
	var file *os.File
	if *filePath != "-" {
		var err error
		file, err = os.Create(*filePath)
		if err != nil {
			return fmt.Errorf("create event file: %w", err)
		}
		defer file.Close()
		output = file
	}
	encoder := json.NewEncoder(output)
	for _, event := range events {
		if err := encoder.Encode(event); err != nil {
			return fmt.Errorf("write generated event: %w", err)
		}
	}
	return nil
}

func generateSettlementEvents(count, retryEvery int, seed int64) []rollout.SettlementEvent {
	random := rand.New(rand.NewSource(seed))
	currencies := []string{"USD", "EUR", "INR"}
	grossAmounts := []int64{1, 101, 10_001, 12_345, 250_000}
	platformRates := []int64{0, 50, 125, 250}
	processingRates := []int64{0, 300, 325}
	reserveRates := []int64{0, 50, 100}
	events := make([]rollout.SettlementEvent, 0, count)
	for index := 0; index < count; index++ {
		if retryEvery > 0 && index > 0 && index%retryEvery == 0 {
			events = append(events, events[len(events)-1])
			continue
		}
		gross := grossAmounts[random.Intn(len(grossAmounts))]
		fixedFee := int64(0)
		if gross > 1 {
			fixedFee = int64(random.Intn(3))
		}
		events = append(events, rollout.SettlementEvent{
			EventID:                   fmt.Sprintf("payment-%08d", index+1),
			IdempotencyKey:            fmt.Sprintf("payment-key-%08d", index+1),
			Currency:                  currencies[random.Intn(len(currencies))],
			GrossAmountMinor:          gross,
			PlatformFeeBPS:            platformRates[random.Intn(len(platformRates))],
			ProcessingFeeBPS:          processingRates[random.Intn(len(processingRates))],
			ProcessingFeeFixedMinor:   fixedFee,
			ReserveBPS:                reserveRates[random.Intn(len(reserveRates))],
			ClearingAccountID:         "123e4567-e89b-42d3-a456-426614174000",
			MerchantAccountID:         "123e4567-e89b-42d3-a456-426614174001",
			PlatformRevenueAccountID:  "123e4567-e89b-42d3-a456-426614174002",
			ProcessorPayableAccountID: "123e4567-e89b-42d3-a456-426614174003",
			ReserveAccountID:          "123e4567-e89b-42d3-a456-426614174004",
		})
	}
	return events
}

func runSettlementReplay(args []string) error {
	flags := flag.NewFlagSet("settlement-replay", flag.ContinueOnError)
	filePath := flags.String("file", "", "newline-delimited settlement event file")
	name := flags.String("rollout", "payments", "rollout name recorded with the diff")
	candidate := flags.String("candidate", "v2", "v2, v2-bug-off-by-one, v2-bug-rounding, v2-bug-currency, or v2-bug-account-mapping")
	minSamples := flags.Int64("min-samples", 1, "minimum events required by the local gate")
	maxMismatchRate := flags.Float64("max-mismatch-rate", 0, "maximum allowed mismatch ratio")
	maxInvariantFailures := flags.Int64("max-invariant-failures", 0, "maximum candidate invariant failures")
	maxP99LatencyUS := flags.Int64("max-p99-latency-us", 500_000, "maximum candidate p99 latency in microseconds")
	maxErrorRate := flags.Float64("max-error-rate", 0, "maximum candidate error ratio")
	databaseURL := flags.String("database-url", envOrDefault("DATABASE_URL", ""), "optional PostgreSQL URL for persisted diffs")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *filePath == "" {
		return errors.New("settlement-replay requires --file")
	}
	if _, err := rollout.NewSettlementCalculator(*candidate); err != nil {
		return err
	}
	file, err := os.Open(*filePath)
	if err != nil {
		return fmt.Errorf("open settlement event file: %w", err)
	}
	defer file.Close()

	var store rollout.ReportStore
	var repository *postgres.Repository
	if *databaseURL != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		pool, err := postgres.OpenPool(ctx, *databaseURL)
		if err != nil {
			return err
		}
		defer pool.Close()
		repository = postgres.NewRepository(pool)
		store = repository
	}
	registry, err := rollout.NewRegistry(map[string]rollout.Path{
		"v1": rollout.DeterministicPath{},
		"v2": rollout.GroupedPath{},
	})
	if err != nil {
		return err
	}
	runner, err := rollout.NewRunner(store, registry, "v1", "v2")
	if err != nil {
		return err
	}
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 4096), 2<<20)
	encoder := json.NewEncoder(os.Stdout)
	evidence := rollout.Evidence{}
	latencies := make([]int64, 0)
	line := 0
	for scanner.Scan() {
		line++
		if len(bytes.TrimSpace(scanner.Bytes())) == 0 {
			continue
		}
		var event rollout.SettlementEvent
		if err := json.Unmarshal(scanner.Bytes(), &event); err != nil {
			return fmt.Errorf("decode settlement event line %d: %w", line, err)
		}
		diff, err := runner.CompareSettlement(context.Background(), *name, *candidate, event)
		if err != nil {
			return fmt.Errorf("evaluate settlement event line %d: %w", line, err)
		}
		evidence.Samples++
		if !diff.Matched {
			evidence.Mismatches++
		}
		if !diff.InvariantsPass {
			evidence.InvariantFailures++
		}
		if diff.V2Error != "" {
			evidence.Errors++
		}
		latencies = append(latencies, diff.V2LatencyUS)
		if err := encoder.Encode(diff); err != nil {
			return fmt.Errorf("write settlement diff: %w", err)
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read settlement event file: %w", err)
	}
	evidence.P99LatencyUS = percentile99(latencies)
	policy := rollout.Gate{
		MinimumSamples:           *minSamples,
		MaximumMismatchRate:      *maxMismatchRate,
		MaximumInvariantFailures: *maxInvariantFailures,
		MaximumP99LatencyUS:      *maxP99LatencyUS,
		MaximumErrorRate:         *maxErrorRate,
	}
	var gate rollout.GateResult
	if repository != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		gate, err = rollout.EvaluatePromotionGate(ctx, repository, repository, *name, *candidate, policy)
	} else {
		gate, err = policy.EvaluateEvidence(evidence, true)
	}
	if err != nil {
		return err
	}
	if err := encoder.Encode(map[string]any{
		"promotion_gate": gate,
		"evidence_scope": map[bool]string{true: "persisted_candidate_runs_and_ledger_audit", false: "this_replay_only"}[repository != nil],
	}); err != nil {
		return fmt.Errorf("write settlement gate: %w", err)
	}
	if !gate.Passed {
		return errors.New("settlement replay promotion gate failed")
	}
	return nil
}

func percentile99(values []int64) int64 {
	if len(values) == 0 {
		return 0
	}
	ordered := append([]int64(nil), values...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
	index := int(math.Ceil(0.99*float64(len(ordered)))) - 1
	return ordered[index]
}

func runShadow(args []string) error {
	flags := flag.NewFlagSet("shadow", flag.ContinueOnError)
	name := flags.String("rollout", "postings", "rollout name used by the posting API")
	primary := flags.String("primary", "v1", "authoritative baseline version")
	candidate := flags.String("candidate", "v2", "registered candidate version")
	sampleRate := flags.Float64("sample-rate", 1, "shadow sampling rate in the range 0..1")
	databaseURL := flags.String("database-url", envOrDefault("DATABASE_URL", ""), "PostgreSQL connection URL")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*name) == "" || *primary == "" || *candidate == "" ||
		math.IsNaN(*sampleRate) || math.IsInf(*sampleRate, 0) || *sampleRate < 0 || *sampleRate > 1 ||
		*databaseURL == "" {
		return errors.New("shadow requires a rollout, versions, sampling rate between 0 and 1, and DATABASE_URL or --database-url")
	}
	if *primary != "v1" || *candidate != "v2" {
		return errors.New("posting shadow supports primary v1 and candidate v2")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	pool, err := postgres.OpenPool(ctx, *databaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	repository := postgres.NewRepository(pool)
	details := map[string]any{
		"primary_version":    *primary,
		"candidate_version":  *candidate,
		"shadow_sample_rate": *sampleRate,
	}
	if err := repository.RecordRolloutTransition(
		ctx,
		*name,
		*primary,
		*primary,
		string(rollout.StateShadow),
		details,
	); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{
		"rollout":            *name,
		"primary_version":    *primary,
		"candidate_version":  *candidate,
		"shadow_sample_rate": *sampleRate,
		"promotion_status":   "shadow_only",
	})
}

func runPromote(args []string) error {
	flags := flag.NewFlagSet("promote", flag.ContinueOnError)
	name := flags.String("rollout", "", "rollout name")
	candidate := flags.String("candidate", "v2", "candidate version")
	minSamples := flags.Int64("min-samples", 100, "minimum persisted shadow samples")
	maxMismatchRate := flags.Float64("max-mismatch-rate", 0, "maximum allowed mismatch ratio")
	maxInvariantFailures := flags.Int64("max-invariant-failures", 0, "maximum invariant failures")
	maxP99LatencyUS := flags.Int64("max-p99-latency-us", 100_000, "maximum candidate p99 latency in microseconds")
	maxErrorRate := flags.Float64("max-error-rate", 0, "maximum candidate error ratio")
	databaseURL := flags.String("database-url", envOrDefault("DATABASE_URL", ""), "PostgreSQL connection URL")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *name == "" || *databaseURL == "" {
		return errors.New("promote requires --rollout and DATABASE_URL or --database-url")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	pool, err := postgres.OpenPool(ctx, *databaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	repo := postgres.NewRepository(pool)
	policy := rollout.Gate{
		MinimumSamples:           *minSamples,
		MaximumMismatchRate:      *maxMismatchRate,
		MaximumInvariantFailures: *maxInvariantFailures,
		MaximumP99LatencyUS:      *maxP99LatencyUS,
		MaximumErrorRate:         *maxErrorRate,
	}
	gate, err := rollout.EvaluatePromotionGate(ctx, repo, repo, *name, *candidate, policy)
	if err != nil {
		return err
	}
	if !gate.Passed {
		return fmt.Errorf("promotion gate failed: %+v", gate)
	}
	if err := repo.RecordRolloutTransition(ctx, *name, *candidate, *candidate, "promoted", gate); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(gate)
}

func runCanary(args []string) error {
	flags := flag.NewFlagSet("canary", flag.ContinueOnError)
	name := flags.String("rollout", "", "rollout name")
	from := flags.String("from", "v1", "primary version")
	candidate := flags.String("candidate", "v2", "candidate version")
	trafficPercent := flags.Int("traffic-percent", 1, "candidate traffic allocation (0-100)")
	minSamples := flags.Int64("min-samples", 100, "minimum persisted shadow samples")
	maxMismatchRate := flags.Float64("max-mismatch-rate", 0, "maximum allowed mismatch ratio")
	maxInvariantFailures := flags.Int64("max-invariant-failures", 0, "maximum invariant failures")
	maxP99LatencyUS := flags.Int64("max-p99-latency-us", 100_000, "maximum candidate p99 latency in microseconds")
	maxErrorRate := flags.Float64("max-error-rate", 0, "maximum candidate error ratio")
	databaseURL := flags.String("database-url", envOrDefault("DATABASE_URL", ""), "PostgreSQL connection URL")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *name == "" || *databaseURL == "" || *trafficPercent < 0 || *trafficPercent > 100 {
		return errors.New("canary requires --rollout, DATABASE_URL, and traffic-percent between 0 and 100")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	pool, err := postgres.OpenPool(ctx, *databaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	repo := postgres.NewRepository(pool)
	policy := rollout.Gate{
		MinimumSamples:           *minSamples,
		MaximumMismatchRate:      *maxMismatchRate,
		MaximumInvariantFailures: *maxInvariantFailures,
		MaximumP99LatencyUS:      *maxP99LatencyUS,
		MaximumErrorRate:         *maxErrorRate,
	}
	gate, err := rollout.EvaluatePromotionGate(ctx, repo, repo, *name, *candidate, policy)
	if err != nil {
		return err
	}
	if !gate.Passed {
		return fmt.Errorf("canary gate failed: %+v", gate)
	}
	details := map[string]any{
		"traffic_percent": *trafficPercent,
		"evidence":        gate,
	}
	if err := repo.RecordRolloutTransition(ctx, *name, *from, *candidate, "canary", details); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{
		"state":           "canary",
		"traffic_percent": *trafficPercent,
		"evidence":        gate,
	})
}

func runRollback(args []string) error {
	flags := flag.NewFlagSet("rollback", flag.ContinueOnError)
	name := flags.String("rollout", "", "rollout name")
	from := flags.String("from", "", "version currently recorded by the rollout (default inferred from state)")
	to := flags.String("to", "", "version restored (default inferred from rollout history)")
	reason := flags.String("reason", "operator_requested", "audited rollback reason")
	databaseURL := flags.String("database-url", envOrDefault("DATABASE_URL", ""), "PostgreSQL connection URL")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *name == "" || *databaseURL == "" {
		return errors.New("rollback requires --rollout and DATABASE_URL or --database-url")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	pool, err := postgres.OpenPool(ctx, *databaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	repo := postgres.NewRepository(pool)
	inferredFrom, inferredTo, err := repo.RollbackVersions(ctx, *name)
	if err != nil {
		return err
	}
	if *from != "" {
		inferredFrom = *from
	}
	if *to != "" {
		inferredTo = *to
	}
	if strings.TrimSpace(*reason) == "" {
		return errors.New("rollback reason is required")
	}
	if err := repo.RecordRolloutTransition(ctx, *name, inferredFrom, inferredTo, "rolled_back", map[string]string{
		"reason": *reason,
	}); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]string{
		"rollout_name": *name,
		"from":         inferredFrom,
		"to":           inferredTo,
		"state":        "rolled_back",
		"reason":       *reason,
	})
}

func runLoad(chaos bool, args []string) error {
	flags := flag.NewFlagSet("load", flag.ContinueOnError)
	baseURL := flags.String("url", "http://localhost:8080", "ledger API base URL")
	clientID := flags.String("client", "load-test", "X-Client-ID value")
	debitAccount := flags.String("debit-account", "", "debit account UUID")
	creditAccount := flags.String("credit-account", "", "credit account UUID")
	requestCount := flags.Int("requests", 100, "number of unique posting requests")
	workers := flags.Int("workers", 8, "concurrent workers")
	amount := flags.Int64("amount-minor", 1, "minor units transferred per request")
	currency := flags.String("currency", "USD", "ISO-4217 currency code")
	cancelEvery := flags.Int("cancel-every", 0, "simulate a dropped response on every Nth request")
	databaseURL := flags.String("database-url", envOrDefault("DATABASE_URL", ""), "optional PostgreSQL URL for posting-count verification")
	if chaos {
		*cancelEvery = 2
	}
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *debitAccount == "" || *creditAccount == "" || *requestCount < 1 || *requestCount > 1_000_000 ||
		*workers < 1 || *workers > 256 || *amount < 1 || *cancelEvery < 0 ||
		int64(*requestCount) > math.MaxInt64 / *amount {
		return errors.New("load requires two account IDs, 1..1000000 requests, positive amount, 1..256 workers, and cancel-every >= 0")
	}
	if *cancelEvery > 0 && *databaseURL == "" {
		return errors.New("response-loss retries require DATABASE_URL for duplicate-posting verification")
	}
	if _, err := domain.ParseCurrency(*currency); err != nil {
		return err
	}
	baseURLValue := strings.TrimRight(*baseURL, "/")
	endpoint := baseURLValue + "/v1/postings"
	client := &http.Client{Timeout: 10 * time.Second}
	beforeDebit, err := fetchAccountBalance(client, baseURLValue, *clientID, *debitAccount)
	if err != nil {
		return fmt.Errorf("read debit account balance before load: %w", err)
	}
	beforeCredit, err := fetchAccountBalance(client, baseURLValue, *clientID, *creditAccount)
	if err != nil {
		return fmt.Errorf("read credit account balance before load: %w", err)
	}

	runID := fmt.Sprintf("%d", time.Now().UTC().UnixNano())
	jobs := make(chan int)
	var successes, failures, responseLosses atomic.Int64
	latencies := make([]int64, *requestCount)
	var group sync.WaitGroup
	started := time.Now()
	for worker := 0; worker < *workers; worker++ {
		group.Add(1)
		go func() {
			defer group.Done()
			for index := range jobs {
				key := fmt.Sprintf("load-%s-%d", runID, index)
				request := domain.PostRequest{
					Currency: *currency,
					Entries: []domain.RequestPosting{
						{AccountID: *debitAccount, Direction: domain.Debit, Amount: *amount},
						{AccountID: *creditAccount, Direction: domain.Credit, Amount: *amount},
					},
				}
				simulateResponseLoss := *cancelEvery > 0 && (index+1)%*cancelEvery == 0
				if simulateResponseLoss {
					responseLosses.Add(1)
				}
				requestStarted := time.Now()
				status, err := sendWithRetry(client, endpoint, *clientID, key, request, simulateResponseLoss)
				latencies[index] = time.Since(requestStarted).Microseconds()
				if err != nil || status < 200 || status >= 300 {
					failures.Add(1)
					continue
				}
				successes.Add(1)
			}
		}()
	}
	for index := 0; index < *requestCount; index++ {
		jobs <- index
	}
	close(jobs)
	group.Wait()
	elapsed := time.Since(started)
	summary := map[string]int64{
		"requests":                  int64(*requestCount),
		"successes":                 successes.Load(),
		"failures":                  failures.Load(),
		"simulated_response_losses": responseLosses.Load(),
	}
	if failures.Load() > 0 {
		return fmt.Errorf("load test had %d failed requests", failures.Load())
	}
	totalAmount := int64(*requestCount) * *amount
	afterDebit, err := fetchAccountBalance(client, baseURLValue, *clientID, *debitAccount)
	if err != nil {
		return fmt.Errorf("read debit account balance after load: %w", err)
	}
	afterCredit, err := fetchAccountBalance(client, baseURLValue, *clientID, *creditAccount)
	if err != nil {
		return fmt.Errorf("read credit account balance after load: %w", err)
	}
	if afterDebit.DebitTotalMinor-beforeDebit.DebitTotalMinor != totalAmount ||
		afterCredit.CreditTotalMinor-beforeCredit.CreditTotalMinor != totalAmount {
		return fmt.Errorf("balance drift detected: debit delta=%d, credit delta=%d, expected=%d",
			afterDebit.DebitTotalMinor-beforeDebit.DebitTotalMinor,
			afterCredit.CreditTotalMinor-beforeCredit.CreditTotalMinor,
			totalAmount)
	}
	if *databaseURL != "" {
		if err := verifyLoadPostingCounts(*databaseURL, *clientID, runID, int64(*requestCount)); err != nil {
			return err
		}
	}
	summary["p50_latency_us"] = percentileValue(latencies, 0.50)
	summary["p95_latency_us"] = percentileValue(latencies, 0.95)
	summary["p99_latency_us"] = percentileValue(latencies, 0.99)
	summary["balance_drift_minor_units"] = 0
	output := make(map[string]any, len(summary)+1)
	for name, value := range summary {
		output[name] = value
	}
	output["throughput_transactions_per_second"] = float64(*requestCount) / elapsed.Seconds()
	output["duplicate_posting_check"] = "passed"
	if *databaseURL == "" {
		output["duplicate_posting_check"] = "balance_delta_only_database_check_not_configured"
	}
	if err := json.NewEncoder(os.Stdout).Encode(output); err != nil {
		return fmt.Errorf("write load summary: %w", err)
	}
	return nil
}

func fetchAccountBalance(client *http.Client, baseURL, clientID, accountID string) (domain.AccountBalance, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(
		ctx, http.MethodGet,
		baseURL+"/v1/accounts/"+accountID+"/balance",
		nil,
	)
	if err != nil {
		return domain.AccountBalance{}, err
	}
	request.Header.Set("X-Client-ID", clientID)
	response, err := client.Do(request)
	if err != nil {
		return domain.AccountBalance{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		body, err := io.ReadAll(io.LimitReader(response.Body, 4<<10))
		if err != nil {
			return domain.AccountBalance{}, fmt.Errorf("read GET balance error response: %w", err)
		}
		return domain.AccountBalance{}, fmt.Errorf("GET balance returned %d: %s", response.StatusCode, strings.TrimSpace(string(body)))
	}
	var balance domain.AccountBalance
	if err := json.NewDecoder(response.Body).Decode(&balance); err != nil {
		return domain.AccountBalance{}, fmt.Errorf("decode account balance: %w", err)
	}
	return balance, nil
}

func verifyLoadPostingCounts(databaseURL, clientID, runID string, expected int64) error {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	pool, err := postgres.OpenPool(ctx, databaseURL)
	if err != nil {
		return fmt.Errorf("open load verification database: %w", err)
	}
	defer pool.Close()
	prefix := fmt.Sprintf("load-%s-", runID)
	var batchCount, postingCount, idempotencyCount, completedCount int64
	if err := pool.QueryRow(ctx, `
		SELECT
			(SELECT COUNT(*) FROM journal_batches
			 WHERE client_id = $1 AND left(idempotency_key, length($2)) = $2),
			(SELECT COUNT(*) FROM ledger_entries entry
			 JOIN journal_batches batch ON batch.id = entry.batch_id
			 WHERE batch.client_id = $1 AND left(batch.idempotency_key, length($2)) = $2),
			(SELECT COUNT(*) FROM idempotency_records
			 WHERE client_id = $1 AND left(idempotency_key, length($2)) = $2),
			(SELECT COUNT(*) FROM idempotency_records
			 WHERE client_id = $1 AND left(idempotency_key, length($2)) = $2 AND state = 'completed')
	`, clientID, prefix).Scan(&batchCount, &postingCount, &idempotencyCount, &completedCount); err != nil {
		return fmt.Errorf("verify load posting counts: %w", err)
	}
	if batchCount != expected || postingCount != 2*expected ||
		idempotencyCount != expected || completedCount != expected {
		return fmt.Errorf("duplicate/lost posting check failed: batches=%d postings=%d idempotency=%d completed=%d expected=%d",
			batchCount, postingCount, idempotencyCount, completedCount, expected)
	}
	return nil
}

func percentileValue(values []int64, percentile float64) int64 {
	if len(values) == 0 {
		return 0
	}
	ordered := append([]int64(nil), values...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
	index := int(math.Ceil(percentile*float64(len(ordered)))) - 1
	if index < 0 {
		index = 0
	}
	return ordered[index]
}

func sendWithRetry(client *http.Client, endpoint, clientID, key string, request domain.PostRequest, simulateResponseLoss bool) (int, error) {
	payload, err := json.Marshal(request)
	if err != nil {
		return 0, err
	}
	const maxAttempts = 40
	for attempt := 0; attempt < maxAttempts; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		httpRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
		if err != nil {
			cancel()
			return 0, err
		}
		httpRequest.Header.Set("Content-Type", "application/json")
		httpRequest.Header.Set("X-Client-ID", clientID)
		httpRequest.Header.Set("Idempotency-Key", key)
		type result struct {
			status     int
			retryAfter string
			err        error
		}
		done := make(chan result, 1)
		go func() {
			response, requestErr := client.Do(httpRequest)
			if requestErr != nil {
				done <- result{err: requestErr}
				return
			}
			_, readErr := io.Copy(io.Discard, response.Body)
			closeErr := response.Body.Close()
			if readErr != nil {
				done <- result{err: readErr}
				return
			}
			if closeErr != nil {
				done <- result{err: closeErr}
				return
			}
			done <- result{status: response.StatusCode, retryAfter: response.Header.Get("Retry-After")}
		}()
		response := <-done
		cancel()
		if simulateResponseLoss && attempt == 0 && response.err == nil {
			response.err = errors.New("simulated network response loss after server response")
		}
		if response.err == nil && response.status != http.StatusConflict &&
			response.status != http.StatusServiceUnavailable {
			return response.status, nil
		}
		if attempt+1 == maxAttempts {
			if response.err != nil {
				return 0, response.err
			}
			return response.status, nil
		}
		delay := time.Duration(20*(attempt+1)) * time.Millisecond
		if delay > time.Second {
			delay = time.Second
		}
		if seconds, parseErr := strconv.Atoi(response.retryAfter); parseErr == nil && seconds > 0 {
			delay = time.Duration(seconds) * time.Second
		}
		time.Sleep(delay)
	}
	return 0, errors.New("idempotent load request exhausted retries")
}

func envOrDefault(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}
