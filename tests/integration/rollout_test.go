//go:build integration

package integration

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Shrimaan15/IDEL/internal/api"
	"github.com/Shrimaan15/IDEL/internal/domain"
	"github.com/Shrimaan15/IDEL/internal/rollout"
	"github.com/Shrimaan15/IDEL/internal/storage/postgres"
	"github.com/Shrimaan15/IDEL/internal/telemetry"
)

func TestRolloutEvidenceGateAndTransitions(t *testing.T) {
	ctx, pool, repository, clientID := newJournalIntegrationStore(t, 30*time.Second)
	name := clientID + "-rollout"

	if err := repository.RecordRolloutTransition(ctx, name, "v1", "v1", "shadow", map[string]any{
		"primary_version":    "v1",
		"candidate_version":  "v2",
		"shadow_sample_rate": 0.75,
	}); err != nil {
		t.Fatal(err)
	}
	config, exists, err := repository.GetRolloutConfig(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	if !exists || config.PromotionStatus != domain.RolloutShadowOnly ||
		config.PrimaryVersion != "v1" || config.CandidateVersion != "v2" ||
		config.ShadowSamplingRate != 0.75 {
		t.Fatalf("unexpected shadow rollout config: exists=%t config=%+v", exists, config)
	}

	for index, latency := range []int64{300, 500} {
		diff := rollout.Diff{
			RolloutName: name, CandidateVersion: "v2", EventID: fmt.Sprintf("event-%d", index),
			RequestHash: fmt.Sprintf("%064x", index+1), Matched: true, InvariantsPass: true,
			V2LatencyUS: latency,
		}
		if err := repository.SaveShadowReport(ctx, diff); err != nil {
			t.Fatal(err)
		}
	}
	evidence, err := repository.PromotionEvidence(ctx, name, "v2")
	if err != nil {
		t.Fatal(err)
	}
	if evidence.Samples != 2 || evidence.Mismatches != 0 ||
		evidence.InvariantFailures != 0 || evidence.Errors != 0 ||
		evidence.P99LatencyUS != 500 {
		t.Fatalf("unexpected persisted promotion evidence: %+v", evidence)
	}
	var persistedRuns int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM shadow_diff_runs run
		JOIN rollout_configs config ON config.id = run.rollout_config_id
		WHERE config.rollout_name = $1 AND run.candidate_version = 'v2'
		  AND run.run_id IS NOT NULL AND run.event_id <> ''
	`, name).Scan(&persistedRuns); err != nil {
		t.Fatal(err)
	}
	if persistedRuns != 2 {
		t.Fatalf("persisted shadow run count = %d, want 2", persistedRuns)
	}

	policy := rollout.Gate{
		MinimumSamples: 2, MaximumMismatchRate: 0, MaximumInvariantFailures: 0,
		MaximumP99LatencyUS: 1_000, MaximumErrorRate: 0,
	}
	gate, err := rollout.EvaluatePromotionGate(ctx, repository, repository, name, "v2", policy)
	if err != nil {
		t.Fatal(err)
	}
	if !gate.Passed || !gate.LedgerBalanced {
		t.Fatalf("promotion gate unexpectedly failed: %+v", gate)
	}

	if err := repository.RecordRolloutTransition(ctx, name, "v1", "v2", "canary", map[string]any{
		"traffic_percent": 25,
	}); err != nil {
		t.Fatal(err)
	}
	config, exists, err = repository.GetRolloutConfig(ctx, name)
	if err != nil || !exists {
		t.Fatalf("load canary rollout config: exists=%t err=%v", exists, err)
	}
	if config.PromotionStatus != domain.RolloutCanary || config.CanaryTrafficWeight != 25 {
		t.Fatalf("canary state was not projected: %+v", config)
	}
	if err := repository.RecordRolloutTransition(ctx, name, "v2", "v2", "promoted", gate); err != nil {
		t.Fatal(err)
	}
	from, to, err := repository.RollbackVersions(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	if from != "v2" || to != "v1" {
		t.Fatalf("rollback versions = %s -> %s, want v2 -> v1", from, to)
	}
	if err := repository.RecordRolloutTransition(ctx, name, from, to, "rolled_back", map[string]string{
		"reason": "integration_test",
	}); err != nil {
		t.Fatal(err)
	}
	config, exists, err = repository.GetRolloutConfig(ctx, name)
	if err != nil || !exists {
		t.Fatalf("load rolled-back config: exists=%t err=%v", exists, err)
	}
	if config.PromotionStatus != domain.RolloutRolledBack ||
		config.PrimaryVersion != "v1" || config.CanaryTrafficWeight != 0 {
		t.Fatalf("rollback projection was not applied: %+v", config)
	}
}

type rolloutConfigStore struct {
	*postgres.Repository
	config domain.RolloutConfig
}

func (s rolloutConfigStore) GetRolloutConfig(context.Context, string) (domain.RolloutConfig, bool, error) {
	return s.config, true, nil
}

func TestPostingAPIShadowRunPersistsEvidenceWithoutExtraMutation(t *testing.T) {
	ctx, pool, repository, clientID := newJournalIntegrationStore(t, 30*time.Second)
	debit := createJournalAccount(t, ctx, repository, clientID, "shadow-debit", domain.AccountAsset)
	credit := createJournalAccount(t, ctx, repository, clientID, "shadow-credit", domain.AccountLiability)

	name := clientID + "-api-shadow"
	config := domain.RolloutConfig{
		Name: name, PrimaryVersion: "v1", CandidateVersion: "v2",
		ShadowSamplingRate: 1, PromotionStatus: domain.RolloutShadowOnly,
	}
	store := rolloutConfigStore{Repository: repository, config: config}
	registry, err := rollout.NewRegistry(map[string]rollout.Path{
		"v1": rollout.DeterministicPath{},
		"v2": rollout.GroupedPath{},
	})
	if err != nil {
		t.Fatal(err)
	}
	runner, err := rollout.NewRunner(repository, registry, "v1", "v2")
	if err != nil {
		t.Fatal(err)
	}
	handler := api.NewServer(
		store,
		repository,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		telemetry.NewMetrics(),
		runner,
	).Handler()
	body := fmt.Sprintf(
		`{"currency":"USD","entries":[{"account_id":%q,"direction":"debit","amount_minor":100},{"account_id":%q,"direction":"credit","amount_minor":100}]}`,
		debit.ID, credit.ID,
	)
	request := httptest.NewRequest(http.MethodPost, "/v1/postings", strings.NewReader(body))
	request.Header.Set("X-Client-ID", clientID)
	request.Header.Set("Idempotency-Key", "shadow-api-request")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusCreated {
		t.Fatalf("posting response = %d: %s", response.Code, response.Body)
	}
	eventIDHash := sha256.Sum256([]byte(clientID + "\x00shadow-api-request"))
	eventID := hex.EncodeToString(eventIDHash[:])

	deadline := time.Now().Add(5 * time.Second)
	for {
		var count int
		err := pool.QueryRow(ctx, `
			SELECT COUNT(*) FROM shadow_diff_runs run
			JOIN rollout_configs config ON config.id = run.rollout_config_id
			WHERE config.rollout_name = $1 AND run.event_id = $2
		`, name, eventID).Scan(&count)
		if err != nil {
			t.Fatal(err)
		}
		if count == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for persisted asynchronous shadow evidence")
		}
		time.Sleep(10 * time.Millisecond)
	}

	var batches int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM journal_batches
		WHERE client_id = $1 AND idempotency_key = 'shadow-api-request'
	`, clientID).Scan(&batches); err != nil {
		t.Fatal(err)
	}
	if batches != 1 {
		t.Fatalf("shadow calculation created %d live journal batches, want exactly 1", batches)
	}
}
