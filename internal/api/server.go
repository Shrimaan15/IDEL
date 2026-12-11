package api

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/Shrimaan15/IDEL/internal/domain"
	"github.com/Shrimaan15/IDEL/internal/idempotency"
	"github.com/Shrimaan15/IDEL/internal/ledger"
	"github.com/Shrimaan15/IDEL/internal/rollout"
	"github.com/Shrimaan15/IDEL/internal/telemetry"
)

type Repository interface {
	ledger.Store
}

type Readiness interface {
	Ping(context.Context) error
}

type rolloutConfigSource interface {
	GetRolloutConfig(context.Context, string) (domain.RolloutConfig, bool, error)
}

type rolloutOperator interface {
	rolloutConfigSource
	PromotionEvidence(context.Context, string, string) (rollout.Evidence, error)
	RecordRolloutTransition(context.Context, string, string, string, string, any) error
	RollbackVersions(context.Context, string) (string, string, error)
}

type requestIDContextKey struct{}

type Server struct {
	repository   Repository
	readiness    Readiness
	shadowRunner rollout.Runner
	shadowTasks  chan struct{}
	logger       *slog.Logger
	metrics      *telemetry.Metrics
	mux          *http.ServeMux
}

func NewServer(repository Repository, readiness Readiness, logger *slog.Logger, metrics *telemetry.Metrics, shadowRunner rollout.Runner) *Server {
	s := &Server{
		repository:   repository,
		readiness:    readiness,
		shadowRunner: shadowRunner,
		shadowTasks:  make(chan struct{}, 32),
		logger:       logger,
		metrics:      metrics,
		mux:          http.NewServeMux(),
	}
	s.mux.HandleFunc("GET /healthz", s.health)
	s.mux.HandleFunc("GET /readyz", s.ready)
	s.mux.Handle("GET /metrics", metrics.Handler())
	s.mux.HandleFunc("POST /v1/accounts", s.createAccount)
	s.mux.HandleFunc("GET /v1/accounts/{accountID}", s.account)
	s.mux.HandleFunc("POST /v1/postings", s.post)
	s.mux.HandleFunc("GET /v1/accounts/{accountID}/balance", s.balance)
	s.mux.HandleFunc("POST /v1/shadow/replay", s.shadowReplay)
	s.mux.HandleFunc("POST /v1/journal-entries", s.postJournalEntry)
	s.mux.HandleFunc("GET /v1/journal-entries/{entryID}", s.journalEntry)
	s.mux.HandleFunc("POST /v1/journal-entries/{entryID}/reverse", s.reverseJournalEntry)
	s.mux.HandleFunc("POST /v1/audit/verify", s.verifyAudit)
	s.mux.HandleFunc("GET /v1/rollout/status", s.rolloutStatus)
	s.mux.HandleFunc("POST /v1/rollout/evaluate", s.evaluateRollout)
	s.mux.HandleFunc("/", s.notFound)
	return s
}

func (s *Server) Handler() http.Handler {
	return s.requestID(s.requestMetrics(s.requestLogging(s.mux)))
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	s.writeJSON(w, r, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.readiness.Ping(ctx); err != nil {
		s.logger.ErrorContext(r.Context(), "readiness check failed", "error", err)
		s.writeError(w, r, http.StatusServiceUnavailable, "database unavailable")
		return
	}
	s.writeJSON(w, r, http.StatusOK, map[string]string{"status": "ready"})
}

func (s *Server) createAccount(w http.ResponseWriter, r *http.Request) {
	clientID, ok := s.getClientID(w, r)
	if !ok {
		return
	}
	var req domain.CreateAccountRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	account, err := s.repository.CreateAccount(r.Context(), clientID, req)
	if err != nil {
		s.writeDomainError(w, r, err)
		return
	}
	s.writeJSON(w, r, http.StatusCreated, account)
}

func (s *Server) account(w http.ResponseWriter, r *http.Request) {
	clientID, ok := s.getClientID(w, r)
	if !ok {
		return
	}
	account, err := s.repository.GetAccount(r.Context(), clientID, r.PathValue("accountID"))
	if err != nil {
		s.writeDomainError(w, r, err)
		return
	}
	balance, err := s.repository.AccountBalance(r.Context(), clientID, r.PathValue("accountID"))
	if err != nil {
		s.writeDomainError(w, r, err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, struct {
		domain.Account
		Balance domain.AccountBalance `json:"balance"`
	}{Account: account, Balance: balance})
}

func (s *Server) post(w http.ResponseWriter, r *http.Request) {
	clientID, ok := s.getClientID(w, r)
	if !ok {
		return
	}
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if key == "" || len(key) > 255 {
		s.writeError(w, r, http.StatusBadRequest, "Idempotency-Key must contain 1 to 255 characters")
		return
	}
	var req domain.PostRequest
	requestBody, ok := s.decodeJSONBody(w, r, &req)
	if !ok {
		return
	}
	requestHash, err := idempotency.HashHTTPRequest(r.Method, r.URL.Path, r.Header, requestBody)
	if err != nil {
		s.writeError(w, r, http.StatusBadRequest, "invalid JSON request: "+err.Error())
		return
	}
	originalRequest := req
	var rolloutConfig domain.RolloutConfig
	var rolloutConfigured bool
	rolloutRequestKey := clientID + "\x00" + key
	eventIDHash := sha256.Sum256([]byte(rolloutRequestKey))
	shadowEventID := hex.EncodeToString(eventIDHash[:])
	if configSource, supportsRollouts := s.repository.(rolloutConfigSource); supportsRollouts {
		rolloutConfig, rolloutConfigured, err = configSource.GetRolloutConfig(r.Context(), "postings")
		if err != nil {
			s.writeDomainError(w, r, fmt.Errorf("load posting rollout config: %w", err))
			return
		}
		if rolloutConfigured {
			_, req, err = s.shadowRunner.RouteRequest(
				rolloutConfig,
				rolloutRequestKey,
				req,
			)
			if err != nil {
				s.writeDomainError(w, r, err)
				return
			}
		}
	}
	postingStarted := time.Now()
	result, err := s.repository.PostWithRequestHash(r.Context(), clientID, key, req, requestHash)
	s.metrics.ObservePostingLatency(time.Since(postingStarted))
	if err != nil {
		s.metrics.ObservePosting("error")
		switch {
		case errors.Is(err, domain.ErrIdempotencyConflict):
			s.metrics.ObserveIdempotencyOutcome("conflict_payload_mismatch")
		case errors.Is(err, domain.ErrIdempotencyInProgress):
			s.metrics.ObserveIdempotencyOutcome("conflict_inflight")
		}
		if errors.Is(err, domain.ErrUnbalancedBatch) || errors.Is(err, domain.ErrInvariantViolation) {
			s.metrics.ObserveInvariantFailure()
		}
		s.writeDomainError(w, r, err)
		return
	}
	if result.Replayed {
		s.metrics.ObserveReplay()
		w.Header().Set("Idempotency-Replayed", "true")
	} else if result.IdempotencyOutcome != "" {
		s.metrics.ObserveIdempotencyOutcome(result.IdempotencyOutcome)
	}
	if result.StatusCode >= 400 {
		s.metrics.ObservePosting("rejected")
	} else {
		s.metrics.ObservePosting("success")
	}
	for name, value := range result.ResponseHeaders {
		w.Header().Set(name, value)
	}
	if w.Header().Get("Content-Type") == "" {
		w.Header().Set("Content-Type", "application/json")
	}
	if result.StatusCode < 400 && rolloutConfigured && !result.Replayed {
		s.scheduleShadow(rolloutConfig, shadowEventID, originalRequest)
	}
	w.WriteHeader(result.StatusCode)
	if _, err := w.Write(result.Body); err != nil {
		s.logger.ErrorContext(r.Context(), "write posting response", "error", err)
	}
}

func (s *Server) scheduleShadow(config domain.RolloutConfig, eventID string, request domain.PostRequest) {
	if config.PromotionStatus != domain.RolloutShadowOnly && config.PromotionStatus != domain.RolloutCanary {
		return
	}
	sampled, err := rollout.ShouldSample(config.Name, eventID, config.ShadowSamplingRate)
	if err != nil {
		s.logger.Error("invalid rollout sampling configuration", "rollout", config.Name, "error", err)
		s.metrics.ObserveShadow("error")
		return
	}
	if !sampled {
		s.metrics.ObserveShadow("not_sampled")
		return
	}
	select {
	case s.shadowTasks <- struct{}{}:
		s.metrics.ObserveShadow("scheduled")
	default:
		s.metrics.ObserveShadow("dropped")
		s.logger.Warn("shadow evaluation capacity exhausted", "rollout", config.Name, "event_id", eventID)
		return
	}
	go func() {
		defer func() { <-s.shadowTasks }()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		diff, err := s.shadowRunner.CompareWithCandidate(
			ctx,
			config.Name,
			config.CandidateVersion,
			request,
			eventID,
		)
		if err != nil {
			s.metrics.ObserveShadow("error")
			s.metrics.ObserveShadowDiff("error")
			s.logger.Error("shadow evaluation failed",
				"rollout", config.Name,
				"candidate_version", config.CandidateVersion,
				"event_id", eventID,
				"error", err,
			)
			return
		}
		if !diff.InvariantsPass {
			s.metrics.ObserveInvariantFailure()
		}
		if diff.V2Error != "" {
			s.metrics.ObserveShadow("error")
			s.metrics.ObserveShadowDiff("error")
			s.logger.Error("shadow candidate calculation failed",
				"rollout", config.Name,
				"candidate_version", config.CandidateVersion,
				"event_id", eventID,
				"error", diff.V2Error,
			)
			return
		}
		if diff.Matched {
			s.metrics.ObserveShadow("matched")
			s.metrics.ObserveShadowDiff("match")
		} else {
			s.metrics.ObserveShadow("mismatch")
			s.metrics.ObserveShadowDiff("mismatch")
		}
	}()
}

func (s *Server) postJournalEntry(w http.ResponseWriter, r *http.Request) {
	clientID, ok := s.getClientID(w, r)
	if !ok {
		return
	}
	key, ok := s.idempotencyKey(w, r)
	if !ok {
		return
	}
	var command domain.JournalCommand
	if !s.decodeJSON(w, r, &command) {
		return
	}
	command.IdempotencyKey = key
	started := time.Now()
	entry, err := s.repository.PostJournalEntry(r.Context(), clientID, command)
	s.metrics.ObservePostingLatency(time.Since(started))
	if err != nil {
		s.observeIdempotencyError(err)
		if errors.Is(err, domain.ErrUnbalancedEntry) || errors.Is(err, domain.ErrInvariantViolation) {
			s.metrics.ObserveInvariantFailure()
		}
		s.writeDomainError(w, r, err)
		return
	}
	if entry.IdempotencyOutcome == "hit_replayed" {
		w.Header().Set("Idempotency-Replayed", "true")
	}
	s.metrics.ObserveIdempotencyOutcome(entry.IdempotencyOutcome)
	s.metrics.ObservePosting("success")
	s.writeJSON(w, r, http.StatusCreated, entry)
}

func (s *Server) reverseJournalEntry(w http.ResponseWriter, r *http.Request) {
	clientID, ok := s.getClientID(w, r)
	if !ok {
		return
	}
	key, ok := s.idempotencyKey(w, r)
	if !ok {
		return
	}
	started := time.Now()
	entry, err := s.repository.ReverseJournalEntryWithKey(
		r.Context(), clientID, r.PathValue("entryID"), key,
	)
	s.metrics.ObservePostingLatency(time.Since(started))
	if err != nil {
		s.observeIdempotencyError(err)
		if errors.Is(err, domain.ErrInvariantViolation) {
			s.metrics.ObserveInvariantFailure()
		}
		s.writeDomainError(w, r, err)
		return
	}
	if entry.IdempotencyOutcome == "hit_replayed" {
		w.Header().Set("Idempotency-Replayed", "true")
	}
	s.metrics.ObserveIdempotencyOutcome(entry.IdempotencyOutcome)
	s.metrics.ObservePosting("success")
	s.writeJSON(w, r, http.StatusCreated, entry)
}

func (s *Server) journalEntry(w http.ResponseWriter, r *http.Request) {
	clientID, ok := s.getClientID(w, r)
	if !ok {
		return
	}
	entry, err := s.repository.GetJournalEntry(r.Context(), clientID, r.PathValue("entryID"))
	if err != nil {
		s.writeDomainError(w, r, err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, entry)
}

func (s *Server) verifyAudit(w http.ResponseWriter, r *http.Request) {
	report, err := s.repository.VerifyLedgerInvariants(r.Context())
	if err != nil {
		s.metrics.ObserveInvariantFailure()
		s.writeDomainError(w, r, err)
		return
	}
	if !report.Balanced {
		s.metrics.ObserveInvariantFailure()
	}
	s.writeJSON(w, r, http.StatusOK, report)
}

func (s *Server) rolloutStatus(w http.ResponseWriter, r *http.Request) {
	operator, ok := s.getRolloutOperator(w, r)
	if !ok {
		return
	}
	name := strings.TrimSpace(r.URL.Query().Get("name"))
	if name == "" {
		name = "postings"
	}
	if len(name) > 128 {
		s.writeErrorCode(w, r, http.StatusBadRequest, "invalid_request", "rollout name must contain at most 128 characters")
		return
	}
	config, exists, err := operator.GetRolloutConfig(r.Context(), name)
	if err != nil {
		s.writeDomainError(w, r, err)
		return
	}
	if !exists {
		s.writeErrorCode(w, r, http.StatusNotFound, "rollout_not_found", "rollout config not found")
		return
	}
	evidence, err := operator.PromotionEvidence(r.Context(), name, config.CandidateVersion)
	if err != nil {
		s.writeDomainError(w, r, err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, map[string]any{
		"config":   config,
		"evidence": evidence,
	})
}

type rolloutEvaluationRequest struct {
	RolloutName              string  `json:"rollout_name,omitempty"`
	Action                   string  `json:"action,omitempty"`
	CandidateVersion         string  `json:"candidate_version,omitempty"`
	TrafficPercent           *int    `json:"traffic_percent,omitempty"`
	MinimumSamples           int64   `json:"minimum_samples,omitempty"`
	MaximumMismatchRate      float64 `json:"maximum_mismatch_rate,omitempty"`
	MaximumInvariantFailures int64   `json:"maximum_invariant_failures,omitempty"`
	MaximumP99LatencyUS      int64   `json:"maximum_p99_latency_us,omitempty"`
	MaximumErrorRate         float64 `json:"maximum_error_rate,omitempty"`
	Reason                   string  `json:"reason,omitempty"`
}

func (s *Server) evaluateRollout(w http.ResponseWriter, r *http.Request) {
	var request rolloutEvaluationRequest
	if !s.decodeJSON(w, r, &request) {
		return
	}
	operator, ok := s.getRolloutOperator(w, r)
	if !ok {
		return
	}
	name := strings.TrimSpace(request.RolloutName)
	if name == "" {
		name = "postings"
	}
	if len(name) > 128 {
		s.writeErrorCode(w, r, http.StatusBadRequest, "invalid_request", "rollout name must contain at most 128 characters")
		return
	}
	if request.MinimumSamples < 0 || request.MaximumInvariantFailures < 0 ||
		request.MaximumP99LatencyUS < 0 || request.MaximumMismatchRate < 0 ||
		request.MaximumMismatchRate > 1 || request.MaximumErrorRate < 0 ||
		request.MaximumErrorRate > 1 {
		s.writeErrorCode(w, r, http.StatusBadRequest, "invalid_request", "invalid rollout gate thresholds")
		return
	}
	config, exists, err := operator.GetRolloutConfig(r.Context(), name)
	if err != nil {
		s.writeDomainError(w, r, err)
		return
	}
	if !exists {
		s.writeErrorCode(w, r, http.StatusNotFound, "rollout_not_found", "rollout config not found")
		return
	}
	action := strings.ToLower(strings.TrimSpace(request.Action))
	if action == "" {
		action = "evaluate"
	}
	if action == "rollback" {
		if strings.TrimSpace(request.Reason) == "" || len(request.Reason) > 256 {
			s.writeErrorCode(w, r, http.StatusBadRequest, "invalid_request", "rollback reason must contain 1 to 256 characters")
			return
		}
		fromVersion, toVersion, err := operator.RollbackVersions(r.Context(), name)
		if err != nil {
			s.writeDomainError(w, r, err)
			return
		}
		if err := operator.RecordRolloutTransition(r.Context(), name, fromVersion, toVersion, "rolled_back", map[string]string{
			"reason": request.Reason,
		}); err != nil {
			s.writeRolloutTransitionError(w, r, err)
			return
		}
		s.writeJSON(w, r, http.StatusOK, map[string]string{
			"rollout_name": name,
			"from":         fromVersion,
			"to":           toVersion,
			"state":        "rolled_back",
			"reason":       request.Reason,
		})
		return
	}
	if action != "evaluate" && action != "canary" && action != "promote" {
		s.writeErrorCode(w, r, http.StatusBadRequest, "invalid_request", "action must be evaluate, canary, promote, or rollback")
		return
	}
	candidate := strings.TrimSpace(request.CandidateVersion)
	if candidate == "" {
		candidate = config.CandidateVersion
	}
	if candidate == "" || len(candidate) > 64 {
		s.writeErrorCode(w, r, http.StatusBadRequest, "invalid_request", "candidate_version must contain 1 to 64 characters")
		return
	}
	if !s.shadowRunner.SupportsPath(candidate) {
		s.writeErrorCode(w, r, http.StatusBadRequest, "unknown_candidate", "candidate_version is not registered")
		return
	}
	if action == "canary" && (request.TrafficPercent == nil ||
		*request.TrafficPercent < 0 || *request.TrafficPercent > 100) {
		s.writeErrorCode(w, r, http.StatusBadRequest, "invalid_request", "traffic_percent must be between 0 and 100")
		return
	}
	if action == "promote" && config.PromotionStatus != domain.RolloutCanary {
		s.writeDomainError(w, r, domain.ErrRolloutConflict)
		return
	}

	policy := rollout.Gate{
		MinimumSamples:           request.MinimumSamples,
		MaximumMismatchRate:      request.MaximumMismatchRate,
		MaximumInvariantFailures: request.MaximumInvariantFailures,
		MaximumP99LatencyUS:      request.MaximumP99LatencyUS,
		MaximumErrorRate:         request.MaximumErrorRate,
	}
	if policy.MinimumSamples <= 0 {
		policy.MinimumSamples = 100
	}
	if policy.MaximumP99LatencyUS <= 0 {
		policy.MaximumP99LatencyUS = 100_000
	}
	gate, err := rollout.EvaluatePromotionGate(
		r.Context(), operator, s.repository, name, candidate, policy,
	)
	if err != nil {
		s.writeDomainError(w, r, err)
		return
	}
	if !gate.LedgerBalanced {
		s.metrics.ObserveInvariantFailure()
	}
	if action == "evaluate" {
		s.writeJSON(w, r, http.StatusOK, map[string]any{
			"action": "evaluate",
			"gate":   gate,
		})
		return
	}
	if !gate.Passed {
		s.writeJSON(w, r, http.StatusConflict, apiErrorResponse{
			Error: apiError{
				Code:      "rollout_gate_failed",
				Message:   fmt.Sprintf("rollout promotion gate failed: %+v", gate),
				RequestID: requestIDFromContext(r.Context()),
			},
		})
		return
	}
	switch action {
	case "canary":
		primary := config.PrimaryVersion
		if primary == "" {
			primary = "v1"
		}
		details := map[string]any{"traffic_percent": *request.TrafficPercent, "promotion_gate": gate}
		if err := operator.RecordRolloutTransition(r.Context(), name, primary, candidate, "canary", details); err != nil {
			s.writeRolloutTransitionError(w, r, err)
			return
		}
		s.writeJSON(w, r, http.StatusOK, map[string]any{
			"rollout_name":    name,
			"state":           "canary",
			"traffic_percent": *request.TrafficPercent,
			"gate":            gate,
		})
	case "promote":
		if err := operator.RecordRolloutTransition(r.Context(), name, config.CandidateVersion, candidate, "promoted", gate); err != nil {
			s.writeRolloutTransitionError(w, r, err)
			return
		}
		s.writeJSON(w, r, http.StatusOK, map[string]any{
			"rollout_name": name,
			"state":        "promoted",
			"gate":         gate,
		})
	}
}

func (s *Server) getRolloutOperator(w http.ResponseWriter, r *http.Request) (rolloutOperator, bool) {
	operator, ok := s.repository.(rolloutOperator)
	if !ok {
		s.writeErrorCode(w, r, http.StatusServiceUnavailable, "rollout_unavailable", "rollout operations are unavailable")
		return nil, false
	}
	return operator, true
}

func (s *Server) writeRolloutTransitionError(w http.ResponseWriter, r *http.Request, err error) {
	s.writeDomainError(w, r, err)
}

func (s *Server) balance(w http.ResponseWriter, r *http.Request) {
	clientID, ok := s.getClientID(w, r)
	if !ok {
		return
	}
	result, err := s.repository.AccountBalance(r.Context(), clientID, r.PathValue("accountID"))
	if err != nil {
		s.writeDomainError(w, r, err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, result)
}

func (s *Server) shadowReplay(w http.ResponseWriter, r *http.Request) {
	clientID, ok := s.getClientID(w, r)
	if !ok {
		return
	}
	var req struct {
		RolloutName string             `json:"rollout_name"`
		Posting     domain.PostRequest `json:"posting"`
	}
	if !s.decodeJSON(w, r, &req) {
		return
	}
	if strings.TrimSpace(req.RolloutName) == "" || len(req.RolloutName) > 128 {
		s.writeError(w, r, http.StatusBadRequest, "rollout_name must contain 1 to 128 characters")
		return
	}
	diff, err := s.shadowRunner.Compare(r.Context(), req.RolloutName, req.Posting)
	if err != nil {
		s.metrics.ObserveShadowDiff("error")
		s.writeDomainError(w, r, err)
		return
	}
	if diff.V2Error != "" {
		s.metrics.ObserveShadowDiff("error")
	} else if diff.Matched {
		s.metrics.ObserveShadowDiff("match")
	} else {
		s.metrics.ObserveShadowDiff("mismatch")
	}
	if !diff.InvariantsPass {
		s.metrics.ObserveInvariantFailure()
	}
	s.logger.InfoContext(r.Context(), "shadow replay evaluated",
		"client_id", clientID,
		"rollout_name", req.RolloutName,
		"matched", diff.Matched,
		"invariants_pass", diff.InvariantsPass,
	)
	s.writeJSON(w, r, http.StatusOK, diff)
}

func (s *Server) getClientID(w http.ResponseWriter, r *http.Request) (string, bool) {
	clientID := strings.TrimSpace(r.Header.Get("X-Client-ID"))
	if clientID == "" || len(clientID) > 128 {
		s.writeError(w, r, http.StatusBadRequest, "X-Client-ID must contain 1 to 128 characters")
		return "", false
	}
	return clientID, true
}

func (s *Server) writeDomainError(w http.ResponseWriter, r *http.Request, err error) {
	status := http.StatusServiceUnavailable
	code := "internal_error"
	switch {
	case errors.Is(err, domain.ErrInvalidRequest):
		status = http.StatusUnprocessableEntity
		code = "invalid_request"
	case errors.Is(err, domain.ErrDuplicateAccountCode),
		errors.Is(err, domain.ErrDuplicateExternalRef),
		errors.Is(err, domain.ErrJournalAlreadyReversed),
		errors.Is(err, domain.ErrIdempotencyConflict),
		errors.Is(err, domain.ErrIdempotencyInProgress),
		errors.Is(err, domain.ErrRolloutConflict),
		errors.Is(err, domain.ErrRolloutGateFailed):
		status = http.StatusConflict
		code = "conflict"
		if errors.Is(err, domain.ErrIdempotencyConflict) {
			code = "idempotency_key_payload_mismatch"
		} else if errors.Is(err, domain.ErrIdempotencyInProgress) {
			code = "idempotency_key_in_flight"
		} else if errors.Is(err, domain.ErrRolloutGateFailed) {
			code = "rollout_gate_failed"
		} else if errors.Is(err, domain.ErrRolloutConflict) {
			code = "rollout_state_conflict"
		}
	case errors.Is(err, domain.ErrAccountNotFound),
		errors.Is(err, domain.ErrJournalEntryNotFound):
		status = http.StatusNotFound
		code = "not_found"
	case errors.Is(err, domain.ErrUnbalancedBatch),
		errors.Is(err, domain.ErrInvalidAmount),
		errors.Is(err, domain.ErrInvalidCurrency),
		errors.Is(err, domain.ErrCurrencyMismatch),
		errors.Is(err, domain.ErrAccountInactive),
		errors.Is(err, domain.ErrMoneyOverflow),
		errors.Is(err, domain.ErrBalanceOverflow),
		errors.Is(err, domain.ErrInvariantViolation):
		status = http.StatusUnprocessableEntity
		code = "invalid_ledger_operation"
	}
	if status == http.StatusServiceUnavailable {
		s.logger.ErrorContext(r.Context(), "request failed", "error", err)
	} else {
		s.logger.WarnContext(r.Context(), "request rejected", "status", status, "error", err)
	}
	message := err.Error()
	if errors.Is(err, domain.ErrIdempotencyInProgress) {
		w.Header().Set("Retry-After", "1")
	}
	if status == http.StatusServiceUnavailable {
		message = "service unavailable"
	}
	s.writeErrorCode(w, r, status, code, message)
}

type apiError struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	RequestID string `json:"request_id"`
}

type apiErrorResponse struct {
	Error apiError `json:"error"`
}

func (s *Server) writeError(w http.ResponseWriter, r *http.Request, status int, message string) {
	s.writeErrorCode(w, r, status, statusErrorCode(status), message)
}

func (s *Server) writeErrorCode(w http.ResponseWriter, r *http.Request, status int, code, message string) {
	s.writeJSON(w, r, status, apiErrorResponse{
		Error: apiError{
			Code:      code,
			Message:   message,
			RequestID: requestIDFromContext(r.Context()),
		},
	})
}

func (s *Server) requestLogging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		start := time.Now()
		next.ServeHTTP(recorder, r)
		s.logger.InfoContext(r.Context(), "http request",
			"request_id", requestIDFromContext(r.Context()),
			"method", r.Method,
			"path", r.URL.Path,
			"status", recorder.status,
			"duration", time.Since(start),
		)
	})
}

func (s *Server) requestMetrics(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		started := time.Now()
		next.ServeHTTP(recorder, r)
		route := metricRoute(r.Method, r.URL.Path)
		s.metrics.Observe(r.Method, route, recorder.status)
		s.metrics.ObserveRequestDuration(r.Method, route, time.Since(started))
	})
}

func (s *Server) requestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestID := strings.TrimSpace(r.Header.Get("X-Request-ID"))
		if !validRequestID(requestID) {
			var raw [16]byte
			if _, err := rand.Read(raw[:]); err != nil {
				s.logger.ErrorContext(r.Context(), "generate request ID", "error", err)
				requestID = "unavailable"
			} else {
				requestID = hex.EncodeToString(raw[:])
			}
		}
		ctx := context.WithValue(r.Context(), requestIDContextKey{}, requestID)
		w.Header().Set("X-Request-ID", requestID)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func (s *Server) notFound(w http.ResponseWriter, r *http.Request) {
	s.writeErrorCode(w, r, http.StatusNotFound, "route_not_found", "route not found")
}

func validRequestID(value string) bool {
	if value == "" || len(value) > 128 {
		return false
	}
	for _, character := range value {
		if (character < 'a' || character > 'z') &&
			(character < 'A' || character > 'Z') &&
			(character < '0' || character > '9') &&
			character != '.' && character != '_' && character != '-' {
			return false
		}
	}
	return true
}

func requestIDFromContext(ctx context.Context) string {
	requestID, _ := ctx.Value(requestIDContextKey{}).(string)
	return requestID
}

func metricRoute(method, path string) string {
	switch {
	case path == "/healthz":
		return "GET /healthz"
	case path == "/readyz":
		return "GET /readyz"
	case path == "/metrics":
		return "GET /metrics"
	case path == "/v1/accounts":
		return method + " /v1/accounts"
	case strings.HasPrefix(path, "/v1/accounts/") && strings.HasSuffix(path, "/balance"):
		return "GET /v1/accounts/{accountID}/balance"
	case strings.HasPrefix(path, "/v1/accounts/"):
		return "GET /v1/accounts/{accountID}"
	case path == "/v1/postings":
		return "POST /v1/postings"
	case path == "/v1/shadow/replay":
		return "POST /v1/shadow/replay"
	case path == "/v1/journal-entries":
		return method + " /v1/journal-entries"
	case strings.HasSuffix(path, "/reverse") && strings.HasPrefix(path, "/v1/journal-entries/"):
		return "POST /v1/journal-entries/{entryID}/reverse"
	case strings.HasPrefix(path, "/v1/journal-entries/"):
		return "GET /v1/journal-entries/{entryID}"
	case path == "/v1/audit/verify":
		return "POST /v1/audit/verify"
	case path == "/v1/rollout/status":
		return "GET /v1/rollout/status"
	case path == "/v1/rollout/evaluate":
		return "POST /v1/rollout/evaluate"
	default:
		return "unmatched"
	}
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (w *statusRecorder) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (s *Server) decodeJSON(w http.ResponseWriter, r *http.Request, destination any) bool {
	_, ok := s.decodeJSONBody(w, r, destination)
	return ok
}

func (s *Server) decodeJSONBody(w http.ResponseWriter, r *http.Request, destination any) ([]byte, bool) {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		s.writeError(w, r, http.StatusBadRequest, "invalid JSON request: "+err.Error())
		return nil, false
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(destination); err != nil {
		s.writeError(w, r, http.StatusBadRequest, "invalid JSON request: "+err.Error())
		return nil, false
	}
	var trailing any
	if err := decoder.Decode(&trailing); err == nil {
		s.writeError(w, r, http.StatusBadRequest, "request body must contain a single JSON value")
		return nil, false
	} else if !errors.Is(err, io.EOF) {
		s.writeError(w, r, http.StatusBadRequest, "invalid trailing JSON: "+err.Error())
		return nil, false
	}
	return body, true
}

func (s *Server) writeJSON(w http.ResponseWriter, r *http.Request, status int, value any) {
	body, err := json.Marshal(value)
	if err != nil {
		s.logger.ErrorContext(r.Context(), "encode HTTP response", "error", err)
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if _, err := w.Write(append(body, '\n')); err != nil {
		s.logger.ErrorContext(r.Context(), "write HTTP response", "error", err)
	}
}

func (s *Server) idempotencyKey(w http.ResponseWriter, r *http.Request) (string, bool) {
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if key == "" || len(key) > 255 {
		s.writeErrorCode(w, r, http.StatusBadRequest, "invalid_idempotency_key", "Idempotency-Key must contain 1 to 255 characters")
		return "", false
	}
	return key, true
}

func (s *Server) observeIdempotencyError(err error) {
	switch {
	case errors.Is(err, domain.ErrIdempotencyConflict):
		s.metrics.ObserveIdempotencyOutcome("conflict_payload_mismatch")
	case errors.Is(err, domain.ErrIdempotencyInProgress):
		s.metrics.ObserveIdempotencyOutcome("conflict_inflight")
	}
}

func statusErrorCode(status int) string {
	switch status {
	case http.StatusBadRequest:
		return "bad_request"
	case http.StatusNotFound:
		return "not_found"
	case http.StatusConflict:
		return "conflict"
	case http.StatusUnprocessableEntity:
		return "invalid_request"
	case http.StatusServiceUnavailable:
		return "service_unavailable"
	default:
		return "request_failed"
	}
}
