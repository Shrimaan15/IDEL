package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Shrimaan15/IDEL/internal/api"
	"github.com/Shrimaan15/IDEL/internal/rollout"
	"github.com/Shrimaan15/IDEL/internal/storage/postgres"
	"github.com/Shrimaan15/IDEL/internal/telemetry"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: logLevel(os.Getenv("LOG_LEVEL"))}))
	if err := run(logger); err != nil {
		logger.Error("ledger server stopped", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	databaseURL := envOrDefault("DATABASE_URL", "postgres://ledger:ledger@localhost:5432/ledger?sslmode=disable")
	address := envOrDefault("HTTP_ADDR", ":8080")

	rootCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	startupCtx, cancelStartup := context.WithTimeout(rootCtx, 10*time.Second)
	pool, err := postgres.OpenPool(startupCtx, databaseURL)
	cancelStartup()
	if err != nil {
		return err
	}
	defer pool.Close()

	repository := postgres.NewRepository(pool)
	registry, err := rollout.NewRegistry(map[string]rollout.Path{
		"v1": rollout.DeterministicPath{},
		"v2": rollout.GroupedPath{},
	})
	if err != nil {
		return err
	}
	shadowRunner, err := rollout.NewRunner(repository, registry, "v1", "v2")
	if err != nil {
		return err
	}
	handler := api.NewServer(repository, repository, logger, telemetry.NewMetrics(), shadowRunner).Handler()
	server := &http.Server{
		Addr:              address,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	serverErrors := make(chan error, 1)
	go func() {
		logger.Info("ledger API listening", "address", address)
		serverErrors <- server.ListenAndServe()
	}()
	select {
	case err := <-serverErrors:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-rootCtx.Done():
	}

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelShutdown()
	if err := server.Shutdown(shutdownCtx); err != nil {
		if closeErr := server.Close(); closeErr != nil {
			return errors.Join(err, closeErr)
		}
		return err
	}
	return nil
}

func logLevel(value string) slog.Level {
	switch strings.ToLower(value) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

func envOrDefault(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}
