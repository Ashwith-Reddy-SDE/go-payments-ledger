// Command server runs the payments API and the worker that talks to the bank.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/api"
	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/bank"
	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/db"
	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/payments"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)
	if err := run(logger); err != nil {
		logger.Error("server stopped", "err", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := db.Connect(ctx, env("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/ledger?sslmode=disable"))
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := db.Migrate(ctx, pool); err != nil {
		return err
	}

	svc := payments.NewService(pool)
	worker := &payments.Worker{
		DB:           pool,
		Bank:         bank.NewClient(env("BANK_URL", "http://localhost:8081"), 2*time.Second),
		Backoff:      payments.NewBackoff(500*time.Millisecond, 30*time.Second, time.Now().UnixNano()),
		MaxAttempts:  8,
		Lease:        30 * time.Second,
		BatchSize:    20,
		PollInterval: 500 * time.Millisecond,
		Logger:       logger,
	}
	go worker.Run(ctx) //nolint:errcheck

	srv := &http.Server{
		Addr:              env("ADDR", ":8080"),
		Handler:           (&api.Server{Payments: svc, WebhookSecret: []byte(env("WEBHOOK_SECRET", "dev-secret")), Logger: logger}).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	logger.Info("payments API listening", "addr", srv.Addr)

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdown); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
