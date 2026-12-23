// Command fakebank runs the misbehaving partner bank as its own service.
package main

import (
	"context"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/fakebank"
)

func main() {
	addr := flag.String("addr", env("ADDR", ":8081"), "listen address")
	webhookURL := flag.String("webhook-url", env("WEBHOOK_URL", "http://localhost:8080/webhooks/bank"), "where to send settlement webhooks")
	chaos := flag.Float64("chaos", 0.1, "chance of each kind of fault, from 0 to 1")
	settleAfter := flag.Duration("settle-after", 3*time.Second, "how long a transfer waits before it settles")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	b := fakebank.New(fakebank.Config{
		Faults:        fakebank.Chaos(*chaos),
		Seed:          time.Now().UnixNano(),
		SlowDelay:     3 * time.Second,
		SettleAfter:   *settleAfter,
		WebhookURL:    *webhookURL,
		WebhookSecret: []byte(env("WEBHOOK_SECRET", "dev-secret")),
		Logger:        logger,
	})
	go b.Run(ctx, time.Second)

	srv := &http.Server{Addr: *addr, Handler: b.Handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	}()
	logger.Info("fake bank listening", "addr", *addr, "chaos", *chaos)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		logger.Error("fake bank stopped", "err", err)
		os.Exit(1)
	}
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
