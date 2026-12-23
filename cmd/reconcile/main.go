// Command reconcile compares one day of the ledger with the bank's
// settlement file. It exits with status 1 if anything differs, so a
// scheduler can alert on it.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/bank"
	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/db"
	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/recon"
)

func main() {
	date := flag.String("date", time.Now().UTC().Format(time.DateOnly), "UTC day to reconcile, YYYY-MM-DD")
	asJSON := flag.Bool("json", false, "print the report as JSON")
	flag.Parse()

	ok, err := run(*date, *asJSON)
	if err != nil {
		fmt.Fprintln(os.Stderr, "reconcile:", err)
		os.Exit(2)
	}
	if !ok {
		os.Exit(1)
	}
}

func run(date string, asJSON bool) (ok bool, err error) {
	day, err := time.Parse(time.DateOnly, date)
	if err != nil {
		return false, fmt.Errorf("bad -date: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	pool, err := db.Connect(ctx, env("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/ledger?sslmode=disable"))
	if err != nil {
		return false, err
	}
	defer pool.Close()
	if err := db.Migrate(ctx, pool); err != nil {
		return false, err
	}

	r := &recon.Reconciler{DB: pool, Bank: bank.NewClient(env("BANK_URL", "http://localhost:8081"), 30*time.Second)}
	rep, err := r.Run(ctx, day)
	if err != nil {
		return false, err
	}
	if asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(rep); err != nil {
			return false, err
		}
	} else {
		rep.Print(os.Stdout)
	}
	return rep.OK(), nil
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
