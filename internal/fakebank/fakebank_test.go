package fakebank_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/bank"
	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/fakebank"
)

func TestBankHonoursIdempotencyKeys(t *testing.T) {
	b := fakebank.New(fakebank.Config{Plan: func(string, int) fakebank.Fault { return fakebank.LostResponse }})
	srv := httptest.NewServer(b.Handler())
	defer srv.Close()
	c := bank.NewClient(srv.URL, time.Second)
	req := bank.TransferRequest{Reference: "p1", Amount: 100, Currency: "USD"}

	for i := 0; i < 3; i++ {
		if _, err := c.Submit(context.Background(), req); !errors.Is(err, bank.ErrRetryable) {
			t.Fatalf("submit %d: got %v, want a retryable error", i, err)
		}
	}
	got, err := c.Lookup(context.Background(), "p1")
	if err != nil {
		t.Fatal(err)
	}
	if got.BankRef != "bk_000001" || got.Status != bank.StatusAccepted {
		t.Fatalf("lookup = %+v, want one accepted transfer", got)
	}
	if _, err := c.Lookup(context.Background(), "nope"); !errors.Is(err, bank.ErrNotFound) {
		t.Fatalf("unknown lookup: %v", err)
	}
}

func TestSettlementFileListsSettledTransfers(t *testing.T) {
	now := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	b := fakebank.New(fakebank.Config{Now: func() time.Time { return now }})
	srv := httptest.NewServer(b.Handler())
	defer srv.Close()
	c := bank.NewClient(srv.URL, time.Second)

	for _, ref := range []string{"p1", "p2"} {
		if _, err := c.Submit(context.Background(), bank.TransferRequest{Reference: ref, Amount: 10, Currency: "USD"}); err != nil {
			t.Fatal(err)
		}
	}
	b.SettleDue(context.Background())

	rows, err := c.Settlements(context.Background(), now)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatalf("%d rows, want 2", len(rows))
	}
	rows, _ = c.Settlements(context.Background(), now.AddDate(0, 0, 1))
	if len(rows) != 0 {
		t.Fatalf("next day has %d rows, want 0", len(rows))
	}
}
