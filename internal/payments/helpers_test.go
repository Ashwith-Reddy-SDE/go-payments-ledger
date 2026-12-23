package payments_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/bank"
	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/payments"
	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/recon"
	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/testdb"
)

type fixture struct {
	t     *testing.T
	db    *pgxpool.Pool
	svc   *payments.Service
	alice string // payer, starts with 10_000
	bob   string // payee, starts empty
}

func setup(t *testing.T) *fixture {
	t.Helper()
	db := testdb.New(t)
	f := &fixture{t: t, db: db, svc: payments.NewService(db)}
	f.alice = f.account("alice", 10_000)
	f.bob = f.account("bob", 0)
	return f
}

func (f *fixture) account(name string, balance int64) string {
	f.t.Helper()
	ctx := context.Background()
	a, err := f.svc.CreateAccount(ctx, name, "USD")
	if err != nil {
		f.t.Fatal(err)
	}
	if balance > 0 {
		if _, err := f.svc.Deposit(ctx, "seed-"+a.ID, a.ID, balance); err != nil {
			f.t.Fatal(err)
		}
	}
	return a.ID
}

func (f *fixture) balance(id string) int64 {
	f.t.Helper()
	a, err := f.svc.GetAccount(context.Background(), id)
	if err != nil {
		f.t.Fatal(err)
	}
	return a.Balance
}

func (f *fixture) pay(key string, amount int64) payments.Payment {
	f.t.Helper()
	p, _, err := f.svc.CreatePayment(context.Background(), key, payments.CreateRequest{
		SourceAccountID: f.alice, DestAccountID: f.bob, Amount: amount, Currency: "USD",
	})
	if err != nil {
		f.t.Fatal(err)
	}
	return p
}

func (f *fixture) get(id string) payments.Payment {
	f.t.Helper()
	p, err := f.svc.Get(context.Background(), id)
	if err != nil {
		f.t.Fatal(err)
	}
	return p
}

var eventSeq atomic.Int64

// event builds a bank event for p with a fresh id.
func event(p payments.Payment, kind bank.EventType, seq int) bank.Event {
	return bank.Event{
		ID: fmt.Sprintf("evt_test_%d", eventSeq.Add(1)), Type: kind, Reference: p.ID,
		BankRef: "bk_test", Seq: seq, Amount: p.Amount, Currency: p.Currency, OccurredAt: time.Now(),
	}
}

func (f *fixture) apply(ev bank.Event) payments.EventResult {
	f.t.Helper()
	res, err := f.svc.ApplyEvent(context.Background(), ev)
	if err != nil {
		f.t.Fatal(err)
	}
	return res
}

// checkIntegrity fails the test if the ledger disagrees with itself.
func (f *fixture) checkIntegrity() {
	f.t.Helper()
	problems, err := recon.CheckIntegrity(context.Background(), f.db)
	if err != nil {
		f.t.Fatal(err)
	}
	for _, p := range problems {
		f.t.Error("integrity:", p)
	}
}
