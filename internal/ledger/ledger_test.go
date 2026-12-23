package ledger_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/ledger"
	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/testdb"
)

func TestValidate(t *testing.T) {
	tests := []struct {
		name  string
		lines []ledger.Line
		ok    bool
	}{
		{"balanced", ledger.Move("a", "b", 100), true},
		{"one line", []ledger.Line{{AccountID: "a", Direction: ledger.Debit, Amount: 1}}, false},
		{"unbalanced", []ledger.Line{
			{AccountID: "a", Direction: ledger.Debit, Amount: 100},
			{AccountID: "b", Direction: ledger.Credit, Amount: 99},
		}, false},
		{"zero amount", ledger.Move("a", "b", 0), false},
		{"three way", []ledger.Line{
			{AccountID: "a", Direction: ledger.Debit, Amount: 100},
			{AccountID: "b", Direction: ledger.Credit, Amount: 60},
			{AccountID: "c", Direction: ledger.Credit, Amount: 40},
		}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ledger.Entry{Kind: ledger.KindDeposit, Currency: "USD", Lines: tt.lines}.Validate()
			if (err == nil) != tt.ok {
				t.Fatalf("Validate() = %v, want ok=%t", err, tt.ok)
			}
		})
	}
}

func newAccount(t *testing.T, db *pgxpool.Pool, currency string) string {
	t.Helper()
	var id string
	if err := db.QueryRow(context.Background(),
		`INSERT INTO accounts (name, currency) VALUES ('test', $1) RETURNING id::text`, currency).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

func TestPostAndBalance(t *testing.T) {
	db := testdb.New(t)
	ctx := context.Background()
	a, b := newAccount(t, db, "USD"), newAccount(t, db, "USD")

	err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		_, err := ledger.Post(ctx, tx, ledger.Entry{Kind: ledger.KindDeposit, Currency: "USD", Lines: ledger.Move(a, b, 2500)})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	for acct, want := range map[string]int64{a: -2500, b: 2500} {
		got, err := ledger.Balance(ctx, db, acct)
		if err != nil || got != want {
			t.Errorf("Balance(%s) = %d, %v; want %d", acct, got, err, want)
		}
	}
}

func TestPostRejectsWrongCurrency(t *testing.T) {
	db := testdb.New(t)
	ctx := context.Background()
	usd, eur := newAccount(t, db, "USD"), newAccount(t, db, "EUR")

	err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		_, err := ledger.Post(ctx, tx, ledger.Entry{Kind: ledger.KindDeposit, Currency: "USD", Lines: ledger.Move(usd, eur, 1)})
		return err
	})
	if !errors.Is(err, ledger.ErrCurrency) {
		t.Fatalf("got %v, want ErrCurrency", err)
	}
}

func TestDatabaseRejectsUnbalancedEntry(t *testing.T) {
	// Even code that skips Post can't commit an unbalanced entry.
	db := testdb.New(t)
	ctx := context.Background()
	a := newAccount(t, db, "USD")

	err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		var id int64
		if err := tx.QueryRow(ctx, `INSERT INTO journal_entries (kind) VALUES ('deposit') RETURNING id`).Scan(&id); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO ledger_lines (entry_id, account_id, direction, amount, currency)
		                        VALUES ($1, $2, 'credit', 100, 'USD')`, id, a)
		return err
	})
	if err == nil || !strings.Contains(err.Error(), "unbalanced") {
		t.Fatalf("commit of unbalanced entry: got %v, want an unbalanced error", err)
	}
}

func TestLedgerIsAppendOnly(t *testing.T) {
	db := testdb.New(t)
	ctx := context.Background()
	a, b := newAccount(t, db, "USD"), newAccount(t, db, "USD")
	if err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		_, err := ledger.Post(ctx, tx, ledger.Entry{Kind: ledger.KindDeposit, Currency: "USD", Lines: ledger.Move(a, b, 10)})
		return err
	}); err != nil {
		t.Fatal(err)
	}

	for _, sql := range []string{
		`UPDATE ledger_lines SET amount = 1`,
		`DELETE FROM ledger_lines`,
		`TRUNCATE ledger_lines`,
		`UPDATE journal_entries SET kind = 'hold'`,
		`DELETE FROM journal_entries`,
	} {
		if _, err := db.Exec(ctx, sql); err == nil || !strings.Contains(err.Error(), "append-only") {
			t.Errorf("%s: got %v, want append-only error", sql, err)
		}
	}
}

func TestEachPaymentEntryPostsOnce(t *testing.T) {
	db := testdb.New(t)
	ctx := context.Background()
	a, b := newAccount(t, db, "USD"), newAccount(t, db, "USD")
	var paymentID string
	if err := db.QueryRow(ctx,
		`INSERT INTO payments (kind, source_account_id, dest_account_id, amount, currency, status, idempotency_key, request_hash)
		 VALUES ('payment', $1, $2, 10, 'USD', 'pending', 'k', 'h') RETURNING id::text`, a, b).Scan(&paymentID); err != nil {
		t.Fatal(err)
	}
	post := func() error {
		return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
			_, err := ledger.Post(ctx, tx, ledger.Entry{Kind: ledger.KindHold, Currency: "USD", PaymentID: paymentID, Lines: ledger.Move(a, b, 10)})
			return err
		})
	}
	if err := post(); err != nil {
		t.Fatal(err)
	}
	if err := post(); !errors.Is(err, ledger.ErrDuplicateEntry) {
		t.Fatalf("second hold: got %v, want ErrDuplicateEntry", err)
	}
}
