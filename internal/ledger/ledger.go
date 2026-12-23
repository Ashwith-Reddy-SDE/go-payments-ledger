// Package ledger is a double-entry ledger on Postgres.
//
// Money only moves through journal entries. Each entry has two or more lines,
// and its debits must equal its credits. Lines are never edited or deleted;
// the database enforces that with triggers. An account's balance is the sum
// of its credits minus the sum of its debits.
package ledger

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Direction says which side of an entry a line is on.
type Direction string

const (
	Debit  Direction = "debit"
	Credit Direction = "credit"
)

// Entry kinds.
const (
	KindDeposit = "deposit" // money comes in from outside
	KindHold    = "hold"    // a payment moves money from the payer into clearing
	KindSettle  = "settle"  // the bank settled: clearing to the payee
	KindRelease = "release" // the payment failed: clearing back to the payer
)

var (
	// ErrUnbalanced means the entry's debits and credits differ.
	ErrUnbalanced = errors.New("ledger: entry is unbalanced")
	// ErrDuplicateEntry means this payment already posted an entry of this kind,
	// or the deposit's idempotency key was already used.
	ErrDuplicateEntry = errors.New("ledger: entry already posted")
	// ErrCurrency means a line's account holds a different currency.
	ErrCurrency = errors.New("ledger: account currency does not match entry")
)

// Line is one side of a journal entry.
type Line struct {
	AccountID string
	Direction Direction
	Amount    int64 // minor units, such as cents
}

// Entry is a set of lines that are posted together.
type Entry struct {
	Kind           string
	Currency       string
	PaymentID      string // empty for deposits
	IdempotencyKey string // used by deposits
	Lines          []Line
}

// Move returns the two lines that move amount from one account to another.
func Move(from, to string, amount int64) []Line {
	return []Line{
		{AccountID: from, Direction: Debit, Amount: amount},
		{AccountID: to, Direction: Credit, Amount: amount},
	}
}

// Querier is the part of pgx.Tx and pgxpool.Pool that the ledger needs.
type Querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Validate checks an entry before it reaches the database.
func (e Entry) Validate() error {
	if len(e.Lines) < 2 {
		return fmt.Errorf("%w: needs at least two lines", ErrUnbalanced)
	}
	var debits, credits int64
	for _, l := range e.Lines {
		if l.Amount <= 0 {
			return fmt.Errorf("ledger: line amount must be positive, got %d", l.Amount)
		}
		switch l.Direction {
		case Debit:
			debits += l.Amount
		case Credit:
			credits += l.Amount
		default:
			return fmt.Errorf("ledger: unknown direction %q", l.Direction)
		}
	}
	if debits != credits {
		return fmt.Errorf("%w: debits %d, credits %d", ErrUnbalanced, debits, credits)
	}
	return nil
}

// Post writes the entry and its lines inside tx. The caller commits.
func Post(ctx context.Context, tx pgx.Tx, e Entry) (int64, error) {
	if err := e.Validate(); err != nil {
		return 0, err
	}

	ids := make([]string, len(e.Lines))
	for i, l := range e.Lines {
		ids[i] = l.AccountID
	}
	var wrong int
	if err := tx.QueryRow(ctx,
		`SELECT count(*) FROM accounts WHERE id = ANY($1::uuid[]) AND currency <> $2`,
		ids, e.Currency).Scan(&wrong); err != nil {
		return 0, fmt.Errorf("check currencies: %w", err)
	}
	if wrong > 0 {
		return 0, ErrCurrency
	}

	var entryID int64
	err := tx.QueryRow(ctx,
		`INSERT INTO journal_entries (kind, payment_id, idempotency_key)
		 VALUES ($1, NULLIF($2, '')::uuid, NULLIF($3, ''))
		 RETURNING id`,
		e.Kind, e.PaymentID, e.IdempotencyKey).Scan(&entryID)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return 0, ErrDuplicateEntry
		}
		return 0, fmt.Errorf("insert journal entry: %w", err)
	}

	for _, l := range e.Lines {
		if _, err := tx.Exec(ctx,
			`INSERT INTO ledger_lines (entry_id, account_id, direction, amount, currency)
			 VALUES ($1, $2, $3, $4, $5)`,
			entryID, l.AccountID, string(l.Direction), l.Amount, e.Currency); err != nil {
			return 0, fmt.Errorf("insert ledger line: %w", err)
		}
	}
	return entryID, nil
}

// Balance returns credits minus debits for the account.
func Balance(ctx context.Context, q Querier, accountID string) (int64, error) {
	var balance int64
	err := q.QueryRow(ctx,
		`SELECT COALESCE(SUM(CASE direction WHEN 'credit' THEN amount ELSE -amount END), 0)
		   FROM ledger_lines WHERE account_id = $1`, accountID).Scan(&balance)
	return balance, err
}

// SystemAccount returns the id of a system account such as "clearing:USD",
// creating it the first time it is needed.
func SystemAccount(ctx context.Context, q Querier, purpose, currency string) (string, error) {
	name := purpose + ":" + currency
	if _, err := q.Exec(ctx,
		`INSERT INTO accounts (name, currency, kind) VALUES ($1, $2, 'system')
		 ON CONFLICT (name) WHERE kind = 'system' DO NOTHING`, name, currency); err != nil {
		return "", fmt.Errorf("create system account %s: %w", name, err)
	}
	var id string
	err := q.QueryRow(ctx,
		`SELECT id::text FROM accounts WHERE name = $1 AND kind = 'system'`, name).Scan(&id)
	return id, err
}

// System account purposes.
const (
	Clearing = "clearing" // money in flight between hold and settlement
	Funding  = "funding"  // the outside world; deposits come from here
)
