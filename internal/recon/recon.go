// Package recon checks the ledger against the bank's settlement file.
//
// The bank is the source of truth for what money actually moved. Every night
// (or on demand) we download the file of transfers it settled on a day and
// compare it with the payments the ledger marked settled on that day. We also
// check the ledger against itself: every payment's entries must match its
// status, and the clearing account must hold exactly the money in flight.
package recon

import (
	"context"
	"fmt"
	"io"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/bank"
	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/payments"
)

// Kind names a type of mismatch.
type Kind string

const (
	// MissingInLedger: the bank settled a transfer we have no payment for.
	MissingInLedger Kind = "missing_in_ledger"
	// NotSettledInLedger: the bank settled it, but the ledger shows another
	// status. Usually a webhook that hasn't arrived yet.
	NotSettledInLedger Kind = "not_settled_in_ledger"
	// MissingAtBank: the ledger says settled, but the bank's file doesn't have it.
	MissingAtBank Kind = "missing_at_bank"
	// AmountMismatch: both sides have it, with different amounts or currencies.
	AmountMismatch Kind = "amount_mismatch"
	// DateMismatch: both say settled, on different days.
	DateMismatch Kind = "date_mismatch"
)

// Mismatch is one difference between the ledger and the bank.
type Mismatch struct {
	Kind      Kind   `json:"kind"`
	Reference string `json:"reference"`
	BankRef   string `json:"bank_ref,omitempty"`
	Detail    string `json:"detail"`
}

// Report is the result of a reconciliation run.
type Report struct {
	Date            string     `json:"date"`
	BankRows        int        `json:"bank_rows"`
	LedgerRows      int        `json:"ledger_rows"`
	Matched         int        `json:"matched"`
	Mismatches      []Mismatch `json:"mismatches"`
	IntegrityErrors []string   `json:"integrity_errors"`
}

// OK reports whether the run found nothing wrong.
func (r Report) OK() bool { return len(r.Mismatches) == 0 && len(r.IntegrityErrors) == 0 }

// LedgerPayment is the ledger's side of one payment.
type LedgerPayment struct {
	ID            string
	Status        payments.Status
	Amount        int64
	Currency      string
	BankSettledAt *time.Time
}

// Compare matches the bank's settlement rows for day against the payments the
// ledger settled that day. known holds any other payments the bank rows
// refer to, so a row can be told apart from one we have never seen.
func Compare(day time.Time, bankRows []bank.SettlementRow, settled []LedgerPayment, known map[string]LedgerPayment) Report {
	rep := Report{Date: day.Format(time.DateOnly), BankRows: len(bankRows), LedgerRows: len(settled)}

	ours := make(map[string]LedgerPayment, len(settled))
	for _, p := range settled {
		ours[p.ID] = p
	}
	seen := make(map[string]bool, len(bankRows))

	for _, row := range bankRows {
		seen[row.Reference] = true
		p, ok := ours[row.Reference]
		if !ok {
			p, ok = known[row.Reference]
		}
		switch {
		case !ok:
			rep.add(MissingInLedger, row.Reference, row.BankRef,
				fmt.Sprintf("bank settled %d %s, ledger has no such payment", row.Amount, row.Currency))
		case p.Amount != row.Amount || p.Currency != row.Currency:
			rep.add(AmountMismatch, row.Reference, row.BankRef,
				fmt.Sprintf("bank %d %s, ledger %d %s", row.Amount, row.Currency, p.Amount, p.Currency))
		case p.Status != payments.StatusSettled:
			rep.add(NotSettledInLedger, row.Reference, row.BankRef,
				fmt.Sprintf("bank settled it, ledger says %s", p.Status))
		case p.BankSettledAt == nil || !sameDay(*p.BankSettledAt, day):
			rep.add(DateMismatch, row.Reference, row.BankRef,
				fmt.Sprintf("bank settled it on %s, ledger on another day", rep.Date))
		default:
			rep.Matched++
		}
	}
	for _, p := range settled {
		if !seen[p.ID] {
			rep.add(MissingAtBank, p.ID, "",
				fmt.Sprintf("ledger settled %d %s, not in the bank's file", p.Amount, p.Currency))
		}
	}
	sort.Slice(rep.Mismatches, func(i, j int) bool {
		a, b := rep.Mismatches[i], rep.Mismatches[j]
		if a.Kind != b.Kind {
			return a.Kind < b.Kind
		}
		return a.Reference < b.Reference
	})
	return rep
}

func (r *Report) add(k Kind, ref, bankRef, detail string) {
	r.Mismatches = append(r.Mismatches, Mismatch{Kind: k, Reference: ref, BankRef: bankRef, Detail: detail})
}

func sameDay(t, day time.Time) bool {
	return t.UTC().Format(time.DateOnly) == day.UTC().Format(time.DateOnly)
}

// SettlementSource gives the bank's settlement file. *bank.Client has it.
type SettlementSource interface {
	Settlements(ctx context.Context, day time.Time) ([]bank.SettlementRow, error)
}

// Reconciler loads both sides and compares them.
type Reconciler struct {
	DB   *pgxpool.Pool
	Bank SettlementSource
}

// Run reconciles one UTC day.
func (r *Reconciler) Run(ctx context.Context, day time.Time) (Report, error) {
	day = time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, time.UTC)
	bankRows, err := r.Bank.Settlements(ctx, day)
	if err != nil {
		return Report{}, fmt.Errorf("download settlement file: %w", err)
	}

	const cols = `id::text, status, amount, currency, bank_settled_at`
	rows, err := r.DB.Query(ctx,
		`SELECT `+cols+` FROM payments
		  WHERE status = 'settled' AND bank_settled_at >= $1 AND bank_settled_at < $2`,
		day, day.AddDate(0, 0, 1))
	if err != nil {
		return Report{}, err
	}
	settled, err := pgx.CollectRows(rows, scanLedgerPayment)
	if err != nil {
		return Report{}, err
	}

	var refs []string
	for _, row := range bankRows {
		if payments.ValidID(row.Reference) {
			refs = append(refs, row.Reference)
		}
	}
	rows, err = r.DB.Query(ctx, `SELECT `+cols+` FROM payments WHERE id = ANY($1::uuid[])`, refs)
	if err != nil {
		return Report{}, err
	}
	others, err := pgx.CollectRows(rows, scanLedgerPayment)
	if err != nil {
		return Report{}, err
	}
	known := make(map[string]LedgerPayment, len(others))
	for _, p := range others {
		known[p.ID] = p
	}

	rep := Compare(day, bankRows, settled, known)
	rep.IntegrityErrors, err = CheckIntegrity(ctx, r.DB)
	return rep, err
}

func scanLedgerPayment(row pgx.CollectableRow) (LedgerPayment, error) {
	var p LedgerPayment
	err := row.Scan(&p.ID, &p.Status, &p.Amount, &p.Currency, &p.BankSettledAt)
	return p, err
}

// CheckIntegrity checks the ledger against itself and returns any problems.
func CheckIntegrity(ctx context.Context, db *pgxpool.Pool) ([]string, error) {
	var problems []string

	// 1. Every journal entry balances. The database enforces this at commit;
	//    checking again costs little and would catch a disabled trigger.
	rows, err := db.Query(ctx,
		`SELECT entry_id FROM ledger_lines GROUP BY entry_id
		 HAVING SUM(CASE direction WHEN 'debit' THEN amount ELSE 0 END)
		     <> SUM(CASE direction WHEN 'credit' THEN amount ELSE 0 END)`)
	if err != nil {
		return nil, err
	}
	unbalanced, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return nil, err
	}
	for _, id := range unbalanced {
		problems = append(problems, fmt.Sprintf("journal entry %d is unbalanced", id))
	}

	// 2. Each payment's entries match its status.
	rows, err = db.Query(ctx,
		`SELECT p.id::text, p.status,
		        COALESCE(bool_or(e.kind = 'hold'), false),
		        COALESCE(bool_or(e.kind = 'settle'), false),
		        COALESCE(bool_or(e.kind = 'release'), false)
		   FROM payments p LEFT JOIN journal_entries e ON e.payment_id = p.id
		  GROUP BY p.id, p.status`)
	if err != nil {
		return nil, err
	}
	type entries struct {
		id                     string
		status                 payments.Status
		hold, settled, release bool
	}
	all, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (entries, error) {
		var e entries
		err := r.Scan(&e.id, &e.status, &e.hold, &e.settled, &e.release)
		return e, err
	})
	if err != nil {
		return nil, err
	}
	for _, e := range all {
		wantSettle := e.status == payments.StatusSettled
		wantRelease := e.status == payments.StatusFailed
		if !e.hold || e.settled != wantSettle || e.release != wantRelease {
			problems = append(problems, fmt.Sprintf(
				"payment %s is %s but has entries hold=%t settle=%t release=%t",
				e.id, e.status, e.hold, e.settled, e.release))
		}
	}

	// 3. Clearing holds exactly the money of payments still in flight.
	rows, err = db.Query(ctx,
		`WITH clearing AS (
		     SELECT a.currency,
		            COALESCE(SUM(CASE l.direction WHEN 'credit' THEN l.amount ELSE -l.amount END), 0) AS balance
		       FROM accounts a LEFT JOIN ledger_lines l ON l.account_id = a.id
		      WHERE a.kind = 'system' AND a.name LIKE 'clearing:%'
		      GROUP BY a.currency),
		  in_flight AS (
		     SELECT currency, SUM(amount) AS amount FROM payments
		      WHERE status IN ('pending', 'submitted') GROUP BY currency)
		 SELECT COALESCE(c.currency, f.currency), COALESCE(c.balance, 0), COALESCE(f.amount, 0)
		   FROM clearing c FULL JOIN in_flight f ON f.currency = c.currency
		  WHERE COALESCE(c.balance, 0) <> COALESCE(f.amount, 0)`)
	if err != nil {
		return nil, err
	}
	type gap struct {
		currency        string
		balance, flight int64
	}
	gaps, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (gap, error) {
		var g gap
		err := r.Scan(&g.currency, &g.balance, &g.flight)
		return g, err
	})
	if err != nil {
		return nil, err
	}
	for _, g := range gaps {
		problems = append(problems, fmt.Sprintf(
			"clearing:%s holds %d but payments in flight total %d", g.currency, g.balance, g.flight))
	}
	return problems, nil
}

// Print writes the report for a person to read.
func (r Report) Print(w io.Writer) {
	fmt.Fprintf(w, "Reconciliation for %s\n", r.Date)
	fmt.Fprintf(w, "  bank settled:   %d\n  ledger settled: %d\n  matched:        %d\n", r.BankRows, r.LedgerRows, r.Matched)
	if r.OK() {
		fmt.Fprintln(w, "  result:         OK, no differences")
		return
	}
	if len(r.Mismatches) > 0 {
		fmt.Fprintf(w, "\n%d mismatches:\n", len(r.Mismatches))
		for _, m := range r.Mismatches {
			fmt.Fprintf(w, "  %-22s %s  %s\n", m.Kind, m.Reference, m.Detail)
		}
	}
	if len(r.IntegrityErrors) > 0 {
		fmt.Fprintf(w, "\n%d ledger integrity problems:\n", len(r.IntegrityErrors))
		for _, p := range r.IntegrityErrors {
			fmt.Fprintf(w, "  %s\n", p)
		}
	}
}
