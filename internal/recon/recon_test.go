package recon_test

import (
	"testing"
	"time"

	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/bank"
	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/payments"
	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/recon"
)

func TestCompare(t *testing.T) {
	day := time.Date(2026, 12, 23, 0, 0, 0, 0, time.UTC)
	at := day.Add(9 * time.Hour)
	yesterday := day.Add(-time.Hour)
	row := func(ref string, amount int64) bank.SettlementRow {
		return bank.SettlementRow{BankRef: "bk_" + ref, Reference: ref, Amount: amount, Currency: "USD", SettledAt: at}
	}
	lp := func(ref string, status payments.Status, amount int64, settled *time.Time) recon.LedgerPayment {
		return recon.LedgerPayment{ID: ref, Status: status, Amount: amount, Currency: "USD", BankSettledAt: settled}
	}

	bankRows := []bank.SettlementRow{
		row("ok", 100),
		row("ghost", 50),     // we never made it
		row("late", 70),      // webhook not here yet
		row("short", 90),     // amounts differ
		row("yesterday", 30), // we recorded it on another day
	}
	settled := []recon.LedgerPayment{
		lp("ok", payments.StatusSettled, 100, &at),
		lp("short", payments.StatusSettled, 95, &at),
		lp("phantom", payments.StatusSettled, 40, &at), // bank never settled it
	}
	known := map[string]recon.LedgerPayment{
		"late":      lp("late", payments.StatusSubmitted, 70, nil),
		"yesterday": lp("yesterday", payments.StatusSettled, 30, &yesterday),
	}

	rep := recon.Compare(day, bankRows, settled, known)
	want := map[string]recon.Kind{
		"ghost":     recon.MissingInLedger,
		"late":      recon.NotSettledInLedger,
		"short":     recon.AmountMismatch,
		"yesterday": recon.DateMismatch,
		"phantom":   recon.MissingAtBank,
	}
	if rep.Matched != 1 {
		t.Errorf("matched = %d, want 1", rep.Matched)
	}
	if len(rep.Mismatches) != len(want) {
		t.Fatalf("got %d mismatches, want %d: %+v", len(rep.Mismatches), len(want), rep.Mismatches)
	}
	for _, m := range rep.Mismatches {
		if want[m.Reference] != m.Kind {
			t.Errorf("%s: got %s, want %s", m.Reference, m.Kind, want[m.Reference])
		}
	}
	if rep.OK() {
		t.Error("report with mismatches says OK")
	}
}

func TestCompareClean(t *testing.T) {
	day := time.Date(2026, 12, 23, 0, 0, 0, 0, time.UTC)
	rep := recon.Compare(day, nil, nil, nil)
	if !rep.OK() || rep.Matched != 0 {
		t.Fatalf("empty day: %+v", rep)
	}
}
