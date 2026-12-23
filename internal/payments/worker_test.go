package payments_test

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/api"
	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/bank"
	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/fakebank"
	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/payments"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

type bankHarness struct {
	bank   *fakebank.Bank
	worker *payments.Worker
}

// withBank starts the API (for webhooks) and a fake bank that follows plan.
func (f *fixture) withBank(plan func(ref string, attempt int) fakebank.Fault) *bankHarness {
	secret := []byte("test-secret")
	apiSrv := httptest.NewServer((&api.Server{Payments: f.svc, WebhookSecret: secret, Logger: quiet}).Handler())
	f.t.Cleanup(apiSrv.Close)

	b := fakebank.New(fakebank.Config{
		Plan: plan, SlowDelay: 300 * time.Millisecond,
		WebhookURL: apiSrv.URL + "/webhooks/bank", WebhookSecret: secret, Logger: quiet,
	})
	bankSrv := httptest.NewServer(b.Handler())
	f.t.Cleanup(bankSrv.Close)

	return &bankHarness{bank: b, worker: &payments.Worker{
		DB: f.db, Bank: bank.NewClient(bankSrv.URL, 100*time.Millisecond),
		Backoff: payments.NewBackoff(time.Millisecond, 5*time.Millisecond, 1), MaxAttempts: 3,
		Lease: time.Second, BatchSize: 10, PollInterval: 5 * time.Millisecond, Logger: quiet,
	}}
}

// runUntil runs worker batches until the payment leaves pending.
func (h *bankHarness) runUntil(t *testing.T, f *fixture, id string) payments.Payment {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := h.worker.RunOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
		if p := f.get(id); p.Status != payments.StatusPending {
			return p
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("payment %s still pending", id)
	return payments.Payment{}
}

func always(fault fakebank.Fault) func(string, int) fakebank.Fault {
	return func(string, int) fakebank.Fault { return fault }
}

// onAttempt returns fault on the given attempts and no fault otherwise.
func onAttempt(fault fakebank.Fault, attempts ...int) func(string, int) fakebank.Fault {
	return func(_ string, n int) fakebank.Fault {
		for _, a := range attempts {
			if a == n {
				return fault
			}
		}
		return fakebank.NoFault
	}
}

func TestWorkerHappyPath(t *testing.T) {
	f := setup(t)
	h := f.withBank(always(fakebank.NoFault))
	p := f.pay("k", 1_200)

	p = h.runUntil(t, f, p.ID)
	if p.Status != payments.StatusSubmitted || p.BankRef == nil {
		t.Fatalf("after submit: status=%s bank_ref=%v", p.Status, p.BankRef)
	}
	h.bank.SettleDue(context.Background())
	if got := f.get(p.ID).Status; got != payments.StatusSettled {
		t.Fatalf("after webhook: %s, want settled", got)
	}
	if got := f.balance(f.bob); got != 1_200 {
		t.Errorf("bob = %d, want 1200", got)
	}
	f.checkIntegrity()
}

func TestWorkerRetriesWhenTheBankLosesItsReply(t *testing.T) {
	// The bank creates the transfer but the reply is lost. Our retry carries
	// the same idempotency key, so the bank answers with the same transfer
	// instead of making a second one.
	f := setup(t)
	h := f.withBank(onAttempt(fakebank.LostResponse, 1))
	p := f.pay("k", 500)

	p = h.runUntil(t, f, p.ID)
	if p.Status != payments.StatusSubmitted {
		t.Fatalf("status = %s, want submitted", p.Status)
	}
	bt, ok := h.bank.Transfer(p.ID)
	if !ok || *p.BankRef != bt.BankRef {
		t.Fatalf("bank ref %v, bank has %+v", p.BankRef, bt)
	}
	if bt.BankRef != "bk_000001" {
		t.Errorf("bank made more than one transfer: %s", bt.BankRef)
	}
	if p.Attempts != 2 {
		t.Errorf("attempts = %d, want 2", p.Attempts)
	}
}

func TestWorkerRetriesAfterATimeout(t *testing.T) {
	f := setup(t)
	h := f.withBank(onAttempt(fakebank.Slow, 1))
	p := h.runUntil(t, f, f.pay("k", 500).ID)
	if p.Status != payments.StatusSubmitted {
		t.Fatalf("status = %s, want submitted", p.Status)
	}
	if bt, _ := h.bank.Transfer(p.ID); bt.BankRef != "bk_000001" {
		t.Errorf("bank made more than one transfer: %s", bt.BankRef)
	}
}

func TestWorkerFailsARejectedPayment(t *testing.T) {
	f := setup(t)
	h := f.withBank(always(fakebank.Reject))
	p := h.runUntil(t, f, f.pay("k", 2_000).ID)

	if p.Status != payments.StatusFailed || p.FailureReason == nil {
		t.Fatalf("status=%s reason=%v, want failed with a reason", p.Status, p.FailureReason)
	}
	if got := f.balance(f.alice); got != 10_000 {
		t.Errorf("alice = %d, want 10000: the hold must be released", got)
	}
	f.checkIntegrity()
}

func TestWorkerGivesUpOnlyWhenTheBankNeverGotIt(t *testing.T) {
	// Every submit fails before reaching the bank. After MaxAttempts the
	// worker asks the bank, learns it has no such transfer, and fails the
	// payment.
	f := setup(t)
	h := f.withBank(always(fakebank.FailBefore))
	p := h.runUntil(t, f, f.pay("k", 2_000).ID)

	if p.Status != payments.StatusFailed {
		t.Fatalf("status = %s, want failed", p.Status)
	}
	if !strings.Contains(*p.FailureReason, "bank unreachable") {
		t.Errorf("reason = %q", *p.FailureReason)
	}
	if p.Attempts != 2 {
		t.Errorf("attempts = %d, want 2 recorded before the final lookup", p.Attempts)
	}
	f.checkIntegrity()
}

func TestWorkerAdoptsATransferFoundByLookup(t *testing.T) {
	// The bank created the transfer on the first try but every reply was
	// lost. The lookup after MaxAttempts finds it, so the payment is kept.
	f := setup(t)
	h := f.withBank(always(fakebank.LostResponse))
	p := h.runUntil(t, f, f.pay("k", 2_000).ID)
	if p.Status != payments.StatusSubmitted || p.BankRef == nil {
		t.Fatalf("status=%s bank_ref=%v, want submitted", p.Status, p.BankRef)
	}
}

func TestTwoWorkersNeverSubmitThePaymentTwice(t *testing.T) {
	f := setup(t)
	var mu sync.Mutex
	submits := map[string]int{}
	h := f.withBank(func(ref string, _ int) fakebank.Fault {
		mu.Lock()
		submits[ref]++
		mu.Unlock()
		return fakebank.NoFault
	})
	for i := 0; i < 15; i++ {
		f.pay("k"+string(rune('a'+i)), 100)
	}

	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				if _, err := h.worker.RunOnce(context.Background()); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()

	if len(submits) != 15 {
		t.Fatalf("%d payments reached the bank, want 15", len(submits))
	}
	for ref, n := range submits {
		if n != 1 {
			t.Errorf("payment %s was submitted %d times", ref, n)
		}
	}
}
