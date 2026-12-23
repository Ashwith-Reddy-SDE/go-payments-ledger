package payments_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/bank"
	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/payments"
)

func TestCreatePaymentHoldsFunds(t *testing.T) {
	f := setup(t)
	p := f.pay("k1", 2_500)

	if p.Status != payments.StatusPending {
		t.Fatalf("status = %s, want pending", p.Status)
	}
	if got := f.balance(f.alice); got != 7_500 {
		t.Errorf("alice = %d, want 7500 (money is held)", got)
	}
	if got := f.balance(f.bob); got != 0 {
		t.Errorf("bob = %d, want 0 until settlement", got)
	}
	f.checkIntegrity()
}

func TestIdempotencyKeyReplaysTheFirstPayment(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	req := payments.CreateRequest{SourceAccountID: f.alice, DestAccountID: f.bob, Amount: 1_000, Currency: "USD"}

	first, created, err := f.svc.CreatePayment(ctx, "same-key", req)
	if err != nil || !created {
		t.Fatalf("first call: created=%t err=%v", created, err)
	}
	second, created, err := f.svc.CreatePayment(ctx, "same-key", req)
	if err != nil || created {
		t.Fatalf("retry: created=%t err=%v, want a replay", created, err)
	}
	if second.ID != first.ID {
		t.Fatalf("retry returned %s, want %s", second.ID, first.ID)
	}
	if got := f.balance(f.alice); got != 9_000 {
		t.Errorf("alice = %d, want 9000: the retry must not charge again", got)
	}

	req.Amount = 2_000
	if _, _, err := f.svc.CreatePayment(ctx, "same-key", req); !errors.Is(err, payments.ErrIdempotencyReuse) {
		t.Errorf("same key, different amount: got %v, want ErrIdempotencyReuse", err)
	}
}

func TestConcurrentRetriesCreateOnePayment(t *testing.T) {
	// A client that times out and retries can send the same request many
	// times at once. Exactly one payment and one hold may come out of it.
	f := setup(t)
	req := payments.CreateRequest{SourceAccountID: f.alice, DestAccountID: f.bob, Amount: 9_000, Currency: "USD"}

	const n = 20
	var wg sync.WaitGroup
	ids := make([]string, n)
	errs := make([]error, n)
	createdCount := 0
	var mu sync.Mutex
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			p, created, err := f.svc.CreatePayment(context.Background(), "retry-storm", req)
			ids[i], errs[i] = p.ID, err
			if created {
				mu.Lock()
				createdCount++
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
		if ids[i] != ids[0] {
			t.Fatalf("call %d got payment %s, call 0 got %s", i, ids[i], ids[0])
		}
	}
	if createdCount != 1 {
		t.Errorf("%d calls reported created, want 1", createdCount)
	}
	if got := f.balance(f.alice); got != 1_000 {
		t.Errorf("alice = %d, want 1000", got)
	}
	f.checkIntegrity()
}

func TestConcurrentPaymentsCannotOverdraw(t *testing.T) {
	// 30 payments of 500 race for a 10,000 balance: exactly 20 may succeed.
	f := setup(t)
	var wg sync.WaitGroup
	var mu sync.Mutex
	ok, short := 0, 0
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, _, err := f.svc.CreatePayment(context.Background(), fmt.Sprintf("race-%d", i), payments.CreateRequest{
				SourceAccountID: f.alice, DestAccountID: f.bob, Amount: 500, Currency: "USD",
			})
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				ok++
			case errors.Is(err, payments.ErrInsufficientFunds):
				short++
			default:
				t.Error(err)
			}
		}(i)
	}
	wg.Wait()
	if ok != 20 || short != 10 {
		t.Errorf("succeeded %d, refused %d; want 20 and 10", ok, short)
	}
	if got := f.balance(f.alice); got != 0 {
		t.Errorf("alice = %d, want 0", got)
	}
}

func TestCreatePaymentValidation(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	eur, err := f.svc.CreateAccount(ctx, "eur", "EUR")
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		key  string
		req  payments.CreateRequest
		want error
	}{
		{"no key", "", payments.CreateRequest{SourceAccountID: f.alice, DestAccountID: f.bob, Amount: 1, Currency: "USD"}, payments.ErrInvalid},
		{"zero amount", "k", payments.CreateRequest{SourceAccountID: f.alice, DestAccountID: f.bob, Amount: 0, Currency: "USD"}, payments.ErrInvalid},
		{"same account", "k", payments.CreateRequest{SourceAccountID: f.alice, DestAccountID: f.alice, Amount: 1, Currency: "USD"}, payments.ErrInvalid},
		{"currency mismatch", "k", payments.CreateRequest{SourceAccountID: f.alice, DestAccountID: eur.ID, Amount: 1, Currency: "USD"}, payments.ErrInvalid},
		{"too much", "k", payments.CreateRequest{SourceAccountID: f.alice, DestAccountID: f.bob, Amount: 10_001, Currency: "USD"}, payments.ErrInsufficientFunds},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, _, err := f.svc.CreatePayment(ctx, tt.key, tt.req); !errors.Is(err, tt.want) {
				t.Errorf("got %v, want %v", err, tt.want)
			}
		})
	}
}

func TestSettlementWebhook(t *testing.T) {
	f := setup(t)
	p := f.pay("k", 3_000)

	ev := event(p, bank.EventSettled, 2)
	if got := f.apply(ev); got != payments.EventApplied {
		t.Fatalf("first delivery: %s", got)
	}
	if got := f.apply(ev); got != payments.EventDuplicate {
		t.Fatalf("second delivery of the same event: %s, want duplicate", got)
	}
	if got := f.get(p.ID).Status; got != payments.StatusSettled {
		t.Fatalf("status = %s, want settled", got)
	}
	if a, b := f.balance(f.alice), f.balance(f.bob); a != 7_000 || b != 3_000 {
		t.Errorf("alice=%d bob=%d, want 7000 and 3000", a, b)
	}
	f.checkIntegrity()
}

func TestOutOfOrderWebhooks(t *testing.T) {
	f := setup(t)
	p := f.pay("k", 1_000)

	// The final event arrives before the worker has recorded the bank's
	// acceptance, and the older "processing" event arrives after it.
	f.apply(event(p, bank.EventSettled, 2))
	if got := f.apply(event(p, bank.EventProcessing, 1)); got != payments.EventStale {
		t.Fatalf("late processing event: %s, want stale", got)
	}
	if got := f.get(p.ID).Status; got != payments.StatusSettled {
		t.Fatalf("status = %s, want settled", got)
	}
	f.checkIntegrity()
}

func TestFinalStateNeverChanges(t *testing.T) {
	f := setup(t)
	p := f.pay("k", 1_000)
	f.apply(event(p, bank.EventFailed, 2))
	// A contradicting event with a higher seq must not move money again.
	if got := f.apply(event(p, bank.EventSettled, 3)); got != payments.EventIgnored {
		t.Fatalf("settled after failed: %s, want ignored", got)
	}
	if got := f.get(p.ID).Status; got != payments.StatusFailed {
		t.Fatalf("status = %s, want failed", got)
	}
	if got := f.balance(f.alice); got != 10_000 {
		t.Errorf("alice = %d, want 10000 after the release", got)
	}
	f.checkIntegrity()
}

func TestWebhookWithWrongAmountIsNotApplied(t *testing.T) {
	f := setup(t)
	p := f.pay("k", 1_000)
	ev := event(p, bank.EventSettled, 2)
	ev.Amount = 999
	if got := f.apply(ev); got != payments.EventIgnored {
		t.Fatalf("got %s, want ignored", got)
	}
	if got := f.get(p.ID).Status; got != payments.StatusPending {
		t.Fatalf("status = %s, want pending: reconciliation should flag it", got)
	}
}

func TestRefunds(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	p := f.pay("k", 4_000)

	if _, _, err := f.svc.CreateRefund(ctx, "r0", p.ID, 1_000); !errors.Is(err, payments.ErrNotRefundable) {
		t.Fatalf("refund before settlement: got %v, want ErrNotRefundable", err)
	}
	f.apply(event(p, bank.EventSettled, 2))

	r1, created, err := f.svc.CreateRefund(ctx, "r1", p.ID, 3_000)
	if err != nil || !created {
		t.Fatalf("refund: created=%t err=%v", created, err)
	}
	if r1.Kind != payments.KindRefund || r1.SourceAccountID != f.bob || r1.DestAccountID != f.alice {
		t.Fatalf("refund goes the wrong way: %+v", r1)
	}
	if again, created, err := f.svc.CreateRefund(ctx, "r1", p.ID, 3_000); err != nil || created || again.ID != r1.ID {
		t.Fatalf("refund retry: created=%t err=%v", created, err)
	}
	if _, _, err := f.svc.CreateRefund(ctx, "r2", p.ID, 1_001); !errors.Is(err, payments.ErrNotRefundable) {
		t.Fatalf("over-refund: got %v, want ErrNotRefundable", err)
	}

	// A failed refund frees its amount for another try.
	f.apply(event(r1, bank.EventFailed, 2))
	r3, _, err := f.svc.CreateRefund(ctx, "r3", p.ID, 4_000)
	if err != nil {
		t.Fatalf("refund after a failed refund: %v", err)
	}
	f.apply(event(r3, bank.EventSettled, 2))
	if a, b := f.balance(f.alice), f.balance(f.bob); a != 10_000 || b != 0 {
		t.Errorf("alice=%d bob=%d, want 10000 and 0 after a full refund", a, b)
	}
	f.checkIntegrity()
}

func TestConcurrentRefundsCannotExceedThePayment(t *testing.T) {
	f := setup(t)
	p := f.pay("k", 1_000)
	f.apply(event(p, bank.EventSettled, 2))

	var wg sync.WaitGroup
	var mu sync.Mutex
	ok := 0
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, _, err := f.svc.CreateRefund(context.Background(), fmt.Sprintf("r%d", i), p.ID, 300)
			if err == nil {
				mu.Lock()
				ok++
				mu.Unlock()
			} else if !errors.Is(err, payments.ErrNotRefundable) {
				t.Error(err)
			}
		}(i)
	}
	wg.Wait()
	if ok != 3 {
		t.Errorf("%d refunds of 300 went through on a 1000 payment, want 3", ok)
	}
}

func TestDepositIsIdempotent(t *testing.T) {
	f := setup(t)
	ctx := context.Background()
	if _, err := f.svc.Deposit(ctx, "dep-1", f.bob, 700); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Deposit(ctx, "dep-1", f.bob, 700); err != nil {
		t.Fatalf("replay: %v", err)
	}
	if _, err := f.svc.Deposit(ctx, "dep-1", f.bob, 800); !errors.Is(err, payments.ErrIdempotencyReuse) {
		t.Fatalf("same key, other amount: got %v", err)
	}
	if got := f.balance(f.bob); got != 700 {
		t.Errorf("bob = %d, want 700", got)
	}
}
