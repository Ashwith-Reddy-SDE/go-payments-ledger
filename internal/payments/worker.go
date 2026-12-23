package payments

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/bank"
)

// BankClient is what the worker needs from the bank. *bank.Client has it.
type BankClient interface {
	Submit(ctx context.Context, req bank.TransferRequest) (bank.Transfer, error)
	Lookup(ctx context.Context, reference string) (bank.Transfer, error)
}

// Worker sends pending payments to the bank and retries them when the bank
// doesn't answer. Several workers can run at once.
type Worker struct {
	DB      *pgxpool.Pool
	Bank    BankClient
	Backoff *Backoff
	// MaxAttempts is how many submits fail before the worker asks the bank
	// whether it has the transfer at all.
	MaxAttempts int
	// Lease is how long a claimed payment is hidden from other workers. If
	// this worker dies, another one picks the payment up after the lease.
	Lease        time.Duration
	BatchSize    int
	PollInterval time.Duration
	Logger       *slog.Logger
}

type job struct {
	id, source, dest, currency string
	amount                     int64
	attempts                   int
}

// Run processes payments until ctx ends.
func (w *Worker) Run(ctx context.Context) error {
	for {
		n, err := w.RunOnce(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			w.logger().Error("worker batch failed", "err", err)
		}
		if n == 0 || err != nil {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(w.PollInterval):
			}
		}
	}
}

// RunOnce claims one batch of due payments and processes it. It returns how
// many payments it claimed.
func (w *Worker) RunOnce(ctx context.Context) (int, error) {
	jobs, err := w.claim(ctx)
	if err != nil {
		return 0, err
	}
	var wg sync.WaitGroup
	for _, j := range jobs {
		wg.Add(1)
		go func(j job) {
			defer wg.Done()
			if err := w.process(ctx, j); err != nil && ctx.Err() == nil {
				w.logger().Error("process payment", "payment", j.id, "err", err)
			}
		}(j)
	}
	wg.Wait()
	return len(jobs), nil
}

// claim takes a batch of due payments and pushes their next attempt time out
// by the lease. SKIP LOCKED lets several workers claim batches at once
// without blocking each other or taking the same payment.
func (w *Worker) claim(ctx context.Context) ([]job, error) {
	rows, err := w.DB.Query(ctx,
		`UPDATE payments SET next_attempt_at = now() + $1 * interval '1 millisecond'
		  WHERE id IN (
		        SELECT id FROM payments
		         WHERE status = 'pending' AND next_attempt_at <= now()
		         ORDER BY next_attempt_at
		         LIMIT $2
		         FOR UPDATE SKIP LOCKED)
		 RETURNING id::text, source_account_id::text, dest_account_id::text, currency, amount, attempts`,
		w.Lease.Milliseconds(), w.BatchSize)
	if err != nil {
		return nil, fmt.Errorf("claim payments: %w", err)
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (job, error) {
		var j job
		err := r.Scan(&j.id, &j.source, &j.dest, &j.currency, &j.amount, &j.attempts)
		return j, err
	})
}

// process makes one attempt to get the bank to accept a payment. The bank
// call happens outside any database transaction, so a slow bank never holds
// row locks.
func (w *Worker) process(ctx context.Context, j job) error {
	t, err := w.Bank.Submit(ctx, bank.TransferRequest{
		Reference: j.id, Amount: j.amount, Currency: j.currency, From: j.source, To: j.dest,
	})
	switch {
	case ctx.Err() != nil:
		return ctx.Err() // shutting down: the lease runs out and the payment is retried
	case err == nil:
		return w.recordBankStatus(ctx, j.id, t)
	case errors.Is(err, bank.ErrRejected):
		return w.failPending(ctx, j.id, err.Error())
	}

	// We don't know whether the bank created the transfer. Because the
	// request carries the payment id as its idempotency key, sending it again
	// is safe. After MaxAttempts we ask the bank directly.
	attempt := j.attempts + 1
	if attempt < w.MaxAttempts {
		return w.retryLater(ctx, j.id, attempt, err)
	}
	t, lookupErr := w.Bank.Lookup(ctx, j.id)
	switch {
	case lookupErr == nil:
		return w.recordBankStatus(ctx, j.id, t)
	case errors.Is(lookupErr, bank.ErrNotFound):
		// The bank never received it, so nothing can settle later. Safe to fail.
		return w.failPending(ctx, j.id, fmt.Sprintf("bank unreachable after %d attempts: %v", attempt, err))
	default:
		// Can't tell either way. Never fail a payment while unsure: keep trying.
		return w.retryLater(ctx, j.id, attempt, fmt.Errorf("%v; lookup: %v", err, lookupErr))
	}
}

// recordBankStatus applies what the bank said about a transfer.
func (w *Worker) recordBankStatus(ctx context.Context, id string, t bank.Transfer) error {
	switch t.Status {
	case bank.StatusRejected:
		return w.failPending(ctx, id, "bank rejected: "+t.Reason)
	case bank.StatusFailed:
		// Settlement news comes by webhook; a lookup can show it first.
		return w.failPending(ctx, id, "bank: "+t.Reason)
	}
	// Accepted or settled. If a webhook already moved the payment on, this
	// only fills in the bank reference.
	_, err := w.DB.Exec(ctx,
		`UPDATE payments
		    SET bank_ref = COALESCE(bank_ref, $2),
		        status = CASE WHEN status = 'pending' THEN 'submitted' ELSE status END,
		        attempts = attempts + 1, last_error = NULL, updated_at = now()
		  WHERE id = $1`, id, t.BankRef)
	return err
}

func (w *Worker) retryLater(ctx context.Context, id string, attempt int, cause error) error {
	delay := w.Backoff.Delay(attempt)
	w.logger().Info("bank call failed, will retry", "payment", id, "attempt", attempt, "in", delay, "err", cause)
	_, err := w.DB.Exec(ctx,
		`UPDATE payments SET attempts = $2, last_error = $3, updated_at = now(),
		        next_attempt_at = now() + $4 * interval '1 millisecond'
		  WHERE id = $1 AND status = 'pending'`, id, attempt, cause.Error(), delay.Milliseconds())
	return err
}

func (w *Worker) failPending(ctx context.Context, id, reason string) error {
	return pgx.BeginFunc(ctx, w.DB, func(tx pgx.Tx) error {
		p, err := lockPayment(ctx, tx, id)
		if err != nil {
			return err
		}
		if p.Status.Final() {
			return nil // a webhook got here first
		}
		return fail(ctx, tx, p, reason)
	})
}

func (w *Worker) logger() *slog.Logger {
	if w.Logger != nil {
		return w.Logger
	}
	return slog.Default()
}
