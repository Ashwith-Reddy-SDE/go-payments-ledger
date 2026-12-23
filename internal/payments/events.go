package payments

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"

	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/bank"
)

// EventResult says what ApplyEvent did with a webhook.
type EventResult string

const (
	EventApplied   EventResult = "applied"
	EventDuplicate EventResult = "duplicate" // this event id was seen before
	EventStale     EventResult = "stale"     // a newer event for the payment already arrived
	EventIgnored   EventResult = "ignored"   // nothing to change, or nothing it could safely change
)

// ApplyEvent records a bank webhook. Webhooks can arrive twice, late, out of
// order, or before the worker has even recorded the bank's acceptance, so:
//
//   - the event id is stored in the same transaction, and a repeat is a no-op;
//   - an event older than the last one applied (by seq) is ignored;
//   - final states never change, and the ledger entry for each state can only
//     be posted once.
//
// An event that can't be applied safely is logged and left for reconciliation.
func (s *Service) ApplyEvent(ctx context.Context, ev bank.Event) (EventResult, error) {
	result := EventApplied
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx,
			`INSERT INTO webhook_events (id, reference, type, seq) VALUES ($1, $2, $3, $4)
			 ON CONFLICT (id) DO NOTHING`, ev.ID, ev.Reference, string(ev.Type), ev.Seq)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			result = EventDuplicate
			return nil
		}

		if !ValidID(ev.Reference) {
			result = EventIgnored
			return nil
		}
		p, err := lockPayment(ctx, tx, ev.Reference)
		if errors.Is(err, ErrNotFound) {
			slog.Warn("webhook for unknown payment", "event", ev.ID, "reference", ev.Reference)
			result = EventIgnored
			return nil
		}
		if err != nil {
			return err
		}
		if ev.Seq <= p.lastEventSeq {
			result = EventStale
			return nil
		}
		if _, err := tx.Exec(ctx,
			`UPDATE payments SET last_event_seq = $2, bank_ref = COALESCE(bank_ref, NULLIF($3, '')), updated_at = now()
			  WHERE id = $1`, p.ID, ev.Seq, ev.BankRef); err != nil {
			return err
		}

		if p.Status.Final() {
			if (ev.Type == bank.EventSettled && p.Status == StatusFailed) ||
				(ev.Type == bank.EventFailed && p.Status == StatusSettled) {
				slog.Error("bank event contradicts final payment status",
					"payment", p.ID, "status", p.Status, "event", ev.Type)
			}
			result = EventIgnored
			return nil
		}
		if ev.Amount != p.Amount || ev.Currency != p.Currency {
			slog.Error("bank event amount does not match payment",
				"payment", p.ID, "want", p.Amount, "got", ev.Amount, "currency", ev.Currency)
			result = EventIgnored
			return nil
		}

		switch ev.Type {
		case bank.EventProcessing:
			_, err = tx.Exec(ctx,
				`UPDATE payments SET status = 'submitted', last_error = NULL WHERE id = $1 AND status = 'pending'`, p.ID)
			return err
		case bank.EventSettled:
			return settle(ctx, tx, p, ev.OccurredAt)
		case bank.EventFailed:
			return fail(ctx, tx, p, "bank: "+ev.Reason)
		default:
			return fmt.Errorf("unknown event type %q", ev.Type)
		}
	})
	return result, err
}
