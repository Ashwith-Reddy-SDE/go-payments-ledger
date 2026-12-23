// Package payments runs the payment lifecycle on top of the ledger.
//
// A payment moves money from one account to another through the partner bank:
//
//	pending ──bank accepts──▶ submitted ──webhook──▶ settled
//	   │                          │
//	   └──bank rejects────────────┴──webhook──▶ failed
//
// Each move between states posts one journal entry, in the same database
// transaction as the status change:
//
//	create:  payer    → clearing  (hold)
//	settle:  clearing → payee     (settle)
//	fail:    clearing → payer     (release)
//
// A refund is a payment in the other direction, linked to a settled payment.
package payments

import (
	"errors"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5"
)

// Status is where a payment is in its lifecycle.
type Status string

const (
	StatusPending   Status = "pending"   // money held, not yet accepted by the bank
	StatusSubmitted Status = "submitted" // the bank accepted it, settlement not reported yet
	StatusSettled   Status = "settled"   // final: the payee has the money
	StatusFailed    Status = "failed"    // final: the payer has the money back
)

// Final reports whether no more changes can happen.
func (s Status) Final() bool { return s == StatusSettled || s == StatusFailed }

// Kinds of payment.
const (
	KindPayment = "payment"
	KindRefund  = "refund"
)

// Payment is one row of the payments table.
type Payment struct {
	ID              string     `json:"id"`
	Kind            string     `json:"kind"`
	ParentID        *string    `json:"parent_id,omitempty"`
	SourceAccountID string     `json:"source_account_id"`
	DestAccountID   string     `json:"destination_account_id"`
	Amount          int64      `json:"amount"`
	Currency        string     `json:"currency"`
	Status          Status     `json:"status"`
	BankRef         *string    `json:"bank_ref,omitempty"`
	Attempts        int        `json:"attempts"`
	LastError       *string    `json:"last_error,omitempty"`
	FailureReason   *string    `json:"failure_reason,omitempty"`
	BankSettledAt   *time.Time `json:"bank_settled_at,omitempty"`
	CreatedAt       time.Time  `json:"created_at"`
	UpdatedAt       time.Time  `json:"updated_at"`

	lastEventSeq int
	requestHash  string
}

const paymentColumns = `id::text, kind, parent_id::text, source_account_id::text, dest_account_id::text,
	amount, currency, status, bank_ref, attempts, last_error, failure_reason, bank_settled_at,
	created_at, updated_at, last_event_seq, request_hash`

func scanPayment(row pgx.Row) (Payment, error) {
	var p Payment
	err := row.Scan(&p.ID, &p.Kind, &p.ParentID, &p.SourceAccountID, &p.DestAccountID,
		&p.Amount, &p.Currency, &p.Status, &p.BankRef, &p.Attempts, &p.LastError, &p.FailureReason,
		&p.BankSettledAt, &p.CreatedAt, &p.UpdatedAt, &p.lastEventSeq, &p.requestHash)
	if errors.Is(err, pgx.ErrNoRows) {
		return Payment{}, ErrNotFound
	}
	return p, err
}

// Errors the service returns. The API maps each one to an HTTP status.
var (
	ErrNotFound          = errors.New("not found")
	ErrInvalid           = errors.New("invalid request")
	ErrInsufficientFunds = errors.New("insufficient funds")
	ErrIdempotencyReuse  = errors.New("idempotency key was already used for a different request")
	ErrNotRefundable     = errors.New("payment cannot be refunded")
)

var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// ValidID reports whether s looks like one of our ids.
func ValidID(s string) bool { return uuidPattern.MatchString(s) }

var currencyPattern = regexp.MustCompile(`^[A-Z]{3}$`)
