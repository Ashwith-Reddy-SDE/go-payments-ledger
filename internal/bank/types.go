// Package bank holds the wire format of the partner bank's API, a client for
// it, and webhook signing. The fake bank in internal/fakebank speaks the same
// format.
package bank

import "time"

// TransferStatus is the bank's view of a transfer.
type TransferStatus string

const (
	StatusAccepted TransferStatus = "accepted" // received, not settled yet
	StatusRejected TransferStatus = "rejected" // refused up front
	StatusSettled  TransferStatus = "settled"  // money moved
	StatusFailed   TransferStatus = "failed"   // accepted, then returned
)

// TransferRequest asks the bank to move money. Reference is our payment id.
type TransferRequest struct {
	Reference string `json:"reference"`
	Amount    int64  `json:"amount"`
	Currency  string `json:"currency"`
	From      string `json:"from_account"`
	To        string `json:"to_account"`
}

// Transfer is the bank's answer to a submit or a lookup.
type Transfer struct {
	BankRef   string         `json:"bank_ref"`
	Reference string         `json:"reference"`
	Amount    int64          `json:"amount"`
	Currency  string         `json:"currency"`
	Status    TransferStatus `json:"status"`
	Reason    string         `json:"reason,omitempty"`
}

// EventType names a webhook event.
type EventType string

const (
	EventProcessing EventType = "transfer.processing"
	EventSettled    EventType = "transfer.settled"
	EventFailed     EventType = "transfer.failed"
)

// Event is a webhook the bank sends about a transfer. Seq grows with each
// event for the same transfer, so an old event can be told apart from a new one.
type Event struct {
	ID         string    `json:"id"`
	Type       EventType `json:"type"`
	Reference  string    `json:"reference"`
	BankRef    string    `json:"bank_ref"`
	Seq        int       `json:"seq"`
	Amount     int64     `json:"amount"`
	Currency   string    `json:"currency"`
	Reason     string    `json:"reason,omitempty"`
	OccurredAt time.Time `json:"occurred_at"`
}

// SettlementRow is one line of the bank's daily settlement file.
type SettlementRow struct {
	BankRef   string
	Reference string
	Amount    int64
	Currency  string
	SettledAt time.Time
}

// SettlementHeader is the first line of the settlement CSV.
var SettlementHeader = []string{"bank_ref", "reference", "amount", "currency", "settled_at"}
