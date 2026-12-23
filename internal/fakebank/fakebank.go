// Package fakebank is an in-memory partner bank that misbehaves on purpose.
//
// It accepts transfers, settles them a little later and reports the result by
// webhook. With faults turned on it drops requests, loses replies after doing
// the work, answers slowly, rejects transfers, returns them after accepting,
// and sends webhooks twice, late or out of order. The payments service has to
// stay correct through all of it.
package fakebank

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/rand"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/bank"
)

// Fault is what the bank does wrong with one submit request.
type Fault int

const (
	NoFault      Fault = iota
	FailBefore         // reply 503 without doing anything
	LostResponse       // create the transfer, then reply 500
	Slow               // create the transfer, then reply after SlowDelay
	Reject             // refuse the transfer with a 422
)

// Faults are the chances, from 0 to 1, that each kind of fault happens.
type Faults struct {
	FailBefore   float64
	LostResponse float64
	Slow         float64
	Reject       float64
	// Return is the chance that an accepted transfer fails instead of settling.
	Return float64
	// DuplicateWebhook sends the final webhook twice.
	DuplicateWebhook float64
	// ReorderWebhook sends the "processing" webhook after the final one.
	ReorderWebhook float64
	// DelayWebhook holds the final webhook until the next settlement run.
	DelayWebhook float64
}

// Chaos is a preset that turns every fault on at the given rate.
func Chaos(rate float64) Faults {
	return Faults{
		FailBefore: rate, LostResponse: rate, Slow: rate, Reject: rate / 2,
		Return: rate / 2, DuplicateWebhook: rate, ReorderWebhook: rate, DelayWebhook: rate,
	}
}

// Config sets up a Bank.
type Config struct {
	Faults Faults
	// Plan, when set, picks the fault for each submit instead of chance.
	// attempt counts submits for the same reference, starting at 1.
	// With a plan, lookups never fail.
	Plan          func(reference string, attempt int) Fault
	Seed          int64
	SlowDelay     time.Duration // how long a slow reply takes
	SettleAfter   time.Duration // how long a transfer waits before it settles
	WebhookURL    string
	WebhookSecret []byte
	HTTPClient    *http.Client
	Now           func() time.Time
	Logger        *slog.Logger
}

type transfer struct {
	bank.Transfer
	createdAt time.Time
	settledAt time.Time
	seq       int
}

type reply struct {
	code        int
	transfer    bank.Transfer
	requestHash string
}

// Bank is the fake bank. Create one with New.
type Bank struct {
	cfg Config

	mu        sync.Mutex
	rnd       *rand.Rand
	transfers map[string]*transfer    // by our payment reference
	replies   map[string]reply        // by idempotency key
	attempts  map[string]int          // submits per reference
	outbox    []bank.Event            // webhooks to send, in order
	held      []bank.Event            // delayed webhooks, sent on the next run
	stale     map[string][]bank.Event // processing events to send after the final one
	nextRef   int
	nextEvent int
}

// New returns a bank with sensible defaults for anything left unset.
func New(cfg Config) *Bank {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 5 * time.Second}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.SlowDelay == 0 {
		cfg.SlowDelay = 2 * time.Second
	}
	return &Bank{
		cfg:       cfg,
		rnd:       rand.New(rand.NewSource(cfg.Seed)),
		transfers: map[string]*transfer{},
		replies:   map[string]reply{},
		attempts:  map[string]int{},
		stale:     map[string][]bank.Event{},
	}
}

// Handler serves the bank's API.
func (b *Bank) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /transfers", b.handleSubmit)
	mux.HandleFunc("GET /transfers/{reference}", b.handleLookup)
	mux.HandleFunc("GET /settlements", b.handleSettlements)
	return mux
}

func (b *Bank) handleSubmit(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		http.Error(w, "Idempotency-Key header is required", http.StatusBadRequest)
		return
	}
	var req bank.TransferRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Reference == "" || req.Amount <= 0 {
		http.Error(w, "invalid transfer request", http.StatusBadRequest)
		return
	}
	hash := hashRequest(req)

	b.mu.Lock()
	b.attempts[req.Reference]++
	fault := b.pickFault(req.Reference, b.attempts[req.Reference])
	if fault == FailBefore {
		b.mu.Unlock()
		http.Error(w, "service unavailable", http.StatusServiceUnavailable)
		return
	}

	rep, seen := b.replies[key]
	switch {
	case seen && rep.requestHash != hash:
		b.mu.Unlock()
		http.Error(w, "idempotency key reused with a different request", http.StatusConflict)
		return
	case !seen:
		rep = b.create(req, hash, fault == Reject)
		b.replies[key] = rep
	}
	b.mu.Unlock()

	switch fault {
	case LostResponse:
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	case Slow:
		select {
		case <-time.After(b.cfg.SlowDelay):
		case <-r.Context().Done():
			return
		}
	}
	writeJSON(w, rep.code, rep.transfer)
}

// create records a new transfer. The caller holds b.mu.
func (b *Bank) create(req bank.TransferRequest, hash string, reject bool) reply {
	b.nextRef++
	t := &transfer{
		Transfer: bank.Transfer{
			BankRef:   fmt.Sprintf("bk_%06d", b.nextRef),
			Reference: req.Reference,
			Amount:    req.Amount,
			Currency:  req.Currency,
			Status:    bank.StatusAccepted,
		},
		createdAt: b.cfg.Now(),
	}
	b.transfers[req.Reference] = t
	if reject {
		t.Status = bank.StatusRejected
		t.Reason = "account closed"
		return reply{code: http.StatusUnprocessableEntity, transfer: t.Transfer, requestHash: hash}
	}

	ev := b.event(t, bank.EventProcessing)
	if b.chance(b.cfg.Faults.ReorderWebhook) {
		b.stale[t.Reference] = append(b.stale[t.Reference], ev)
	} else {
		b.outbox = append(b.outbox, ev)
	}
	return reply{code: http.StatusCreated, transfer: t.Transfer, requestHash: hash}
}

func (b *Bank) handleLookup(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	fail := b.cfg.Plan == nil && b.chance(b.cfg.Faults.FailBefore)
	t, ok := b.transfers[r.PathValue("reference")]
	var snapshot bank.Transfer
	if ok {
		snapshot = t.Transfer
	}
	b.mu.Unlock()

	switch {
	case fail:
		http.Error(w, "service unavailable", http.StatusServiceUnavailable)
	case !ok:
		http.Error(w, "not found", http.StatusNotFound)
	default:
		writeJSON(w, http.StatusOK, snapshot)
	}
}

func (b *Bank) handleSettlements(w http.ResponseWriter, r *http.Request) {
	day, err := time.Parse(time.DateOnly, r.URL.Query().Get("date"))
	if err != nil {
		http.Error(w, "date must be YYYY-MM-DD", http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "text/csv")
	if err := bank.WriteSettlements(w, b.Settlements(day)); err != nil {
		b.cfg.Logger.Error("write settlement file", "err", err)
	}
}

// Settlements lists the transfers that settled on the given UTC day.
func (b *Bank) Settlements(day time.Time) []bank.SettlementRow {
	start := time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, time.UTC)
	end := start.AddDate(0, 0, 1)

	b.mu.Lock()
	defer b.mu.Unlock()
	var rows []bank.SettlementRow
	for _, t := range b.transfers {
		if t.Status == bank.StatusSettled && !t.settledAt.Before(start) && t.settledAt.Before(end) {
			rows = append(rows, bank.SettlementRow{
				BankRef: t.BankRef, Reference: t.Reference, Amount: t.Amount,
				Currency: t.Currency, SettledAt: t.settledAt,
			})
		}
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].BankRef < rows[j].BankRef })
	return rows
}

// SettleDue settles or returns every accepted transfer that has waited
// SettleAfter, then sends all pending webhooks. Webhooks that can't be
// delivered stay queued for the next run.
func (b *Bank) SettleDue(ctx context.Context) {
	b.mu.Lock()
	b.outbox = append(b.outbox, b.held...)
	b.held = nil

	now := b.cfg.Now()
	refs := make([]string, 0, len(b.transfers))
	for ref, t := range b.transfers {
		if t.Status == bank.StatusAccepted && now.Sub(t.createdAt) >= b.cfg.SettleAfter {
			refs = append(refs, ref)
		}
	}
	sort.Strings(refs)
	for _, ref := range refs {
		t := b.transfers[ref]
		kind := bank.EventSettled
		if b.chance(b.cfg.Faults.Return) {
			t.Status, t.Reason, kind = bank.StatusFailed, "returned by receiving bank", bank.EventFailed
		} else {
			t.Status, t.settledAt = bank.StatusSettled, now
		}
		ev := b.event(t, kind)
		if b.chance(b.cfg.Faults.DelayWebhook) {
			b.held = append(b.held, ev)
		} else {
			b.outbox = append(b.outbox, ev)
		}
		if b.chance(b.cfg.Faults.DuplicateWebhook) {
			b.outbox = append(b.outbox, ev)
		}
		b.outbox = append(b.outbox, b.stale[ref]...)
		delete(b.stale, ref)
	}
	events := b.outbox
	b.outbox = nil
	b.mu.Unlock()

	var undelivered []bank.Event
	for _, ev := range events {
		if err := b.deliver(ctx, ev); err != nil {
			b.cfg.Logger.Warn("webhook not delivered", "event", ev.ID, "err", err)
			undelivered = append(undelivered, ev)
		}
	}
	if len(undelivered) > 0 {
		b.mu.Lock()
		b.outbox = append(undelivered, b.outbox...)
		b.mu.Unlock()
	}
}

// Run calls SettleDue every interval until ctx ends.
func (b *Bank) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			b.SettleDue(ctx)
		}
	}
}

// Transfer returns the bank's copy of a transfer.
func (b *Bank) Transfer(reference string) (bank.Transfer, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	t, ok := b.transfers[reference]
	if !ok {
		return bank.Transfer{}, false
	}
	return t.Transfer, true
}

// Pending reports how many transfers are unsettled or have webhooks waiting.
func (b *Bank) Pending() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := len(b.outbox) + len(b.held)
	for _, t := range b.transfers {
		if t.Status == bank.StatusAccepted {
			n++
		}
	}
	return n
}

func (b *Bank) deliver(ctx context.Context, ev bank.Event) error {
	if b.cfg.WebhookURL == "" {
		return nil
	}
	body, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.cfg.WebhookURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(bank.SignatureHeader, bank.Sign(b.cfg.WebhookSecret, b.cfg.Now(), body))
	resp, err := b.cfg.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("webhook endpoint answered %d", resp.StatusCode)
	}
	return nil
}

// event builds the next event for t. The caller holds b.mu.
func (b *Bank) event(t *transfer, kind bank.EventType) bank.Event {
	b.nextEvent++
	t.seq++
	return bank.Event{
		ID: fmt.Sprintf("evt_%06d", b.nextEvent), Type: kind, Reference: t.Reference,
		BankRef: t.BankRef, Seq: t.seq, Amount: t.Amount, Currency: t.Currency,
		Reason: t.Reason, OccurredAt: b.cfg.Now(),
	}
}

// pickFault decides what goes wrong with a submit. The caller holds b.mu.
func (b *Bank) pickFault(reference string, attempt int) Fault {
	if b.cfg.Plan != nil {
		return b.cfg.Plan(reference, attempt)
	}
	f := b.cfg.Faults
	switch {
	case b.chance(f.FailBefore):
		return FailBefore
	case b.chance(f.LostResponse):
		return LostResponse
	case b.chance(f.Slow):
		return Slow
	case b.chance(f.Reject):
		return Reject
	}
	return NoFault
}

func (b *Bank) chance(p float64) bool { return p > 0 && b.rnd.Float64() < p }

func hashRequest(r bank.TransferRequest) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%d|%s|%s|%s", r.Reference, r.Amount, r.Currency, r.From, r.To)))
	return hex.EncodeToString(sum[:])
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
