package payments

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/ledger"
)

// Service creates payments and refunds and applies bank events.
type Service struct {
	db *pgxpool.Pool
}

// NewService returns a service backed by db.
func NewService(db *pgxpool.Pool) *Service { return &Service{db: db} }

// Account is a customer account with its current balance.
type Account struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Currency string `json:"currency"`
	Balance  int64  `json:"balance"`
}

// CreateAccount opens an empty customer account.
func (s *Service) CreateAccount(ctx context.Context, name, currency string) (Account, error) {
	if name == "" || !currencyPattern.MatchString(currency) {
		return Account{}, fmt.Errorf("%w: name is required and currency must be a 3-letter code", ErrInvalid)
	}
	a := Account{Name: name, Currency: currency}
	err := s.db.QueryRow(ctx,
		`INSERT INTO accounts (name, currency) VALUES ($1, $2) RETURNING id::text`,
		name, currency).Scan(&a.ID)
	return a, err
}

// GetAccount returns a customer account and its balance.
func (s *Service) GetAccount(ctx context.Context, id string) (Account, error) {
	if !ValidID(id) {
		return Account{}, ErrNotFound
	}
	var a Account
	err := s.db.QueryRow(ctx,
		`SELECT id::text, name, currency FROM accounts WHERE id = $1 AND kind = 'customer'`, id).
		Scan(&a.ID, &a.Name, &a.Currency)
	if errors.Is(err, pgx.ErrNoRows) {
		return Account{}, ErrNotFound
	}
	if err != nil {
		return Account{}, err
	}
	a.Balance, err = ledger.Balance(ctx, s.db, id)
	return a, err
}

// Deposit adds money to an account from outside. Sending the same key again
// does nothing and returns the account.
func (s *Service) Deposit(ctx context.Context, key, accountID string, amount int64) (Account, error) {
	if key == "" || amount <= 0 {
		return Account{}, fmt.Errorf("%w: an idempotency key and a positive amount are required", ErrInvalid)
	}
	acct, err := s.GetAccount(ctx, accountID)
	if err != nil {
		return Account{}, err
	}
	err = pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		funding, err := ledger.SystemAccount(ctx, tx, ledger.Funding, acct.Currency)
		if err != nil {
			return err
		}
		_, err = ledger.Post(ctx, tx, ledger.Entry{
			Kind: ledger.KindDeposit, Currency: acct.Currency, IdempotencyKey: "deposit:" + key,
			Lines: ledger.Move(funding, accountID, amount),
		})
		return err
	})
	if errors.Is(err, ledger.ErrDuplicateEntry) {
		err = s.checkDepositReplay(ctx, key, accountID, amount)
	}
	if err != nil {
		return Account{}, err
	}
	return s.GetAccount(ctx, accountID)
}

func (s *Service) checkDepositReplay(ctx context.Context, key, accountID string, amount int64) error {
	var n int
	err := s.db.QueryRow(ctx,
		`SELECT count(*) FROM journal_entries e JOIN ledger_lines l ON l.entry_id = e.id
		  WHERE e.idempotency_key = $1 AND l.account_id = $2 AND l.direction = 'credit' AND l.amount = $3`,
		"deposit:"+key, accountID, amount).Scan(&n)
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrIdempotencyReuse
	}
	return nil
}

// CreateRequest describes a new payment.
type CreateRequest struct {
	SourceAccountID string `json:"source_account_id"`
	DestAccountID   string `json:"destination_account_id"`
	Amount          int64  `json:"amount"`
	Currency        string `json:"currency"`
}

func (r CreateRequest) hash() string {
	return hashOf("payment", r.SourceAccountID, r.DestAccountID, fmt.Sprint(r.Amount), r.Currency)
}

// CreatePayment holds the money and records the payment as pending. The
// worker sends it to the bank afterwards.
//
// The idempotency key makes retries safe: a second call with the same key and
// the same request returns the first payment and created=false. The same key
// with a different request is an error.
func (s *Service) CreatePayment(ctx context.Context, key string, req CreateRequest) (p Payment, created bool, err error) {
	if err := validateCreate(key, req); err != nil {
		return Payment{}, false, err
	}
	hash := req.hash()
	if p, err := s.byKey(ctx, key, hash); !errors.Is(err, ErrNotFound) {
		return p, false, err
	}

	err = pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		// Lock the payer's account so two payments can't both spend the same money.
		if err := lockCustomerAccount(ctx, tx, req.SourceAccountID, req.Currency); err != nil {
			return err
		}
		// A request with the same key may have committed while we waited for the lock.
		if err := keyFree(ctx, tx, key); err != nil {
			return err
		}
		if err := checkCustomerAccount(ctx, tx, req.DestAccountID, req.Currency); err != nil {
			return err
		}
		if err := checkFunds(ctx, tx, req.SourceAccountID, req.Amount); err != nil {
			return err
		}
		p, err = insertPayment(ctx, tx, KindPayment, nil, req, key, hash)
		if err != nil {
			return err
		}
		return hold(ctx, tx, p)
	})
	if errors.Is(err, errKeyTaken) {
		// Another request with this key committed first.
		p, err = s.byKey(ctx, key, hash)
		return p, false, err
	}
	if err != nil {
		return Payment{}, false, err
	}
	return p, true, nil
}

// CreateRefund sends some or all of a settled payment back to the payer.
// Refunds use the same lifecycle and idempotency rules as payments.
func (s *Service) CreateRefund(ctx context.Context, key, paymentID string, amount int64) (p Payment, created bool, err error) {
	if key == "" {
		return Payment{}, false, fmt.Errorf("%w: Idempotency-Key header is required", ErrInvalid)
	}
	if amount <= 0 {
		return Payment{}, false, fmt.Errorf("%w: amount must be positive", ErrInvalid)
	}
	if !ValidID(paymentID) {
		return Payment{}, false, ErrNotFound
	}
	hash := hashOf("refund", paymentID, fmt.Sprint(amount))
	if p, err := s.byKey(ctx, key, hash); !errors.Is(err, ErrNotFound) {
		return p, false, err
	}

	err = pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		// Lock the original payment so two refunds can't together exceed it.
		parent, err := scanPayment(tx.QueryRow(ctx,
			`SELECT `+paymentColumns+` FROM payments WHERE id = $1 FOR UPDATE`, paymentID))
		if err != nil {
			return err
		}
		if err := keyFree(ctx, tx, key); err != nil {
			return err
		}
		if parent.Kind != KindPayment || parent.Status != StatusSettled {
			return fmt.Errorf("%w: only settled payments can be refunded (this one is %s)", ErrNotRefundable, parent.Status)
		}
		var refunded int64
		if err := tx.QueryRow(ctx,
			`SELECT COALESCE(SUM(amount), 0) FROM payments WHERE parent_id = $1 AND status <> 'failed'`,
			paymentID).Scan(&refunded); err != nil {
			return err
		}
		if refunded+amount > parent.Amount {
			return fmt.Errorf("%w: %d of %d is already refunded", ErrNotRefundable, refunded, parent.Amount)
		}

		req := CreateRequest{
			SourceAccountID: parent.DestAccountID, DestAccountID: parent.SourceAccountID,
			Amount: amount, Currency: parent.Currency,
		}
		if err := lockCustomerAccount(ctx, tx, req.SourceAccountID, req.Currency); err != nil {
			return err
		}
		if err := checkFunds(ctx, tx, req.SourceAccountID, amount); err != nil {
			return err
		}
		p, err = insertPayment(ctx, tx, KindRefund, &paymentID, req, key, hash)
		if err != nil {
			return err
		}
		return hold(ctx, tx, p)
	})
	if errors.Is(err, errKeyTaken) {
		p, err = s.byKey(ctx, key, hash)
		return p, false, err
	}
	if err != nil {
		return Payment{}, false, err
	}
	return p, true, nil
}

// Get returns a payment by id.
func (s *Service) Get(ctx context.Context, id string) (Payment, error) {
	if !ValidID(id) {
		return Payment{}, ErrNotFound
	}
	return scanPayment(s.db.QueryRow(ctx, `SELECT `+paymentColumns+` FROM payments WHERE id = $1`, id))
}

// byKey returns the payment made with this key, or ErrNotFound.
func (s *Service) byKey(ctx context.Context, key, hash string) (Payment, error) {
	p, err := scanPayment(s.db.QueryRow(ctx,
		`SELECT `+paymentColumns+` FROM payments WHERE idempotency_key = $1`, key))
	if err != nil {
		return Payment{}, err
	}
	if p.requestHash != hash {
		return Payment{}, ErrIdempotencyReuse
	}
	return p, nil
}

var errKeyTaken = errors.New("idempotency key taken")

func keyFree(ctx context.Context, tx pgx.Tx, key string) error {
	var taken bool
	if err := tx.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM payments WHERE idempotency_key = $1)`, key).Scan(&taken); err != nil {
		return err
	}
	if taken {
		return errKeyTaken
	}
	return nil
}

func insertPayment(ctx context.Context, tx pgx.Tx, kind string, parentID *string, req CreateRequest, key, hash string) (Payment, error) {
	// ON CONFLICT waits for any other transaction using the same key, so of
	// two racing requests exactly one inserts.
	p, err := scanPayment(tx.QueryRow(ctx,
		`INSERT INTO payments (kind, parent_id, source_account_id, dest_account_id, amount, currency,
		                       status, idempotency_key, request_hash)
		 VALUES ($1, $2, $3, $4, $5, $6, 'pending', $7, $8)
		 ON CONFLICT (idempotency_key) DO NOTHING
		 RETURNING `+paymentColumns,
		kind, parentID, req.SourceAccountID, req.DestAccountID, req.Amount, req.Currency, key, hash))
	if errors.Is(err, ErrNotFound) {
		return Payment{}, errKeyTaken
	}
	return p, err
}

func validateCreate(key string, r CreateRequest) error {
	switch {
	case key == "":
		return fmt.Errorf("%w: Idempotency-Key header is required", ErrInvalid)
	case len(key) > 255:
		return fmt.Errorf("%w: Idempotency-Key is too long", ErrInvalid)
	case r.Amount <= 0:
		return fmt.Errorf("%w: amount must be positive", ErrInvalid)
	case !currencyPattern.MatchString(r.Currency):
		return fmt.Errorf("%w: currency must be a 3-letter code such as USD", ErrInvalid)
	case !ValidID(r.SourceAccountID) || !ValidID(r.DestAccountID):
		return fmt.Errorf("%w: source and destination account ids are required", ErrInvalid)
	case r.SourceAccountID == r.DestAccountID:
		return fmt.Errorf("%w: source and destination must differ", ErrInvalid)
	}
	return nil
}

func lockCustomerAccount(ctx context.Context, tx pgx.Tx, id, currency string) error {
	return customerAccount(ctx, tx, id, currency, " FOR UPDATE")
}

func checkCustomerAccount(ctx context.Context, tx pgx.Tx, id, currency string) error {
	return customerAccount(ctx, tx, id, currency, "")
}

func customerAccount(ctx context.Context, tx pgx.Tx, id, currency, lock string) error {
	var cur string
	err := tx.QueryRow(ctx,
		`SELECT currency FROM accounts WHERE id = $1 AND kind = 'customer'`+lock, id).Scan(&cur)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: account %s does not exist", ErrInvalid, id)
	}
	if err != nil {
		return err
	}
	if cur != currency {
		return fmt.Errorf("%w: account %s holds %s, not %s", ErrInvalid, id, cur, currency)
	}
	return nil
}

func checkFunds(ctx context.Context, tx pgx.Tx, accountID string, amount int64) error {
	balance, err := ledger.Balance(ctx, tx, accountID)
	if err != nil {
		return err
	}
	if balance < amount {
		return fmt.Errorf("%w: balance %d, needs %d", ErrInsufficientFunds, balance, amount)
	}
	return nil
}

// hold moves the payment's money from the payer into clearing.
func hold(ctx context.Context, tx pgx.Tx, p Payment) error {
	clearing, err := ledger.SystemAccount(ctx, tx, ledger.Clearing, p.Currency)
	if err != nil {
		return err
	}
	_, err = ledger.Post(ctx, tx, ledger.Entry{
		Kind: ledger.KindHold, Currency: p.Currency, PaymentID: p.ID,
		Lines: ledger.Move(p.SourceAccountID, clearing, p.Amount),
	})
	return err
}

// settle moves the money from clearing to the payee. p must be locked and not final.
func settle(ctx context.Context, tx pgx.Tx, p Payment, at time.Time) error {
	clearing, err := ledger.SystemAccount(ctx, tx, ledger.Clearing, p.Currency)
	if err != nil {
		return err
	}
	if _, err := ledger.Post(ctx, tx, ledger.Entry{
		Kind: ledger.KindSettle, Currency: p.Currency, PaymentID: p.ID,
		Lines: ledger.Move(clearing, p.DestAccountID, p.Amount),
	}); err != nil {
		return err
	}
	_, err = tx.Exec(ctx,
		`UPDATE payments SET status = 'settled', bank_settled_at = $2, last_error = NULL, updated_at = now()
		  WHERE id = $1`, p.ID, at)
	return err
}

// fail gives the money back to the payer. p must be locked and not final.
func fail(ctx context.Context, tx pgx.Tx, p Payment, reason string) error {
	clearing, err := ledger.SystemAccount(ctx, tx, ledger.Clearing, p.Currency)
	if err != nil {
		return err
	}
	if _, err := ledger.Post(ctx, tx, ledger.Entry{
		Kind: ledger.KindRelease, Currency: p.Currency, PaymentID: p.ID,
		Lines: ledger.Move(clearing, p.SourceAccountID, p.Amount),
	}); err != nil {
		return err
	}
	_, err = tx.Exec(ctx,
		`UPDATE payments SET status = 'failed', failure_reason = $2, updated_at = now() WHERE id = $1`,
		p.ID, reason)
	return err
}

func lockPayment(ctx context.Context, tx pgx.Tx, id string) (Payment, error) {
	return scanPayment(tx.QueryRow(ctx, `SELECT `+paymentColumns+` FROM payments WHERE id = $1 FOR UPDATE`, id))
}

func hashOf(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}
