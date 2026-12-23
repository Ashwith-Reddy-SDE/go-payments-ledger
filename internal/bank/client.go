package bank

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

var (
	// ErrRejected means the bank refused the transfer. Retrying won't help.
	ErrRejected = errors.New("bank: transfer rejected")
	// ErrNotFound means the bank has no transfer with that reference.
	ErrNotFound = errors.New("bank: transfer not found")
	// ErrRetryable means we don't know what happened: a timeout, a dropped
	// connection or a 5xx. The request is safe to send again because it
	// carries an idempotency key.
	ErrRetryable = errors.New("bank: temporary failure")
)

// Client talks to the bank's HTTP API.
type Client struct {
	BaseURL string
	HTTP    *http.Client
}

// NewClient returns a client whose requests time out after timeout.
func NewClient(baseURL string, timeout time.Duration) *Client {
	return &Client{BaseURL: baseURL, HTTP: &http.Client{Timeout: timeout}}
}

// Submit sends a transfer. The idempotency key is the payment id, so the
// bank creates at most one transfer however many times we retry.
func (c *Client) Submit(ctx context.Context, req TransferRequest) (Transfer, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return Transfer{}, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/transfers", bytes.NewReader(body))
	if err != nil {
		return Transfer{}, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Idempotency-Key", req.Reference)
	return c.do(ctx, httpReq)
}

// Lookup asks the bank what it knows about a transfer.
func (c *Client) Lookup(ctx context.Context, reference string) (Transfer, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/transfers/"+url.PathEscape(reference), nil)
	if err != nil {
		return Transfer{}, err
	}
	return c.do(ctx, httpReq)
}

func (c *Client) do(ctx context.Context, req *http.Request) (Transfer, error) {
	resp, err := c.HTTP.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return Transfer{}, ctx.Err() // we are shutting down, not the bank failing
		}
		return Transfer{}, fmt.Errorf("%w: %v", ErrRetryable, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return Transfer{}, fmt.Errorf("%w: read body: %v", ErrRetryable, err)
	}

	switch {
	case resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated:
		var t Transfer
		if err := json.Unmarshal(data, &t); err != nil {
			return Transfer{}, fmt.Errorf("%w: decode response: %v", ErrRetryable, err)
		}
		return t, nil
	case resp.StatusCode == http.StatusUnprocessableEntity:
		var t Transfer
		_ = json.Unmarshal(data, &t)
		return t, fmt.Errorf("%w: %s", ErrRejected, t.Reason)
	case resp.StatusCode == http.StatusNotFound:
		return Transfer{}, ErrNotFound
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
		return Transfer{}, fmt.Errorf("%w: status %d", ErrRetryable, resp.StatusCode)
	default:
		// A 4xx we don't expect is a bug on our side. Treat it as permanent.
		return Transfer{}, fmt.Errorf("bank: unexpected status %d: %s", resp.StatusCode, data)
	}
}

// Settlements downloads the settlement file for one UTC day.
func (c *Client) Settlements(ctx context.Context, day time.Time) ([]SettlementRow, error) {
	u := c.BaseURL + "/settlements?date=" + day.UTC().Format(time.DateOnly)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("bank: settlement file status %d", resp.StatusCode)
	}
	return ParseSettlements(resp.Body)
}

// ParseSettlements reads a settlement CSV.
func ParseSettlements(r io.Reader) ([]SettlementRow, error) {
	records, err := csv.NewReader(r).ReadAll()
	if err != nil {
		return nil, fmt.Errorf("read settlement csv: %w", err)
	}
	if len(records) == 0 {
		return nil, errors.New("settlement csv is empty")
	}
	var rows []SettlementRow
	for i, rec := range records[1:] {
		if len(rec) != len(SettlementHeader) {
			return nil, fmt.Errorf("settlement csv line %d: want %d fields, got %d", i+2, len(SettlementHeader), len(rec))
		}
		amount, err := strconv.ParseInt(rec[2], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("settlement csv line %d: amount: %w", i+2, err)
		}
		at, err := time.Parse(time.RFC3339Nano, rec[4])
		if err != nil {
			return nil, fmt.Errorf("settlement csv line %d: settled_at: %w", i+2, err)
		}
		rows = append(rows, SettlementRow{BankRef: rec[0], Reference: rec[1], Amount: amount, Currency: rec[3], SettledAt: at})
	}
	return rows, nil
}

// WriteSettlements writes rows as a settlement CSV.
func WriteSettlements(w io.Writer, rows []SettlementRow) error {
	cw := csv.NewWriter(w)
	if err := cw.Write(SettlementHeader); err != nil {
		return err
	}
	for _, r := range rows {
		rec := []string{r.BankRef, r.Reference, strconv.FormatInt(r.Amount, 10), r.Currency, r.SettledAt.UTC().Format(time.RFC3339Nano)}
		if err := cw.Write(rec); err != nil {
			return err
		}
	}
	cw.Flush()
	return cw.Error()
}
