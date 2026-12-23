// Package e2e runs the whole system, API, worker, fake bank and
// reconciliation, against a bank that misbehaves at random, and checks that
// no money is created, lost or moved twice.
package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/api"
	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/bank"
	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/fakebank"
	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/payments"
	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/recon"
	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/testdb"
)

func TestChaos(t *testing.T) {
	for _, seed := range []int64{1, 2, 3} {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) { runChaos(t, seed) })
	}
}

func runChaos(t *testing.T, seed int64) {
	const (
		payers        = 8
		merchants     = 3
		startBalance  = 5_000
		paymentsCount = 60
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	db := testdb.New(t)
	svc := payments.NewService(db)
	secret := []byte("chaos-secret")

	apiSrv := httptest.NewServer((&api.Server{Payments: svc, WebhookSecret: secret, Logger: quiet}).Handler())
	defer apiSrv.Close()

	// A quarter of every kind of fault, all at once.
	b := fakebank.New(fakebank.Config{
		Faults: fakebank.Chaos(0.25), Seed: seed, SlowDelay: 150 * time.Millisecond,
		WebhookURL: apiSrv.URL + "/webhooks/bank", WebhookSecret: secret, Logger: quiet,
	})
	bankSrv := httptest.NewServer(b.Handler())
	defer bankSrv.Close()
	bankClient := bank.NewClient(bankSrv.URL, 50*time.Millisecond)

	// Two workers compete for the same payments.
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		w := &payments.Worker{
			DB: db, Bank: bankClient, Backoff: payments.NewBackoff(2*time.Millisecond, 20*time.Millisecond, seed+int64(i)),
			MaxAttempts: 6, Lease: 2 * time.Second, BatchSize: 10, PollInterval: 5 * time.Millisecond, Logger: quiet,
		}
		wg.Add(1)
		go func() { defer wg.Done(); _ = w.Run(ctx) }()
	}
	wg.Add(1)
	go func() { defer wg.Done(); b.Run(ctx, 10*time.Millisecond) }()
	defer wg.Wait()
	defer cancel()

	c := &client{t: t, base: apiSrv.URL, rnd: rand.New(rand.NewSource(seed))}
	var payerIDs, merchantIDs []string
	for i := 0; i < payers; i++ {
		id := c.account(fmt.Sprintf("payer-%d", i))
		c.call("POST", "/accounts/"+id+"/deposits", "seed-"+id, map[string]any{"amount": startBalance}, nil)
		payerIDs = append(payerIDs, id)
	}
	for i := 0; i < merchants; i++ {
		merchantIDs = append(merchantIDs, c.account(fmt.Sprintf("merchant-%d", i)))
	}

	// Phase 1: payments, each sent one to three times, sometimes at once,
	// like a client on a bad network.
	created := map[string]string{} // idempotency key -> payment id
	var mu sync.Mutex
	var sendWG sync.WaitGroup
	for i := 0; i < paymentsCount; i++ {
		key := fmt.Sprintf("pay-%d-%d", seed, i)
		body := map[string]any{
			"source_account_id":      payerIDs[c.intn(payers)],
			"destination_account_id": merchantIDs[c.intn(merchants)],
			"amount":                 100 + c.intn(900),
			"currency":               "USD",
		}
		for r := 0; r < 1+c.intn(3); r++ {
			sendWG.Add(1)
			go func() {
				defer sendWG.Done()
				var p payments.Payment
				if code := c.call("POST", "/payments", key, body, &p); code == http.StatusCreated || code == http.StatusOK {
					mu.Lock()
					if prev, ok := created[key]; ok && prev != p.ID {
						t.Errorf("key %s returned two payments: %s and %s", key, prev, p.ID)
					}
					created[key] = p.ID
					mu.Unlock()
				}
			}()
		}
	}
	sendWG.Wait()
	waitSettled(t, svc, b, created)

	// Phase 2: refund half of every settled payment, again with retries.
	refunds := map[string]string{}
	for key, id := range created {
		p, _ := svc.Get(ctx, id)
		if p.Status != payments.StatusSettled {
			continue
		}
		rkey := "refund-" + key
		for r := 0; r < 1+c.intn(2); r++ {
			var rp payments.Payment
			if code := c.call("POST", "/payments/"+id+"/refunds", rkey, map[string]any{"amount": p.Amount / 2}, &rp); code < 300 {
				refunds[rkey] = rp.ID
			}
		}
	}
	waitSettled(t, svc, b, refunds)

	// Every payment's final status matches what the bank did.
	all := map[string]string{}
	for k, v := range created {
		all[k] = v
	}
	for k, v := range refunds {
		all[k] = v
	}
	counts := map[payments.Status]int{}
	for _, id := range all {
		p, _ := svc.Get(ctx, id)
		counts[p.Status]++
		bt, atBank := b.Transfer(id)
		switch p.Status {
		case payments.StatusSettled:
			if !atBank || bt.Status != bank.StatusSettled {
				t.Errorf("payment %s settled, bank says %+v", id, bt)
			}
		case payments.StatusFailed:
			if atBank && bt.Status == bank.StatusSettled {
				t.Errorf("payment %s failed but the bank settled it", id)
			}
		}
	}

	// No money appeared or vanished.
	var total int64
	for _, id := range append(payerIDs, merchantIDs...) {
		a, err := svc.GetAccount(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		total += a.Balance
	}
	if want := int64(payers * startBalance); total != want {
		t.Errorf("customers hold %d in total, want %d", total, want)
	}

	// And the nightly reconciliation agrees.
	rep, err := (&recon.Reconciler{DB: db, Bank: bank.NewClient(bankSrv.URL, 5*time.Second)}).Run(ctx, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if !rep.OK() {
		var buf bytes.Buffer
		rep.Print(&buf)
		t.Errorf("reconciliation found problems:\n%s", buf.String())
	}
	t.Logf("%d payments and %d refunds: %v; reconciliation matched %d", len(created), len(refunds), counts, rep.Matched)
	if counts[payments.StatusSettled] == 0 || counts[payments.StatusFailed] == 0 {
		t.Errorf("chaos run should end with both settled and failed payments, got %v", counts)
	}
}

// waitSettled waits until every payment is final and the bank has nothing
// left to send.
func waitSettled(t *testing.T, svc *payments.Service, b *fakebank.Bank, ids map[string]string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		done := b.Pending() == 0
		for _, id := range ids {
			p, err := svc.Get(context.Background(), id)
			if err != nil {
				t.Fatal(err)
			}
			if !p.Status.Final() {
				done = false
				break
			}
		}
		if done {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("payments did not all reach a final state in time")
}

type client struct {
	t    *testing.T
	base string
	mu   sync.Mutex
	rnd  *rand.Rand
}

func (c *client) intn(n int) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rnd.Intn(n)
}

func (c *client) account(name string) string {
	var a struct{ ID string }
	if code := c.call("POST", "/accounts", "", map[string]any{"name": name, "currency": "USD"}, &a); code != http.StatusCreated {
		c.t.Fatalf("create account: %d", code)
	}
	return a.ID
}

func (c *client) call(method, path, key string, body, out any) int {
	data, _ := json.Marshal(body)
	req, _ := http.NewRequest(method, c.base+path, bytes.NewReader(data))
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer resp.Body.Close()
	if out != nil && resp.StatusCode < 300 {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			c.t.Fatal(err)
		}
	}
	return resp.StatusCode
}
