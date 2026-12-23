package api_test

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/api"
	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/bank"
	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/payments"
	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/testdb"
)

var secret = []byte("api-test-secret")

func newServer(t *testing.T) *httptest.Server {
	t.Helper()
	svc := payments.NewService(testdb.New(t))
	srv := httptest.NewServer((&api.Server{
		Payments: svc, WebhookSecret: secret, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}).Handler())
	t.Cleanup(srv.Close)
	return srv
}

func do(t *testing.T, srv *httptest.Server, method, path, key string, body any) (*http.Response, map[string]any) {
	t.Helper()
	var r io.Reader
	if s, ok := body.(string); ok {
		r = bytes.NewBufferString(s)
	} else {
		data, _ := json.Marshal(body)
		r = bytes.NewReader(data)
	}
	req, _ := http.NewRequest(method, srv.URL+path, r)
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp, out
}

func TestPaymentFlowOverHTTP(t *testing.T) {
	srv := newServer(t)
	_, alice := do(t, srv, "POST", "/accounts", "", map[string]any{"name": "alice", "currency": "USD"})
	_, bob := do(t, srv, "POST", "/accounts", "", map[string]any{"name": "bob", "currency": "USD"})
	aliceID, bobID := alice["id"].(string), bob["id"].(string)

	if resp, _ := do(t, srv, "POST", "/accounts/"+aliceID+"/deposits", "d1", map[string]any{"amount": 1000}); resp.StatusCode != http.StatusOK {
		t.Fatalf("deposit: %d", resp.StatusCode)
	}

	body := map[string]any{"source_account_id": aliceID, "destination_account_id": bobID, "amount": 400, "currency": "USD"}
	resp, first := do(t, srv, "POST", "/payments", "p1", body)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create: %d %v", resp.StatusCode, first)
	}
	resp, again := do(t, srv, "POST", "/payments", "p1", body)
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Idempotent-Replayed") != "true" || again["id"] != first["id"] {
		t.Fatalf("replay: %d %v", resp.StatusCode, again)
	}

	body["amount"] = 401
	if resp, out := do(t, srv, "POST", "/payments", "p1", body); resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("key reuse: %d %v", resp.StatusCode, out)
	}
	body["amount"] = 5000
	if resp, out := do(t, srv, "POST", "/payments", "p2", body); resp.StatusCode != http.StatusUnprocessableEntity ||
		out["error"].(map[string]any)["code"] != "insufficient_funds" {
		t.Fatalf("overdraw: %d %v", resp.StatusCode, out)
	}
	if resp, _ := do(t, srv, "POST", "/payments", "", body); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("missing key: %d", resp.StatusCode)
	}
	if resp, _ := do(t, srv, "POST", "/payments", "p3", `{"amount": 1, "colour": "red"}`); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("unknown field: %d", resp.StatusCode)
	}

	if resp, out := do(t, srv, "GET", "/payments/"+first["id"].(string), "", nil); resp.StatusCode != http.StatusOK || out["status"] != "pending" {
		t.Fatalf("get: %d %v", resp.StatusCode, out)
	}
	if resp, _ := do(t, srv, "GET", "/payments/not-an-id", "", nil); resp.StatusCode != http.StatusNotFound {
		t.Fatalf("bad id: %d", resp.StatusCode)
	}
	if resp, out := do(t, srv, "GET", "/accounts/"+aliceID, "", nil); out["balance"] != 600.0 {
		t.Fatalf("balance: %d %v", resp.StatusCode, out)
	}
}

func TestWebhookNeedsAValidSignature(t *testing.T) {
	srv := newServer(t)
	body, _ := json.Marshal(bank.Event{ID: "evt_1", Type: bank.EventSettled, Reference: "x", Seq: 1})

	post := func(sig string) int {
		req, _ := http.NewRequest("POST", srv.URL+"/webhooks/bank", bytes.NewReader(body))
		req.Header.Set(bank.SignatureHeader, sig)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if code := post(bank.Sign([]byte("wrong"), time.Now(), body)); code != http.StatusUnauthorized {
		t.Fatalf("wrong secret: %d", code)
	}
	if code := post(bank.Sign(secret, time.Now(), body)); code != http.StatusOK {
		t.Fatalf("valid signature: %d", code)
	}
}
