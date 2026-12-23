// Package api is the HTTP interface of the payments service.
package api

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/bank"
	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/payments"
)

// Server routes HTTP requests to the payments service.
type Server struct {
	Payments      *payments.Service
	WebhookSecret []byte
	Logger        *slog.Logger
	Now           func() time.Time
}

// Handler returns the routes.
//
//	POST /accounts                    open an account
//	GET  /accounts/{id}               balance
//	POST /accounts/{id}/deposits      add money (Idempotency-Key required)
//	POST /payments                    create a payment (Idempotency-Key required)
//	GET  /payments/{id}               payment status
//	POST /payments/{id}/refunds       refund a settled payment (Idempotency-Key required)
//	POST /webhooks/bank               signed settlement events from the bank
//	GET  /healthz
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /accounts", s.createAccount)
	mux.HandleFunc("GET /accounts/{id}", s.getAccount)
	mux.HandleFunc("POST /accounts/{id}/deposits", s.deposit)
	mux.HandleFunc("POST /payments", s.createPayment)
	mux.HandleFunc("GET /payments/{id}", s.getPayment)
	mux.HandleFunc("POST /payments/{id}/refunds", s.createRefund)
	mux.HandleFunc("POST /webhooks/bank", s.bankWebhook)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	return mux
}

func (s *Server) createAccount(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name     string `json:"name"`
		Currency string `json:"currency"`
	}
	if !decode(w, r, &body) {
		return
	}
	a, err := s.Payments.CreateAccount(r.Context(), body.Name, body.Currency)
	if err != nil {
		s.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, a)
}

func (s *Server) getAccount(w http.ResponseWriter, r *http.Request) {
	a, err := s.Payments.GetAccount(r.Context(), r.PathValue("id"))
	if err != nil {
		s.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, a)
}

func (s *Server) deposit(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Amount int64 `json:"amount"`
	}
	if !decode(w, r, &body) {
		return
	}
	a, err := s.Payments.Deposit(r.Context(), r.Header.Get("Idempotency-Key"), r.PathValue("id"), body.Amount)
	if err != nil {
		s.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, a)
}

func (s *Server) createPayment(w http.ResponseWriter, r *http.Request) {
	var req payments.CreateRequest
	if !decode(w, r, &req) {
		return
	}
	p, created, err := s.Payments.CreatePayment(r.Context(), r.Header.Get("Idempotency-Key"), req)
	s.writePayment(w, p, created, err)
}

func (s *Server) createRefund(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Amount int64 `json:"amount"`
	}
	if !decode(w, r, &body) {
		return
	}
	p, created, err := s.Payments.CreateRefund(r.Context(), r.Header.Get("Idempotency-Key"), r.PathValue("id"), body.Amount)
	s.writePayment(w, p, created, err)
}

// writePayment answers 201 for a new payment and 200 for a replay, so a
// client can tell a retry from a first request.
func (s *Server) writePayment(w http.ResponseWriter, p payments.Payment, created bool, err error) {
	if err != nil {
		s.writeError(w, err)
		return
	}
	if !created {
		w.Header().Set("Idempotent-Replayed", "true")
		writeJSON(w, http.StatusOK, p)
		return
	}
	writeJSON(w, http.StatusCreated, p)
}

func (s *Server) getPayment(w http.ResponseWriter, r *http.Request) {
	p, err := s.Payments.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		s.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, p)
}

func (s *Server) bankWebhook(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeErrorBody(w, http.StatusBadRequest, "bad_request", "could not read body")
		return
	}
	now := time.Now
	if s.Now != nil {
		now = s.Now
	}
	if err := bank.Verify(s.WebhookSecret, r.Header.Get(bank.SignatureHeader), body, now()); err != nil {
		writeErrorBody(w, http.StatusUnauthorized, "bad_signature", err.Error())
		return
	}
	var ev bank.Event
	if err := json.Unmarshal(body, &ev); err != nil || ev.ID == "" {
		writeErrorBody(w, http.StatusBadRequest, "bad_request", "invalid event")
		return
	}
	result, err := s.Payments.ApplyEvent(r.Context(), ev)
	if err != nil {
		// A 5xx makes the bank send the event again later.
		s.writeError(w, err)
		return
	}
	s.logger().Info("bank event", "event", ev.ID, "type", ev.Type, "payment", ev.Reference, "result", result)
	writeJSON(w, http.StatusOK, map[string]string{"result": string(result)})
}

func (s *Server) writeError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, payments.ErrNotFound):
		writeErrorBody(w, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, payments.ErrInvalid):
		writeErrorBody(w, http.StatusBadRequest, "invalid_request", err.Error())
	case errors.Is(err, payments.ErrInsufficientFunds):
		writeErrorBody(w, http.StatusUnprocessableEntity, "insufficient_funds", err.Error())
	case errors.Is(err, payments.ErrNotRefundable):
		writeErrorBody(w, http.StatusUnprocessableEntity, "not_refundable", err.Error())
	case errors.Is(err, payments.ErrIdempotencyReuse):
		writeErrorBody(w, http.StatusUnprocessableEntity, "idempotency_key_reused", err.Error())
	default:
		s.logger().Error("request failed", "err", err)
		writeErrorBody(w, http.StatusInternalServerError, "internal", "internal error")
	}
}

func (s *Server) logger() *slog.Logger {
	if s.Logger != nil {
		return s.Logger
	}
	return slog.Default()
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeErrorBody(w, http.StatusBadRequest, "invalid_json", err.Error())
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErrorBody(w http.ResponseWriter, code int, kind, msg string) {
	writeJSON(w, code, map[string]any{"error": map[string]string{"code": kind, "message": msg}})
}
