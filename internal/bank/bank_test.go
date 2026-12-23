package bank_test

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"github.com/Ashwith-Reddy-SDE/go-payments-ledger/internal/bank"
)

func TestSignatureRoundTrip(t *testing.T) {
	secret := []byte("s3cret")
	body := []byte(`{"id":"evt_1"}`)
	now := time.Unix(1_800_000_000, 0)
	header := bank.Sign(secret, now, body)

	if err := bank.Verify(secret, header, body, now.Add(time.Minute)); err != nil {
		t.Fatalf("valid signature refused: %v", err)
	}
	cases := map[string]error{
		"tampered body": bank.Verify(secret, header, []byte(`{"id":"evt_2"}`), now),
		"wrong secret":  bank.Verify([]byte("other"), header, body, now),
		"too old":       bank.Verify(secret, header, body, now.Add(bank.MaxSignatureAge+time.Second)),
		"missing":       bank.Verify(secret, "", body, now),
	}
	for name, err := range cases {
		if !errors.Is(err, bank.ErrBadSignature) {
			t.Errorf("%s: got %v, want ErrBadSignature", name, err)
		}
	}
}

func TestSettlementCSVRoundTrip(t *testing.T) {
	at := time.Date(2026, 12, 23, 15, 4, 5, 0, time.UTC)
	rows := []bank.SettlementRow{
		{BankRef: "bk_1", Reference: "p1", Amount: 1250, Currency: "USD", SettledAt: at},
		{BankRef: "bk_2", Reference: "p2", Amount: 7, Currency: "EUR", SettledAt: at},
	}
	var buf bytes.Buffer
	if err := bank.WriteSettlements(&buf, rows); err != nil {
		t.Fatal(err)
	}
	got, err := bank.ParseSettlements(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != rows[0] || got[1].Amount != 7 {
		t.Fatalf("round trip = %+v", got)
	}
}
