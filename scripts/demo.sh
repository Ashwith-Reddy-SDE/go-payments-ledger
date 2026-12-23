#!/usr/bin/env bash
# Walks through one payment against the running stack (make up). Needs curl and jq.
set -euo pipefail
API=${API:-http://localhost:8080}

post() { curl -sS -X POST "$API$1" -H 'Content-Type: application/json' ${3:+-H "Idempotency-Key: $3"} -d "$2"; }

alice=$(post /accounts '{"name":"alice","currency":"USD"}' | jq -r .id)
shop=$(post /accounts '{"name":"coffee shop","currency":"USD"}' | jq -r .id)
post "/accounts/$alice/deposits" '{"amount":10000}' "deposit-$alice" >/dev/null
echo "alice has \$100.00"

body=$(jq -nc --arg s "$alice" --arg d "$shop" '{source_account_id:$s, destination_account_id:$d, amount:450, currency:"USD"}')
key="order-$(date +%s)"
first=$(post /payments "$body" "$key")
second=$(post /payments "$body" "$key")
id=$(jq -r .id <<<"$first")
echo "sent the same payment twice with key $key"
echo "  first:  $(jq -r '.id + " " + .status' <<<"$first")"
echo "  second: $(jq -r '.id + " " + .status' <<<"$second")   (same payment, no second charge)"

for _ in $(seq 1 30); do
  status=$(curl -sS "$API/payments/$id" | jq -r .status)
  [[ $status == settled || $status == failed ]] && break
  sleep 1
done
echo "payment is $status after the bank's webhook"
echo "alice: $(curl -sS "$API/accounts/$alice" | jq .balance) cents, shop: $(curl -sS "$API/accounts/$shop" | jq .balance) cents"

if [[ $status == settled ]]; then
  refund=$(post "/payments/$id/refunds" '{"amount":150}' "refund-$key")
  echo "refund of \$1.50 created: $(jq -r .status <<<"$refund")"
fi
