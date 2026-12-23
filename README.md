# go-payments-ledger

A small payments service in Go that moves money between accounts and stays
correct when the bank behind it misbehaves.

It has a double-entry ledger in Postgres, a payments API with idempotency
keys, a worker that retries a flaky bank safely, webhook handling that
tolerates duplicates and reordering, and a reconciliation job that checks the
ledger against the bank's settlement file. A fake bank drops requests, loses
replies, answers slowly and sends webhooks twice or out of order, and a chaos
test runs the whole system against it.

## What it shows

- **Double-entry ledger.** Every money movement is a journal entry whose debits
  equal its credits. Postgres enforces this at commit with a deferred
  constraint trigger, and rejects any `UPDATE`, `DELETE` or `TRUNCATE` on the
  ledger, so history can only be added to.
- **Idempotent API.** `POST /payments` requires an `Idempotency-Key`. A retry
  returns the original payment (`200` with `Idempotent-Replayed: true`)
  instead of charging again, even when 20 retries arrive at the same moment.
  Reusing a key for a different request is refused.
- **Safe retries against an unreliable bank.** The payment id is the bank's
  idempotency key, so a timed-out request can be sent again without creating a
  second transfer. Retries back off exponentially with jitter. A payment is
  only failed when the bank refuses it or confirms it never received it.
- **Webhooks that arrive late, twice or out of order.** Signed with HMAC and a
  timestamp, deduplicated by event id, ordered by a per-transfer sequence
  number. Final states never change.
- **Reconciliation.** Compares a day of the ledger with the bank's settlement
  file and reports every difference by type, plus checks the ledger against
  itself.
- **Proof.** 35 tests against real Postgres, run with the race detector,
  including a chaos test across three seeds. CI runs them on every push.

## Architecture

```mermaid
flowchart LR
    client([Client]) -->|POST /payments<br/>Idempotency-Key| api[Payments API]
    api -->|hold funds,<br/>status pending| pg[(Postgres<br/>ledger + payments)]
    worker[Worker] -->|claim due payments<br/>SKIP LOCKED| pg
    worker -->|submit transfer<br/>idempotency key = payment id| bank[Fake bank]
    bank -->|signed webhooks:<br/>settled / failed| api
    api -->|settle or release| pg
    recon[Reconcile job] -->|settlement file| bank
    recon -->|settled payments,<br/>integrity checks| pg
```

The API and the worker run in one process (`cmd/server`); several copies can
run side by side. The fake bank (`cmd/fakebank`) and the reconciliation job
(`cmd/reconcile`) are separate programs.

## Payment lifecycle

```mermaid
stateDiagram-v2
    [*] --> pending: create (hold)
    pending --> submitted: bank accepts
    pending --> settled: settlement webhook arrives first
    pending --> failed: bank rejects, or never received it (release)
    submitted --> settled: settlement webhook (settle)
    submitted --> failed: transfer returned (release)
    settled --> [*]
    failed --> [*]
```

Each change of state posts one journal entry in the same transaction as the
status update:

| Step    | Debit    | Credit   | When                                  |
|---------|----------|----------|---------------------------------------|
| hold    | payer    | clearing | payment created                       |
| settle  | clearing | payee    | bank reports the transfer settled     |
| release | clearing | payer    | bank rejects or returns the transfer  |

A payment can post each kind of entry only once (a unique index on
`(payment_id, kind)`), so even a bug can't move the same payment's money
twice. The clearing account always holds exactly the money in flight, which
the reconciliation job checks.

A refund is a payment in the other direction, linked to a settled payment. It
goes through the same lifecycle, and refunds can never add up to more than the
original payment.

## Run it

You need Docker. The stack is Postgres, the payments service and the fake bank.

```sh
docker compose up --build -d      # API on :8080, fake bank on :8081
./scripts/demo.sh                 # one payment, a duplicate retry, a refund (needs curl and jq)
docker compose run --rm reconcile # compare today's ledger with the bank
```

`CHAOS=0.3 docker compose up -d bank` restarts the bank with a 30% chance of
each fault.

The API by hand:

```sh
curl -s -X POST localhost:8080/accounts -d '{"name":"alice","currency":"USD"}'
curl -s -X POST localhost:8080/accounts/$ALICE/deposits -H 'Idempotency-Key: dep-1' -d '{"amount":10000}'
curl -s -X POST localhost:8080/payments -H 'Idempotency-Key: order-42' \
  -d '{"source_account_id":"'$ALICE'","destination_account_id":"'$SHOP'","amount":450,"currency":"USD"}'
curl -s localhost:8080/payments/$PAYMENT_ID
curl -s -X POST localhost:8080/payments/$PAYMENT_ID/refunds -H 'Idempotency-Key: refund-42' -d '{"amount":150}'
```

Amounts are integers in minor units (cents).

| Endpoint                          | Does                                   |
|-----------------------------------|----------------------------------------|
| `POST /accounts`                  | open an account                        |
| `GET /accounts/{id}`              | account and balance                    |
| `POST /accounts/{id}/deposits`    | add money (Idempotency-Key required)   |
| `POST /payments`                  | create a payment (Idempotency-Key required) |
| `GET /payments/{id}`              | payment status                         |
| `POST /payments/{id}/refunds`     | refund a settled payment (Idempotency-Key required) |
| `POST /webhooks/bank`             | signed settlement events from the bank |

## Tests

The tests use a real Postgres; each test gets its own schema.

```sh
docker compose up -d postgres
make test     # go test -race ./... with TEST_DATABASE_URL set
```

Without `TEST_DATABASE_URL` the database tests are skipped locally. In CI they
fail instead, so a missing database can't hide them.

Highlights:

- `internal/e2e/chaos_test.go` runs the API, two competing workers, the fake
  bank with every fault at 25%, and clients that send each request up to three
  times, some at once. It then checks that every payment ended in the state the
  bank agrees with, that customers hold exactly the money deposited, and that
  reconciliation finds nothing.
- `internal/payments` covers concurrent retries with one key, 30 payments
  racing for one balance, out-of-order and contradicting webhooks, refunds
  racing each other, and the worker against each kind of bank fault.
- `internal/ledger` shows the database itself refusing unbalanced entries and
  edits.

## Design decisions and trade-offs

**Balances are computed from the ledger lines**, not stored. That makes the
ledger the only source of truth and keeps writes simple. At scale I'd keep a
balance column updated in the same transaction, or periodic balance snapshots,
so a read doesn't sum every line.

**Concurrent payments from one account are serialized** with `SELECT ... FOR
UPDATE` on the payer's account row. It is simple and correct, but a very busy
account becomes a bottleneck. Options at that point are sharding the account
into sub-balances or reserving funds in batches.

**The idempotency key lives on the payment row**, written in the same
transaction as the hold, under a unique index. There is no separate "in
progress" state to clean up after a crash: either the whole payment committed
or none of it did. Keys are global and never expire here; a real service would
scope them per API client and expire them after a day or so.

**The bank is called outside any database transaction.** The payment is
committed as pending first, then a worker claims it with `FOR UPDATE SKIP
LOCKED` and a lease, calls the bank, and records the answer. A slow bank never
holds row locks, and if a worker dies mid-call, another picks the payment up
when the lease ends. Calling the bank twice is safe because of its
idempotency key.

**A payment is never failed while the outcome is unknown.** A timeout might
mean the bank did the work and lost the reply. After repeated failures the
worker asks the bank whether it has the transfer, and only fails the payment
if the bank says it doesn't. If even that lookup fails, it keeps retrying. The
chaos test catches the shortcut of failing after N timeouts: the bank later
settles money the ledger already gave back.

**One gap remains:** if a request is still travelling to the bank when the
lookup says "not found", the bank could create the transfer after we failed the
payment. A real integration closes this with an expiry time on the request or
an explicit cancel. Here, reconciliation would report it as
`not_settled_in_ledger`.

**Webhooks are applied with three guards:** the event id is stored in the same
transaction (repeat = no-op), events older than the last one applied are
ignored, and final states never change. An event whose amount doesn't match
the payment is not applied and is left for reconciliation rather than
guessed at.

**Reconciliation treats the bank as the source of truth** for what money
moved. It reports `missing_in_ledger`, `not_settled_in_ledger` (often just a
late webhook), `missing_at_bank`, `amount_mismatch` and `date_mismatch`, and
exits non-zero so a scheduler can alert. It also checks that every payment's
entries match its status and that clearing holds exactly the money in flight.

**Out of scope:** authentication, multiple currencies in one payment, returns
after settlement (such as ACH returns), fees, and real bank rails. The fake
bank keeps its state in memory.

## Layout

```
cmd/server       payments API and worker
cmd/fakebank     the misbehaving bank, as a service
cmd/reconcile    nightly reconciliation job
internal/ledger    double-entry posting and balances
internal/payments  payment lifecycle, idempotency, webhooks, retry worker
internal/bank      bank wire format, HTTP client, webhook signatures
internal/fakebank  in-memory bank with fault injection
internal/recon     settlement comparison and ledger integrity checks
internal/api       HTTP handlers
internal/db        schema (append-only and balance triggers) and migration
internal/e2e       chaos test of the whole system
```
