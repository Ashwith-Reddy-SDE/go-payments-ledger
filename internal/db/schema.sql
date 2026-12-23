-- Schema for the payments ledger. Safe to run more than once.

CREATE TABLE IF NOT EXISTS accounts (
    id         uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name       text NOT NULL,
    currency   text NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    kind       text NOT NULL DEFAULT 'customer' CHECK (kind IN ('customer', 'system')),
    created_at timestamptz NOT NULL DEFAULT now()
);

-- One row per system account, such as "clearing:USD".
CREATE UNIQUE INDEX IF NOT EXISTS accounts_system_name ON accounts (name) WHERE kind = 'system';

CREATE TABLE IF NOT EXISTS payments (
    id                uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    kind              text NOT NULL CHECK (kind IN ('payment', 'refund')),
    parent_id         uuid REFERENCES payments (id),
    source_account_id uuid NOT NULL REFERENCES accounts (id),
    dest_account_id   uuid NOT NULL REFERENCES accounts (id),
    amount            bigint NOT NULL CHECK (amount > 0),
    currency          text NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    status            text NOT NULL CHECK (status IN ('pending', 'submitted', 'settled', 'failed')),
    idempotency_key   text NOT NULL UNIQUE,
    request_hash      text NOT NULL,
    bank_ref          text,
    attempts          int NOT NULL DEFAULT 0,
    next_attempt_at   timestamptz NOT NULL DEFAULT now(),
    last_error        text,
    failure_reason    text,
    last_event_seq    int NOT NULL DEFAULT 0,
    bank_settled_at   timestamptz,
    created_at        timestamptz NOT NULL DEFAULT now(),
    updated_at        timestamptz NOT NULL DEFAULT now(),
    CHECK (source_account_id <> dest_account_id),
    CHECK ((kind = 'refund') = (parent_id IS NOT NULL))
);

CREATE INDEX IF NOT EXISTS payments_due ON payments (next_attempt_at) WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS payments_parent ON payments (parent_id) WHERE parent_id IS NOT NULL;

-- A journal entry groups the ledger lines of one money movement.
CREATE TABLE IF NOT EXISTS journal_entries (
    id              bigserial PRIMARY KEY,
    kind            text NOT NULL CHECK (kind IN ('deposit', 'hold', 'settle', 'release')),
    payment_id      uuid REFERENCES payments (id),
    idempotency_key text UNIQUE,
    created_at      timestamptz NOT NULL DEFAULT now(),
    -- A payment can post each kind of entry once, so a bug can never move its money twice.
    UNIQUE (payment_id, kind)
);

CREATE TABLE IF NOT EXISTS ledger_lines (
    id         bigserial PRIMARY KEY,
    entry_id   bigint NOT NULL REFERENCES journal_entries (id),
    account_id uuid NOT NULL REFERENCES accounts (id),
    direction  text NOT NULL CHECK (direction IN ('debit', 'credit')),
    amount     bigint NOT NULL CHECK (amount > 0),
    currency   text NOT NULL
);

CREATE INDEX IF NOT EXISTS ledger_lines_account ON ledger_lines (account_id);
CREATE INDEX IF NOT EXISTS ledger_lines_entry ON ledger_lines (entry_id);

CREATE TABLE IF NOT EXISTS webhook_events (
    id          text PRIMARY KEY,
    reference   text NOT NULL,
    type        text NOT NULL,
    seq         int NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);

-- The ledger is append-only: a mistake is fixed with a new entry, never an edit.
CREATE OR REPLACE FUNCTION ledger_forbid_change() RETURNS trigger AS $$
BEGIN
    RAISE EXCEPTION 'the ledger is append-only: % on % is not allowed', TG_OP, TG_TABLE_NAME;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS ledger_lines_append_only ON ledger_lines;
CREATE TRIGGER ledger_lines_append_only
    BEFORE UPDATE OR DELETE ON ledger_lines
    FOR EACH ROW EXECUTE FUNCTION ledger_forbid_change();

DROP TRIGGER IF EXISTS ledger_lines_no_truncate ON ledger_lines;
CREATE TRIGGER ledger_lines_no_truncate
    BEFORE TRUNCATE ON ledger_lines
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_forbid_change();

DROP TRIGGER IF EXISTS journal_entries_append_only ON journal_entries;
CREATE TRIGGER journal_entries_append_only
    BEFORE UPDATE OR DELETE ON journal_entries
    FOR EACH ROW EXECUTE FUNCTION ledger_forbid_change();

-- Every journal entry must balance in one currency. The check runs at commit,
-- after all of the entry's lines are in.
CREATE OR REPLACE FUNCTION ledger_check_balanced() RETURNS trigger AS $$
DECLARE
    debits     bigint;
    credits    bigint;
    currencies int;
BEGIN
    SELECT COALESCE(SUM(amount) FILTER (WHERE direction = 'debit'), 0),
           COALESCE(SUM(amount) FILTER (WHERE direction = 'credit'), 0),
           COUNT(DISTINCT currency)
      INTO debits, credits, currencies
      FROM ledger_lines
     WHERE entry_id = NEW.entry_id;

    IF debits <> credits OR currencies <> 1 THEN
        RAISE EXCEPTION 'journal entry % is unbalanced: debits %, credits %, currencies %',
            NEW.entry_id, debits, credits, currencies;
    END IF;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS ledger_lines_balanced ON ledger_lines;
CREATE CONSTRAINT TRIGGER ledger_lines_balanced
    AFTER INSERT ON ledger_lines
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ledger_check_balanced();
