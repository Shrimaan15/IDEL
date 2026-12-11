-- +goose Up
CREATE TABLE accounts (
    id UUID PRIMARY KEY,
    owner_client_id TEXT NOT NULL CHECK (length(owner_client_id) BETWEEN 1 AND 128),
    name TEXT NOT NULL CHECK (length(name) BETWEEN 1 AND 200),
    currency CHAR(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE idempotency_records (
    client_id TEXT NOT NULL CHECK (length(client_id) BETWEEN 1 AND 128),
    idempotency_key TEXT NOT NULL CHECK (length(idempotency_key) BETWEEN 1 AND 255),
    request_hash CHAR(64) NOT NULL CHECK (request_hash ~ '^[0-9a-f]{64}$'),
    state TEXT NOT NULL CHECK (state IN ('in_progress', 'completed', 'failed')),
    owner_token UUID,
    lease_until TIMESTAMPTZ,
    response_status INTEGER,
    response_body JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (client_id, idempotency_key),
    CHECK (
        (state = 'in_progress' AND owner_token IS NOT NULL AND lease_until IS NOT NULL)
        OR
        (state IN ('completed', 'failed') AND owner_token IS NULL AND lease_until IS NULL
            AND response_status IS NOT NULL AND response_body IS NOT NULL)
    )
);

CREATE TABLE idempotency_events (
    event_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    client_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    from_state TEXT,
    to_state TEXT NOT NULL CHECK (to_state IN ('in_progress', 'completed', 'failed')),
    reason TEXT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (client_id, idempotency_key)
        REFERENCES idempotency_records (client_id, idempotency_key)
);

CREATE TABLE journal_batches (
    id UUID PRIMARY KEY,
    client_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    currency CHAR(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    created_xid xid8 NOT NULL DEFAULT pg_current_xact_id(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (client_id, idempotency_key),
    FOREIGN KEY (client_id, idempotency_key)
        REFERENCES idempotency_records (client_id, idempotency_key)
);

CREATE TABLE ledger_entries (
    entry_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_id UUID NOT NULL REFERENCES journal_batches (id),
    account_id UUID NOT NULL REFERENCES accounts (id),
    currency CHAR(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    direction TEXT NOT NULL CHECK (direction IN ('debit', 'credit')),
    amount_minor BIGINT NOT NULL CHECK (amount_minor > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX ledger_entries_account_created_idx ON ledger_entries (account_id, created_at);
CREATE INDEX ledger_entries_batch_idx ON ledger_entries (batch_id);

-- +goose StatementBegin
CREATE FUNCTION assert_valid_journal_batch() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    entry_count BIGINT;
    debit_total NUMERIC;
    credit_total NUMERIC;
BEGIN
    SELECT COUNT(*),
           COALESCE(SUM(amount_minor::NUMERIC) FILTER (WHERE direction = 'debit'), 0),
           COALESCE(SUM(amount_minor::NUMERIC) FILTER (WHERE direction = 'credit'), 0)
    INTO entry_count, debit_total, credit_total
    FROM ledger_entries
    WHERE batch_id = NEW.id;
    IF entry_count < 2 THEN
        RAISE EXCEPTION 'journal batch % must contain at least two postings', NEW.id
            USING ERRCODE = '23514';
    END IF;
    IF debit_total <> credit_total THEN
        RAISE EXCEPTION 'journal batch % is not balanced by currency', NEW.id
            USING ERRCODE = '23514';
    END IF;
    RETURN NULL;
END;
$$;
-- +goose StatementEnd

CREATE CONSTRAINT TRIGGER journal_batch_is_valid
AFTER INSERT ON journal_batches
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW EXECUTE FUNCTION assert_valid_journal_batch();

-- +goose StatementBegin
CREATE FUNCTION assert_entry_account_currency() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM accounts a
        JOIN journal_batches b ON b.id = NEW.batch_id
        WHERE a.id = NEW.account_id
          AND a.currency = NEW.currency
          AND b.currency = NEW.currency
          AND b.created_xid = pg_current_xact_id()
    ) THEN
        RAISE EXCEPTION 'posting currency does not match account/batch or batch transaction'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER ledger_entry_account_currency
BEFORE INSERT ON ledger_entries
FOR EACH ROW EXECUTE FUNCTION assert_entry_account_currency();

CREATE TABLE shadow_reports (
    report_id UUID PRIMARY KEY,
    rollout_name TEXT NOT NULL,
    request_hash CHAR(64) NOT NULL,
    primary_output JSONB NOT NULL,
    candidate_output JSONB NOT NULL,
    matched BOOLEAN NOT NULL,
    invariants_passed BOOLEAN NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX shadow_reports_rollout_created_idx ON shadow_reports (rollout_name, created_at);

CREATE TABLE rollout_transitions (
    transition_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    rollout_name TEXT NOT NULL,
    from_version TEXT,
    to_version TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('shadow', 'canary', 'promoted', 'rolled_back')),
    details JSONB NOT NULL DEFAULT '{}'::JSONB,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- +goose StatementBegin
CREATE FUNCTION reject_audit_mutation() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'table % is append-only', TG_TABLE_NAME USING ERRCODE = '55000';
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER accounts_append_only
BEFORE UPDATE OR DELETE ON accounts
FOR EACH ROW EXECUTE FUNCTION reject_audit_mutation();
CREATE TRIGGER journal_batches_append_only
BEFORE UPDATE OR DELETE ON journal_batches
FOR EACH ROW EXECUTE FUNCTION reject_audit_mutation();
CREATE TRIGGER ledger_entries_append_only
BEFORE UPDATE OR DELETE ON ledger_entries
FOR EACH ROW EXECUTE FUNCTION reject_audit_mutation();
CREATE TRIGGER idempotency_events_append_only
BEFORE UPDATE OR DELETE ON idempotency_events
FOR EACH ROW EXECUTE FUNCTION reject_audit_mutation();
CREATE TRIGGER shadow_reports_append_only
BEFORE UPDATE OR DELETE ON shadow_reports
FOR EACH ROW EXECUTE FUNCTION reject_audit_mutation();
CREATE TRIGGER rollout_transitions_append_only
BEFORE UPDATE OR DELETE ON rollout_transitions
FOR EACH ROW EXECUTE FUNCTION reject_audit_mutation();

-- +goose Down
DROP TABLE IF EXISTS rollout_transitions;
DROP TABLE IF EXISTS shadow_reports;
DROP TABLE IF EXISTS ledger_entries;
DROP TABLE IF EXISTS journal_batches;
DROP TABLE IF EXISTS idempotency_events;
DROP TABLE IF EXISTS idempotency_records;
DROP TABLE IF EXISTS accounts;
DROP FUNCTION IF EXISTS reject_audit_mutation();
DROP FUNCTION IF EXISTS assert_entry_account_currency();
DROP FUNCTION IF EXISTS assert_valid_journal_batch();
