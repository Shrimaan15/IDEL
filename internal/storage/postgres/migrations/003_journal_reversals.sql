-- +goose Up
ALTER TABLE journal_entries
    ADD COLUMN reversal_of UUID REFERENCES journal_entries (id),
    ADD CONSTRAINT journal_entries_no_self_reversal
        CHECK (reversal_of IS NULL OR reversal_of <> id);

CREATE UNIQUE INDEX journal_entries_reversal_of_unique
    ON journal_entries (reversal_of) WHERE reversal_of IS NOT NULL;

CREATE TABLE idempotency_key_events (
    event_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    key TEXT NOT NULL REFERENCES idempotency_keys (key),
    from_status TEXT CHECK (from_status IS NULL OR from_status IN ('in_progress', 'completed', 'failed')),
    to_status TEXT NOT NULL CHECK (to_status IN ('in_progress', 'completed', 'failed')),
    reason TEXT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

INSERT INTO idempotency_key_events (key, from_status, to_status, reason, occurred_at)
SELECT
    char_length(record.client_id)::text || ':' || record.client_id || record.idempotency_key,
    event.from_state,
    event.to_state,
    event.reason,
    event.occurred_at
FROM idempotency_events event
JOIN idempotency_records record
  ON record.client_id = event.client_id AND record.idempotency_key = event.idempotency_key;

INSERT INTO idempotency_key_events (key, from_status, to_status, reason, occurred_at)
SELECT idempotency.key, NULL, idempotency.status, 'migration_backfill', idempotency.created_at
FROM idempotency_keys idempotency
WHERE NOT EXISTS (
    SELECT 1 FROM idempotency_key_events event WHERE event.key = idempotency.key
);

-- +goose StatementBegin
CREATE FUNCTION record_idempotency_key_transition() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        INSERT INTO idempotency_key_events (key, from_status, to_status, reason, occurred_at)
        VALUES (NEW.key, NULL, NEW.status, 'created', NEW.created_at);
    ELSIF NEW.status IS DISTINCT FROM OLD.status THEN
        INSERT INTO idempotency_key_events (key, from_status, to_status, reason, occurred_at)
        VALUES (NEW.key, OLD.status, NEW.status, 'status_transition', NEW.updated_at);
    END IF;
    RETURN NEW;
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER idempotency_key_transition_audit
AFTER INSERT OR UPDATE ON idempotency_keys
FOR EACH ROW EXECUTE FUNCTION record_idempotency_key_transition();

CREATE TRIGGER idempotency_key_events_append_only
BEFORE UPDATE OR DELETE ON idempotency_key_events
FOR EACH ROW EXECUTE FUNCTION reject_audit_mutation();

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION validate_ledger_posting() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM journal_entries j
        JOIN accounts a ON a.id = NEW.account_id
        WHERE j.id = NEW.journal_entry_id
          AND j.currency = NEW.currency
          AND a.currency = NEW.currency
          AND a.status = 'active'
          AND j.status = 'posted'
          AND j.created_xid = pg_current_xact_id()
    ) THEN
        RAISE EXCEPTION 'posting requires an active account with matching journal currency'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
-- +goose StatementEnd

-- +goose Down
DROP TRIGGER IF EXISTS idempotency_key_events_append_only ON idempotency_key_events;
DROP TRIGGER IF EXISTS idempotency_key_transition_audit ON idempotency_keys;
DROP FUNCTION IF EXISTS record_idempotency_key_transition();
DROP TABLE IF EXISTS idempotency_key_events;

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION validate_ledger_posting() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM journal_entries j
        JOIN accounts a ON a.id = NEW.account_id
        WHERE j.id = NEW.journal_entry_id
          AND j.currency = NEW.currency
          AND a.currency = NEW.currency
          AND j.status = 'posted'
          AND j.created_xid = pg_current_xact_id()
    ) THEN
        RAISE EXCEPTION 'posting currency/account does not match its journal entry'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
-- +goose StatementEnd

DROP INDEX IF EXISTS journal_entries_reversal_of_unique;
ALTER TABLE journal_entries DROP COLUMN IF EXISTS reversal_of;
