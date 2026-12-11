-- +goose Up
DROP TRIGGER accounts_append_only ON accounts;

ALTER TABLE accounts
    ADD COLUMN code TEXT,
    ADD COLUMN account_type TEXT NOT NULL DEFAULT 'asset'
        CHECK (account_type IN ('asset', 'liability', 'equity', 'revenue', 'expense')),
    ADD COLUMN status TEXT NOT NULL DEFAULT 'active'
        CHECK (status IN ('active', 'frozen', 'closed'));
UPDATE accounts SET code = 'legacy:' || lower(id::text) WHERE code IS NULL;
ALTER TABLE accounts
    ALTER COLUMN code SET DEFAULT ('account:' || gen_random_uuid()::text),
    ALTER COLUMN code SET NOT NULL,
    ALTER COLUMN currency TYPE VARCHAR(3) USING currency::text;
CREATE UNIQUE INDEX accounts_code_unique ON accounts (code);

CREATE TABLE account_status_events (
    event_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    account_id UUID NOT NULL REFERENCES accounts (id),
    from_status TEXT NOT NULL CHECK (from_status IN ('active', 'frozen', 'closed')),
    to_status TEXT NOT NULL CHECK (to_status IN ('active', 'frozen', 'closed')),
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- +goose StatementBegin
CREATE FUNCTION guard_account_updates() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'accounts are append-only' USING ERRCODE = '55000';
    END IF;
    IF NEW.id IS DISTINCT FROM OLD.id
       OR NEW.owner_client_id IS DISTINCT FROM OLD.owner_client_id
       OR NEW.code IS DISTINCT FROM OLD.code
       OR NEW.name IS DISTINCT FROM OLD.name
       OR NEW.account_type IS DISTINCT FROM OLD.account_type
       OR NEW.currency IS DISTINCT FROM OLD.currency
       OR NEW.created_at IS DISTINCT FROM OLD.created_at THEN
        RAISE EXCEPTION 'account identity and classification fields are immutable'
            USING ERRCODE = '55000';
    END IF;
    IF NEW.status IS DISTINCT FROM OLD.status THEN
        IF OLD.status = 'closed'
           OR (OLD.status = 'active' AND NEW.status NOT IN ('frozen', 'closed'))
           OR (OLD.status = 'frozen' AND NEW.status NOT IN ('active', 'closed')) THEN
            RAISE EXCEPTION 'invalid account status transition % -> %', OLD.status, NEW.status
                USING ERRCODE = '23514';
        END IF;
        INSERT INTO account_status_events (account_id, from_status, to_status)
        VALUES (OLD.id, OLD.status, NEW.status);
    END IF;
    RETURN NEW;
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER accounts_append_only
BEFORE UPDATE OR DELETE ON accounts
FOR EACH ROW EXECUTE FUNCTION guard_account_updates();

CREATE TABLE journal_entries (
    id UUID PRIMARY KEY,
    external_ref TEXT,
    description TEXT NOT NULL DEFAULT '',
    currency VARCHAR(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    status TEXT NOT NULL DEFAULT 'posted' CHECK (status IN ('posted', 'reversed')),
    metadata JSONB NOT NULL DEFAULT '{}'::JSONB,
    posted_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    created_xid XID8 NOT NULL DEFAULT pg_current_xact_id(),
    legacy_batch_id UUID UNIQUE REFERENCES journal_batches (id)
);

CREATE UNIQUE INDEX journal_entries_external_ref_unique
    ON journal_entries (external_ref) WHERE external_ref IS NOT NULL;

CREATE TABLE ledger_postings (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    journal_entry_id UUID NOT NULL REFERENCES journal_entries (id),
    account_id UUID NOT NULL REFERENCES accounts (id),
    direction TEXT NOT NULL CHECK (direction IN ('debit', 'credit')),
    amount_minor BIGINT NOT NULL CHECK (amount_minor > 0),
    currency VARCHAR(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    created_xid XID8 NOT NULL DEFAULT pg_current_xact_id(),
    legacy_entry_id BIGINT UNIQUE REFERENCES ledger_entries (entry_id)
);

CREATE INDEX ledger_postings_entry_idx ON ledger_postings (journal_entry_id);
CREATE INDEX ledger_postings_account_created_idx ON ledger_postings (account_id, created_at);

CREATE TABLE account_balances (
    account_id UUID PRIMARY KEY REFERENCES accounts (id),
    currency VARCHAR(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    debit_total_minor BIGINT NOT NULL DEFAULT 0 CHECK (debit_total_minor >= 0),
    credit_total_minor BIGINT NOT NULL DEFAULT 0 CHECK (credit_total_minor >= 0),
    posted_balance_minor BIGINT NOT NULL DEFAULT 0,
    version BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

INSERT INTO journal_entries (
    id, currency, posted_at, created_at, legacy_batch_id
)
SELECT id, currency::text, created_at, created_at, id
FROM journal_batches;

INSERT INTO account_balances (account_id, currency)
SELECT id, currency::text FROM accounts;

-- +goose StatementBegin
CREATE FUNCTION validate_ledger_posting() RETURNS TRIGGER LANGUAGE plpgsql AS $$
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

CREATE TRIGGER ledger_postings_currency_guard
BEFORE INSERT ON ledger_postings
FOR EACH ROW EXECUTE FUNCTION validate_ledger_posting();

-- +goose StatementBegin
CREATE FUNCTION assert_valid_journal_entry() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    posting_count BIGINT;
    debit_total NUMERIC;
    credit_total NUMERIC;
BEGIN
    SELECT COUNT(*),
           COALESCE(SUM(amount_minor::NUMERIC) FILTER (WHERE direction = 'debit'), 0),
           COALESCE(SUM(amount_minor::NUMERIC) FILTER (WHERE direction = 'credit'), 0)
    INTO posting_count, debit_total, credit_total
    FROM ledger_postings
    WHERE journal_entry_id = NEW.id;

    IF posting_count < 2 THEN
        RAISE EXCEPTION 'journal entry % must have at least two postings', NEW.id
            USING ERRCODE = '23514';
    END IF;
    IF debit_total <> credit_total THEN
        RAISE EXCEPTION 'journal entry % is not balanced', NEW.id
            USING ERRCODE = '23514';
    END IF;
    IF EXISTS (
        SELECT 1
        FROM ledger_postings p
        JOIN accounts a ON a.id = p.account_id
        WHERE p.journal_entry_id = NEW.id
          AND (p.currency <> NEW.currency OR a.currency <> NEW.currency)
    ) THEN
        RAISE EXCEPTION 'journal entry % contains a currency mismatch', NEW.id
            USING ERRCODE = '23514';
    END IF;
    RETURN NULL;
END;
$$;
-- +goose StatementEnd

CREATE CONSTRAINT TRIGGER journal_entry_balanced
AFTER INSERT ON journal_entries
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW EXECUTE FUNCTION assert_valid_journal_entry();

-- +goose StatementBegin
CREATE FUNCTION reject_ledger_posting_mutation() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'ledger postings are append-only' USING ERRCODE = '55000';
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER ledger_postings_append_only
BEFORE UPDATE OR DELETE ON ledger_postings
FOR EACH ROW EXECUTE FUNCTION reject_ledger_posting_mutation();

-- +goose StatementBegin
CREATE FUNCTION validate_account_balance_projection() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    account_currency TEXT;
    account_type TEXT;
    expected_balance BIGINT;
BEGIN
    SELECT currency, accounts.account_type
    INTO account_currency, account_type
    FROM accounts
    WHERE id = NEW.account_id;
    IF account_currency IS NULL OR account_currency <> NEW.currency THEN
        RAISE EXCEPTION 'account balance currency does not match its account'
            USING ERRCODE = '23514';
    END IF;

    IF account_type IN ('asset', 'expense') THEN
        expected_balance := NEW.debit_total_minor - NEW.credit_total_minor;
    ELSE
        expected_balance := NEW.credit_total_minor - NEW.debit_total_minor;
    END IF;
    IF NEW.posted_balance_minor <> expected_balance THEN
        RAISE EXCEPTION 'posted balance does not match account normal-balance convention'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER account_balance_projection_guard
BEFORE INSERT OR UPDATE ON account_balances
FOR EACH ROW EXECUTE FUNCTION validate_account_balance_projection();

-- +goose StatementBegin
CREATE FUNCTION project_posting_to_account_balance() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    account_type TEXT;
    debit_delta BIGINT;
    credit_delta BIGINT;
BEGIN
    SELECT accounts.account_type INTO account_type
    FROM accounts WHERE id = NEW.account_id;
    debit_delta := CASE WHEN NEW.direction = 'debit' THEN NEW.amount_minor ELSE 0 END;
    credit_delta := CASE WHEN NEW.direction = 'credit' THEN NEW.amount_minor ELSE 0 END;

    INSERT INTO account_balances (
        account_id, currency, debit_total_minor, credit_total_minor,
        posted_balance_minor, version, updated_at
    )
    VALUES (
        NEW.account_id,
        NEW.currency,
        debit_delta,
        credit_delta,
        CASE WHEN account_type IN ('asset', 'expense')
             THEN debit_delta - credit_delta ELSE credit_delta - debit_delta END,
        1,
        clock_timestamp()
    )
    ON CONFLICT (account_id) DO UPDATE
    SET debit_total_minor = account_balances.debit_total_minor + EXCLUDED.debit_total_minor,
        credit_total_minor = account_balances.credit_total_minor + EXCLUDED.credit_total_minor,
        posted_balance_minor = CASE
            WHEN account_type IN ('asset', 'expense')
            THEN account_balances.debit_total_minor + EXCLUDED.debit_total_minor
                 - account_balances.credit_total_minor - EXCLUDED.credit_total_minor
            ELSE account_balances.credit_total_minor + EXCLUDED.credit_total_minor
                 - account_balances.debit_total_minor - EXCLUDED.debit_total_minor
        END,
        version = account_balances.version + 1,
        updated_at = clock_timestamp();
    RETURN NEW;
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER ledger_posting_balance_projection
AFTER INSERT ON ledger_postings
FOR EACH ROW EXECUTE FUNCTION project_posting_to_account_balance();

INSERT INTO ledger_postings (
    journal_entry_id, account_id, direction, amount_minor, currency, created_at, legacy_entry_id
)
SELECT batch_id, account_id, direction, amount_minor, currency::text, created_at, entry_id
FROM ledger_entries;

-- +goose StatementBegin
CREATE FUNCTION mirror_legacy_journal_batch() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO journal_entries (id, currency, posted_at, created_at, legacy_batch_id)
    VALUES (NEW.id, NEW.currency::text, NEW.created_at, NEW.created_at, NEW.id);
    RETURN NEW;
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER journal_batches_mirror
AFTER INSERT ON journal_batches
FOR EACH ROW EXECUTE FUNCTION mirror_legacy_journal_batch();

-- +goose StatementBegin
CREATE FUNCTION mirror_legacy_ledger_entry() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO ledger_postings (
        journal_entry_id, account_id, direction, amount_minor, currency, created_at, legacy_entry_id
    )
    VALUES (
        NEW.batch_id, NEW.account_id, NEW.direction, NEW.amount_minor,
        NEW.currency::text, NEW.created_at, NEW.entry_id
    );
    RETURN NEW;
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER ledger_entries_mirror
AFTER INSERT ON ledger_entries
FOR EACH ROW EXECUTE FUNCTION mirror_legacy_ledger_entry();

CREATE TABLE idempotency_keys (
    key TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    request_hash CHAR(64) NOT NULL CHECK (request_hash ~ '^[0-9a-f]{64}$'),
    status TEXT NOT NULL CHECK (status IN ('in_progress', 'completed', 'failed')),
    response_code INTEGER CHECK (response_code IS NULL OR response_code BETWEEN 100 AND 599),
    response_headers JSONB NOT NULL DEFAULT '{}'::JSONB,
    response_body BYTEA,
    locked_until TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CHECK (
        (status = 'in_progress' AND locked_until IS NOT NULL)
        OR
        (status IN ('completed', 'failed') AND response_code IS NOT NULL AND response_body IS NOT NULL)
    )
);

-- +goose StatementBegin
CREATE FUNCTION mirror_idempotency_record() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    encoded_key TEXT;
BEGIN
    encoded_key := char_length(NEW.client_id)::text || ':' || NEW.client_id || NEW.idempotency_key;
    INSERT INTO idempotency_keys (
        key, scope, request_hash, status, response_code, response_headers,
        response_body, locked_until, created_at, updated_at
    )
    VALUES (
        encoded_key,
        'POST /v1/postings',
        NEW.request_hash,
        NEW.state,
        NEW.response_status,
        '{"content-type":"application/json"}'::JSONB,
        CASE WHEN NEW.response_body IS NULL THEN NULL
             ELSE convert_to(NEW.response_body::text, 'UTF8') END,
        NEW.lease_until,
        NEW.created_at,
        NEW.updated_at
    )
    ON CONFLICT (key) DO UPDATE
    SET request_hash = EXCLUDED.request_hash,
        status = EXCLUDED.status,
        response_code = EXCLUDED.response_code,
        response_headers = EXCLUDED.response_headers,
        response_body = EXCLUDED.response_body,
        locked_until = EXCLUDED.locked_until,
        updated_at = EXCLUDED.updated_at;
    RETURN NEW;
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER idempotency_records_mirror
AFTER INSERT OR UPDATE ON idempotency_records
FOR EACH ROW EXECUTE FUNCTION mirror_idempotency_record();

INSERT INTO idempotency_keys (
    key, scope, request_hash, status, response_code, response_headers,
    response_body, locked_until, created_at, updated_at
)
SELECT
    char_length(client_id)::text || ':' || client_id || idempotency_key,
    'POST /v1/postings',
    request_hash,
    state,
    response_status,
    '{"content-type":"application/json"}'::JSONB,
    CASE WHEN response_body IS NULL THEN NULL
         ELSE convert_to(response_body::text, 'UTF8') END,
    lease_until,
    created_at,
    updated_at
FROM idempotency_records;

CREATE TABLE rollout_configs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    rollout_name TEXT NOT NULL UNIQUE,
    primary_version TEXT NOT NULL DEFAULT 'v1',
    candidate_version TEXT NOT NULL DEFAULT 'v2',
    shadow_sampling_rate NUMERIC(4, 3) NOT NULL DEFAULT 1.000
        CHECK (shadow_sampling_rate BETWEEN 0.000 AND 1.000),
    canary_traffic_weight SMALLINT NOT NULL DEFAULT 0
        CHECK (canary_traffic_weight BETWEEN 0 AND 100),
    promotion_status TEXT NOT NULL DEFAULT 'shadow_only'
        CHECK (promotion_status IN ('shadow_only', 'canary', 'promoted', 'rolled_back')),
    sample_count BIGINT NOT NULL DEFAULT 0 CHECK (sample_count >= 0),
    mismatch_count BIGINT NOT NULL DEFAULT 0 CHECK (mismatch_count >= 0),
    invariant_failure_count BIGINT NOT NULL DEFAULT 0 CHECK (invariant_failure_count >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE shadow_diff_runs (
    id UUID PRIMARY KEY,
    rollout_config_id UUID NOT NULL REFERENCES rollout_configs (id),
    request_hash CHAR(64) NOT NULL CHECK (request_hash ~ '^[0-9a-f]{64}$'),
    primary_output JSONB NOT NULL,
    candidate_output JSONB NOT NULL,
    matched BOOLEAN NOT NULL,
    invariants_passed BOOLEAN NOT NULL,
    mismatch_count BIGINT NOT NULL CHECK (mismatch_count >= 0),
    mismatch_samples JSONB NOT NULL DEFAULT '[]'::JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX shadow_diff_runs_config_created_idx ON shadow_diff_runs (rollout_config_id, created_at);

-- +goose StatementBegin
CREATE FUNCTION mirror_shadow_report() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    config_id UUID;
BEGIN
    INSERT INTO rollout_configs (rollout_name)
    VALUES (NEW.rollout_name)
    ON CONFLICT (rollout_name) DO UPDATE
        SET updated_at = rollout_configs.updated_at
    RETURNING id INTO config_id;

    INSERT INTO shadow_diff_runs (
        id, rollout_config_id, request_hash, primary_output, candidate_output,
        matched, invariants_passed, mismatch_count, mismatch_samples, created_at
    )
    VALUES (
        NEW.report_id, config_id, NEW.request_hash, NEW.primary_output, NEW.candidate_output,
        NEW.matched, NEW.invariants_passed, CASE WHEN NEW.matched THEN 0 ELSE 1 END,
        CASE WHEN NEW.matched THEN '[]'::JSONB
             ELSE jsonb_build_array(jsonb_build_object(
                 'primary', NEW.primary_output, 'candidate', NEW.candidate_output
             )) END,
        NEW.created_at
    );

    UPDATE rollout_configs
    SET sample_count = sample_count + 1,
        mismatch_count = mismatch_count + CASE WHEN NEW.matched THEN 0 ELSE 1 END,
        invariant_failure_count = invariant_failure_count + CASE WHEN NEW.invariants_passed THEN 0 ELSE 1 END,
        updated_at = clock_timestamp()
    WHERE id = config_id;
    RETURN NEW;
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER shadow_reports_mirror
AFTER INSERT ON shadow_reports
FOR EACH ROW EXECUTE FUNCTION mirror_shadow_report();

INSERT INTO rollout_configs (rollout_name)
SELECT DISTINCT rollout_name FROM shadow_reports
ON CONFLICT (rollout_name) DO NOTHING;

INSERT INTO shadow_diff_runs (
    id, rollout_config_id, request_hash, primary_output, candidate_output,
    matched, invariants_passed, mismatch_count, created_at
)
SELECT
    report.report_id,
    config.id,
    report.request_hash,
    report.primary_output,
    report.candidate_output,
    report.matched,
    report.invariants_passed,
    CASE WHEN report.matched THEN 0 ELSE 1 END,
    report.created_at
FROM shadow_reports report
JOIN rollout_configs config ON config.rollout_name = report.rollout_name;

UPDATE rollout_configs config
SET sample_count = totals.sample_count,
    mismatch_count = totals.mismatch_count,
    invariant_failure_count = totals.invariant_failure_count
FROM (
    SELECT
        rollout_config_id,
        COUNT(*) AS sample_count,
        COUNT(*) FILTER (WHERE NOT matched) AS mismatch_count,
        COUNT(*) FILTER (WHERE NOT invariants_passed) AS invariant_failure_count
    FROM shadow_diff_runs
    GROUP BY rollout_config_id
) totals
WHERE config.id = totals.rollout_config_id;

INSERT INTO rollout_configs (rollout_name, primary_version, candidate_version, promotion_status,
                             canary_traffic_weight, updated_at)
SELECT DISTINCT ON (rollout_name)
    rollout_name,
    COALESCE(from_version, 'v1'),
    to_version,
    CASE state WHEN 'shadow' THEN 'shadow_only' ELSE state END,
    CASE state
        WHEN 'canary' THEN COALESCE(NULLIF(details->>'traffic_percent', '')::SMALLINT, 0)
        WHEN 'promoted' THEN 100
        ELSE 0
    END,
    occurred_at
FROM rollout_transitions
ORDER BY rollout_name, transition_id DESC
ON CONFLICT (rollout_name) DO UPDATE
SET primary_version = EXCLUDED.primary_version,
    candidate_version = EXCLUDED.candidate_version,
    promotion_status = EXCLUDED.promotion_status,
    canary_traffic_weight = EXCLUDED.canary_traffic_weight,
    updated_at = EXCLUDED.updated_at;

-- +goose StatementBegin
CREATE FUNCTION apply_rollout_transition() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO rollout_configs (rollout_name, candidate_version)
    VALUES (NEW.rollout_name, NEW.to_version)
    ON CONFLICT (rollout_name) DO NOTHING;

    UPDATE rollout_configs
    SET primary_version = COALESCE(NEW.from_version, primary_version),
        candidate_version = NEW.to_version,
        promotion_status = CASE NEW.state
            WHEN 'shadow' THEN 'shadow_only'
            ELSE NEW.state
        END,
        canary_traffic_weight = CASE NEW.state
            WHEN 'canary' THEN COALESCE(NULLIF(NEW.details->>'traffic_percent', '')::SMALLINT, 0)
            WHEN 'promoted' THEN 100
            ELSE 0
        END,
        updated_at = clock_timestamp()
    WHERE rollout_name = NEW.rollout_name;
    RETURN NEW;
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER rollout_transitions_mirror
AFTER INSERT ON rollout_transitions
FOR EACH ROW EXECUTE FUNCTION apply_rollout_transition();

-- +goose StatementBegin
CREATE FUNCTION initialize_account_balance() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO account_balances (account_id, currency)
    VALUES (NEW.id, NEW.currency);
    RETURN NEW;
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER accounts_balance_initialize
AFTER INSERT ON accounts
FOR EACH ROW EXECUTE FUNCTION initialize_account_balance();

CREATE TRIGGER account_status_events_append_only
BEFORE UPDATE OR DELETE ON account_status_events
FOR EACH ROW EXECUTE FUNCTION reject_audit_mutation();

CREATE TRIGGER journal_entries_append_only
BEFORE UPDATE OR DELETE ON journal_entries
FOR EACH ROW EXECUTE FUNCTION reject_audit_mutation();

CREATE TRIGGER shadow_diff_runs_append_only
BEFORE UPDATE OR DELETE ON shadow_diff_runs
FOR EACH ROW EXECUTE FUNCTION reject_audit_mutation();

-- +goose Down
DROP TRIGGER IF EXISTS rollout_transitions_mirror ON rollout_transitions;
DROP TRIGGER IF EXISTS shadow_reports_mirror ON shadow_reports;
DROP TRIGGER IF EXISTS idempotency_records_mirror ON idempotency_records;
DROP TRIGGER IF EXISTS accounts_balance_initialize ON accounts;
DROP TRIGGER IF EXISTS shadow_diff_runs_append_only ON shadow_diff_runs;
DROP TRIGGER IF EXISTS journal_entries_append_only ON journal_entries;
DROP TRIGGER IF EXISTS account_status_events_append_only ON account_status_events;
DROP TRIGGER IF EXISTS ledger_entries_mirror ON ledger_entries;
DROP TRIGGER IF EXISTS journal_batches_mirror ON journal_batches;
DROP TRIGGER IF EXISTS ledger_posting_balance_projection ON ledger_postings;
DROP TRIGGER IF EXISTS account_balance_projection_guard ON account_balances;
DROP TRIGGER IF EXISTS ledger_postings_append_only ON ledger_postings;
DROP TRIGGER IF EXISTS journal_entry_balanced ON journal_entries;
DROP TRIGGER IF EXISTS ledger_postings_currency_guard ON ledger_postings;
DROP TRIGGER IF EXISTS accounts_append_only ON accounts;

DROP FUNCTION IF EXISTS initialize_account_balance();
DROP FUNCTION IF EXISTS apply_rollout_transition();
DROP FUNCTION IF EXISTS mirror_shadow_report();
DROP FUNCTION IF EXISTS mirror_idempotency_record();
DROP FUNCTION IF EXISTS mirror_legacy_ledger_entry();
DROP FUNCTION IF EXISTS mirror_legacy_journal_batch();
DROP FUNCTION IF EXISTS project_posting_to_account_balance();
DROP FUNCTION IF EXISTS validate_account_balance_projection();
DROP FUNCTION IF EXISTS reject_ledger_posting_mutation();
DROP FUNCTION IF EXISTS assert_valid_journal_entry();
DROP FUNCTION IF EXISTS validate_ledger_posting();
DROP FUNCTION IF EXISTS guard_account_updates();

DROP TABLE IF EXISTS shadow_diff_runs;
DROP TABLE IF EXISTS rollout_configs;
DROP TABLE IF EXISTS idempotency_keys;
DROP TABLE IF EXISTS account_balances;
DROP TABLE IF EXISTS account_status_events;
DROP TABLE IF EXISTS ledger_postings;
DROP TABLE IF EXISTS journal_entries;

ALTER TABLE accounts
    DROP COLUMN status,
    DROP COLUMN account_type,
    DROP COLUMN code,
    ALTER COLUMN currency TYPE CHAR(3) USING currency::char(3);

CREATE TRIGGER accounts_append_only
BEFORE UPDATE OR DELETE ON accounts
FOR EACH ROW EXECUTE FUNCTION reject_audit_mutation();
