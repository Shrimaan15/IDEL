-- +goose Up
ALTER TABLE idempotency_records
    ADD COLUMN response_headers JSONB NOT NULL DEFAULT '{}'::JSONB;

UPDATE idempotency_records
SET response_headers = '{"Content-Type":"application/json"}'::JSONB
WHERE state IN ('completed', 'failed');

ALTER TABLE idempotency_records
    ALTER COLUMN response_body TYPE BYTEA
    USING convert_to(response_body::text, 'UTF8');

UPDATE idempotency_keys AS canonical
SET response_headers = legacy.response_headers,
    response_body = legacy.response_body
FROM idempotency_records AS legacy
WHERE canonical.key =
      char_length(legacy.client_id)::text || ':' || legacy.client_id || legacy.idempotency_key;

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION mirror_idempotency_record() RETURNS TRIGGER LANGUAGE plpgsql AS $$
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
        NEW.response_headers,
        NEW.response_body,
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

-- +goose Down
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION mirror_idempotency_record() RETURNS TRIGGER LANGUAGE plpgsql AS $$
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

ALTER TABLE idempotency_records
    ALTER COLUMN response_body TYPE JSONB
    USING convert_from(response_body, 'UTF8')::JSONB;

ALTER TABLE idempotency_records
    DROP COLUMN response_headers;
