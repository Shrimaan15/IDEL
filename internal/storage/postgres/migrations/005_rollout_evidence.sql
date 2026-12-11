-- +goose Up
DROP TRIGGER IF EXISTS shadow_diff_runs_append_only ON shadow_diff_runs;

ALTER TABLE rollout_configs
    ALTER COLUMN shadow_sampling_rate TYPE NUMERIC(9, 8);

ALTER TABLE shadow_reports
    ADD COLUMN candidate_version TEXT NOT NULL DEFAULT 'v2',
    ADD COLUMN event_id TEXT NOT NULL DEFAULT '',
    ADD COLUMN v2_latency_us BIGINT NOT NULL DEFAULT 0 CHECK (v2_latency_us >= 0),
    ADD COLUMN v2_error TEXT,
    ADD COLUMN mismatch_count BIGINT NOT NULL DEFAULT 0 CHECK (mismatch_count >= 0),
    ADD COLUMN diff_summary JSONB NOT NULL DEFAULT '{}'::JSONB;

ALTER TABLE shadow_diff_runs
    ADD COLUMN run_id UUID,
    ADD COLUMN candidate_version TEXT NOT NULL DEFAULT 'v2',
    ADD COLUMN event_id TEXT NOT NULL DEFAULT '',
    ADD COLUMN diff_summary JSONB NOT NULL DEFAULT '{}'::JSONB,
    ADD COLUMN v2_latency_us BIGINT NOT NULL DEFAULT 0 CHECK (v2_latency_us >= 0),
    ADD COLUMN v2_error TEXT;

UPDATE shadow_diff_runs
SET run_id = id,
    diff_summary = jsonb_build_object(
        'matched', matched,
        'invariants_passed', invariants_passed,
        'mismatch_samples', mismatch_samples
    );

ALTER TABLE shadow_diff_runs
    ALTER COLUMN run_id SET NOT NULL,
    ADD CONSTRAINT shadow_diff_runs_run_id_unique UNIQUE (run_id);

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION mirror_shadow_report() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    config_id UUID;
BEGIN
    INSERT INTO rollout_configs (rollout_name, candidate_version)
    VALUES (NEW.rollout_name, NEW.candidate_version)
    ON CONFLICT (rollout_name) DO UPDATE
        SET updated_at = rollout_configs.updated_at
    RETURNING id INTO config_id;

    INSERT INTO shadow_diff_runs (
        id, run_id, rollout_config_id, request_hash, primary_output, candidate_output,
        matched, invariants_passed, mismatch_count, mismatch_samples, created_at,
        candidate_version, event_id, diff_summary, v2_latency_us, v2_error
    )
    VALUES (
        NEW.report_id, NEW.report_id, config_id, NEW.request_hash, NEW.primary_output,
        NEW.candidate_output, NEW.matched, NEW.invariants_passed,
        GREATEST(NEW.mismatch_count, CASE WHEN NEW.matched THEN 0 ELSE 1 END),
        CASE
            WHEN NEW.diff_summary ? 'mismatch_samples'
                THEN COALESCE(NEW.diff_summary->'mismatch_samples', '[]'::JSONB)
            WHEN NEW.matched THEN '[]'::JSONB
            ELSE jsonb_build_array(jsonb_build_object(
                'primary', NEW.primary_output, 'candidate', NEW.candidate_output
            ))
        END,
        NEW.created_at,
        NEW.candidate_version, NEW.event_id, NEW.diff_summary, NEW.v2_latency_us, NEW.v2_error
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

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION apply_rollout_transition() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO rollout_configs (rollout_name, candidate_version)
    VALUES (NEW.rollout_name, NEW.to_version)
    ON CONFLICT (rollout_name) DO NOTHING;

    UPDATE rollout_configs
    SET primary_version = CASE NEW.state
            WHEN 'shadow' THEN COALESCE(
                NULLIF(NEW.details->>'primary_version', ''),
                rollout_configs.primary_version,
                NEW.from_version
            )
            WHEN 'canary' THEN COALESCE(NEW.from_version, rollout_configs.primary_version)
            WHEN 'promoted' THEN NEW.to_version
            WHEN 'rolled_back' THEN NEW.to_version
            ELSE rollout_configs.primary_version
        END,
        candidate_version = CASE
            WHEN NEW.state = 'shadow' THEN COALESCE(
                NULLIF(NEW.details->>'candidate_version', ''), NEW.to_version
            )
            WHEN NEW.state = 'rolled_back' THEN rollout_configs.candidate_version
            ELSE NEW.to_version
        END,
        promotion_status = CASE NEW.state
            WHEN 'shadow' THEN 'shadow_only'
            ELSE NEW.state
        END,
        shadow_sampling_rate = CASE
            WHEN NEW.state = 'shadow' AND NEW.details ? 'shadow_sample_rate'
                THEN (NEW.details->>'shadow_sample_rate')::NUMERIC
            ELSE rollout_configs.shadow_sampling_rate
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

CREATE TRIGGER shadow_diff_runs_append_only
BEFORE UPDATE OR DELETE ON shadow_diff_runs
FOR EACH ROW EXECUTE FUNCTION reject_audit_mutation();

-- +goose Down
DROP TRIGGER IF EXISTS shadow_diff_runs_append_only ON shadow_diff_runs;

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION mirror_shadow_report() RETURNS TRIGGER LANGUAGE plpgsql AS $$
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

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION apply_rollout_transition() RETURNS TRIGGER LANGUAGE plpgsql AS $$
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

ALTER TABLE shadow_diff_runs
    DROP COLUMN v2_error,
    DROP COLUMN v2_latency_us,
    DROP COLUMN diff_summary,
    DROP COLUMN event_id,
    DROP COLUMN candidate_version,
    DROP COLUMN run_id;

ALTER TABLE shadow_reports
    DROP COLUMN diff_summary,
    DROP COLUMN mismatch_count,
    DROP COLUMN v2_error,
    DROP COLUMN v2_latency_us,
    DROP COLUMN event_id,
    DROP COLUMN candidate_version;

ALTER TABLE rollout_configs
    ALTER COLUMN shadow_sampling_rate TYPE NUMERIC(4, 3);

CREATE TRIGGER shadow_diff_runs_append_only
BEFORE UPDATE OR DELETE ON shadow_diff_runs
FOR EACH ROW EXECUTE FUNCTION reject_audit_mutation();
