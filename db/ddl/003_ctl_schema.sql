-- RenTech Stage 3: load control, table log, rejection diagnostics, and status view.
-- One ctl.load_batch row is written per load attempt; the loader writes these
-- rows inside the same transaction as the mart load unless the attempt is
-- rejected before the transactional load begins.

CREATE SCHEMA IF NOT EXISTS ctl;

CREATE TABLE IF NOT EXISTS ctl.load_batch (
    load_run_id TEXT PRIMARY KEY,
    transformation_run_id TEXT,
    batch_id TEXT NOT NULL,
    batch_date DATE NOT NULL,
    batch_window TEXT,
    status TEXT NOT NULL CHECK (
        status IN ('LOADING', 'COMPLETE', 'WARNING', 'REJECTED', 'SKIPPED_DUPLICATE')
    ),
    load_start_ts TIMESTAMPTZ NOT NULL,
    load_end_ts TIMESTAMPTZ,
    load_duration_sec NUMERIC(12, 3),
    records_received BIGINT NOT NULL DEFAULT 0 CHECK (records_received >= 0),
    records_inserted BIGINT NOT NULL DEFAULT 0 CHECK (records_inserted >= 0),
    records_updated BIGINT NOT NULL DEFAULT 0 CHECK (records_updated >= 0),
    records_unchanged BIGINT NOT NULL DEFAULT 0 CHECK (records_unchanged >= 0),
    records_rejected BIGINT NOT NULL DEFAULT 0 CHECK (records_rejected >= 0),
    pre_load_result TEXT,
    post_load_result TEXT,
    error_code TEXT,
    error_message TEXT,
    load_code_version TEXT NOT NULL,
    attempt_no INTEGER NOT NULL CHECK (attempt_no > 0),
    target_schema TEXT NOT NULL DEFAULT 'mart',
    published_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (batch_id, attempt_no)
);

CREATE TABLE IF NOT EXISTS ctl.load_table_log (
    load_table_id BIGSERIAL PRIMARY KEY,
    load_run_id TEXT NOT NULL REFERENCES ctl.load_batch (load_run_id)
        ON DELETE CASCADE,
    table_name TEXT NOT NULL,
    load_type TEXT NOT NULL,
    load_start_ts TIMESTAMPTZ NOT NULL,
    load_end_ts TIMESTAMPTZ,
    load_duration_sec NUMERIC(12, 3),
    records_received BIGINT NOT NULL DEFAULT 0 CHECK (records_received >= 0),
    records_inserted BIGINT NOT NULL DEFAULT 0 CHECK (records_inserted >= 0),
    records_updated BIGINT NOT NULL DEFAULT 0 CHECK (records_updated >= 0),
    records_unchanged BIGINT NOT NULL DEFAULT 0 CHECK (records_unchanged >= 0),
    records_rejected BIGINT NOT NULL DEFAULT 0 CHECK (records_rejected >= 0),
    status TEXT NOT NULL DEFAULT 'LOADING' CHECK (
        status IN ('LOADING', 'COMPLETE', 'WARNING', 'REJECTED', 'SKIPPED_DUPLICATE')
    ),
    error_code TEXT,
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (load_run_id, table_name)
);

CREATE TABLE IF NOT EXISTS ctl.load_rejection (
    rejection_id BIGSERIAL PRIMARY KEY,
    load_run_id TEXT NOT NULL REFERENCES ctl.load_batch (load_run_id)
        ON DELETE CASCADE,
    batch_id TEXT,
    source_table TEXT NOT NULL,
    source_key TEXT,
    check_id TEXT NOT NULL,
    reason TEXT NOT NULL,
    raw_record JSONB,
    detected_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_load_batch_batch_id
    ON ctl.load_batch (batch_id);
CREATE INDEX IF NOT EXISTS idx_load_batch_status
    ON ctl.load_batch (status);
CREATE INDEX IF NOT EXISTS idx_load_batch_start_ts
    ON ctl.load_batch (load_start_ts);
CREATE INDEX IF NOT EXISTS idx_load_table_log_run_id
    ON ctl.load_table_log (load_run_id);
CREATE INDEX IF NOT EXISTS idx_load_table_log_table_name
    ON ctl.load_table_log (table_name);
CREATE INDEX IF NOT EXISTS idx_load_rejection_run_id
    ON ctl.load_rejection (load_run_id);
CREATE INDEX IF NOT EXISTS idx_load_rejection_source
    ON ctl.load_rejection (source_table, source_key);

CREATE OR REPLACE VIEW mart.v_load_status AS
SELECT DISTINCT ON (l.table_name)
    l.table_name,
    l.load_run_id,
    b.batch_id,
    b.batch_date,
    l.status AS table_status,
    b.status AS batch_status,
    l.load_start_ts,
    l.load_end_ts,
    l.load_duration_sec,
    l.records_received,
    l.records_inserted,
    l.records_updated,
    l.records_unchanged,
    l.records_rejected,
    l.error_code,
    l.error_message
FROM ctl.load_table_log AS l
JOIN ctl.load_batch AS b ON b.load_run_id = l.load_run_id
ORDER BY l.table_name, l.load_end_ts DESC NULLS LAST, l.load_table_id DESC;

-- Optional role grants. Roles are created outside this repository so
-- credentials never appear in DDL. The DO blocks are no-ops when a role has
-- not been provisioned yet.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'rentech_loader') THEN
        EXECUTE 'GRANT USAGE ON SCHEMA mart, ctl TO rentech_loader';
        EXECUTE 'GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA mart TO rentech_loader';
        EXECUTE 'GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ctl TO rentech_loader';
        EXECUTE 'GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ctl TO rentech_loader';
    END IF;

    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'rentech_analyst') THEN
        EXECUTE 'GRANT USAGE ON SCHEMA mart TO rentech_analyst';
        EXECUTE 'GRANT SELECT ON ALL TABLES IN SCHEMA mart TO rentech_analyst';
    END IF;
END
$$;
