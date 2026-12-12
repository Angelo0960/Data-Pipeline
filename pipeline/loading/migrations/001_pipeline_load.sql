CREATE SCHEMA IF NOT EXISTS prepapig_etl;

CREATE TABLE IF NOT EXISTS prepapig_etl.pig_batches (
    pipeline_run_id TEXT NOT NULL,
    transformation_run_id TEXT NOT NULL,
    id UUID NOT NULL,
    batch_code TEXT NOT NULL,
    pig_count INTEGER NOT NULL,
    breed TEXT,
    start_weight NUMERIC(12, 2),
    current_weight NUMERIC(12, 2),
    date_acquired DATE,
    status TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    weight_change NUMERIC(12, 2),
    source_record JSONB NOT NULL,
    CONSTRAINT pig_batches_run_id_pk PRIMARY KEY (pipeline_run_id, id),
    CONSTRAINT pig_batches_run_code_uq UNIQUE (pipeline_run_id, batch_code)
);

CREATE TABLE IF NOT EXISTS prepapig_etl.feed_records (
    pipeline_run_id TEXT NOT NULL,
    transformation_run_id TEXT NOT NULL,
    id UUID NOT NULL,
    batch_id UUID NOT NULL,
    feed_type TEXT NOT NULL,
    quantity_kg NUMERIC(12, 2) NOT NULL,
    feeding_date DATE NOT NULL,
    feeding_time TIME,
    notes TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    source_record JSONB NOT NULL,
    CONSTRAINT feed_records_run_id_pk PRIMARY KEY (pipeline_run_id, id),
    CONSTRAINT feed_records_run_batch_fk
        FOREIGN KEY (pipeline_run_id, batch_id)
        REFERENCES prepapig_etl.pig_batches (pipeline_run_id, id)
);

CREATE TABLE IF NOT EXISTS prepapig_etl.vaccination_records (
    pipeline_run_id TEXT NOT NULL,
    transformation_run_id TEXT NOT NULL,
    id UUID NOT NULL,
    batch_id UUID NOT NULL,
    vaccine_name TEXT NOT NULL,
    vaccination_date DATE NOT NULL,
    next_due_date DATE,
    administered_by TEXT,
    dosage TEXT,
    notes TEXT,
    status TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    source_record JSONB NOT NULL,
    CONSTRAINT vaccination_records_run_id_pk PRIMARY KEY (pipeline_run_id, id),
    CONSTRAINT vaccination_records_run_batch_fk
        FOREIGN KEY (pipeline_run_id, batch_id)
        REFERENCES prepapig_etl.pig_batches (pipeline_run_id, id)
);

CREATE TABLE IF NOT EXISTS prepapig_etl.expenses (
    pipeline_run_id TEXT NOT NULL,
    transformation_run_id TEXT NOT NULL,
    id UUID NOT NULL,
    batch_id UUID,
    expense_type TEXT NOT NULL,
    amount NUMERIC(12, 2) NOT NULL,
    expense_date DATE NOT NULL,
    description TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    source_record JSONB NOT NULL,
    CONSTRAINT expenses_run_id_pk PRIMARY KEY (pipeline_run_id, id),
    CONSTRAINT expenses_run_batch_fk
        FOREIGN KEY (pipeline_run_id, batch_id)
        REFERENCES prepapig_etl.pig_batches (pipeline_run_id, id)
);

CREATE TABLE IF NOT EXISTS prepapig_etl.feed_summary (
    pipeline_run_id TEXT NOT NULL,
    transformation_run_id TEXT NOT NULL,
    batch_id UUID NOT NULL,
    total_feed_kg NUMERIC(14, 2) NOT NULL,
    window_start TEXT NOT NULL DEFAULT '',
    window_end TEXT NOT NULL DEFAULT '',
    source_record JSONB NOT NULL,
    CONSTRAINT feed_summary_run_key_uq
        UNIQUE (pipeline_run_id, batch_id, window_start, window_end),
    CONSTRAINT feed_summary_run_batch_fk
        FOREIGN KEY (pipeline_run_id, batch_id)
        REFERENCES prepapig_etl.pig_batches (pipeline_run_id, id)
);

CREATE TABLE IF NOT EXISTS prepapig_etl.expense_summary (
    pipeline_run_id TEXT NOT NULL,
    transformation_run_id TEXT NOT NULL,
    batch_id UUID NOT NULL,
    total_expense NUMERIC(14, 2) NOT NULL,
    window_start TEXT NOT NULL DEFAULT '',
    window_end TEXT NOT NULL DEFAULT '',
    source_record JSONB NOT NULL,
    CONSTRAINT expense_summary_run_key_uq
        UNIQUE (pipeline_run_id, batch_id, window_start, window_end),
    CONSTRAINT expense_summary_run_batch_fk
        FOREIGN KEY (pipeline_run_id, batch_id)
        REFERENCES prepapig_etl.pig_batches (pipeline_run_id, id)
);

CREATE TABLE IF NOT EXISTS prepapig_etl.farm_expense_summary (
    pipeline_run_id TEXT NOT NULL,
    transformation_run_id TEXT NOT NULL,
    expense_type TEXT NOT NULL,
    record_count INTEGER NOT NULL,
    total_expense NUMERIC(14, 2) NOT NULL,
    window_start TEXT NOT NULL DEFAULT '',
    window_end TEXT NOT NULL DEFAULT '',
    source_record JSONB NOT NULL,
    CONSTRAINT farm_expense_summary_run_key_uq
        UNIQUE (pipeline_run_id, expense_type, window_start, window_end)
);

CREATE TABLE IF NOT EXISTS prepapig_etl.load_runs (
    load_run_id TEXT NOT NULL,
    pipeline_run_id TEXT NOT NULL,
    transformation_run_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('SUCCESS', 'FAILED')),
    started_at TIMESTAMPTZ NOT NULL,
    ended_at TIMESTAMPTZ,
    row_counts JSONB NOT NULL DEFAULT '{}'::jsonb,
    error_message TEXT NOT NULL DEFAULT '',
    CONSTRAINT load_runs_pkey PRIMARY KEY (load_run_id)
);

CREATE INDEX IF NOT EXISTS pig_batches_run_idx
    ON prepapig_etl.pig_batches (pipeline_run_id);
CREATE INDEX IF NOT EXISTS feed_records_run_batch_idx
    ON prepapig_etl.feed_records (pipeline_run_id, batch_id);
CREATE INDEX IF NOT EXISTS vaccination_records_run_batch_idx
    ON prepapig_etl.vaccination_records (pipeline_run_id, batch_id);
CREATE INDEX IF NOT EXISTS expenses_run_batch_idx
    ON prepapig_etl.expenses (pipeline_run_id, batch_id);
CREATE INDEX IF NOT EXISTS load_runs_pipeline_run_idx
    ON prepapig_etl.load_runs (pipeline_run_id, started_at DESC);
