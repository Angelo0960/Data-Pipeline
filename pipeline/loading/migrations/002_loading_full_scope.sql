CREATE SCHEMA IF NOT EXISTS prepapig_etl;

CREATE TABLE IF NOT EXISTS prepapig_etl.market_price_reports (
    pipeline_run_id TEXT NOT NULL,
    transformation_run_id TEXT NOT NULL,
    id UUID NOT NULL,
    location TEXT NOT NULL,
    price_min NUMERIC(12, 2),
    price_max NUMERIC(12, 2),
    price_unit TEXT NOT NULL,
    reported_date DATE,
    reported_location TEXT,
    summary TEXT NOT NULL,
    confidence TEXT,
    sources TEXT,
    checked_at TIMESTAMPTZ,
    expires_at TIMESTAMPTZ,
    status TEXT NOT NULL,
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    price_classification TEXT,
    classification_evidence TEXT,
    classification_source TEXT,
    price_eligibility_reason TEXT,
    price_eligible BOOLEAN,
    price_cache_status TEXT,
    price_age_days INTEGER,
    farm_location_match_status TEXT,
    price_selected_for_estimate BOOLEAN,
    price_selection_reason TEXT,
    source_record JSONB NOT NULL,
    CONSTRAINT market_price_reports_run_id_pk PRIMARY KEY (pipeline_run_id, id),
    CONSTRAINT market_price_reports_price_bounds_ck CHECK (
        (price_min IS NULL OR price_min >= 0)
        AND (price_max IS NULL OR price_max >= 0)
        AND (price_min IS NULL OR price_max IS NULL OR price_min <= price_max)
    )
);

CREATE TABLE IF NOT EXISTS prepapig_etl.batch_revenue_summary (
    pipeline_run_id TEXT NOT NULL,
    transformation_run_id TEXT NOT NULL,
    batch_id UUID NOT NULL,
    batch_code TEXT NOT NULL,
    batch_status TEXT NOT NULL,
    active_pig_count INTEGER NOT NULL,
    recorded_current_weight_kg NUMERIC(14, 2),
    weight_basis TEXT NOT NULL,
    total_batch_weight_kg NUMERIC(14, 2),
    market_price_report_id UUID,
    market_price_report_date DATE,
    market_price_location TEXT,
    market_price_unit TEXT,
    market_price_min_per_kg NUMERIC(12, 2),
    market_price_max_per_kg NUMERIC(12, 2),
    market_price_sources TEXT,
    market_price_classification TEXT,
    market_price_status TEXT,
    market_price_summary TEXT,
    estimated_revenue_min NUMERIC(16, 2),
    estimated_revenue_max NUMERIC(16, 2),
    market_price_confidence TEXT,
    estimate_status TEXT NOT NULL,
    quality_indicators TEXT,
    farm_location TEXT,
    farm_location_source TEXT,
    location_match_status TEXT,
    market_price_cache_status TEXT,
    market_price_age_days INTEGER,
    window_start TIMESTAMPTZ,
    window_end TIMESTAMPTZ,
    source_record JSONB NOT NULL,
    CONSTRAINT batch_revenue_summary_run_batch_pk PRIMARY KEY (pipeline_run_id, batch_id),
    CONSTRAINT batch_revenue_summary_run_batch_fk
        FOREIGN KEY (pipeline_run_id, batch_id)
        REFERENCES prepapig_etl.pig_batches (pipeline_run_id, id),
    CONSTRAINT batch_revenue_summary_run_market_fk
        FOREIGN KEY (pipeline_run_id, market_price_report_id)
        REFERENCES prepapig_etl.market_price_reports (pipeline_run_id, id),
    CONSTRAINT batch_revenue_summary_count_ck CHECK (active_pig_count >= 0),
    CONSTRAINT batch_revenue_summary_revenue_ck CHECK (
        (estimated_revenue_min IS NULL OR estimated_revenue_min >= 0)
        AND (estimated_revenue_max IS NULL OR estimated_revenue_max >= 0)
        AND (estimated_revenue_min IS NULL OR estimated_revenue_max IS NULL
             OR estimated_revenue_min <= estimated_revenue_max)
    )
);

CREATE TABLE IF NOT EXISTS prepapig_etl.estimated_profit (
    pipeline_run_id TEXT NOT NULL,
    transformation_run_id TEXT NOT NULL,
    window_start TIMESTAMPTZ,
    window_end TIMESTAMPTZ,
    currency TEXT NOT NULL,
    currency_evidence TEXT NOT NULL,
    farm_location TEXT NOT NULL,
    farm_location_source TEXT NOT NULL,
    location_match_status TEXT,
    market_price_cache_status TEXT,
    market_price_age_days INTEGER,
    expense_observed_start_date DATE,
    expense_observed_end_date DATE,
    active_batch_count INTEGER NOT NULL,
    eligible_batch_count INTEGER NOT NULL,
    ineligible_batch_count INTEGER NOT NULL,
    total_estimated_revenue_min NUMERIC(16, 2),
    total_estimated_revenue_max NUMERIC(16, 2),
    total_recorded_expenses NUMERIC(16, 2) NOT NULL,
    expense_record_count INTEGER NOT NULL,
    expense_scope TEXT NOT NULL,
    expense_coverage_status TEXT NOT NULL,
    estimated_profit_min NUMERIC(16, 2),
    estimated_profit_max NUMERIC(16, 2),
    profit_margin_min_percent NUMERIC(12, 2),
    profit_margin_max_percent NUMERIC(12, 2),
    market_price_report_id UUID,
    market_price_report_date DATE,
    market_price_location TEXT,
    market_price_unit TEXT,
    market_price_confidence TEXT,
    market_price_classification TEXT,
    market_price_status TEXT,
    market_price_min_per_kg NUMERIC(12, 2),
    market_price_max_per_kg NUMERIC(12, 2),
    market_price_sources TEXT,
    market_price_summary TEXT,
    reporting_period_start DATE,
    reporting_period_end DATE,
    financial_context_provenance TEXT,
    financial_context_validation_status TEXT NOT NULL,
    estimation_status TEXT NOT NULL,
    approval_status TEXT NOT NULL,
    quality_indicators TEXT NOT NULL,
    source_record JSONB NOT NULL,
    CONSTRAINT estimated_profit_pkey PRIMARY KEY (pipeline_run_id),
    CONSTRAINT estimated_profit_approval_status_check CHECK (approval_status IN ('APPROVED', 'NOT_APPROVED')),
    CONSTRAINT estimated_profit_run_market_fk
        FOREIGN KEY (pipeline_run_id, market_price_report_id)
        REFERENCES prepapig_etl.market_price_reports (pipeline_run_id, id),
    CONSTRAINT estimated_profit_counts_ck CHECK (
        active_batch_count >= 0 AND eligible_batch_count >= 0
        AND ineligible_batch_count >= 0 AND expense_record_count >= 0
    )
);

ALTER TABLE prepapig_etl.load_runs
    ADD COLUMN IF NOT EXISTS window_start TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS window_end TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS load_type TEXT NOT NULL DEFAULT 'RUN_SCOPED_REPLACEMENT',
    ADD COLUMN IF NOT EXISTS financial_approval_status TEXT NOT NULL DEFAULT 'UNKNOWN',
    ADD COLUMN IF NOT EXISTS publication_status TEXT NOT NULL DEFAULT 'HOLD',
    ADD COLUMN IF NOT EXISTS batch_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN IF NOT EXISTS records_received JSONB NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS records_inserted JSONB NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS records_updated JSONB NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS records_rejected JSONB NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS pre_load_result TEXT NOT NULL DEFAULT 'NOT_RUN',
    ADD COLUMN IF NOT EXISTS post_load_result TEXT NOT NULL DEFAULT 'NOT_RUN',
    ADD COLUMN IF NOT EXISTS error_code TEXT,
    ADD COLUMN IF NOT EXISTS duration_seconds NUMERIC(12, 3),
    ADD COLUMN IF NOT EXISTS load_code_version TEXT NOT NULL DEFAULT 'unknown',
    ADD COLUMN IF NOT EXISTS operational_policy_status TEXT NOT NULL DEFAULT 'NOT_CONFIGURED';

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'load_runs_financial_approval_ck' AND conrelid = 'prepapig_etl.load_runs'::regclass) THEN
        ALTER TABLE prepapig_etl.load_runs ADD CONSTRAINT load_runs_financial_approval_ck
            CHECK (financial_approval_status IN ('APPROVED', 'NOT_APPROVED', 'UNKNOWN'));
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'load_runs_publication_status_ck' AND conrelid = 'prepapig_etl.load_runs'::regclass) THEN
        ALTER TABLE prepapig_etl.load_runs ADD CONSTRAINT load_runs_publication_status_ck
            CHECK (publication_status IN ('APPROVED', 'HOLD'));
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'load_runs_pre_load_result_ck' AND conrelid = 'prepapig_etl.load_runs'::regclass) THEN
        ALTER TABLE prepapig_etl.load_runs ADD CONSTRAINT load_runs_pre_load_result_ck
            CHECK (pre_load_result IN ('PASS', 'FAIL', 'NOT_RUN'));
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'load_runs_post_load_result_ck' AND conrelid = 'prepapig_etl.load_runs'::regclass) THEN
        ALTER TABLE prepapig_etl.load_runs ADD CONSTRAINT load_runs_post_load_result_ck
            CHECK (post_load_result IN ('PASS', 'FAIL', 'NOT_RUN'));
    END IF;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'pig_batches_pig_count_nonnegative_ck' AND conrelid = 'prepapig_etl.pig_batches'::regclass) THEN
        ALTER TABLE prepapig_etl.pig_batches ADD CONSTRAINT pig_batches_pig_count_nonnegative_ck CHECK (pig_count >= 0);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'pig_batches_weight_nonnegative_ck' AND conrelid = 'prepapig_etl.pig_batches'::regclass) THEN
        ALTER TABLE prepapig_etl.pig_batches ADD CONSTRAINT pig_batches_weight_nonnegative_ck CHECK ((start_weight IS NULL OR start_weight >= 0) AND (current_weight IS NULL OR current_weight >= 0));
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'feed_records_quantity_nonnegative_ck' AND conrelid = 'prepapig_etl.feed_records'::regclass) THEN
        ALTER TABLE prepapig_etl.feed_records ADD CONSTRAINT feed_records_quantity_nonnegative_ck CHECK (quantity_kg >= 0);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'expenses_amount_nonnegative_ck' AND conrelid = 'prepapig_etl.expenses'::regclass) THEN
        ALTER TABLE prepapig_etl.expenses ADD CONSTRAINT expenses_amount_nonnegative_ck CHECK (amount >= 0);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'feed_summary_total_nonnegative_ck' AND conrelid = 'prepapig_etl.feed_summary'::regclass) THEN
        ALTER TABLE prepapig_etl.feed_summary ADD CONSTRAINT feed_summary_total_nonnegative_ck CHECK (total_feed_kg >= 0);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'expense_summary_total_nonnegative_ck' AND conrelid = 'prepapig_etl.expense_summary'::regclass) THEN
        ALTER TABLE prepapig_etl.expense_summary ADD CONSTRAINT expense_summary_total_nonnegative_ck CHECK (total_expense >= 0);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'farm_expense_summary_total_nonnegative_ck' AND conrelid = 'prepapig_etl.farm_expense_summary'::regclass) THEN
        ALTER TABLE prepapig_etl.farm_expense_summary ADD CONSTRAINT farm_expense_summary_total_nonnegative_ck CHECK (total_expense >= 0);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'load_runs_duration_nonnegative_ck' AND conrelid = 'prepapig_etl.load_runs'::regclass) THEN
        ALTER TABLE prepapig_etl.load_runs ADD CONSTRAINT load_runs_duration_nonnegative_ck CHECK (duration_seconds IS NULL OR duration_seconds >= 0);
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS market_price_reports_run_idx
    ON prepapig_etl.market_price_reports (pipeline_run_id);
CREATE INDEX IF NOT EXISTS batch_revenue_summary_run_idx
    ON prepapig_etl.batch_revenue_summary (pipeline_run_id);

CREATE OR REPLACE VIEW prepapig_etl.approved_batch_revenue_summary AS
SELECT revenue.*
FROM prepapig_etl.batch_revenue_summary AS revenue
JOIN prepapig_etl.estimated_profit AS profit
  ON profit.pipeline_run_id = revenue.pipeline_run_id
 AND profit.approval_status = 'APPROVED'
JOIN LATERAL (
    SELECT runs.publication_status, runs.post_load_result
    FROM prepapig_etl.load_runs AS runs
    WHERE runs.pipeline_run_id = revenue.pipeline_run_id
      AND runs.status = 'SUCCESS'
    ORDER BY runs.ended_at DESC NULLS LAST, runs.started_at DESC, runs.load_run_id DESC
    LIMIT 1
) AS latest_success ON TRUE
WHERE latest_success.publication_status = 'APPROVED'
  AND latest_success.post_load_result = 'PASS';

CREATE OR REPLACE VIEW prepapig_etl.approved_estimated_profit AS
SELECT profit.*
FROM prepapig_etl.estimated_profit AS profit
JOIN LATERAL (
    SELECT runs.publication_status, runs.post_load_result
    FROM prepapig_etl.load_runs AS runs
    WHERE runs.pipeline_run_id = profit.pipeline_run_id
      AND runs.status = 'SUCCESS'
    ORDER BY runs.ended_at DESC NULLS LAST, runs.started_at DESC, runs.load_run_id DESC
    LIMIT 1
) AS latest_success ON TRUE
WHERE profit.approval_status = 'APPROVED'
  AND latest_success.publication_status = 'APPROVED'
  AND latest_success.post_load_result = 'PASS';
