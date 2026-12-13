# Stage 3: Data Load Documentation

## Objective

Load validated, approved transformed PrepAPig data into the Pipeline Supabase PostgreSQL reporting destination (`prepapig_etl`) with completeness, accuracy, traceability and availability for reporting and analysis. Loading uses HTTPS REST RPC, not a direct PostgreSQL driver connection. It is batch-only; streaming, micro-batch and real-time loading are excluded.

**Document status:** Based on `Data-Pipeline (7).zip`, migrations 001–005, the reported December 12 load and dashboard evidence, and the reported passing SQA suites. Live database rollback, fresh installation and rerun behavior have not been independently verified.

## 1. Load Source and Target Specification

### 1.1 Load input

The loader consumes `pipeline/data/transformed/<pipeline_run_id>/` (or the configured data root). It does not extract new data or repeat transformation. All ten CSVs and both control files are required; a permitted empty dataset still requires its file and headers.

| Input | Target / purpose |
|---|---|
| `pig_batches_transformed.csv` | `pig_batches` — parent batches |
| `feed_records_transformed.csv` | `feed_records` — feed events |
| `vaccination_records_transformed.csv` | `vaccination_records` — vaccination events |
| `expenses_transformed.csv` | `expenses` — assigned and unassigned expenses |
| `market_price_reports_transformed.csv` | `market_price_reports` — price evidence |
| `feed_summary.csv` | `feed_summary` — feed totals by batch |
| `expense_summary.csv` | `expense_summary` — assigned expense totals |
| `farm_expense_summary.csv` | `farm_expense_summary` — unassigned expense totals and counts by type |
| `batch_revenue_summary.csv` | `batch_revenue_summary` — estimated standing value by batch |
| `estimated_profit.csv` | `estimated_profit` — farm-level financial estimates |
| `transformation_metadata.json` | Approved handover, lineage, counts and window |
| `transformation_log.csv` | Matching transformation run record |

`pipeline_run_id` identifies the ETL batch and snapshot scope; `transformation_run_id` identifies the transformation. The detail `batch_id` identifies a pig batch, not an independent ETL batch ID. Reporting windows are preserved from the handover and applicable summaries; do not claim additional window validation without verifying the contract. Quality reports and quarantine files are not destination data tables.

#### Actual batch and handover example

The following identifiers and extraction window are taken from the archived `transformation_metadata.json` for this run. Loading results are from the reported successful execution in Section 6.2.

| Field | Actual value |
|---|---|
| ETL batch ID / pipeline run ID | `PREPAPIG_20261211_111437_a19092f4` |
| Transformation run ID | `TRN_20261211_111440_fa4f58fe` |
| Load attempt ID | `LOAD_20261212_134934_c00be5fd` |
| Batch window start | `NULL` (no lower bound recorded) |
| Batch window end | `2026-12-11T11:14:37Z` (19:14:37 Philippine time) |
| Transformation status | `PASS` |
| Handover decision | `APPROVED` |
| Records received / inserted | 266 / 266 |
| Records updated / rejected | 0 / 0 |
| Load status | `SUCCESS` |

The null window start is the actual metadata value, not a missing documentation entry. It must not be replaced with an invented date. This extraction window is distinct from the financial reporting period, whose start and end remain unverified. Pig batch UUIDs are separate from the ETL batch identifier.

### 1.2 Target system

| Item | Specification |
|---|---|
| Destination | Pipeline Supabase project, configured independently of extraction |
| DBMS | PostgreSQL |
| Schema | `prepapig_etl` |
| Connection | HTTPS REST RPC; backend-only secret or legacy service-role key |
| Scope | Ten data tables and `load_runs` audit ledger |

### 1.3 Load method and schedule

The entry point is `python -m pipeline.load`, backed by `pipeline/loading/`. Python validates and serializes the bundle, calls read-only preflight, then submits one atomic `pipeline_load_bundle` RPC. The Node.js scheduler runs daily according to `PREPAPIG_DAILY_TIME` and `PREPAPIG_TIMEZONE`; actual schedule values must be verified. It stops on a failed stage. The scheduler uses transformation `--no-load` when it owns the separate load stage. Direct transformation orchestration otherwise loads approved bundles by default. Scheduler `noOverlap` applies within one scheduler process; database advisory locks protect cooperating same-run writers.

### 1.4 Scope, order and volume

Insert parent batches and market-price evidence before dependent details and financial estimates; insert summaries after their contributing details. Delete only obsolete same-run rows in reverse dependency order; update matching identities and insert new identities in dependency order. The exact insertion order is: `pig_batches`, `market_price_reports`, `feed_records`, `vaccination_records`, `expenses`, `feed_summary`, `expense_summary`, `farm_expense_summary`, `batch_revenue_summary`, `estimated_profit`. The reported run contained 266 records; this is an example, not a fixed batch size. The reported operator-configured duration limit was 300 seconds; confirm the current configuration before execution. All ten datasets participate in one transaction. Expected counts come from the approved handover and CSVs, not fixed sample volumes. The maximum duration is configured through operational policy. A zero-row general farm expense summary is valid when no unassigned expenses exist.

### 1.5 Limitations and access

The destination must have compatible migrations and authorized RPC execution. The service-role credential is elevated and must remain backend-only. Do not grant public access or relax RLS. Storage inputs are operator-supplied, not live capacity measurements. Retention and backup policies require approval. See Appendix A for setup.

## 2. Target Tables and Column Specification

### 2.1 Table classification, purpose and keys

| Table | Type | Purpose / reason for inclusion | Key | Foreign key |
|---|---|---|---|---|
| `pig_batches` | Dimension-like parent | Batch attributes and parent relationships | `(pipeline_run_id, id)` | None |
| `feed_records` | Fact/detail | Feed consumption events | `(pipeline_run_id, id)` | `(pipeline_run_id, batch_id)` → `pig_batches` |
| `vaccination_records` | Fact/detail | Vaccination events and due dates | `(pipeline_run_id, id)` | Same-run pig batch |
| `expenses` | Fact/detail | Batch and farm expenses | `(pipeline_run_id, id)` | Same-run pig batch when non-null |
| `feed_summary` | Aggregate | Feed totals per batch/run | UNIQUE `(pipeline_run_id, batch_id, window_start, window_end)`; no PK | Same-run pig batch |
| `expense_summary` | Aggregate | Batch expense totals per run | UNIQUE `(pipeline_run_id, batch_id, window_start, window_end)`; no PK | Same-run pig batch |
| `farm_expense_summary` | Aggregate | Farm expense totals and counts per category/run | UNIQUE `(pipeline_run_id, expense_type, window_start, window_end)`; no PK | None |
| `market_price_reports` | Fact/detail | Market price evidence | `(pipeline_run_id, id)` | None |
| `batch_revenue_summary` | Financial estimate | Revenue range per active batch | `(pipeline_run_id, batch_id)` | Same-run batch and nullable market report reference |
| `estimated_profit` | Financial estimate | Farm-level profit range | `pipeline_run_id` | Nullable same-run market report reference |
| `load_runs` | Audit/control | Trace load attempts and failures | `load_run_id` | None; failed attempts may use unknown identifiers |

### 2.2 Column contract

All ten data tables receive `pipeline_run_id` (TEXT), `transformation_run_id` (TEXT) and `source_record` (JSONB). The four operational detail tables also receive `id` (UUID) and `created_at` (TIMESTAMPTZ). The loader preserves the original CSV row as JSONB, converts UUIDs, dates, times, timestamps and decimals, and supplies run identifiers explicitly.

| Table | Baseline migration columns (NOT NULL unless marked nullable) |
|---|---|
| `pig_batches` | `pipeline_run_id TEXT NOT NULL`; `transformation_run_id TEXT NOT NULL`; `id UUID NOT NULL`; `batch_code TEXT NOT NULL`; `pig_count INTEGER NOT NULL`; `breed TEXT` (nullable); `start_weight NUMERIC(12, 2)` (nullable); `current_weight NUMERIC(12, 2)` (nullable); `date_acquired DATE` (nullable); `status TEXT` (nullable); `created_at TIMESTAMPTZ NOT NULL`; `weight_change NUMERIC(12, 2)` (nullable); `source_record JSONB NOT NULL` |
| `feed_records` | `pipeline_run_id TEXT NOT NULL`; `transformation_run_id TEXT NOT NULL`; `id UUID NOT NULL`; `batch_id UUID NOT NULL`; `feed_type TEXT NOT NULL`; `quantity_kg NUMERIC(12, 2) NOT NULL`; `feeding_date DATE NOT NULL`; `feeding_time TIME` (nullable); `notes TEXT` (nullable); `created_at TIMESTAMPTZ NOT NULL`; `source_record JSONB NOT NULL` |
| `vaccination_records` | `pipeline_run_id TEXT NOT NULL`; `transformation_run_id TEXT NOT NULL`; `id UUID NOT NULL`; `batch_id UUID NOT NULL`; `vaccine_name TEXT NOT NULL`; `vaccination_date DATE NOT NULL`; `next_due_date DATE` (nullable); `administered_by TEXT` (nullable); `dosage TEXT` (nullable); `notes TEXT` (nullable); `status TEXT` (nullable); `created_at TIMESTAMPTZ NOT NULL`; `source_record JSONB NOT NULL` |
| `expenses` | `pipeline_run_id TEXT NOT NULL`; `transformation_run_id TEXT NOT NULL`; `id UUID NOT NULL`; `batch_id UUID` (nullable); `expense_type TEXT NOT NULL`; `amount NUMERIC(12, 2) NOT NULL`; `expense_date DATE NOT NULL`; `description TEXT` (nullable); `created_at TIMESTAMPTZ NOT NULL`; `source_record JSONB NOT NULL` |
| `feed_summary` | `pipeline_run_id TEXT NOT NULL`; `transformation_run_id TEXT NOT NULL`; `batch_id UUID NOT NULL`; `total_feed_kg NUMERIC(14, 2) NOT NULL`; `window_start TEXT NOT NULL DEFAULT ''`; `window_end TEXT NOT NULL DEFAULT ''`; `source_record JSONB NOT NULL` |
| `expense_summary` | `pipeline_run_id TEXT NOT NULL`; `transformation_run_id TEXT NOT NULL`; `batch_id UUID NOT NULL`; `total_expense NUMERIC(14, 2) NOT NULL`; `window_start TEXT NOT NULL DEFAULT ''`; `window_end TEXT NOT NULL DEFAULT ''`; `source_record JSONB NOT NULL` |
| `farm_expense_summary` | `pipeline_run_id TEXT NOT NULL`; `transformation_run_id TEXT NOT NULL`; `expense_type TEXT NOT NULL`; `record_count INTEGER NOT NULL`; `total_expense NUMERIC(14, 2) NOT NULL`; `window_start TEXT NOT NULL DEFAULT ''`; `window_end TEXT NOT NULL DEFAULT ''`; `source_record JSONB NOT NULL` |

Detail UUIDs and timezone-aware `created_at` timestamps are required by the loader. All expected detail CSV headers must exist even when a value is optional. Decimal parsing requires finite values with no more than two decimal places. It does not independently enforce every business range or nonnegative rule.

### 2.2a Exact market-price, financial and audit columns

The following definitions are taken from migrations 001 and 002. Columns without NOT NULL are nullable; defaults are shown explicitly.

#### `market_price_reports`

| Column | SQL definition |
|---|---|
| `pipeline_run_id` | `TEXT NOT NULL` |
| `transformation_run_id` | `TEXT NOT NULL` |
| `id` | `UUID NOT NULL` |
| `location` | `TEXT NOT NULL` |
| `price_min` | `NUMERIC(12, 2)` |
| `price_max` | `NUMERIC(12, 2)` |
| `price_unit` | `TEXT NOT NULL` |
| `reported_date` | `DATE` |
| `reported_location` | `TEXT` |
| `summary` | `TEXT NOT NULL` |
| `confidence` | `TEXT` |
| `sources` | `TEXT` |
| `checked_at` | `TIMESTAMPTZ` |
| `expires_at` | `TIMESTAMPTZ` |
| `status` | `TEXT NOT NULL` |
| `error_message` | `TEXT` |
| `created_at` | `TIMESTAMPTZ NOT NULL` |
| `price_classification` | `TEXT` |
| `classification_evidence` | `TEXT` |
| `classification_source` | `TEXT` |
| `price_eligibility_reason` | `TEXT` |
| `price_eligible` | `BOOLEAN` |
| `price_cache_status` | `TEXT` |
| `price_age_days` | `INTEGER` |
| `farm_location_match_status` | `TEXT` |
| `price_selected_for_estimate` | `BOOLEAN` |
| `price_selection_reason` | `TEXT` |
| `source_record` | `JSONB NOT NULL` |

#### `batch_revenue_summary`

| Column | SQL definition |
|---|---|
| `pipeline_run_id` | `TEXT NOT NULL` |
| `transformation_run_id` | `TEXT NOT NULL` |
| `batch_id` | `UUID NOT NULL` |
| `batch_code` | `TEXT NOT NULL` |
| `batch_status` | `TEXT NOT NULL` |
| `active_pig_count` | `INTEGER NOT NULL` |
| `recorded_current_weight_kg` | `NUMERIC(14, 2)` |
| `weight_basis` | `TEXT NOT NULL` |
| `total_batch_weight_kg` | `NUMERIC(14, 2)` |
| `market_price_report_id` | `UUID` |
| `market_price_report_date` | `DATE` |
| `market_price_location` | `TEXT` |
| `market_price_unit` | `TEXT` |
| `market_price_min_per_kg` | `NUMERIC(12, 2)` |
| `market_price_max_per_kg` | `NUMERIC(12, 2)` |
| `market_price_sources` | `TEXT` |
| `market_price_classification` | `TEXT` |
| `market_price_status` | `TEXT` |
| `market_price_summary` | `TEXT` |
| `estimated_revenue_min` | `NUMERIC(16, 2)` |
| `estimated_revenue_max` | `NUMERIC(16, 2)` |
| `market_price_confidence` | `TEXT` |
| `estimate_status` | `TEXT NOT NULL` |
| `quality_indicators` | `TEXT` |
| `farm_location` | `TEXT` |
| `farm_location_source` | `TEXT` |
| `location_match_status` | `TEXT` |
| `market_price_cache_status` | `TEXT` |
| `market_price_age_days` | `INTEGER` |
| `window_start` | `TIMESTAMPTZ` |
| `window_end` | `TIMESTAMPTZ` |
| `source_record` | `JSONB NOT NULL` |

#### `estimated_profit`

| Column | SQL definition |
|---|---|
| `pipeline_run_id` | `TEXT NOT NULL` |
| `transformation_run_id` | `TEXT NOT NULL` |
| `window_start` | `TIMESTAMPTZ` |
| `window_end` | `TIMESTAMPTZ` |
| `currency` | `TEXT NOT NULL` |
| `currency_evidence` | `TEXT NOT NULL` |
| `farm_location` | `TEXT NOT NULL` |
| `farm_location_source` | `TEXT NOT NULL` |
| `location_match_status` | `TEXT` |
| `market_price_cache_status` | `TEXT` |
| `market_price_age_days` | `INTEGER` |
| `expense_observed_start_date` | `DATE` |
| `expense_observed_end_date` | `DATE` |
| `active_batch_count` | `INTEGER NOT NULL` |
| `eligible_batch_count` | `INTEGER NOT NULL` |
| `ineligible_batch_count` | `INTEGER NOT NULL` |
| `total_estimated_revenue_min` | `NUMERIC(16, 2)` |
| `total_estimated_revenue_max` | `NUMERIC(16, 2)` |
| `total_recorded_expenses` | `NUMERIC(16, 2) NOT NULL` |
| `expense_record_count` | `INTEGER NOT NULL` |
| `expense_scope` | `TEXT NOT NULL` |
| `expense_coverage_status` | `TEXT NOT NULL` |
| `estimated_profit_min` | `NUMERIC(16, 2)` |
| `estimated_profit_max` | `NUMERIC(16, 2)` |
| `profit_margin_min_percent` | `NUMERIC(12, 2)` |
| `profit_margin_max_percent` | `NUMERIC(12, 2)` |
| `market_price_report_id` | `UUID` |
| `market_price_report_date` | `DATE` |
| `market_price_location` | `TEXT` |
| `market_price_unit` | `TEXT` |
| `market_price_confidence` | `TEXT` |
| `market_price_classification` | `TEXT` |
| `market_price_status` | `TEXT` |
| `market_price_min_per_kg` | `NUMERIC(12, 2)` |
| `market_price_max_per_kg` | `NUMERIC(12, 2)` |
| `market_price_sources` | `TEXT` |
| `market_price_summary` | `TEXT` |
| `reporting_period_start` | `DATE` |
| `reporting_period_end` | `DATE` |
| `financial_context_provenance` | `TEXT` |
| `financial_context_validation_status` | `TEXT NOT NULL` |
| `estimation_status` | `TEXT NOT NULL` |
| `approval_status` | `TEXT NOT NULL` |
| `quality_indicators` | `TEXT NOT NULL` |
| `source_record` | `JSONB NOT NULL` |

#### `load_runs`

| Column | SQL definition |
|---|---|
| `load_run_id` | `TEXT NOT NULL` |
| `pipeline_run_id` | `TEXT NOT NULL` |
| `transformation_run_id` | `TEXT NOT NULL` |
| `status` | `TEXT NOT NULL CHECK (status IN ('SUCCESS', 'FAILED'))` |
| `started_at` | `TIMESTAMPTZ NOT NULL` |
| `ended_at` | `TIMESTAMPTZ` |
| `row_counts` | `JSONB NOT NULL DEFAULT '{}'::jsonb` |
| `error_message` | `TEXT NOT NULL DEFAULT ''` |
| `window_start` | `TIMESTAMPTZ` |
| `window_end` | `TIMESTAMPTZ` |
| `load_type` | `TEXT NOT NULL DEFAULT 'RUN_SCOPED_REPLACEMENT'` |
| `financial_approval_status` | `TEXT NOT NULL DEFAULT 'UNKNOWN'` |
| `publication_status` | `TEXT NOT NULL DEFAULT 'HOLD'` |
| `batch_ids` | `JSONB NOT NULL DEFAULT '[]'::jsonb` |
| `records_received` | `JSONB NOT NULL DEFAULT '{}'::jsonb` |
| `records_inserted` | `JSONB NOT NULL DEFAULT '{}'::jsonb` |
| `records_updated` | `JSONB NOT NULL DEFAULT '{}'::jsonb` |
| `record_classification` | `JSONB NOT NULL DEFAULT '{}'::jsonb` |
| `records_rejected` | `JSONB NOT NULL DEFAULT '{}'::jsonb` |
| `pre_load_result` | `TEXT NOT NULL DEFAULT 'NOT_RUN'` |
| `post_load_result` | `TEXT NOT NULL DEFAULT 'NOT_RUN'` |
| `error_code` | `TEXT` |
| `duration_seconds` | `NUMERIC(12, 3)` |
| `load_code_version` | `TEXT NOT NULL DEFAULT 'unknown'` |
| `operational_policy_status` | `TEXT NOT NULL DEFAULT 'NOT_CONFIGURED'` |

### 2.3 Constraints, defaults and indexes

The keys and relationships in Section 2.1 apply to all tables. Migration 002 additionally enforces nonnegative pig counts and weights, feed quantities, expense amounts, summary totals, and audit duration; market price and batch revenue bounds must be nonnegative and ordered when present. Batch revenue active pig counts and estimated profit batch/expense counts must be nonnegative. Financial approval is APPROVED or NOT_APPROVED (audit also allows UNKNOWN); publication is APPROVED or HOLD; audit pre/post validation is PASS, FAIL or NOT_RUN. Audit execution status is SUCCESS or FAILED. Summary window defaults and audit defaults are specified above. No SCD Type 2 columns or partitions are defined.

Explicit indexes: `pig_batches_run_idx`, `feed_records_run_batch_idx`, `vaccination_records_run_batch_idx`, `expenses_run_batch_idx`, `load_runs_pipeline_run_idx`, `market_price_reports_run_idx`, `batch_revenue_summary_run_idx`. Primary and unique keys also create indexes. All snapshot write operations match `pipeline_run_id`; individual identities use the keys in Section 2.1. Different runs can contain the same source UUID; reports must not sum overlapping runs indiscriminately.

## 3. Load Strategy and Rules

### 3.1 Write logic

All ten data tables use `RUN_SCOPED_CLASSIFIED_SNAPSHOT_UPSERT`. Under the run-scoped advisory lock, classify incoming identities as existing or new using the target keys in Section 2.1. Delete only obsolete rows absent from the incoming snapshot, update matching existing identities, and insert only new identities. Other runs remain unchanged. This is not a global source-ID upsert, SCD Type 1, or a full database refresh. `load_runs` records attempts separately. The historical SQL column default for `load_type` remains `RUN_SCOPED_REPLACEMENT`; migration 005 explicitly writes the current strategy.

### 3.2 Changing, deleted and late-arriving data

A corrected approved snapshot can remove rows absent from that run's new bundle. No global source deletion propagation is implied. Late-arriving data must enter through an approved transformation handover. Invalid bundles are rejected as a whole; loading does not invent missing values or re-transform records.

### 3.3 Dependencies

Same-run batch references must resolve to incoming parents. NULL expense batch references are allowed. Financial market-report references follow the applicable nullable foreign-key contract. Parent records precede dependent rows; deletion uses reverse dependency order.

### 3.4 Transaction and rollback

The database-side RPC takes a transaction-scoped advisory lock and performs classification, selective deletion, updates, insertion and persisted-row reconciliation atomically. An insertion, readback or duration failure rolls back the snapshot write subtransaction. A failure audit may then be recorded separately from the rolled-back data changes. Previously committed data is preserved on rollback. A network timeout after submission does not prove rollback.

### 3.5 Rerun and idempotency

A new load attempt for the same snapshot classifies matching identities as existing and updates them without inserting duplicates. A replay of an already recorded load attempt returns its receipt rather than repeating the write. Retry only explicitly retryable, known rolled-back failures according to configured limits. CLI defaults are three total attempts and 300 seconds between retries; the reported successful run explicitly used one attempt and zero wait. For ambiguous outcomes query `pipeline_load_status` using the unique load attempt ID before any replay. Do not blindly retry a potentially committed write.

## 4. Pre-Load Validation Checks

| Check Name | Target | Purpose | Validation Criteria | Severity |
|---|---|---|---|---|
| API authentication and RPC permissions | Supabase | Prevent invalid or incomplete loading: api authentication and rpc permissions | Authorized read-only preflight succeeds | Critical |
| Schema compatibility | Ten tables and ledger | Prevent invalid or incomplete loading: schema compatibility | Required schema contract, types and applicable constraints/permissions match | Critical |
| Approved handover | Metadata and log | Prevent invalid or incomplete loading: approved handover | PASS / APPROVED, matching identifiers, zero quarantined rows | Critical |
| File completeness | Ten CSVs and two control files | Prevent invalid or incomplete loading: file completeness | Readable files and required headers | Critical |
| Record counts | CSVs and metadata | Prevent invalid or incomplete loading: record counts | Counts match supplied required handover counts | Critical |
| Identity and types | Detail and summary rows | Prevent invalid or incomplete loading: identity and types | Valid UUIDs, dates, numeric values, required fields and unique keys | Critical |
| Parent references | Child and financial rows | Prevent invalid or incomplete loading: parent references | Same-run references resolve; allowed NULLs preserved | Critical |
| Summary reconciliation | Feed and expense details/summaries | Prevent invalid or incomplete loading: summary reconciliation | Totals and unassigned expense counts match | Critical |
| Financial lineage and arithmetic | Market and financial outputs | Prevent invalid or incomplete loading: financial lineage and arithmetic | Required references, values and approval policy satisfy current contract | Critical |
| Operational policy | Configured capacity and duration | Prevent invalid or incomplete loading: operational policy | Required values supplied and capacity covers estimated requirement plus reserve | Critical |
| Duplicate batch / rerun | Run ledger and run-scoped target rows | Prevent duplicate totals | Same-run classification is performed before writes within the locked transaction; existing identities are excluded from insertion and only obsolete rows are deleted. A prior SUCCESS does not prohibit an authorized rerun. | Critical |
| Concurrent load | RPC lock | Prevent invalid or incomplete loading: concurrent load | Same-run writes serialized | Critical |

Integer schema metadata must recognize PostgreSQL `integer` precision 32 and scale 0. A failed critical check prevents data insertion. Financial evidence warnings may permit storage but require publication HOLD under existing policy. Do not treat provisional financial values as approved.


## 5. Post-Load Validation and Reconciliation

The RPC checks persisted rows against the submitted bundle before successful completion. The following are acceptance criteria; exact implemented checks must be confirmed against the current contract and RPC.

| Check Name | Target | Purpose | Validation Criteria | Severity |
|---|---|---|---|---|
| All ten datasets reconciliation | All ten datasets | Confirm persisted All ten datasets integrity | Counts and persisted typed values match the approved bundle | Critical |
| Detail and summary keys reconciliation | Detail and summary keys | Confirm persisted Detail and summary keys integrity | No duplicate run-scoped keys | Critical |
| Child records reconciliation | Child records | Confirm persisted Child records integrity | Same-run referential integrity and required fields preserved | Critical |
| feed_summary reconciliation | `feed_summary` | Confirm persisted feed_summary integrity | Feed quantities reconcile with detail by batch | Critical |
| expense_summary reconciliation | `expense_summary` | Confirm persisted expense_summary integrity | Assigned expenses reconcile by batch | Critical |
| farm_expense_summary reconciliation | `farm_expense_summary` | Confirm persisted farm_expense_summary integrity | NULL-batch expense amounts and counts reconcile by type | Critical |
| market_price_reports reconciliation | `market_price_reports` | Confirm persisted market_price_reports integrity | Price evidence, provenance, dates and statuses preserved | Critical |
| batch_revenue_summary reconciliation | `batch_revenue_summary` | Confirm persisted batch_revenue_summary integrity | Eligible standing-value estimates and references preserved | Critical |
| estimated_profit reconciliation | `estimated_profit` | Confirm persisted estimated_profit integrity | Revenue bounds, recorded expenses, profit, margins and approval preserved | Critical |
| Identity classification reconciliation | All ten datasets | Verify write classification | New and existing identity arrays partition incoming identities; inserted and updated counts match their respective arrays | Critical |
| Audit reconciliation | Audit | Confirm persisted Audit integrity | Outcome known; no unresolved critical error | Critical |

Records received = records loaded + records rejected; records loaded = records inserted + records updated. For a successful classified snapshot load, received = inserted + updated + rejected, with rejected zero. Inserted equals the number of new identities and updated equals the number of existing identities for each dataset. The receipt must contain both identity arrays for all ten datasets, including empty datasets. Obsolete-row deletions are not incoming records and are not counted as inserts or updates. A rolled-back attempt must not count previous committed rows as its own inserts. Transformation-rejected rows were never received by loading. Financial totals are verified, not recalculated as new business transformations. Total farm expenses include both assigned and unassigned expenses; the general farm expense summary alone is not the farm total.


## 6. Load Metadata and Log Specification

### 6.1 Metadata fields

| Field | Purpose | Example value or format |
|---|---|---|
| `load_run_id` | Unique attempt | `LOAD_20261212_134934_c00be5fd` |
| `pipeline_run_id` | ETL batch and snapshot scope | `PREPAPIG_20261211_111437_a19092f4` |
| `transformation_run_id` | Linked transformation | `TRN_20261211_111440_fa4f58fe` |
| `batch_ids` | Pig batch identifiers, not ETL run ID | JSON array of UUID strings |
| `window_start`, `window_end` | Handover window | ISO 8601 timestamp or NULL |
| Target table name | Key in per-table count maps, not a separate ledger column | `expenses` |
| `started_at`, `ended_at` | Attempt timing | ISO 8601 timestamps |
| `duration_seconds` | Reported transaction duration | `0.131` |
| `status`, `load_status` | Execution outcome; load_status is receipt alias | `SUCCESS` |
| `load_type` | Write strategy | `RUN_SCOPED_CLASSIFIED_SNAPSHOT_UPSERT` (current; historical example below predates migration 005) |
| `row_counts`, `records_received` | Per-table input counts | `{"expenses":50}` |
| `records_inserted` | Committed inserted rows | `{"expenses":50}` |
| `records_updated` | Updated rows | `{"expenses":0}` |
| `record_classification` | Per-dataset existing/new identity arrays | JSON object covering all ten datasets on success |
| `records_rejected` | Received but not written | `{"expenses":0}` |
| `pre_load_result`, `post_load_result` | Validation outcomes | `PASS` |
| `financial_approval_status` | Financial approval | `NOT_APPROVED` |
| `publication_status` | Publication gate | `HOLD` |
| `operational_policy_status` | Policy readiness | `CONFIGURED` |
| `error_code`, `error_message` | Sanitized error details | NULL, empty string on success |
| `retryable` | Receipt retry classification | `false` |
| `load_code_version` | Configured version | `unknown` if not configured |
| `bundle_dir` | Local audit input lineage when present | Run folder path |

Local audit JSON defaults to `data/logs/load/audit/` (override `PIPELINE_LOAD_LOG_DIR`). Remote ledger: `prepapig_etl.load_runs`. Local audit is attempted even when the API is unavailable. Scheduler audit is separate. Use identifiers and windows for lineage, timestamps and counts for monitoring, errors for troubleshooting, and the attempt ID for recovery and audit. Never record secrets.

### 6.2 Reported execution evidence

The user reported API preflight PASS and load `LOAD_20261212_134934_c00be5fd` for pipeline run `PREPAPIG_20261211_111437_a19092f4` on December 12, 2026. The receipt reported SUCCESS, pre/post-load PASS, financial NOT_APPROVED and publication HOLD. Received and inserted counts matched for all ten datasets: pig batches 5, feed records 149, vaccination records 45, expenses 50, market reports 1, feed summaries 5, expense summaries 5, general farm expense summaries 0, batch revenue summaries 5, estimated profit 1 (266 total). This is historical user-reported evidence under the previous replacement strategy, not a fresh independent database reconciliation. A later full run `PREPAPIG_20261212_223917_26d25b38` with transformation `TRN_20261212_223957_485a1bde` reported preflight PASS after migration 005, pre/post-load PASS and duration 0.207 seconds. Its dashboard displayed provisional profit PHP 247,850–253,250, estimated revenue PHP 336,600–342,000 and expenses PHP 88,750. The complete insertion receipt and actual rerun reconciliation remain to be verified.

## 7. Log Retention, Rejected Data, and Access

These are proposed manual policies requiring project-lead approval; automated retention is not verified.

| Record and location | Retention | Justification | Read / write / delete responsibility |
|---|---|---|---|
| Local load audit: `data/logs/load/audit/` or configured override | 90 days minimum | Troubleshooting and retry recovery | Authorized operator reads; loader writes; administrator deletes after approval |
| Remote `prepapig_etl.load_runs` | One year minimum | Lineage and audit | Authorized backend reads; RPC writes; database administrator controls deletion |
| Rejected bundle: original transformed run directory and associated audit | 90 days minimum and until resolved | Reproduce failure without re-extraction | Authorized developer reads; upstream stage writes; administrator deletes after approval |
| Backup/snapshot in approved restricted storage | Per approved backup policy | Major-load recovery | Database administrator manages access and lifecycle |

Archive expired operational logs with their run IDs if needed for audit. Never delete records before retention expires or while troubleshooting, auditing or recovery requires them. The administrator reviews and records deletion approval; no automatic deletion is claimed. Before major loads, arrange a supported backup or snapshot and verify recovery with the database administrator. Failed atomic writes normally require rollback, not restoration. The loader rejects bundles rather than guaranteeing separate per-row quarantine files.


## 8. Load Acceptance, Rollback, and Completion Rules

The following acceptance decisions are documentation-level classifications of the existing behavior, not additional database status values. Technical load acceptance and financial publication are independent.

| Validation condition | Acceptance criteria | Acceptance decision | Pipeline action | Decision type | Responsible role |
|---|---|---|---|---|---|
| Critical checks pass | Committed result confirmed and counts/values reconcile | APPROVED (technical load) | Record SUCCESS; retain receipt | Automatic | Loader/RPC |
| Financial evidence requires review | Financial NOT_APPROVED or publication HOLD | MANUAL REVIEW (financial publication) | Store permitted provisional results; withhold approved publication | Manual | Authorized farm/project reviewer |
| Critical pre-load failure | Any mandatory check fails | REJECTED | Record FAILED; stop before insertion; audit | Automatic | Loader |
| Transaction failure | Constraint, readback or duration failure | REJECTED (failed attempt) | Roll back snapshot writes; audit failure | Automatic | RPC |
| Retryable failure | Explicitly classified rolled back and retryable | REJECTED (attempt); retry pending | Retry within configured limit | Automatic | Loader |
| Ambiguous write outcome | Commit cannot be confirmed | MANUAL REVIEW | Query status; stop if unresolved | Manual | Developer/database administrator |

For the reported successful run, technical acceptance is APPROVED because pre-load and post-load validation passed and all 266 received records were inserted. Financial acceptance remains MANUAL REVIEW because financial approval is NOT_APPROVED and publication is HOLD. This does not change the stored execution status SUCCESS or imply verified profit.

Default retry policy: three total attempts, 300 seconds between attempts. The operator may configure these through CLI options. Never replay an ambiguous mutation blindly. The operator reviews terminal output and local audit and informs the project lead/database administrator of unresolved failures; no automated notification delivery is verified. For completion, report run IDs, status, per-table counts, validation, duration and publication state. The dashboard polls every 15 seconds while open and reads the latest successful run. The operator informs downstream users when data is available; polling is not a push notification. Financial approval remains distinct from loading success. Manual review is an operational decision, not a literal load status enum.

## 9. Common Load Problems and Mitigation

| Problem | Possible cause | Impact | Mitigation |
|---|---|---|---|
| API authentication failure | Wrong project/key or missing RPC grant | Preflight fails | Verify backend configuration and service-role execution rights |
| Schema mismatch | Missing migration or incompatible column metadata | Load blocked | Review migration history and run read-only preflight |
| Duplicate rows | Replayed or overlapping run | Inflated totals | Use locked run-scoped classified snapshot upsert and run-filtered reports |
| Foreign key violation | Missing same-run parent | Bundle rejected or rolled back | Correct upstream handover and validate references |
| Partial insertion | Constraint or reconciliation failure | Inconsistent data if not atomic | RPC rolls back snapshot write subtransaction |
| Capacity/duration failure | Insufficient configured capacity or slow transaction | Load rejected or rolled back | Verify actual capacity and approved limits |
| Lost API response | Network interruption after submission | Unknown commit outcome | Query attempt status before any retry |
| Dashboard unavailable | Local server stopped or API inaccessible | Reports unavailable | Restart local server and verify read-only RPC |
| Provisional financial estimate | Expired price or unverified expense coverage | Unreliable financial interpretation | Preserve HOLD and request review |

## Appendix A. Current Supabase REST/RPC Implementation and Deployment Guide

This section provides operational setup for the architecture described throughout this document.

### Architecture and target data

`python -m pipeline.load` reads and validates the approved run folder locally, performs the read-only `pipeline_load_preflight` RPC, then submits *one* `pipeline_load_bundle` request containing all ten datasets. The `SECURITY DEFINER` PostgreSQL function runs a single transaction, takes a transaction-scoped advisory lock for the `pipeline_run_id`, classifies incoming identities, deletes only obsolete same-run rows in reverse dependency order, updates existing identities and inserts new identities in parent-before-child order, checks counts and persisted row values, enforces the financial-publication gate and configured storage/duration limits, and returns a receipt. Any insert/readback/duration failure raises inside a subtransaction, rolling back the entire snapshot write; only then may the function record a failed remote audit row. The Python loader always attempts a local JSON audit, including when authentication or network access fails.

No direct table REST writes are used. The four operational outputs, market-price reports, three existing summaries, batch revenue, and estimated profit are submitted together: `pig_batches`, `feed_records`, `vaccination_records`, `expenses`, `market_price_reports`, `feed_summary`, `expense_summary`, `farm_expense_summary`, `batch_revenue_summary`, and `estimated_profit`. The target table/column definitions are described by the versioned baseline migrations; migration `003` adds RPC functions and grants only function execution to `service_role`. It does not create public write access or alter RLS policies.

### Environment and credentials

Copy `.env.example` to an ignored `.env` or inject variables through the host secret manager. The template contains placeholders only. Set:

```dotenv
PIPELINE_SUPABASE_URL=https://tmrsedhrwirmzqkfsjaj.supabase.co
PIPELINE_SUPABASE_SECRET_KEY=YOUR_SECRET_KEY
```

For a legacy project, `PIPELINE_SUPABASE_SERVICE_ROLE_KEY=YOUR_LEGACY_SERVICE_ROLE_KEY` is an alternative; use one key variable, not both. A publishable/anon key is not sufficient. Keep the secret/service-role key on the backend only; never place it in frontend code, a command-line argument, logs, or source control. Extraction remains independently configured and its existing credentials are not read or changed by this Loading client. `.env` is ignored by Git; `.env.example` is intentionally trackable.

To obtain the backend key, open the *Pipeline* project in the Supabase Dashboard and go to **Settings → API Keys**; create or copy a secret key for the Loading host. Supabase maps secret keys to the elevated `service_role`, which bypasses RLS, so keep it only in this backend and do not change or relax any RLS policy for this migration. If only the legacy JWT-based `service_role` key is available, use it in the legacy environment variable; Supabase is transitioning away from legacy `service_role` keys, so prefer the new secret-key format for new configuration. Do not copy any key into chat or this document.

Timeouts may be set with `PIPELINE_SUPABASE_CONNECT_TIMEOUT_SECONDS` (default 5) and `PIPELINE_SUPABASE_REQUEST_TIMEOUT_SECONDS` (default 60). The loader also requires operational safeguards by default: `PIPELINE_LOAD_STORAGE_RESERVE_BYTES`, `PIPELINE_LOAD_STORAGE_AVAILABLE_BYTES`, `PIPELINE_LOAD_ESTIMATED_REQUIRED_BYTES`, and `PIPELINE_LOAD_MAX_DURATION_SECONDS`. These capacity values are operator-supplied inputs, not values measured by Supabase REST. Confirm them from a trusted, current capacity source; do not guess. The database RPC rechecks their arithmetic and enforces maximum transaction duration. `PIPELINE_LOAD_REQUIRE_OPERATIONAL_POLICY=false` is a policy relaxation and should not be used to bypass required controls.

### Install the SQL migrations manually

Migrations 001–005 are present in the inspected archive; verify the actual migration history before applying anything. In the Pipeline Supabase Dashboard, open SQL Editor and inspect the existing `prepapig_etl` schema first. These files are local deliverables under `pipeline/migrations/`:

1. `001_pipeline_load.sql` — initial run-scoped tables and indexes.
2. `002_loading_full_scope.sql` — market-price and financial outputs plus loading-ledger columns/constraints.
3. `003_pipeline_load_rpc.sql` — preflight, atomic bundle load, load-status, and read-only dashboard summary RPC.
4. `004_loading_dashboard_performance.sql` — read-only paginated dashboard records.
5. `005_pipeline_load_classified_snapshot_upsert.sql` — audit classification column and classified snapshot write RPC.

The first two files are pre-existing schema baseline migrations, not just RPC installation. **Do not blindly apply them to a populated project:** compare the schema and migration history first, and have the project/database owner approve any missing schema changes. If the baseline is already present and compatible, install any missing reviewed RPC migrations `003`–`005` in order through SQL Editor. If the baseline is missing, resolve the schema plan with the owner before applying `001`/`002`; do not run production data-changing SQL without explicit authorization. Paste/run one migration at a time in order. Do not run migrations with the loader API key. The loader's `--migrate-only` option only prints the local migration files; it does not execute SQL.

### Read-only installation verification

After installation, use this read-only SQL in SQL Editor. It reports function security mode and confirms that `anon` and `authenticated` cannot execute these RPCs while `service_role` can:

```sql
SELECT p.proname,
       pg_get_function_identity_arguments(p.oid) AS arguments,
       p.prosecdef AS security_definer,
       has_function_privilege('anon', p.oid, 'EXECUTE') AS anon_can_execute,
       has_function_privilege('authenticated', p.oid, 'EXECUTE') AS authenticated_can_execute,
       has_function_privilege('service_role', p.oid, 'EXECUTE') AS service_role_can_execute
FROM pg_proc AS p
JOIN pg_namespace AS n ON n.oid = p.pronamespace
WHERE n.nspname = 'public'
  AND p.proname IN ('pipeline_load_preflight', 'pipeline_load_bundle',
                    'pipeline_load_status', 'pipeline_loading_dashboard', 'pipeline_loading_dashboard_page')
ORDER BY p.proname;
```

Expected after migrations 003–005: five functions, `security_definer = true`, `anon_can_execute = false`, `authenticated_can_execute = false`, and `service_role_can_execute = true`. Confirm the expected tables using this separate read-only query:

```sql
SELECT table_name
FROM information_schema.tables
WHERE table_schema = 'prepapig_etl' AND table_type = 'BASE TABLE'
ORDER BY table_name;
```

Then run the authenticated but read-only API/schema/permissions probe (after setting the environment variables):

```sh
python -m pipeline.load --check-api
```

Or run the opt-in read-only integration test only when you explicitly authorize the network request:

```sh
PIPELINE_SUPABASE_READONLY_INTEGRATION=I_UNDERSTAND_THIS_MAKES_READ_ONLY_NETWORK_REQUESTS python -m unittest tests.test_loading_supabase_integration -v
```

Neither command writes target records or applies a migration. A successful check verifies API authentication and installed RPC schema/permissions, not end-to-end data loading.

### Loading, retries, and audit

To run a controlled actual load after reviewing the target project, verifying migrations, setting the required policy values, and obtaining approval for writes:

```sh
python -m pipeline.load "PATH_TO_TRANSFORMED_DATASET" --max-attempts 1 --retry-interval-seconds 0
```

For scheduler operation, the transformation stage uses `--no-load` when the scheduler owns the separate Load stage, preventing duplicate invocation. The direct transformation orchestrator otherwise loads an approved bundle by default; `--no-load` remains its opt-out.

The read-only dashboard reads the latest successful run from `pipeline_loading_dashboard` through `/api/loading/data`. Start it with `python -m pipeline.loading.dashboard_server` and open `http://127.0.0.1:8765`. The inspected frontend displays feed and expense summaries, recent expenses, batch revenue, estimated profit and audit information. It does not directly display every detail table. The financial-first layout displays provisional profit, estimated revenue, total farm expenses, batch expenses, general farm expenses, margin and financial warnings. Total expenses include assigned and unassigned expense rows without double counting. The farm overview includes active batch and pig counts and market price evidence. Paginated browsing uses `/api/loading/table` and `pipeline_loading_dashboard_page` (migration 004). The archived summary RPC selects the latest successful run; a live full-snapshot fallback was previously reported but is not present in the archived migration 003, so incremental dashboard continuity is not guaranteed by a fresh installation. The Python server serves `loading-dashboard/dist`; credentials remain backend-only. Remote run status can be queried after an ambiguous outcome:

```sh
python -m pipeline.load --status LOAD_RUN_ID
```

A write timeout or dropped connection is treated as ambiguous: the client does **not** blindly replay the mutation. It checks the unique `load_run_id` once; if the outcome remains unknown, use the local audit file to recover that ID, query `--status`, and resolve with an operator before rerunning. Only failures explicitly classified as rolled-back/retryable may be retried. Local audit JSON defaults to `data/logs/load/audit/` and can be redirected with `PIPELINE_LOAD_LOG_DIR`; the file contains sanitized error messages and is attempted even when Supabase is unavailable.

### Read-only record verification

After an approved load, substitute the exact `pipeline_run_id` in the following SELECT-only query. It compares persisted row counts across all ten target tables:

```sql
SELECT 'pig_batches' AS table_name, count(*) AS row_count FROM prepapig_etl.pig_batches WHERE pipeline_run_id = 'YOUR_PIPELINE_RUN_ID'
UNION ALL SELECT 'feed_records', count(*) FROM prepapig_etl.feed_records WHERE pipeline_run_id = 'YOUR_PIPELINE_RUN_ID'
UNION ALL SELECT 'vaccination_records', count(*) FROM prepapig_etl.vaccination_records WHERE pipeline_run_id = 'YOUR_PIPELINE_RUN_ID'
UNION ALL SELECT 'expenses', count(*) FROM prepapig_etl.expenses WHERE pipeline_run_id = 'YOUR_PIPELINE_RUN_ID'
UNION ALL SELECT 'market_price_reports', count(*) FROM prepapig_etl.market_price_reports WHERE pipeline_run_id = 'YOUR_PIPELINE_RUN_ID'
UNION ALL SELECT 'feed_summary', count(*) FROM prepapig_etl.feed_summary WHERE pipeline_run_id = 'YOUR_PIPELINE_RUN_ID'
UNION ALL SELECT 'expense_summary', count(*) FROM prepapig_etl.expense_summary WHERE pipeline_run_id = 'YOUR_PIPELINE_RUN_ID'
UNION ALL SELECT 'farm_expense_summary', count(*) FROM prepapig_etl.farm_expense_summary WHERE pipeline_run_id = 'YOUR_PIPELINE_RUN_ID'
UNION ALL SELECT 'batch_revenue_summary', count(*) FROM prepapig_etl.batch_revenue_summary WHERE pipeline_run_id = 'YOUR_PIPELINE_RUN_ID'
UNION ALL SELECT 'estimated_profit', count(*) FROM prepapig_etl.estimated_profit WHERE pipeline_run_id = 'YOUR_PIPELINE_RUN_ID';
```

The ledger query is also read-only:

```sql
SELECT load_run_id, pipeline_run_id, transformation_run_id, status,
       started_at, ended_at, duration_seconds, records_received,
       records_inserted, records_updated, records_rejected, record_classification,
       pre_load_result, post_load_result,
       publication_status, error_code, error_message
FROM prepapig_etl.load_runs
WHERE pipeline_run_id = 'YOUR_PIPELINE_RUN_ID'
ORDER BY started_at DESC;
```

### Unit tests and limits

Mandatory unit tests must mock HTTP/RPC and must not connect to Supabase. Verify current test modules before running the commands below. Run the listed suites and the full suite with:

```sh
python -m unittest tests.test_loading -v
python -m unittest tests.test_extraction tests.test_transformation tests.test_loading -v
python -m unittest discover -s tests -t . -v
node --check scheduler.js
```

This documentation revision has not applied or executed SQL; static unit assertions are not a substitute for PostgreSQL parsing or a disposable test project. Unit tests cannot prove live credentials, deployed schema compatibility, RPC ownership/permissions, true transaction rollback, concurrency behavior, storage measurements, or a real ten-dataset load. After explicit authorization and installation, a controlled end-to-end test must use a designated test project/run ID, be reviewed for retained test rows, and be independently reconciled before reporting success. Do not point tests at production/shared data by default.

## Appendix B. Loading SQA Unit Test Traceability

The eight mandatory cases from `final_project_sqa (1).pdf` are listed below. All eight identifiers are represented in the reported successful Loading suite: 26/26 tests passed in 5.313 seconds. Extraction passed 12/12 and Transformation 16/16, for 54/54 across the three suites. These are reported unit-test results, not live database integration evidence.

| ID | Test case | Expected evidence |
|---|---|---|
| L-TC01 | Successful Data Preparation for Loading | Exact prepared records and mappings for valid input |
| L-TC02 | Existing Record Validation | Existing identities identified and excluded from insertion in the simulated target; matching identities are updated |
| L-TC03 | New Record Identification | Mixed mocked existing/new records; exact eligible new records |
| L-TC04 | Database Connection Error Handling | Mocked API/preflight failure; insertion RPC not called |
| L-TC05 | Data Integrity Validation | Invalid keys, required fields and references rejected according to contract |
| L-TC06 | Successful Loading Validation | Valid complete bundle passes validation independently of insertion |
| L-TC07 | Loading Failure Handling | Mocked RPC failure handled correctly; document database-side rollback responsibility rather than inventing a Python rollback method |
| L-TC08 | Successful Database Insertion | Mocked RPC called with exact expected payload; success receipt verified |

Use independent fixtures, explicit expected results, author/date/suite/description headers, boundary tests where applicable and one command for the full unit suite. Keep live integration tests separate and opt-in. Mocked tests cannot prove actual transaction rollback. L-TC02 verifies existing-record exclusion from insertion using a simulated target. L-TC07 verifies failed atomic receipts, error handling and reconciliation without blind replay; rollback is owned by the database RPC, not a Python connection method. Actual PostgreSQL rollback requires a separate integration test.
