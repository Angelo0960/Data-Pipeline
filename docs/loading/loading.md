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

Pre-load validation is performed before the Python loading module (`pipeline.load`) writes data to the PostgreSQL `prepapig_etl` schema. The checks confirm that the database is ready and that the incoming transformed files are complete, approved, and compatible with the target tables.

For each check, the table identifies the **Check Name**, **Target**, **Purpose**, **Validation Criteria**, and **Severity**. A **Critical** failure stops the load. A **Non-critical** warning is recorded and reviewed.

## 4. Pre-Load Validation Checks

Critical failures stop loading. The following table distinguishes actual input checks from required but pending target checks.

| Check name | Target | Purpose | Passing criterion | Severity / status |
|---|---|---|---|---|
| Connection and permissions | PostgreSQL | Confirm access | Connection succeeds; required grants from Section 1.5 verified | Critical; connection and schema/table privilege preflight implemented. Verify each required privilege independently: the comma-separated privilege test can succeed when only one listed privilege is held |
| Target schema match | Ten required tables and `load_runs` | Prevent incompatible writes | All required columns/types/constraints match approved DDL | Critical; schema, table and column presence checked for seven data tables plus audit; exact types, constraints and indexes not checked by preflight |
| Approved handover | Metadata and log | Prevent unapproved loads | PASS and APPROVED, zero quarantined rows, matching safe run IDs and folder name; exactly one log row | Critical; implemented |
| Input completeness | Ten CSVs and two control files | Prevent partial bundle | All required files readable and required headers present | Critical; seven CSVs and two control files checked; three additional CSV checks pending |
| Input counts | Metadata and CSVs | Detect missing rows | Every detail and summary count equals approved metadata | Critical; detail counts checked only when supplied; summary metadata comparison pending |
| Detail identifiers | Four detail CSVs | Prevent duplicate or malformed IDs | Nonblank valid UUIDs; zero duplicate trimmed IDs; unique nonblank trimmed batch codes | Critical; implemented (canonical UUID duplicate checking not explicit) |
| Parent references | Detail CSVs | Prevent orphan facts | Every required child batch reference matches incoming parent; NULL allowed only for expenses | Critical; implemented |
| Summary run identity | Three summary CSVs | Prevent mixed runs | Every summary pipeline ID equals bundle ID | Critical; implemented; full window validation pending |
| Summary arithmetic | Detail and summary CSVs | Confirm approved totals | Feed sums by batch, assigned expense sums by batch, NULL-batch expense sums and counts by type match | Critical; implemented before writes; duplicate summary keys can be masked by dictionary construction |
| Type compatibility | CSV values | Prevent malformed writes | UUID, finite two-decimal numeric, integer, ISO date/time and timezone-aware timestamp conversions succeed | Critical; partly during insertion transaction, not complete preflight |
| Duplicate/concurrent batch | Run ledger and lock | Prevent conflicting writes | No concurrent writer for same run; completed run eligible for explicit replacement | Critical; transaction-scoped same-run advisory lock implemented; scheduler noOverlap limited to one process |
| Financial input validation | Three additional CSVs and metadata | Verify financial lineage | Market IDs unique; counts match metadata; one revenue row per active batch and one profit row; matching run/window, valid nullable market references and preserved estimate/approval status | Critical; pending loader implementation |
| Financial arithmetic | Revenue, profit, expenses and market reports | Verify estimates | Eligible revenue equals recorded `current_weight` (already total batch weight; do not multiply by pig count again) × price bounds; profit equals eligible revenue totals minus all recorded expenses; margin matches profit/revenue when nonzero; verify currency, location, cache and financial approval | Critical; pending loader implementation |
| Storage availability | Destination and audit disk | Prevent disk exhaustion | Proposed: free capacity ≥ estimated data, index, WAL and audit growth plus approved safety reserve | Critical; no threshold, estimate or automated check implemented |

The loader rejects invalid bundles as a whole. Transformation quarantine must be resolved upstream. A pre-load failure does not authorize partial writes. Required pending checks must be implemented or performed and recorded by an authorized operator before claiming Lab 5 compliance.

## 5. Post-Load Validation and Reconciliation

The current loader validates input summary arithmetic and performs transactional writes. `_reconcile_loaded_rows()` reads all persisted columns for the selected run in each of the seven supported tables, compares typed row multisets including canonical JSON source records against the approved bundle, and raises `LoadError` on mismatch before commit. This verifies row counts and values, with database constraints enforcing keys and relationships. Separate SQL aggregate readback is not implemented; matching detail and summary rows together with pre-load arithmetic provides reconciliation. The following criteria cover all ten required tables; the three additional tables and full window validation remain pending.

| Check name | Target | Purpose | Passing criterion | Severity |
|---|---|---|---|---|
| Record reconciliation | Ten required tables (seven implemented) | Account for all received rows | Received = loaded + rejected per table; approved successful run has zero rejected | Critical |
| Target row count | Each data table | Detect missing/extra rows | Target count for run = approved CSV count | Critical |
| Key uniqueness | Detail and summary keys in Section 2 | Prevent duplicates | Duplicate groups = 0 | Critical |
| Referential integrity | Child and batch summary tables | Prevent orphan facts | Non-null references match same-run parent; permitted NULL expenses preserved | Critical |
| Required fields | All target tables | Confirm completeness | Required-field NULL count = 0 | Critical |
| Feed reconciliation | `feed_records`, `feed_summary` | Confirm quantity | Input and target sums match exactly by batch and run; summary equals detail sum | Critical |
| Batch expense reconciliation | `expenses`, `expense_summary` | Confirm assigned expense totals | Input and target sums match by batch/run; summary equals non-null-batch detail sum | Critical |
| Farm expense reconciliation | `expenses`, `farm_expense_summary` | Confirm unassigned expenses | Input and target sums and record counts match by expense type for NULL-batch rows | Critical |
| Market-price reconciliation | `market_price_reports` | Verify market evidence | Counts, IDs, price bounds, dates, cache/status and source provenance match approved CSV | Critical; pending |
| Revenue reconciliation | `batch_revenue_summary` | Verify batch estimates | One row per active batch; eligible revenue bounds match weight × price; references and statuses match approved CSV | Critical; pending |
| Profit reconciliation | `estimated_profit` | Verify farm estimates | One row; eligible revenue totals, all recorded expenses, profit bounds and margins reconcile; preserve NULL unavailable estimates and independent financial approval | Critical; pending |
| Window and lineage | Ten required tables | Prevent mixed runs | Run IDs match approved metadata; summary windows match handover | Critical |
| Error review | Audit and database results | Detect interruptions and constraint failures | No unresolved critical errors; transaction outcome known | Critical |

For replacement, `records_loaded` means committed rows for the selected run, not cumulative inserts across retries. On successful replacement, all received rows are inserted and no rows are updated in place. On rollback, zero new rows are committed; previously committed rows may remain and must not be counted as the failed attempt's loaded rows. Transformation-rejected records never received by loading are excluded. Current `row_counts` are calculated from input counts; on SUCCESS the seven supported tables have passed readback and committed, but counts are not separately recorded as readback metrics. Individual inserted/updated/rejected metrics are not currently logged.

Example manual readback (replace the example ID with the actual approved run; repeat count for all ten required tables once implemented):

```sql
SELECT count(*) FROM prepapig_etl.feed_records
WHERE pipeline_run_id = 'PREPAPIG_EXAMPLE';

SELECT batch_id, sum(quantity_kg) AS total_feed_kg
FROM prepapig_etl.feed_records
WHERE pipeline_run_id = 'PREPAPIG_EXAMPLE'
GROUP BY batch_id;

SELECT expense_type, count(*) AS record_count, sum(amount) AS total_expense
FROM prepapig_etl.expenses
WHERE pipeline_run_id = 'PREPAPIG_EXAMPLE' AND batch_id IS NULL
GROUP BY expense_type;
```

Compare these results with the approved CSVs and summary tables. These queries are validation only, not new business transformations. They have not been executed against a database. Record PASS/FAIL per check and use Section 8 for acceptance. A current loader `SUCCESS` receipt indicates successful readback and commit for seven supported tables only; it does not establish full ten-table acceptance.

## 6. Load Metadata and Log Specification

### 6.1 Required metadata fields

Examples below are illustrative formats, not actual execution results.

| Field | Purpose | Example / format | Current status |
|---|---|---|---|
| `pipeline_run_id` | ETL batch lineage/replacement scope | `PREPAPIG_EXAMPLE` | Local and database |
| `transformation_run_id` | Linked transformation | `TRN_EXAMPLE` | Local and database |
| `load_run_id` | Unique attempt | `LOAD_20261115_040002_ab12cd34` | Local and database |
| ETL `batch_id` | Batch identity | Same as pipeline run ID under proposed mapping | No separate field |
| `window_start`, `window_end` | Batch date range | ISO-8601 timestamps | Transformation metadata/summary CSV; not load audit |
| `table_name` | Identify target | `feed_records` | Keys in `row_counts`; no separate per-table record |
| `load_type` | Identify write strategy | `RUN_SCOPED_REPLACEMENT` | Not logged |
| `started_at`, `ended_at` | Attempt timestamps | UTC ISO-8601 | Local and database |
| `load_status` / database `status` | Attempt result | `SUCCESS` / `FAILED` | Implemented |
| `row_counts` | Received rows per data table | `{"feed_records": 195}` | Seven supported files only; extend to all ten |
| `financial_approval_status` | Independent financial publication gate | `APPROVED` / `NOT_APPROVED` | Present in transformation metadata; not recorded by loader |
| `records_inserted` | Committed inserted rows | `195` | Not separately logged |
| `records_updated` | In-place updated rows | `0` for replacement | Not separately logged |
| `records_rejected` / failed | Received rows not committed by attempt | `0` for successful attempt | Not separately logged |
| `pre_load_result` | Validation outcome | `PASS` / `FAIL` | No separate field |
| `post_load_result` | Readback outcome | `PASS` / `FAIL` | Readback implemented; no separate audit field |
| `error_message` | Failure explanation | Sanitized text or empty string | Implemented |
| `error_code` | Structured failure code | SQLSTATE or application code | Not separately logged |
| `duration_seconds` | Elapsed load time | End minus start | Derivable; not separately logged |
| `load_code_version` | Trace code version | Git commit or release tag | Not logged; no verified version |
| `bundle_dir` | Input location | Run-specific path | Local audit only |

### 6.2 Storage and status

Local JSON audit: `data/logs/load/audit/<load_run_id>.json`, relative to the working directory by default; override with `PIPELINE_LOAD_LOG_DIR`. Database audit: `prepapig_etl.load_runs`, requires application of supplied migration. The local audit uses a temporary file and atomic replacement. A success audit row is written within the data transaction. If local audit writing fails after commit, a warning is printed and the database success record remains. Failure auditing is best effort; database failure records are attempted only when a destination and known pipeline ID are available. A failed bundle inspection can leave IDs `unknown` and counts empty.

Scheduler audit: `<data-dir>/logs/scheduler/runs.jsonl`, override `PREPAPIG_SCHEDULER_LOG`. It records scheduler ID, mode, stage results, failure stage, linked run IDs, retry reference, timestamps and sanitized error. It is separate from load audit.

### 6.3 Monitoring, troubleshooting, auditing, lineage and recovery

Use timestamps and statuses to monitor execution, error messages and failed stage to troubleshoot, attempt IDs and row counts to audit, pipeline/transformation IDs and bundle path to trace lineage, and the approved bundle to recover a failed load. Compare audit receipts with database readback before publishing reports. Error sanitization redacts common credential patterns and limits message length; operators must still protect logs and avoid exposing connection strings. The loader does not implement load-level WARNING or MANUAL REVIEW statuses.

## 7. Log Retention, Rejected Data, and Access

### Historical Direct-PostgreSQL Implementation Note — Superseded

The following paragraphs are retained for project-history context only. Their Psycopg/DSN instructions and status are stale and must not be used; Section 10 below describes the current REST/RPC implementation. No live destination operation is verified.

The entire failed bundle is retained for investigation; do not silently discard or automatically reload rejected records. Transformation quarantine is managed upstream and is not a load-generated rejected-row file.

| Role | Read | Write | Delete |
|---|---|---|---|
| Runtime loader | Approved bundle and required target information | Run-scoped target data and audit | Selected run data only; no routine audit deletion |
| ETL administrator / developer | Authorized bundle and audit | Approved technical records and recovery actions | Approved cleanup only after retention |
| Database administrator | Authorized target and backup data | Grants, schema and backups | Authorized database/backup maintenance |
| Project lead | Audit and review results | Approval and escalation records | Approves retention-based deletion |
| Downstream reporting users | Approved reporting data only | None | None |

- The active entry point is `pipeline/load.py` (`python -m pipeline.load`), backed by the modular package under `pipeline/loading/`; migration assets are under `pipeline/loading/migrations/`, and the PostgreSQL driver is declared in `requirements.txt`. `pipeline.transformation.orchestrate` automatically calls the loader for approved bundles by default; `--no-load` skips database writes. The destination must be verified and migrated before use. No live PostgreSQL load is verified.
- The bundle directory is `pipeline/data/transformed/<pipeline_run_id>/`. It requires ten CSV outputs: the four operational detail files, `market_price_reports_transformed.csv`, `feed_summary.csv`, `expense_summary.csv`, `farm_expense_summary.csv`, `batch_revenue_summary.csv`, and `estimated_profit.csv`, plus transformation metadata and log files.
- The loader requires matching run IDs, a `PASS` / `APPROVED` handover, zero quarantined rows, all ten required CSV outputs, and matching detail counts when accepted counts are supplied in metadata. It validates detail IDs and references, summary arithmetic, and publication policy before database writes.
- The loader persists the four operational detail tables and six additional data tables for market prices, feed/expense/farm-expense summaries, batch revenue, and estimated profit. Quality reports and quarantine/audit files remain in the bundle; they are not destination tables.
- The target contract covers ten run-scoped data tables plus the `load_runs` ledger. Farm-level expenses retain a NULL `batch_id` and are summarized separately. The loader writes `pipeline_run_id`, `transformation_run_id`, typed columns, and original CSV rows in `source_record` JSONB. Migration definitions are present but have not been applied or verified against a live database.

------------------------------------------------------------------------

- `pipeline_run_id` is the loader's replacement scope; `transformation_run_id` identifies the transformation. The loader does not consume a separate `batch_id` or validate a batch reporting window from metadata. Add those fields through the handover, loader, and audit schema only if required by the final project contract.
- The loader replaces rows for the selected `pipeline_run_id` in one transaction: it deletes that run's summaries and detail rows, then inserts the parent batches, child details, and summaries. Other run IDs are untouched. This is not source-ID upsert behavior. A transaction failure rolls back the replacement and preserves the previously committed rows for that run.
- The loader rejects an invalid bundle as a whole; it does not write individual rejected rows or maintain row-level inserted, updated, and rejected counts. The `records_received = records_inserted + records_updated + records_rejected` equation must not be presented as an implemented row-level reconciliation.
- Retries are not automatic inside the loader; use the documented retry command after correcting the cause and revalidating the saved approved extraction. The loader acquires a transaction-scoped lock for same-run replacement.

### 8.1 Decision rules

The loader performs full-bundle validation and target preflight, including required tables/columns, types, constraints/indexes, and table-specific privileges. Same-run replacement is transaction-locked; persistence uses a transaction and verifies stored rows against the input. Mocked tests cover these paths, but they do not prove the real database schema or network behavior. No live database connection or load has been verified.

### 8.2 Retry and notification

Each attempt has a `load_run_id` and records the pipeline/transformation run IDs, `SUCCESS` / `FAILED`, timestamps, per-table received/inserted/updated/rejected counts, batch IDs, pre/post-load results, duration, publication status, and sanitized errors. The local JSON audit defaults to `data/logs/load/audit/` and can be redirected with `PIPELINE_LOAD_LOG_DIR`; the database ledger is written to `prepapig_etl.load_runs` when its migration is applied. `APPROVED` is the transformation handover decision, while load status and financial publication status are recorded separately.

For a load-only failure, rerun the direct loader on the same approved bundle. The scheduler's `npm run retry -- <pipeline_run_id>` validates the original extraction audit and reruns downstream stages without re-extracting. The entry point is now present; successful retry requires configured dependencies, database and approved bundle. A failed extraction is not eligible for that downstream retry.

The current notification mechanism is console output and audit records, not email or messaging. Proposed manual procedure: ETL administrator monitors the audit, informs the responsible developer or DBA of failed stage, run ID and sanitized error, and escalates unresolved incidents to the project lead. After verified acceptance, the administrator informs downstream report/dashboard users through the team's designated communication channel, including run ID, reporting window, completion time and validated counts. The channel is not configured in the repository.

Before describing Stage 3 as live-verified:

1. Confirm the configured destination is the intended separate PostgreSQL database and that the operational publication policy is approved.
2. Apply the migrations only to a disposable/local destination first; verify the ten run-scoped data tables, `load_runs`, constraints, indexes, and privileges.
3. Run the guarded integration tests against a separate disposable PostgreSQL database, covering successful load, same-run replacement, isolation, rollback, and readback reconciliation.
4. Record actual test and load results only after executing those checks. A mocked test or corrected document does not prove live database behavior; dashboard, presentation, team-role, and issue-to-commit evidence are separate final-project deliverables.

## 9. Historical PostgreSQL Load Problems and Mitigation

The following is a legacy requirements table, not current operating guidance. Use Section 10 for the current Supabase REST/RPC process.

| Problem | Possible Cause | Impact | Mitigation |
|---|---|---|---|
| Duplicate records after rerunning a batch | The same batch is loaded more than once without checking existing records | Duplicate pig, feed, vaccination, or expense records may affect reporting totals | Check the batch ID and existing primary keys before loading. Use upsert logic or batch-based replacement to prevent duplicate records |
| Foreign key violation | A child record references a `batch_id` that does not exist in `pig_batches` | The database rejects the affected records or transaction | Load `pig_batches` before child tables. Validate foreign key references before inserting child records |
| Data type or constraint violation | The incoming data does not match the PostgreSQL column type or required constraints | Records may be rejected and the batch may fail | Validate the incoming schema against the target tables before loading. Record rejected rows and their corresponding error messages |
| Partial load after interruption | The database connection is lost or the loading process stops before all tables are completed | Some tables may contain incomplete data, resulting in inconsistent reports | Use database transactions for the batch load. Roll back incomplete changes and rerun the failed batch |
| Database connection failure | PostgreSQL is unavailable, connection settings are incorrect, or the database server is overloaded | The pipeline cannot write data to the target database | Verify database availability and connection settings before loading. Retry the connection up to three times with a five-minute interval |
| Incorrect summary totals | Not all source records were loaded successfully or the summary data does not match the loaded records | Feed and expense reports may display inaccurate totals | Reconcile the summary tables against the loaded `feed_records` and `expenses` data. Reject or hold the batch when totals do not match |
| Slow loading performance | Large batches, excessive individual insert operations, or database resource limitations | The load takes longer and delays report availability | Use a single database-side RPC transaction, review database indexes, and monitor the configured load-duration limit |

## 10. Current Supabase REST/RPC Implementation and Deployment Guide

This section is the authoritative operational guide and supersedes the earlier direct-PostgreSQL client instructions and historical implementation note above.

### Architecture and target data

`python -m pipeline.load` reads and validates the approved run folder locally, performs the read-only `pipeline_load_preflight` RPC, then submits *one* `pipeline_load_bundle` request containing all ten datasets. The `SECURITY DEFINER` PostgreSQL function runs a single transaction, takes a transaction-scoped advisory lock for the `pipeline_run_id`, replaces only that run's rows in foreign-key-safe order, inserts in parent-before-child order, checks counts and persisted row values, enforces the financial-publication gate and configured storage/duration limits, and returns a receipt. Any insert/readback/duration failure raises inside a subtransaction, rolling back the entire replacement; only then may the function record a failed remote audit row. The Python loader always attempts a local JSON audit, including when authentication or network access fails.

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

No migration has been applied to the Pipeline project by this implementation. In the Pipeline Supabase Dashboard, open SQL Editor and inspect the existing `prepapig_etl` schema first. These files are local deliverables under `pipeline/loading/migrations/`:

1. `001_pipeline_load.sql` — initial run-scoped tables and indexes.
2. `002_loading_full_scope.sql` — market-price and financial outputs plus loading-ledger columns/constraints.
3. `003_pipeline_load_rpc.sql` — preflight, atomic bundle load, load-status, and read-only dashboard summary RPC. The updated summary response partitions recorded expense rows by `batch_id`, reports active farm counts, and exposes selected market-price freshness/verification provenance.
4. `004_loading_dashboard_performance.sql` — allowlisted, service-role-only paginated read access to the ten loaded datasets. This adds no tables or columns and performs no writes.

The first two files are pre-existing schema baseline migrations, not just RPC installation. **Do not blindly apply them to a populated project:** compare the schema and migration history first, and have the project/database owner approve any missing schema changes. If the baseline is already present and compatible, install the reviewed RPC/dashboard migrations `003` then `004` through SQL Editor. If the baseline is missing, resolve the schema plan with the owner before applying `001`/`002`; do not run production data-changing SQL without explicit authorization. Paste/run one migration at a time in order. Do not run migrations with the loader API key. The loader's `--migrate-only` option only prints the local migration files; it does not execute SQL.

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
                    'pipeline_load_status', 'pipeline_loading_dashboard',
                    'pipeline_loading_dashboard_page')
ORDER BY p.proname;
```

Expected: five functions, `security_definer = true`, `anon_can_execute = false`, `authenticated_can_execute = false`, and `service_role_can_execute = true`. Confirm the expected tables using this separate read-only query:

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

The read-only dashboard reads the latest successful run from `pipeline_loading_dashboard`; `pipeline_loading_dashboard_page` exposes a paginated, allowlisted view of each of the ten loaded datasets. The financial-first frontend keeps estimated standing value distinct from realized sales and marks financial values provisional when approval/publication is held or evidence/expense coverage requires review. The Python server continues to serve the rebuilt frontend from `loading-dashboard/dist`; no Supabase keys are sent to the browser. Full dataset browsing requires migration `004`. Remote run status can be queried after an ambiguous outcome:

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
       records_inserted, pre_load_result, post_load_result,
       publication_status, error_code, error_message
FROM prepapig_etl.load_runs
WHERE pipeline_run_id = 'YOUR_PIPELINE_RUN_ID'
ORDER BY started_at DESC;
```

### Unit tests and limits

The automated tests mock HTTP/RPC and do not connect to Supabase. Run the four requested suites and the full suite with:

```sh
python -m unittest tests.test_loading -v
python -m unittest tests.test_loading_package -v
python -m unittest tests.test_loading_readiness -v
python -m unittest tests.test_transformation_orchestrator -v
python -m unittest discover -s tests -t . -v
node --check scheduler.js
```

The SQL file has not been applied or executed by this workflow; static unit assertions are not a substitute for PostgreSQL parsing or a disposable test project. Unit tests cannot prove live credentials, deployed schema compatibility, RPC ownership/permissions, true transaction rollback, concurrency behavior, storage measurements, or a real ten-dataset load. After explicit authorization and installation, a controlled end-to-end test must use a designated test project/run ID, be reviewed for retained test rows, and be independently reconciled before reporting success. Do not point tests at production/shared data by default.
