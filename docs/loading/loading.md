# Stage 3: Data Load Documentation

## Objective

The objective of Stage 3 is to load approved transformed PrepAPig data into a separate PostgreSQL reporting database and ensure completeness, accuracy, traceability and availability for reporting, dashboards and analysis. The pipeline is batch-only; streaming, micro-batch and real-time loading are excluded.

This specification follows Lab 5. **Implemented** means behavior present in the supplied source code, not a successful deployment test. **Required / pending** identifies a Lab 5 control not implemented or not verifiable in the supplied repository. Proposed operational policies require team approval. No database execution results are claimed.

## 1. Load Source and Target Specification

### 1.1 Load input

The required Stage 3 scope comprises five transformed detail files, three summaries and two financial estimates (ten data files), plus two control files. The current loader supports seven of these data files; the three additional files below are required but pending implementation. The loader consumes the approved transformation bundle at `pipeline/data/transformed/<pipeline_run_id>/` by default. The scheduler permits a different data root through `PIPELINE_DATA_DIR`. Loading does not extract new source records or repeat business transformations.

| Input file | Target / purpose |
|---|---|
| `pig_batches_transformed.csv` | `pig_batches`: parent batch records |
| `feed_records_transformed.csv` | `feed_records`: feed consumption |
| `vaccination_records_transformed.csv` | `vaccination_records`: vaccination history |
| `expenses_transformed.csv` | `expenses`: batch and farm expenses |
| `market_price_reports_transformed.csv` | `market_price_reports`: market price evidence — pending |
| `feed_summary.csv` | `feed_summary`: feed totals by pig batch |
| `expense_summary.csv` | `expense_summary`: expense totals by pig batch |
| `farm_expense_summary.csv` | `farm_expense_summary`: NULL-batch expenses by expense type, including record counts |
| `batch_revenue_summary.csv` | `batch_revenue_summary`: estimated revenue range per active batch — pending |
| `estimated_profit.csv` | `estimated_profit`: farm-level estimated profit range — pending |
| `transformation_metadata.json` | Approved handover, identifiers, counts and window |
| `transformation_log.csv` | Exactly one matching transformation run record |

The transformation metadata contains `pipeline_run_id`, `transformation_run_id`, `window_start` and `window_end`. The pipeline run ID identifies the ETL batch and is also the replacement scope. A separate ETL `batch_id` is not consumed; the detail field `batch_id` identifies a pig batch, not an ETL execution. The transformation window is carried in metadata and summary CSVs, but the loader does not fully validate or audit it. Example identifier formats: `PREPAPIG_<run-id>`, `TRN_<run-id>`, and ISO-8601 window timestamps. These are formats, not observed executions.

### 1.2 Target system

| Item | Specification |
|---|---|
| Target | PrepAPig reporting database, separate from the operational Supabase source |
| DBMS | PostgreSQL |
| Schema | `prepapig_etl` |
| Connection | `PIPELINE_DATABASE_URL` environment variable; no credentials in documentation |
| Purpose | Store approved run-scoped detail and aggregate records and load audit history |

### 1.3 Load method and schedule

The implementation is in `pipeline/transformation/load.py`, using Python, psycopg and parameterized `executemany` inserts. It deletes existing rows for the selected pipeline run and inserts the approved replacement within a transaction. It does not use SQL upsert or truncate entire tables.

The Node.js scheduler (`scheduler.js`, node-cron) is configured for **daily** execution at `PREPAPIG_DAILY_TIME` (`HH:MM`) in `PREPAPIG_TIMEZONE` (IANA timezone). No actual clock time or timezone is supplied. Loading follows successful extraction, approved handover and successful transformation. The scheduler stops at the first failed stage and checks the returned load receipt. `noOverlap: true` prevents overlapping scheduled invocations within one scheduler process, not across hosts or manual invocations.

From the repository root, the actual loader module exposes these commands (requires installed dependencies, a configured separate destination and application of the supplied migration):

```powershell
python -m pipeline.load --migrate-only
python -m pipeline.load pipeline/data/transformed/<pipeline_run_id>
```

Replace the placeholder with the approved run ID. The wrapper `pipeline/load.py`, migration `pipeline/migrations/001_pipeline_load.sql` and root `requirements.txt` are present in the latest archive. Install dependencies with `python -m pip install -r requirements.txt` and apply the migration using an authorized destination administrator. The orchestrator invokes `python -m pipeline.load`. Deployment readiness still requires configuration and successful integration tests; the three additional datasets remain unsupported.

Scheduler commands defined in `package.json` are `npm run validate-schedule`, `npm run schedule` and `npm run retry -- <pipeline_run_id>`.

### 1.4 Scope, order and expected volume

| Order | Table | Expected records |
|---:|---|---|
| 1 | `pig_batches` | Accepted pig batch records |
| 2 | `feed_records` | Accepted feed records |
| 3 | `vaccination_records` | Accepted vaccination records |
| 4 | `expenses` | Accepted expense records |
| 5 | `feed_summary` | Feed summary CSV rows |
| 6 | `expense_summary` | Batch expense summary CSV rows |
| 7 | `farm_expense_summary` | Farm expense summary CSV rows |
| 8 | `market_price_reports` | Accepted market price records — pending |
| 9 | `batch_revenue_summary` | One row per active batch — pending |
| 10 | `estimated_profit` | One farm-level row — pending |
| 11 | `load_runs` | One success audit row per successful attempt |

Detail counts are obtained from `counts.<table>.accepted_records` in transformation metadata when present; the loader compares them to CSV counts. Summary counts are available in `summary_rows` in transformation metadata, but the loader currently counts summary CSV rows without comparing that metadata field. No fixed record volume is assumed. The required completion window is not configured or enforced; the team must set a measurable maximum duration based on representative load tests. No measured load duration is supplied.

Market-price reports, batch-revenue summaries and estimated profit are required in the expanded Stage 3 scope but are not supported by the current loader. Quality reports and quarantine files remain outside the data-table scope. The first seven entries above reflect existing insertion order; entries 8–10 are proposed additions. Financial approval is independent of transformation approval. A manually approved quarantined bundle is not eligible for the current loader.

### 1.5 Limitations, assumptions and access

The runtime account is the account configured in `PIPELINE_DATABASE_URL`; its actual role name and grants are not supplied. Required least-privilege grants are CONNECT to the destination, USAGE on the schema, INSERT and DELETE on the seven data tables, INSERT on `load_runs`, and SELECT for validation and reporting checks. Migration privileges belong to a separately authorized administrator. The expanded scope additionally requires INSERT, DELETE and validation SELECT on the three proposed tables. UPDATE is not required for the current replacement algorithm. Actual grants must be verified. Target storage, database availability, locks and single-writer operation are deployment dependencies. The loader enforces a transaction-scoped advisory lock for the same pipeline run; storage capacity is not checked.

## 2. Target Tables and Column Specification

The seven supported data tables and audit table are defined in `pipeline/migrations/001_pipeline_load.sql`. The specifications below distinguish actual migration definitions from proposed definitions for the three pending tables. The migration has not been applied or verified against a live database in this review.

### 2.1 Table classification, purpose and proposed keys

| Table | Type | Purpose / reason for inclusion | Key (actual for supported tables; proposed otherwise) | Foreign key |
|---|---|---|---|---|
| `pig_batches` | Dimension-like parent | Batch attributes and parent relationships | `(pipeline_run_id, id)` | None |
| `feed_records` | Fact/detail | Feed consumption events | `(pipeline_run_id, id)` | `(pipeline_run_id, batch_id)` → `pig_batches` |
| `vaccination_records` | Fact/detail | Vaccination events and due dates | `(pipeline_run_id, id)` | Same-run pig batch |
| `expenses` | Fact/detail | Batch and farm expenses | `(pipeline_run_id, id)` | Same-run pig batch when non-null |
| `feed_summary` | Aggregate | Feed totals per batch/run | UNIQUE `(pipeline_run_id, batch_id, window_start, window_end)`; no PK | Same-run pig batch |
| `expense_summary` | Aggregate | Batch expense totals per run | UNIQUE `(pipeline_run_id, batch_id, window_start, window_end)`; no PK | Same-run pig batch |
| `farm_expense_summary` | Aggregate | Farm expense totals and counts per category/run | UNIQUE `(pipeline_run_id, expense_type, window_start, window_end)`; no PK | None |
| `market_price_reports` | Fact/detail (pending) | Market price evidence | `(pipeline_run_id, id)` | None |
| `batch_revenue_summary` | Financial estimate (pending) | Revenue range per active batch | `(pipeline_run_id, batch_id)` | Same-run batch and nullable market report reference |
| `estimated_profit` | Financial estimate (pending) | Farm-level profit range | `pipeline_run_id` | Nullable same-run market report reference |
| `load_runs` | Audit/control | Trace load attempts and failures | `load_run_id` | None; failed attempts may use unknown identifiers |

### 2.2 Column contract

All seven currently supported data tables receive `pipeline_run_id` (TEXT), `transformation_run_id` (TEXT) and `source_record` (JSONB). All four detail tables also receive `id` (UUID) and `created_at` (TIMESTAMPTZ). The loader preserves the original CSV row as JSONB, converts UUIDs, dates, times, timestamps and decimals, and supplies run identifiers explicitly.

| Table | Actual migration columns (NOT NULL unless marked nullable) |
|---|---|
| `pig_batches` | `pipeline_run_id TEXT NOT NULL`; `transformation_run_id TEXT NOT NULL`; `id UUID NOT NULL`; `batch_code TEXT NOT NULL`; `pig_count INTEGER NOT NULL`; `breed TEXT` (nullable); `start_weight NUMERIC(12, 2)` (nullable); `current_weight NUMERIC(12, 2)` (nullable); `date_acquired DATE` (nullable); `status TEXT` (nullable); `created_at TIMESTAMPTZ NOT NULL`; `weight_change NUMERIC(12, 2)` (nullable); `source_record JSONB NOT NULL` |
| `feed_records` | `pipeline_run_id TEXT NOT NULL`; `transformation_run_id TEXT NOT NULL`; `id UUID NOT NULL`; `batch_id UUID NOT NULL`; `feed_type TEXT NOT NULL`; `quantity_kg NUMERIC(12, 2) NOT NULL`; `feeding_date DATE NOT NULL`; `feeding_time TIME` (nullable); `notes TEXT` (nullable); `created_at TIMESTAMPTZ NOT NULL`; `source_record JSONB NOT NULL` |
| `vaccination_records` | `pipeline_run_id TEXT NOT NULL`; `transformation_run_id TEXT NOT NULL`; `id UUID NOT NULL`; `batch_id UUID NOT NULL`; `vaccine_name TEXT NOT NULL`; `vaccination_date DATE NOT NULL`; `next_due_date DATE` (nullable); `administered_by TEXT` (nullable); `dosage TEXT` (nullable); `notes TEXT` (nullable); `status TEXT` (nullable); `created_at TIMESTAMPTZ NOT NULL`; `source_record JSONB NOT NULL` |
| `expenses` | `pipeline_run_id TEXT NOT NULL`; `transformation_run_id TEXT NOT NULL`; `id UUID NOT NULL`; `batch_id UUID` (nullable); `expense_type TEXT NOT NULL`; `amount NUMERIC(12, 2) NOT NULL`; `expense_date DATE NOT NULL`; `description TEXT` (nullable); `created_at TIMESTAMPTZ NOT NULL`; `source_record JSONB NOT NULL` |
| `feed_summary` | `pipeline_run_id TEXT NOT NULL`; `transformation_run_id TEXT NOT NULL`; `batch_id UUID NOT NULL`; `total_feed_kg NUMERIC(14, 2) NOT NULL`; `window_start TEXT NOT NULL DEFAULT ''`; `window_end TEXT NOT NULL DEFAULT ''`; `source_record JSONB NOT NULL` |
| `expense_summary` | `pipeline_run_id TEXT NOT NULL`; `transformation_run_id TEXT NOT NULL`; `batch_id UUID NOT NULL`; `total_expense NUMERIC(14, 2) NOT NULL`; `window_start TEXT NOT NULL DEFAULT ''`; `window_end TEXT NOT NULL DEFAULT ''`; `source_record JSONB NOT NULL` |
| `farm_expense_summary` | `pipeline_run_id TEXT NOT NULL`; `transformation_run_id TEXT NOT NULL`; `expense_type TEXT NOT NULL`; `record_count INTEGER NOT NULL`; `total_expense NUMERIC(14, 2) NOT NULL`; `window_start TEXT NOT NULL DEFAULT ''`; `window_end TEXT NOT NULL DEFAULT ''`; `source_record JSONB NOT NULL` |
| `load_runs` | `load_run_id TEXT PRIMARY KEY`; `pipeline_run_id TEXT NOT NULL`; `transformation_run_id TEXT NOT NULL`; `status TEXT NOT NULL CHECK (status IN ('SUCCESS', 'FAILED'))`; `started_at TIMESTAMPTZ NOT NULL`; `ended_at TIMESTAMPTZ` (nullable); `row_counts JSONB NOT NULL DEFAULT '{}'::jsonb`; `error_message TEXT NOT NULL DEFAULT ''` |

Detail UUIDs and timezone-aware `created_at` timestamps are required by the loader. All expected detail CSV headers must exist even when a value is optional. Decimal parsing requires finite values with no more than two decimal places. It does not independently enforce every business range or nonnegative rule.

### 2.2a Required additional table columns (pending implementation)

The following columns are derived from `transform.py` and `business_rules.py`. Types and keys are proposed destination specifications, not deployed DDL. Each table also requires `pipeline_run_id`, `transformation_run_id` (TEXT) and `source_record` (JSONB). Preserve blank unavailable estimates as NULL, not zero; preserve provenance, status and quality indicators.

| Table | Source columns grouped by proposed SQL type |
|---|---|
| `market_price_reports` | UUID: `id`; TEXT: `location`, `price_unit`, `reported_location`, `summary`, `confidence`, `sources`, `status`, `error_message`, `price_classification`; NUMERIC: `price_min`, `price_max`; DATE: `reported_date`; TIMESTAMPTZ: `checked_at`, `expires_at`, `created_at` |
| `estimated_profit` | TIMESTAMPTZ: `window_start`, `window_end`; TEXT: `currency`, `currency_evidence`, `farm_location`, `farm_location_source`, `location_match_status`, `market_price_cache_status`, `expense_scope`, `expense_coverage_status`, `market_price_location`, `market_price_unit`, `market_price_confidence`, `market_price_classification`, `market_price_status`, `market_price_summary`, `market_price_sources`, `financial_context_provenance`, `financial_context_validation_status`, `estimation_status`, `approval_status`, `quality_indicators`; INTEGER: `market_price_age_days`, `active_batch_count`, `eligible_batch_count`, `ineligible_batch_count`, `expense_record_count`; DATE: `expense_observed_start_date`, `expense_observed_end_date`, `market_price_report_date`, `reporting_period_start`, `reporting_period_end`; NUMERIC: `total_estimated_revenue_min`, `total_estimated_revenue_max`, `total_recorded_expenses`, `estimated_profit_min`, `estimated_profit_max`, `profit_margin_min_percent`, `profit_margin_max_percent`, `market_price_min_per_kg`, `market_price_max_per_kg`; UUID: `market_price_report_id` |
| `batch_revenue_summary` | UUID: `batch_id`, `market_price_report_id`; TEXT: `batch_code`, `batch_status`, `weight_basis`, `market_price_location`, `market_price_unit`, `market_price_sources`, `market_price_classification`, `market_price_status`, `market_price_summary`, `market_price_confidence`, `estimate_status`, `quality_indicators`, `farm_location`, `farm_location_source`, `location_match_status`, `market_price_cache_status`; INTEGER: `active_pig_count`, `market_price_age_days`; NUMERIC: `recorded_current_weight_kg`, `total_batch_weight_kg`, `market_price_min_per_kg`, `market_price_max_per_kg`, `estimated_revenue_min`, `estimated_revenue_max`; DATE: `market_price_report_date`; TIMESTAMPTZ: `window_start`, `window_end` |

### 2.3 Constraints, defaults and indexes

| Control | Actual migration / remaining requirement |
|---|---|
| NOT NULL | As specified in Section 2.2; nullable expense batch reference preserved. |
| UNIQUE / PK | Four detail composite primary keys, unique run/batch code, three summary composite UNIQUE constraints and audit primary key as above. |
| Foreign keys | Same-run batch references for feed, vaccination, expenses and batch summaries. |
| CHECK | Audit status restricted to SUCCESS or FAILED. No database CHECK for nonnegative values or window order; transformation rules remain required. |
| Defaults | Summary windows default to empty text; audit row_counts defaults to empty JSONB and error_message to empty text. |
| Indexes | `pig_batches_run_idx`, `feed_records_run_batch_idx`, `vaccination_records_run_batch_idx`, `expenses_run_batch_idx`, `load_runs_pipeline_run_idx`, plus indexes backing PK/UNIQUE constraints. No partitioning defined. |
| Pending tables | Add proposed keys, nullability, checks and indexes for all three additional tables in a future migration. |

The replacement/match scope for all seven tables is `pipeline_run_id`. No SCD Type 2 history columns are used. Different runs can preserve separate copies of the same source ID; reports must select appropriate runs rather than sum overlapping copies indiscriminately.



## 3. Load Strategy and Rules

### 3.1 Load type and write logic

| Table | Load type | Write logic | Replacement scope |
|---|---|---|---|
| `pig_batches` | Run-scoped incremental accumulation | Delete selected run, insert approved rows | `pipeline_run_id` |
| `feed_records` | Same | Delete and insert | `pipeline_run_id` |
| `vaccination_records` | Same | Delete and insert | `pipeline_run_id` |
| `expenses` | Same | Delete and insert | `pipeline_run_id` |
| `feed_summary` | Same | Delete and insert | `pipeline_run_id` |
| `expense_summary` | Same | Delete and insert | `pipeline_run_id` |
| `farm_expense_summary` | Same | Delete and insert | `pipeline_run_id` |
| `market_price_reports` | Proposed run-scoped replacement | Delete and insert — pending | `pipeline_run_id` |
| `batch_revenue_summary` | Proposed run-scoped replacement | Delete and insert — pending | `pipeline_run_id` |
| `estimated_profit` | Proposed run-scoped replacement | Delete and insert — pending | `pipeline_run_id` |
| `load_runs` | Incremental audit | Insert attempt record | New `load_run_id` |

This is a full replacement of one run's contents, not a full database refresh and not source-ID upsert. Other runs are preserved.

### 3.2 Changing, deleted and late-arriving data

A rerun replaces the selected run's previous records, including records no longer present in its approved replacement. No global source deletion propagation, inactive-record filtering or SCD Type 1/2 mechanism is implemented. Source status fields are preserved where supplied. Late-arriving records may be loaded only as part of an approved transformation bundle. Missing required headers, malformed values or invalid relationships cause failure; unexpected extra CSV fields may be preserved in `source_record`. No schema-version compatibility check is implemented.

### 3.3 Dependencies and load order

Delete in actual order: `feed_records`, `vaccination_records`, `expenses`, `feed_summary`, `expense_summary`, `farm_expense_summary`, then `pig_batches`. Insert in the order in Section 1.4. Every non-null detail batch reference must exist in the incoming run's pig batch CSV; a parent in another run is insufficient. No unknown or substitute parent is created. NULL expense batch IDs remain NULL. Incremental extraction must supply required parent records through the approved handover; otherwise loading fails.

For the expanded scope, delete financial estimates before their market-price and batch parents; insert market reports before financial estimates, and batch revenue before estimated profit. Include all ten tables in one transaction; this extension is pending.

### 3.4 Transaction and rollback

`load_approved_bundle()` uses `conn.transaction()` for deletion, insertion and the success audit row. An exception before commit rolls back the transaction, preserving previously committed records for that run. Failure is recorded locally and, when possible, in a separate database transaction. The success transaction includes post-insert readback checks (Section 5) before the success audit and commit.

### 3.5 Rerun and idempotency

Sequential reruns of the same approved run replace its data instead of appending it; audit attempts remain distinct. A direct load retry uses the same approved bundle. The scheduler retry command reuses the approved extraction run and reruns transformation and loading; this is orchestration outside the load stage, not re-transformation inside the loader. No automatic retry/backoff exists. `_lock_pipeline_run()` acquires `pg_advisory_xact_lock` using the schema namespace and pipeline run ID, serializing cooperating writers for the same run across connections. It does not prevent unrelated writers that bypass the lock; no lock timeout is configured here.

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

This section defines how PrepAPig load logs and rejected records should
be stored, retained, protected, archived, and deleted. Retention periods
below are **proposed project policies** because the current Data Load
file does not specify approved retention durations or a finalized
production log-storage service. They should be confirmed with the
project lead and database administrator before deployment.

### 7.1 Log and Rejected-Data Retention

  ------------------------------------------------------------------------------------------
  Item              Suggested Storage Location           Retention Period  Purpose
  ----------------- ------------------------------------ ----------------- -----------------
  Operational load  `pipeline/logs/load/`                At least 90 days  Monitor
  logs                                                                     executions and
                                                                           investigate
                                                                           recent loading
                                                                           errors

  Rejected records  `pipeline/data/rejected/<run_id>/`   At least 90 days, Preserve records
                                                         or until the      that failed
                                                         related issue is  during loading
                                                         resolved,         and their
                                                         whichever is      rejection reasons
                                                         later             

  Batch audit       A dedicated load-history table in    At least 1 year   Maintain
  history           `prepapig_etl`, if implemented, or                     traceability of
                    protected audit-log storage                            batch IDs, run
                                                                           IDs, statuses,
                                                                           record counts,
                                                                           and validation
                                                                           results

  PostgreSQL backup Approved PostgreSQL backup storage   According to the  Provide a
  or snapshot       or the configured hosting-provider   approved backup   recovery point
                    backup service                       policy            before major or
                                                                           high-impact loads
  ------------------------------------------------------------------------------------------

The suggested paths describe a logical organization. They must be
adjusted to the actual server or deployment environment. A dedicated
load-history table is a proposed implementation option, not a claim that
such a table already exists in the current schema.

### 7.2 Rejected-Record Management

-   Keep rejected records separate from successfully loaded target
    records.
-   Record the related `run_id`, `transformation_run_id`, `batch_id`,
    target table, and rejection reason whenever available.
-   Do not silently discard rejected records.
-   Do not automatically reload rejected records without an approved
    corrected handover.
-   If the problem is caused by an invalid transformed record or
    relationship, report it to the responsible earlier pipeline stage
    for correction.
-   Retain rejected records for at least the defined period and longer
    when an investigation or recovery is still open.

### 7.3 Access Permissions

Access to logs, rejected records, audit history, and backups must be
restricted to authorized personnel.

  ------------------------------------------------------------------------
  Role / User       Read Permission    Write Permission  Delete Permission
  ----------------- ------------------ ----------------- -----------------
  Python loading    Read approved      Write target      No routine
  process /         handover metadata  records and       permission to
  database loading  and target         permitted         delete logs,
  account           information needed execution-log or  audit history, or
                    for loading and    rejected-record   backups
                    validation         outputs           

  Authorized        Read load logs,    Maintain loading  May perform
  project developer rejected records,  code and write    approved cleanup
                    and validation     technical records only when
                    results for        where authorized  retention and
                    troubleshooting                      audit
                                                         requirements are
                                                         satisfied

  Database          Read               Manage database   Perform approved
  administrator     database-related   permissions,      database and
                    load information   backups, and      backup
                    and backup records recovery          maintenance
                                       operations        

  Project lead /    Read load reports, Record review or  Approve
  authorized        audit history, and approval          retention-based
  reviewer          validation results decisions where   deletion; does
                                       the process       not routinely
                                       supports them     modify historical
                                                         logs

  Other system      No access unless   No access         No access
  users             explicitly                           
                    authorized                           
  ------------------------------------------------------------------------

The database loading account must have only the permissions required for
its task. Database credentials and connection secrets must remain in
environment variables or an approved secret store and must never be
written into logs or rejected-record files.

### 7.4 Archiving Requirements

1.  Operational logs that are no longer needed for daily monitoring may
    be moved to protected archive storage after the active retention
    period, provided no investigation is open.
2.  Audit history must remain available for at least the proposed
    one-year retention period.
3.  Rejected records must remain available until the issue is resolved
    and the applicable retention period has passed.
4.  Archived records must preserve their run ID, transformation run ID,
    batch ID, target table, and reporting window so that they remain
    traceable.
5.  Archived files must be protected from unauthorized modification or
    deletion.

### 7.5 Deletion Rules and Responsible Process

  -----------------------------------------------------------------------
  Record Type             When It May Be Deleted  Responsible Role /
                                                  Process
  ----------------------- ----------------------- -----------------------
  Operational load logs   After at least 90 days, Authorized maintenance
                          when no                 process with project
                          troubleshooting, audit, lead approval
                          or recovery activity    
                          requires them           

  Rejected records        After at least 90 days  Authorized developer or
                          and only after the      administrator, with
                          related issue has been  project lead approval
                          resolved and documented 

  Batch audit history     Only after the proposed Project lead and
                          one-year minimum and    database administrator
                          confirmation that no    
                          audit or recovery       
                          requirement remains     

  Database backups        According to the        Database administrator
                          approved backup         
                          schedule and only when  
                          the backup is no longer 
                          required for recovery   
  -----------------------------------------------------------------------

No log or rejected record may be deleted before its retention period
ends or while it is needed for troubleshooting, auditing, or recovery.
Deletion must follow the approved process and should be recorded when
audit logging is available.

### 7.6 Backup or Snapshot Before Major Loads

The current Data Load design uses PostgreSQL and specifies transaction
rollback for failed batches. A database backup or snapshot is an
additional safeguard for major or high-impact loads, where supported by
the hosting environment.

  -----------------------------------------------------------------------
  Backup Item                         Requirement
  ----------------------------------- -----------------------------------
  Timing                              Take a backup or snapshot before a
                                      major or high-impact load when
                                      supported and required by the
                                      operating policy

  Scope                               The target PostgreSQL database,
                                      including the `prepapig_etl` schema
                                      and its data

  Storage                             Approved, access-controlled
                                      PostgreSQL backup storage or
                                      hosting-provider backup service

  Access                              Authorized database administrator
                                      only

  Verification                        Confirm that the backup completed
                                      and that its recovery procedure is
                                      available

  Recovery                            Restore only through the approved
                                      database recovery procedure; verify
                                      target tables and data consistency
                                      after restoration
  -----------------------------------------------------------------------

A backup does not replace the load transaction. The normal response to a
failed batch is to roll back the uncommitted batch transaction, record
the failure, correct the cause in the appropriate stage, and rerun using
the approved transformed handover. A database restore is reserved for a
broader database recovery situation.


------------------------------------------------------------------------

## 8. Load Acceptance, Rollback, and Completion Rules

The load process determines whether a batch is approved, requires manual review, or must be rejected. Critical validation checks must pass before the loaded data is made available for reporting and analysis.

### Decision Rules

| Overall Condition | Acceptance Decision | Pipeline Action | Decision Type | Responsible Person/Role |
|---|---|---|---|---|
| All target tables pass validation and record reconciliation matches | APPROVED | Mark the batch as complete and make the loaded data available for reporting and analysis | Automatic | ETL Pipeline |
| One or more non-critical warnings are detected, but no critical errors exist | MANUAL REVIEW | Hold batch completion and notify the pipeline administrator for investigation | Manual | ETL Administrator |
| A critical validation check fails, such as a missing required value, duplicate primary key, or foreign key violation | REJECTED | Roll back the failed transaction, record the error, and prevent the batch from being published | Automatic | ETL Pipeline |
| Database connection fails or the loading process is interrupted | FAILED | Roll back incomplete changes and retry the batch up to three times, with a five-minute interval between attempts | Automatic | ETL Pipeline |
| Manual review confirms that the warning has been resolved | APPROVED | Complete the batch and allow the data to be used by downstream reports | Manual | ETL Administrator |

### Validation Summary

| Target Table | Validation Check | Expected Result |
|---|---|---|
| `pig_batches` | Primary key uniqueness and required column validation | PASS when no duplicate IDs or missing required values are found |
| `feed_records` | Primary key uniqueness and `batch_id` foreign key validation | PASS when all records reference valid pig batches |
| `vaccination_records` | Primary key uniqueness and `batch_id` foreign key validation | PASS when all records reference valid pig batches |
| `expenses` | Primary key uniqueness and `batch_id` relationship validation | PASS when all non-NULL batch references are valid |
| `feed_summary` | Record count and feed quantity reconciliation | PASS when summary values match the loaded feed records |
| `expense_summary` | Expense total reconciliation | PASS when summary totals match the loaded expense records |
| `farm_expense_summary` | Expense category and amount reconciliation | PASS when category totals match the loaded expense records |
| Overall Load | All critical checks and record reconciliation | APPROVED when all critical checks pass and received records equal loaded records plus rejected records |

After a successful load, the pipeline records the final batch status, record counts, validation results, and completion timestamp. The ETL administrator can use the load logs to monitor the process and confirm that the updated data is available for reporting and analysis.

### Implementation Status and Readiness (Current Repository)

This section supplements the Stage 3 requirements above with the current loader behavior described by the repository source. It is not evidence of a live PostgreSQL load.

#### Current Loader Contract

- The loader source is `pipeline/transformation/load.py`. The orchestrator invokes `python -m pipeline.load`, but `pipeline/load.py` is absent. The migration expected at `pipeline/migrations/001_pipeline_load.sql` and a root `requirements.txt` are also absent. Therefore, the documented end-to-end load is not currently runnable from the repository. The destination is a separate PostgreSQL database, configured through `PIPELINE_DATABASE_URL`, with intended schema `prepapig_etl`.
- The bundle directory is `pipeline/data/transformed/<pipeline_run_id>/` and contains seven CSVs: `pig_batches_transformed.csv`, `feed_records_transformed.csv`, `vaccination_records_transformed.csv`, `expenses_transformed.csv`, `feed_summary.csv`, `expense_summary.csv`, and `farm_expense_summary.csv`. It also requires `transformation_metadata.json` and a one-record `transformation_log.csv`.
- The loader requires matching run IDs, `PASS` / `APPROVED` handover status, zero quarantined rows, all seven files, and matching detail counts when accepted counts are supplied in metadata. It validates detail IDs, batch references, and summary arithmetic before database writes. Summary window consistency is not fully checked.
- Transformation outputs such as market-price reports, batch-revenue summaries, estimated profit, quality reports, quarantine records, and transformation audit outputs are not part of the loader's required files and are not written by it. Persisting these outputs requires a separate scope decision.
- The target contract has four detail tables and three summary tables: `pig_batches`, `feed_records`, `vaccination_records`, `expenses`, `feed_summary`, `expense_summary`, and `farm_expense_summary`. Farm-level expenses retain a NULL `batch_id` and are summarized separately. The loader writes `pipeline_run_id`, `transformation_run_id`, typed columns, and the original CSV row in `source_record` JSONB. Actual database constraints, indexes, and types remain unverified because the migration is absent.

#### Run, Replacement, and Failure Semantics

- `pipeline_run_id` is the loader's replacement scope; `transformation_run_id` identifies the transformation. The loader does not consume a separate `batch_id` or validate a batch reporting window from metadata. Add those fields through the handover, loader, and audit schema only if required by the final project contract.
- The loader replaces rows for the selected `pipeline_run_id` in one transaction: it deletes that run's summaries and detail rows, then inserts the parent batches, child details, and summaries. Other run IDs are untouched. This is not source-ID upsert behavior. A transaction failure rolls back the replacement and preserves the previously committed rows for that run.
- The loader rejects an invalid bundle as a whole; it does not write individual rejected rows or maintain row-level inserted, updated, and rejected counts. The `records_received = records_inserted + records_updated + records_rejected` equation must not be presented as an implemented row-level reconciliation.
- Retries are manual after the cause is corrected. No automatic retry count/backoff or same-run concurrency lock is implemented. Do not claim that concurrent attempts for one `pipeline_run_id` are safely serialized.

#### Implemented Checks and Remaining Validation Gaps

The loader checks the approved bundle, detail identifiers and relationships, required file columns, available detail counts, and feed/expense summary arithmetic before opening the transaction. It checks that `prepapig_etl.load_runs` exists before writing. It does not currently provide a full target-schema/permission/storage preflight, a same-run duplicate/concurrency guard, or post-insert database readback and reconciliation. Input checks and pre-insert summary calculations do not prove that stored database rows match the approved files. No live database connection or load has been verified.

#### Current Audit and Status

Each attempt has a `load_run_id` and records `pipeline_run_id`, `transformation_run_id`, `SUCCESS` / `FAILED`, start/end timestamps, per-file row counts, bundle directory, and a sanitized error message. The local JSON audit defaults to `data/logs/load/audit/` and can be redirected with `PIPELINE_LOAD_LOG_DIR`; the loader also attempts to record the run in `prepapig_etl.load_runs`. A migration is required for the database ledger. The loader does not separately record `batch_id`, table-level insert/update/reject totals, pre/post check results, or a verified code version. `APPROVED` is the transformation handover decision, not a load status; the loader does not implement `WARNING` or `MANUAL REVIEW` statuses.

Retention periods such as 90 days for operational logs and one year for audit history are proposed policies, not implemented cleanup behavior. Confirm them with the project lead/database administrator. The loader does not create individual rejected-row files; logs must not expose credentials or connection strings.

#### Readiness Items

Before describing Stage 3 as complete or runnable:

1. Supply or correct the `pipeline.load` entry point, the PostgreSQL dependency manifest, and the migration at the path expected by the loader.
2. Apply the migration to a disposable PostgreSQL database and verify the seven target tables, run-scoped keys, same-run foreign keys, constraints, indexes, and `load_runs` ledger.
3. Implement or explicitly defer the permission/schema/storage prechecks, same-run concurrency protection, and post-load database readback reconciliation.
4. Decide whether a separate `batch_id` and reporting-window metadata are required; if so, carry and validate them end to end.
5. Add integration tests against disposable PostgreSQL for successful load, same-run replacement, isolation of other runs, invalid bundles, rollback, and readback mismatch. Do not use production or Supabase for these tests.
6. Record actual test and load results only after executing the checks. A corrected document alone does not prove the loader works; dashboard, presentation, team-role, and issue-to-commit evidence are separate final-project deliverables.

## 9. Common Load Problems and Mitigation

The following problems may occur when loading transformed PrepAPig data into the PostgreSQL target database. Each problem includes its possible cause, impact, and proposed mitigation.

| Problem | Possible Cause | Impact | Mitigation |
|---|---|---|---|
| Duplicate records after rerunning a batch | The same batch is loaded more than once without checking existing records | Duplicate pig, feed, vaccination, or expense records may affect reporting totals | Check the batch ID and existing primary keys before loading. Use upsert logic or batch-based replacement to prevent duplicate records |
| Foreign key violation | A child record references a `batch_id` that does not exist in `pig_batches` | The database rejects the affected records or transaction | Load `pig_batches` before child tables. Validate foreign key references before inserting child records |
| Data type or constraint violation | The incoming data does not match the PostgreSQL column type or required constraints | Records may be rejected and the batch may fail | Validate the incoming schema against the target tables before loading. Record rejected rows and their corresponding error messages |
| Partial load after interruption | The database connection is lost or the loading process stops before all tables are completed | Some tables may contain incomplete data, resulting in inconsistent reports | Use database transactions for the batch load. Roll back incomplete changes and rerun the failed batch |
| Database connection failure | PostgreSQL is unavailable, connection settings are incorrect, or the database server is overloaded | The pipeline cannot write data to the target database | Verify database availability and connection settings before loading. Retry the connection up to three times with a five-minute interval |
| Incorrect summary totals | Not all source records were loaded successfully or the summary data does not match the loaded records | Feed and expense reports may display inaccurate totals | Reconcile the summary tables against the loaded `feed_records` and `expenses` data. Reject or hold the batch when totals do not match |
| Slow loading performance | Large batches, excessive individual insert operations, or database resource limitations | The load takes longer and delays report availability | Use bulk inserts or batch inserts, review database indexes, and schedule loading during off-peak hours |