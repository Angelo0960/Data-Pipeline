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


### 3. Load Strategy and Rules

#### 3.1 Load Type and Write Logic

The load uses incremental processing. It writes new records and updates
existing records when the same source identifier is received again.

  ---------------------------------------------------------------------------------------
  Target table             Load type      Write logic    Match key         Handling on
                                                                           failure
  ------------------------ -------------- -------------- ----------------- --------------
  `pig_batches`            Incremental    Upsert         `id`              Roll back the
                                                                           batch and stop

  `feed_records`           Incremental    Upsert         `id`              Roll back the
                                                                           batch and stop

  `vaccination_records`    Incremental    Upsert         `id`              Roll back the
                                                                           batch and stop

  `expenses`               Incremental    Upsert         `id`              Roll back the
                                                                           batch and stop

  `feed_summary`           Incremental by Upsert         `batch_id`,       Roll back the
                           run/window                    `window_start`,   batch and stop
                                                         `window_end`,     
                                                         `run_id`          

  `expense_summary`        Incremental by Upsert         `batch_id`,       Roll back the
                           run/window                    `window_start`,   batch and stop
                                                         `window_end`,     
                                                         `run_id`          

  `farm_expense_summary`   Incremental by Upsert         `expense_type`,   Roll back the
                           run/window                    `window_start`,   batch and stop
                                                         `window_end`,     
                                                         `run_id`          
  ---------------------------------------------------------------------------------------

The upsert operation inserts a row when its match key does not exist and
updates the existing row when the same key is already present. This
prevents duplicate detail records when a batch is rerun.

#### 3.2 Handling of Changing, Deleted, and Late-Arriving Data

The detail tables use overwrite behavior for an existing record with the
same UUID. This is equivalent to SCD Type 1 behavior: the latest
approved values replace the existing values. Historical versions are not
maintained in this design.

Deleted or inactive source records are not automatically removed from
the target. A deletion or inactive-record rule must be explicitly
defined before the load process changes or removes existing target
records.

Late-arriving records are accepted when they are included in a valid,
approved transformed handover and pass the required key and relationship
checks. Records that fail those checks are rejected and recorded for
review.

If the transformed handover has a missing or incompatible column,
unexpected data type, or schema version that does not match the target,
the batch is held or rejected. The load does not guess missing values or
change the transformed data to make it fit.

#### 3.3 Load Order and Dependencies

The load order follows the parent-child relationships:

1.  Load `pig_batches`.
2.  Load `feed_records`.
3.  Load `vaccination_records`.
4.  Load `expenses`.
5.  Load `feed_summary`.
6.  Load `expense_summary`.
7.  Load `farm_expense_summary`.

The parent table must be available before child records that reference
it are loaded. Child records with an unmatched non-null `batch_id` are
rejected or quarantined for investigation. The load must not assign an
unrelated batch ID or create a substitute parent record.

Summary tables are loaded after the detail records so that their values
can be reconciled against the corresponding detail data.

#### 3.4 Transaction and Rollback Handling

A complete batch should be loaded within a database transaction. The
process performs the required writes and validation checks before
committing the transaction.

If a critical error occurs during the load, the transaction is rolled
back. This prevents a partially loaded batch from being treated as
complete. The failure reason and affected table are recorded in the load
log.

A batch is marked successful only after the writes and required
post-load checks have completed. If the database or process fails before
the commit, the batch must be safely rerun using the same batch and run
identifiers.

#### 3.5 Rerun and Idempotency

The load must be idempotent. Running the same approved batch more than
once must not create duplicate detail rows or inflate summary totals.

Idempotency is maintained by:

-   Checking the batch ID and load status before starting.
-   Using source UUIDs as match keys for detail tables.
-   Using the defined grouping fields, reporting window, and run ID as
    summary match keys.
-   Using upsert logic rather than unconditional inserts.
-   Recording each batch's load status and record counts.
-   Rolling back incomplete transactions before a retry.

A rerun must use the same approved transformed handover unless a
corrected transformation run has been produced and approved. The load
stage must not silently replace the input with newly extracted or newly
transformed data.

## 4. Pre-Load Validation Checks

Pre-load validation is performed before the Python loading module (`pipeline.load`) writes data to the PostgreSQL `prepapig_etl` schema. The checks confirm that the database is ready and that the incoming transformed files are complete, approved, and compatible with the target tables.

For each check, the table identifies the **Check Name**, **Target**, **Purpose**, **Validation Criteria**, and **Severity**. A **Critical** failure stops the load. A **Non-critical** warning is recorded and reviewed.

### 4.1 Pre-Load Validation Checklist

| Check Name                              | Target                                              | Purpose                                                                                  | Validation Criteria                                                                                                                                                                                | Severity |
|:----------------------------------------|:----------------------------------------------------|:-----------------------------------------------------------------------------------------|:---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|:---------|
| Target Connection and Write Permissions | PostgreSQL database and `prepapig_etl` schema       | Confirm that the loading module can connect and perform the required database operations | Connection succeeds; the loading account has the required `INSERT`, `UPDATE`, and `SELECT` permissions                                                                                             | Critical |
| Target Schema Match                     | Seven target tables in `prepapig_etl`               | Prevent missing-table, missing-column, and data-type errors                              | All seven target tables and required columns exist; column names and data types match the approved target data contract                                                                            | Critical |
| Transformation Handover Status          | Transformation handover metadata                    | Ensure that only approved transformed data is loaded                                     | Handover status is `APPROVED`; transformation run ID, pipeline run ID, batch ID, and reporting window are present                                                                                  | Critical |
| Input File Completeness                 | Four detail files and three summary files           | Prevent an incomplete batch from being loaded                                            | All seven required transformed files exist in the run-specific output directory and are readable                                                                                                   | Critical |
| Input Record Count                      | Transformed files and handover metadata             | Confirm that the received files match the approved handover                              | Actual record count for each file equals the expected count recorded in the handover metadata                                                                                                      | Critical |
| Parent and Foreign-Key Check            | `pig_batches.id` and child-table `batch_id` columns | Prevent child records from referencing a missing pig batch                               | Every non-null `batch_id` in `feed_records`, `vaccination_records`, and `expenses` matches an existing or incoming `pig_batches.id`; a null `expenses.batch_id` is allowed for farm-level expenses | Critical |
| Duplicate Batch Check                   | Batch/load history using `batch_id`                 | Avoid processing a batch that has already completed successfully                         | The batch is not already recorded with final status `SUCCESS`, and no load for the same batch is currently running                                                                                 | Critical |
| Target Storage Availability             | PostgreSQL target database                          | Ensure that the database can accommodate the incoming batch                              | Sufficient target storage is available for the expected load                                                                                                                                       | Critical |

### 4.2 Required Transformed Input Files

The load receives the following seven files from the transformation stage. They are expected in the run-specific directory:

`pipeline/data/transformed/<pipeline_run_id>/`

| Load Order | Transformed Input File                | Target Table           | Description                                                    |
|-----------:|:--------------------------------------|:-----------------------|:---------------------------------------------------------------|
|          1 | `pig_batches_transformed.csv`         | `pig_batches`          | Validated pig batch records; parent records for related tables |
|          2 | `feed_records_transformed.csv`        | `feed_records`         | Validated feed records associated with pig batches             |
|          3 | `vaccination_records_transformed.csv` | `vaccination_records`  | Validated vaccination and due-date records                     |
|          4 | `expenses_transformed.csv`            | `expenses`             | Validated farm-level and batch-related expense records         |
|          5 | `feed_summary.csv`                    | `feed_summary`         | Feed-consumption totals grouped by batch and reporting window  |
|          6 | `expense_summary.csv`                 | `expense_summary`      | Expense totals grouped by batch and reporting window           |
|          7 | `farm_expense_summary.csv`            | `farm_expense_summary` | Expense totals grouped by expense type and reporting window    |

All seven CSVs must belong to the same approved handover. The bundle must also contain `transformation_metadata.json` and `transformation_log.csv`. The expected detail counts come from transformation metadata, not estimates made during loading.

### 4.3 Validation Procedure

1.  Connect to the configured PostgreSQL database and confirm access to the `prepapig_etl` schema.
2.  Confirm that the loading account has the required `INSERT`, `UPDATE`, and `SELECT` permissions.
3.  Confirm that the seven target tables and their required columns exist and match the target data contract.
4.  Verify that the transformation handover is marked `APPROVED` and includes the pipeline run ID, transformation run ID, batch ID, and reporting window.
5.  Confirm that all seven transformed files exist in the run-specific output directory and can be read.
6.  Compare each file’s actual record count with its expected count in the handover metadata.
7.  Check that each non-null child `batch_id` refers to a valid `pig_batches.id`. Do not reject a null `expenses.batch_id` when it represents an allowed farm-level expense.
8.  Check batch history to ensure the batch has not already completed successfully and is not currently being loaded.
9.  Confirm that sufficient PostgreSQL storage is available.

### 4.4 Severity and Decision

| Result    | Meaning                                                                              | Required Action                                                                                         |
|:----------|:-------------------------------------------------------------------------------------|:--------------------------------------------------------------------------------------------------------|
| `PASS`    | The validation condition is satisfied                                                | Continue to the next check                                                                              |
| `WARNING` | A non-critical issue is detected and does not violate a critical loading requirement | Record the warning and request review                                                                   |
| `FAIL`    | A critical requirement is not satisfied                                              | Stop the load, record the failed check and reason, and notify the responsible developer or project lead |

The batch may proceed only when all critical pre-load checks pass. A failed batch must not write records to the target. Validation results must be traceable through the pipeline run ID, transformation run ID, and batch ID.

------------------------------------------------------------------------

## 5. Post-Load Validation and Reconciliation

Post-load validation is performed after the transformed records have
been written to PostgreSQL. It confirms that the target data matches the
approved transformed input and that the load did not lose, duplicate, or
incorrectly relate records.

This stage verifies the loaded data only. It does not perform new data
cleaning, recalculate business values, or repeat transformation logic.
Any issue found must be recorded and handled under the load acceptance
and rollback rules in Section 8 of the Lab 5 documentation.

### 5.1 Post-Load Validation Checklist

  --------------------------------------------------------------------------------------------------------------------------------------------------------------------
  Check Name          Target                            Purpose           Validation Criteria                                                           Severity
  ------------------- --------------------------------- ----------------- ----------------------------------------------------------------------------- --------------
  Record              All seven target tables and the   Detect missing or For each file/table:                                                          Critical
  Reconciliation      approved handover                 unaccounted-for   `records_received = records_inserted + records_updated + records_rejected`;   
                                                        records           rejected means records the load did not write                                 

  Batch Row Count     Each target table and its         Confirm that the  The number of records written for the batch or summary run matches the        Critical
                      batch/run scope                   expected records  expected count in the approved handover, accounting for inserts, updates, and 
                                                        were loaded       rejects                                                                       

  Primary-Key         `id` in `pig_batches`,            Prevent duplicate No duplicate primary-key values exist; each source UUID identifies one target Critical
  Uniqueness          `feed_records`,                   detail records    record                                                                        
                      `vaccination_records`, and                                                                                                        
                      `expenses`                                                                                                                        

  Summary-Key         `feed_summary`,                   Prevent duplicate No duplicate summary key exists for the defined grouping fields, reporting    Critical
  Uniqueness          `expense_summary`, and            aggregate rows    window, and `run_id`                                                          
                      `farm_expense_summary`

  Referential         `feed_records.batch_id`,          Prevent orphan    Every non-null child `batch_id` matches a parent `pig_batches.id`; permitted  Critical
  Integrity           `vaccination_records.batch_id`,   child records     null farm-level expense batch IDs remain null                                 
                      and non-null `expenses.batch_id`                                                                                                  
                      against `pig_batches.id`                                                                                                          

  Required-Field      Required columns in all seven     Confirm that      No required `NOT NULL` column contains a null value; nullable fields remain   Critical
  Check               target tables                     required values   subject to the target schema rules                                            
                                                        were not lost                                                                                   
                                                        during loading                                                                                  

  Detail-to-Summary   `feed_summary`,                   Confirm that the  Loaded summary row counts and values match the corresponding approved         Critical
  Reconciliation      `expense_summary`, and            summary outputs   transformed summary files for the same reporting window and run               
                      `farm_expense_summary`            were loaded
                                                        accurately                                                                                      

  Load Error Review   Load execution logs and     Identify failed   Every failed or rejected record is counted and has a recorded reason; no      Critical
rejected-record output writes,           unresolved critical database error remains                                  constraint                                                                                      
 violations, or                                                                interruptions                                                                                   
  --------------------------------------------------------------------------------------------------------------------------------------------------------------------

### 5.2 Reconciliation Rules

**Record-count reconciliation**

For each target table, use:

`Records Received = Records Inserted + Records Updated + Records Rejected`

-   **Records received** are the rows supplied by the approved
    transformed file.
-   **Records inserted** are new rows written to the target.
-   **Records updated** are existing rows changed through the configured
    upsert.
-   **Records rejected** are rows received by the load but not written
    because of a load or target constraint failure.

Records already removed during the transformation stage are not included
in `records_rejected`, because they were not handed over to the load
stage.

**Detail-table checks**

-   Confirm that the loaded UUID values match the source UUIDs in the
    transformed files.
-   Confirm that each detail table's target records correspond to the
    batch being processed.
-   Confirm that primary keys are unique and required columns satisfy
    target constraints.

**Summary-table checks**

-   Compare each loaded summary with its corresponding approved summary
    file.
-   Preserve the grouping fields, `window_start`, `window_end`, and
    `run_id` used by the summary design.
-   Do not combine records from different reporting windows or runs.

### 5.3 Post-Load Decision

  -----------------------------------------------------------------------
  Result                  Condition               Required Action
  ----------------------- ----------------------- -----------------------
  `PASS`                  All critical checks     Report successful
                          pass and record counts  validation and continue
                          and summary values      to the acceptance
                          reconcile               decision

  `WARNING`               A non-critical issue is Record the warning and
                          found without a         hold publication for
                          critical data-integrity review
                          failure                 

  `FAIL`                  A critical count, key,  Record the failure and
                          relationship,           follow Section 8
                          required-field,         rollback, rejection,
                          summary, or database    and recovery rules
                          check fails             
  -----------------------------------------------------------------------

All results must be recorded against the pipeline run ID, transformation
run ID, batch ID, and affected target table.

------------------------------------------------------------------------
## 6. Load Metadata and Log Specification

The PrepAPig load process requires metadata and logs for each batch
execution. These records make it possible to monitor the load,
troubleshoot errors, audit processing, trace target data to its approved
transformation output, and recover a failed batch.

### 6.1 Required Metadata Fields

  ------------------------------------------------------------------------------
  Field Name                Purpose                 Example Value / Format
  ------------------------- ----------------------- ----------------------------
  `run_id`                  Unique identifier for   `LOAD_20261115_0400`
                            the load pipeline       
                            execution               

  `transformation_run_id`   Links the load to the   `TRN_20261115_0300`
                            transformation          
                            execution that produced 
                            the files               

  `batch_id`                Identifies the batch    `BATCH_20261114`
                            being processed         

  `batch_window`            Identifies the          `2026-11-14 to 2026-11-14`
                            reporting date range    
                            covered by the batch    

  `table_name`              Identifies the          `feed_records`
                            PostgreSQL target table 
                            being loaded            

  `load_type`               Identifies the loading  `INCREMENTAL`
                            method used             

  `load_start_ts`           Records when the table  `2026-11-15 04:00:02`
                            or batch load starts    

  `load_end_ts`             Records when the table  `2026-11-15 04:03:41`
                            or batch load ends      

  `load_duration_sec`       Measures the time taken `219`
                            by the load             

  `status`                  Records the final       `SUCCESS`, `WARNING`, or
                            result of the load      `FAILED`

  `records_received`        Number of rows received `250`
                            from the approved       
                            transformed input       

  `records_inserted`        Number of new rows      `230`
                            inserted into the       
                            target                  

  `records_updated`         Number of existing rows `20`
                            updated through upsert  

  `records_rejected`        Number of received rows `0`
                            that were not written   

  `pre_load_result`         Outcome of the pre-load `PASS`
                            validation checks       

  `post_load_result`        Outcome of the          `PASS`
                            post-load validation    
                            checks                  

  `error_code`              Identifies a database   `NULL`
                            or load error, if       
                            applicable              

  `error_message`           Describes the error, if `NULL`
                            applicable              

  `load_code_version`       Identifies the version  `v1.0.0`
                            of the Python loading   
                            code                    
  ------------------------------------------------------------------------------

*The example values are illustrative. Actual IDs, timestamps, counts,
statuses, errors, and code versions must be taken from the real
execution. The current Data Load specification identifies the Python
module as `pipeline.load` but does not state a deployed version number.*

### 6.2 Example Load Log Record

The following is an example of one table's load record. Equivalent
records should be maintained for each target table or at the batch level
with table-level counts available.

  Metadata                Example Recorded Value
  ----------------------- ----------------------------
  Pipeline Run ID         `LOAD_20261115_0400`
  Transformation Run ID   `TRN_20261115_0300`
  Batch ID                `BATCH_20261114`
  Batch Window            `2026-11-14 to 2026-11-14`
  Target Table            `feed_records`
  Load Type               `INCREMENTAL`
  Load Start              `2026-11-15 04:00:02`
  Load End                `2026-11-15 04:03:41`
  Load Duration           `219 seconds`
  Records Received        `250`
  Records Inserted        `230`
  Records Updated         `20`
  Records Rejected        `0`
  Pre-Load Result         `PASS`
  Post-Load Result        `PASS`
  Final Status            `SUCCESS`
  Error Code / Message    `NULL`
  Load Code Version       `v1.0.0`

### 6.3 Log Status Definitions

  -----------------------------------------------------------------------
  Status                  Meaning                 Action
  ----------------------- ----------------------- -----------------------
  `SUCCESS`               All required writes and Record completion and
                          critical validation     allow the batch to
                          checks completed        proceed to the
                          successfully            acceptance and handover
                                                  step

  `WARNING`               A non-critical issue    Record the warning and
                          requires attention      hold publication for
                                                  review

  `FAILED`                A critical error        Record the error, roll
                          prevented successful    back uncommitted work,
                          loading or validation   and stop the batch
  -----------------------------------------------------------------------

### 6.4 How Metadata and Logs Are Used

  ------------------------------------------------------------------------
  Purpose                             Use in PrepAPig
  ----------------------------------- ------------------------------------
  Monitoring                          Track batch status, target table,
                                      load duration, and
                                      received/inserted/updated/rejected
                                      counts

  Troubleshooting                     Identify the failed table, error
                                      code, error message, and validation
                                      check associated with a problem

  Auditing                            Review when a batch was processed,
                                      which approved handover was used,
                                      and what result was recorded

  Data lineage                        Trace target data through `run_id`,
                                      `transformation_run_id`, `batch_id`,
                                      and `batch_window`

  Recovery                            Identify an incomplete or failed
                                      batch and determine which approved
                                      handover and run need to be retried

  Reconciliation                      Compare received, inserted, updated,
                                      and rejected counts and verify the
                                      loaded summaries against the
                                      transformed summary files
  ------------------------------------------------------------------------

Logs must not contain database passwords, API keys, or connection
secrets. Credentials remain in protected environment variables or the
approved secrets-management mechanism described in the current Data Load
design.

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