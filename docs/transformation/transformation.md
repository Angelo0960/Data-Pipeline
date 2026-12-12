# Stage 2: Data Transformation Documentation

## Objective

The goal of Stage 2 is to transform the validated dataset handed over from the Extraction Stage into a cleaned, standardized, and business-ready dataset. The transformation process must be documented, traceable, and validated before Stage 2 is marked complete. Supabase REST/RPC Loading is a separate follow-on stage outside the BAT 405 midterm scope; automatic invocation is implemented, while destination setup and live database validation remain prerequisites.

This document describes the transformation process for the PrepAPig Batch Data Pipeline. The BAT 405 midterm deliverable covers **Stage 1: Extraction** and **Stage 2: Transformation** only. Supabase REST/RPC Loading and recurring scheduling are separate post-midterm stages; automated handoff is implemented but requires configured destination infrastructure, manually installed RPC functions, and live validation. Neither changes the midterm scope. The pipeline processes five datasets: `pig_batches`, `feed_records`, `vaccination_records`, `expenses`, and `market_price_reports`. Authentication credentials, passwords, API keys, access tokens, and unrelated profile information are outside the transformation scope.

## Repository implementation status

The current code implements an on-demand handover-to-transformation flow. It accepts only an approved handover, reads the supplied CSV files without re-querying the source, writes run-scoped outputs under `pipeline/data/transformed/<pipeline_run_id>/` by default, and records quality and audit information. A NULL `expenses.batch_id` is retained as farm-level data and reported separately in `farm_expense_summary.csv`.

The Supabase REST/RPC loading module is available through `pipeline/load.py` (`python -m pipeline.load`) and its modular implementation under `pipeline/loading/`. The transformation orchestrator automatically invokes loading for an approved run by default; pass `--no-load` to produce files without database writes. Install and verify the reviewed Pipeline RPC migration before use. No live Supabase load has been verified. The optional Node.js Cron scheduler in `scheduler.js` runs Extraction → Transformation → Load when explicitly started with `PREPAPIG_DAILY_TIME` and `PREPAPIG_TIMEZONE`. See [`docs/loading/loading.md`](../loading/loading.md) and [`docs/scheduling.md`](../scheduling.md) for their contracts; neither is part of the BAT 405 midterm scope.


---

## 1. Transformation Input and Processing Specification

### 1.1 Input Source

Stage 2 receives the validated output from Extraction Stage. It must use the handover package and must not re-extract records from the PrepAPig source system.

| Item | Specification |
|---|---|
| Pipeline | PrepAPig Batch Data Pipeline |
| Input handover | Approved Extraction Stage extracted dataset, extraction metadata, and validation results |
| Input format | CSV files |
| Input files | `pig_batches.csv`, `feed_records.csv`, `vaccination_records.csv`, `expenses.csv`, and `market_price_reports.csv` |
| Extraction log | `pipeline/data/extraction/extraction.log` |
| Extraction audit metadata | `pipeline/data/extraction/audit/<pipeline_run_id>.json` |
| Metadata received | Pipeline run ID, table name, extraction timestamps, extraction status, record counts, extraction window, validation result, error message, and extraction duration, where recorded |
| Expected handover status | `APPROVED`; only approved extraction output proceeds automatically |
| Extraction run ID | Read from the Extraction Stage metadata field `pipeline_run_id`; an example format is `PREPAPIG_20261004_230000` |
| Batch window | Use the `window_start` and `window_end` recorded in the extraction metadata for each table |
| Input location | The Extraction Stage output directory or configured handover location containing the CSV files and metadata. The exact deployed path is environment-specific and is not specified in the supplied documents. |

The extraction window follows the Extraction Stage incremental logic:

```text
window_start < created_at <= window_end
```

The Stage 2 process records the received extraction run ID and window in its transformation log so that transformed output can be traced back to the exact extraction handover.

### 1.2 Batch Processing Method

| Item | Specification |
|---|---|
| Transformation technology | Pure Python, consistent with the documented pipeline architecture |
| Scheduler | Optional Node.js Cron process; the daily clock time and IANA timezone are required configuration values and no schedule is hard-coded |
| Frequency | Daily when the Node.js scheduler is running with approved `PREPAPIG_DAILY_TIME` and `PREPAPIG_TIMEZONE` settings; otherwise on demand |
| Batch size | All records in the five approved CSV files for the received extraction run and its recorded extraction window |
| Processing mode | Batch transformation |
| Failed batch handling | Log the failure, keep the input handover unchanged, and rerun the same extraction run after resolving the issue |
| Idempotency | The transformation should be designed to be idempotent: rerunning the same input run must not create duplicate transformed records. Use stable source IDs and replace or upsert the output for the same run rather than blindly appending duplicates. |
| Watermark handling | Stage 2 must not change the Extraction Stage extraction watermark. Extraction Stage updates that watermark only after its own successful extraction and handover. Stage 2 records its own success or failure independently. |

A batch should begin only after the input files and metadata are present and the Extraction Stage extraction is marked `APPROVED`. Before transforming, Stage 2 checks that all five expected files can be read, their expected columns are present, and their record counts agree with the handover metadata where those counts are available.

### 1.3 Transformation Scope

| Input table/file | Fields to clean or standardize | Derived fields or calculations | Output purpose |
|---|---|---|---|
| `pig_batches.csv` | `id`, `batch_code`, `breed`, `status`, `pig_count`, `start_weight`, `current_weight`, `date_acquired`, `created_at` | Optional calculated weight difference: `current_weight - start_weight`, only when both values are valid | Standardized pig batch master data |
| `feed_records.csv` | `id`, `batch_id`, `feed_type`, `quantity_kg`, `feeding_date`, `feeding_time`, `created_at` | Total feed quantity by batch for the processed batch window; calculate only after validating units and relationships | Clean feed records and batch-level feed summaries |
| `vaccination_records.csv` | `id`, `batch_id`, `vaccine_name`, `vaccination_date`, `next_due_date`, `administered_by`, `dosage`, `notes`, `status`, `created_at` | Optional due-status indicator based on `next_due_date` and the processing date, if approved as a business rule | Standardized vaccination history and schedule data |
| `expenses.csv` | `id`, optional `batch_id`, `expense_type`, `amount`, `expense_date`, `description`, `created_at` | Batch-linked totals by batch; NULL-`batch_id` farm costs summarized separately by expense type | Clean expense details, `expense_summary.csv`, and `farm_expense_summary.csv` |
| `market_price_reports.csv` | `id`, locations, `price_min`, `price_max`, `price_unit`, `reported_date`, summary, source evidence, status, checked/expiry timestamps, and `created_at` | Classify reports from their summary; select the latest unexpired valid liveweight hog report; calculate bounded batch/farm revenue estimates from the reported price range | Standardized `market_price_reports_transformed.csv` plus traceable revenue and profit estimates |
| All five files | Key fields, nulls, duplicates, whitespace, date and numeric formats, valid values, and foreign-key relationships | Record counts and rejected-record counts for audit | Validated transformed datasets and a transformation report |

The original identifiers (`id`, `batch_code`, and `batch_id`) must be preserved to maintain traceability and the relationships between pig batches and their related feed, vaccination, and expense records.

### 1.4 Dependencies and Assumptions

1. The Transformation Stage receives the five CSV files from an **approved** Extraction Stage handover; it does not query Supabase or re-extract source records.
2. `pig_batches` is processed first because it is the parent dataset for the feed, vaccination, and expense tables; market-price reports are independently validated.
3. `feed_records`, `vaccination_records`, and `expenses` are processed after the parent batch data is checked.
4. `feed_records` and `vaccination_records` must reference an existing `pig_batches.id` through `batch_id`. An expense with a non-NULL `batch_id` must also reference an existing batch; a NULL `expenses.batch_id` is valid farm-level data, remains NULL in the detail output, and is summarized separately by `expense_type`.
5. The source schema and field names follow the Extraction Stage data contract. Unexpected missing columns or incompatible data types cause the batch to fail or be held for review.
6. The `created_at` field and Extraction Stage extraction window are used for lineage and handover checks. Business dates such as `feeding_date`, `vaccination_date`, and `expense_date` must not be substituted for the extraction watermark without an approved rule.
7. Late-arriving records created after the current extraction window are expected to appear in a later Extraction Stage batch. Stage 2 must retain the run and window metadata for each processed batch.
8. The supplied documents do not define a deployed input directory, exact daily clock time, actual run ID, or actual data-quality counts. These values must be taken from the run configuration and handover metadata rather than invented.
9. User credentials, passwords, API keys, access tokens, and unrelated user profile data remain excluded.

---

## 2. Data Profiling and Issue Identification

### 2.1 Profiling Procedure

Before applying cleaning rules, the Python transformation process profiles each input CSV and records:

- Total number of rows and number of columns.
- Missing or blank values by column.
- Duplicate values in primary keys and duplicate business identifiers such as `batch_code`.
- Duplicate full records, where applicable.
- Invalid or inconsistent numeric values.
- Invalid or mixed date/time formats.
- Leading/trailing whitespace and inconsistent text case.
- Unexpected category or status values.
- Invalid foreign-key references in `batch_id`.
- Record counts before transformation, after transformation, and in quarantine.
- Any schema mismatch or unreadable input file.

### 2.2 Data Quality Issue Register

The table below is a **profiling checklist**. The examples are illustrative values to help identify issues; they are not confirmed observations from the supplied files. Replace “To be measured” with the actual count and percentage after profiling.

| Table/file | Column affected | Issue type | Example | Affected records | Planned treatment |
|---|---|---|---|---|---|
| `pig_batches.csv` | `id` | Missing, invalid, or duplicate primary key | Blank/invalid ID; repeated UUID | To be measured | Quarantine invalid IDs and conflicting ID groups; retain one exact copy and count the duplicate; see C-01/C-02 |
| `pig_batches.csv` | `batch_code` | Missing, duplicate, or extra whitespace | ` BATCH-001 `; repeated `BATCH-001` | To be measured | Trim whitespace; quarantine blanks and every collision member; see C-03/C-06 |
| `pig_batches.csv` | `pig_count` | Missing, non-integer, or invalid value | Blank; `five`; `-3` | To be measured | Validate as a non-negative integer; quarantine invalid records; see C-04/C-05 |
| `pig_batches.csv` | `start_weight`, `current_weight` | Invalid numeric value or implausible negative value | `abc`; `-12.50` | To be measured | Validate decimal precision and range; quarantine invalid or negative weights; see C-05 |
| `pig_batches.csv` | `date_acquired`, `created_at` | Invalid or inconsistent date format | `10/04/2026`; malformed timestamp | To be measured | Parse and standardize valid values; quarantine invalid dates/timestamps; see C-07 |
| `pig_batches.csv` | `breed`, `status` | Whitespace or unclassified category | ` landrace `; observed status values | To be measured | Trim text; profile category frequency and compare only with an approved vocabulary; see C-06/C-09 |
| `feed_records.csv` | `id` | Missing, invalid, or duplicate primary key | Blank/invalid ID; repeated UUID | To be measured | Quarantine invalid IDs/conflicting groups; retain one exact copy; see C-01/C-02 |
| `feed_records.csv` | `batch_id` | Missing or orphan foreign key | Blank ID; UUID absent from `pig_batches.id` | To be measured | Quarantine record and report missing parent; see R-01 |
| `feed_records.csv` | `feed_type` | Missing value, whitespace, or unclassified category | Blank; ` Starter `; observed feed types | To be measured | Quarantine missing required values, trim text, and profile categories; see C-04/C-06/C-09 |
| `feed_records.csv` | `quantity_kg` | Invalid or negative quantity | `abc`; `-2.00` | To be measured | Validate decimal precision and range; quarantine invalid records; see C-05 |
| `feed_records.csv` | `feeding_date`, `feeding_time` | Invalid or inconsistent date/time | `04-10-2026`; `25:90` | To be measured | Standardize valid values and quarantine unparseable values; see C-07 |
| `vaccination_records.csv` | `id` | Missing, invalid, or duplicate primary key | Blank/invalid ID; repeated UUID | To be measured | Quarantine invalid IDs/conflicting groups; retain one exact copy; see C-01/C-02 |
| `vaccination_records.csv` | `batch_id` | Missing or orphan foreign key | Blank ID; UUID absent from `pig_batches.id` | To be measured | Quarantine record and report missing parent; see R-01 |
| `vaccination_records.csv` | `vaccine_name` | Missing value, whitespace, or unclassified category | Blank; ` vaccine A `; observed vaccine names | To be measured | Quarantine missing required values, trim text, and profile categories; see C-04/C-06/C-09 |
| `vaccination_records.csv` | `vaccination_date`, `next_due_date` | Invalid date or inconsistent format | `31/31/2026`; mixed date formats | To be measured | Standardize valid dates; quarantine invalid values under the required/optional field policy; see C-07 |
| `vaccination_records.csv` | `status` | Unclassified status | Observed status values | To be measured | Profile counts and compare with an approved vocabulary; do not guess mappings; see C-09 |
| `expenses.csv` | `id` | Missing, invalid, or duplicate primary key | Blank/invalid ID; repeated UUID | To be measured | Quarantine invalid IDs/conflicting groups; retain one exact copy; see C-01/C-02 |
| `expenses.csv` | `batch_id` | Orphan foreign key (NULL is valid for farm-level costs) | UUID absent from `pig_batches.id` | To be measured | Preserve NULL as farm-level expense and summarize separately; quarantine a non-NULL orphan reference; see R-01 |
| `expenses.csv` | `expense_type` | Missing value, whitespace, or unclassified category | Blank; ` Feed `; observed expense types | To be measured | Quarantine missing required values, trim text, and profile categories; see C-04/C-06/C-09 |
| `expenses.csv` | `amount` | Invalid, negative, or non-numeric amount | `abc`; `-25.00` | To be measured | Validate decimal precision and range; quarantine invalid amounts unless an approved adjustment rule applies; see C-05 |
| `expenses.csv` | `expense_date`, `created_at` | Invalid or inconsistent date format | `10/04/2026`; malformed timestamp | To be measured | Standardize valid values; quarantine invalid dates/timestamps; see C-07 |
| All files | Entire record | Exact duplicate rows | Same record repeated in the file | To be measured | Retain one identical copy and count removed copies; see C-02 |

### 2.3 Profiling Results Status

No actual CSV contents or profiling output are included in this documentation, so the examples above are not claims about observed source data. For each real run, `data_quality_report.csv` records the table, metric/rule, column or category, sample values, count, affected percentage, planned treatment, and severity. Category frequencies are reported as observed values, not labeled “unexpected,” until the owner supplies an approved vocabulary. The report must be generated from the actual input files before cleaning results are reviewed.

---


## 3. Cleaning Summary

The transformation applies the detailed rule register in the **Data Cleaning Rules** section below. In brief, missing/invalid required values and orphan relationships are quarantined; permitted optional NULLs are preserved; whitespace is trimmed without changing meaningful text; exact duplicate copies are counted and reduced to one retained row; and conflicting primary-key or batch-code groups are quarantined in full. No IDs, amounts, categories, or relationships are invented. The rule register is the single source of truth for rule IDs and actions.

### Missing-Value and Relationship Policy

- Missing required values are quarantined; no arbitrary defaults are substituted.
- Optional values remain NULL when allowed by the source contract.
- A NULL `expenses.batch_id` is valid farm-level data and is summarized separately.
- Missing or orphan required batch relationships are quarantined with their source and rule details.

### Duplicate Policy

- Exact copies with identical ID and field values: retain one, count the extra copies as removed.
- Same ID with differing values: quarantine every row sharing that ID.
- Duplicate `batch_code` after trimming: quarantine every batch in the collision group.
- Do not select a “latest” record or merge batches without an approved source rule.

## 4. Standardization and Data Type Rules

The following rules standardize field names, formats, and data types to match the target PostgreSQL schema and support consistent downstream processing.

| Rule ID | Field / Data | Standardization Rule |
|---|---|---|
| S-01 | Identifiers (`id`, `batch_id`) | Use UUID format consistently for primary and foreign keys. |
| S-02 | `batch_code` | Store as text (`VARCHAR(50)`); trim spaces and preserve the batch code's meaningful characters. |
| S-03 | Counts (`pig_count`) | Convert to integer; reject or quarantine non-integer values. |
| S-04 | Weights | Store `start_weight` and `current_weight` as `DECIMAL(10,2)`. |
| S-05 | Feed quantity | Store `quantity_kg` as `DECIMAL(10,2)`. |
| S-06 | Expenses | Store `amount` as `DECIMAL(10,2)` and validate numeric values. |
| S-07 | Dates and timestamps | Dates use `YYYY-MM-DD`; timestamps use ISO 8601 format with timezone information where available. |
| S-08 | Feeding time | Standardize `feeding_time` to `HH:MM` (24-hour format) when present. |
| S-09 | Text fields | Trim leading/trailing whitespace and apply consistent text formatting without changing the meaning of source values. |
| S-10 | Column names | Use `snake_case` consistently across tables and fields. |

### Type Conversion and Validation

- Convert source values only when the conversion is valid and does not change their meaning.
- Invalid date, time, numeric, or UUID values are recorded as validation errors.
- Preserve source values in the extraction/staging layer when possible to support troubleshooting.
- Do not round numeric values beyond the precision defined by the target field without documenting the conversion.

## 5. Business Transformation Rules

Business transformations prepare the cleaned and standardized records for reporting and analysis while preserving the meaning of the source data.

| Rule ID | Transformation | Description / Output |
|---|---|---|
| D-01 | Weight Change | If required by reporting, calculate `weight_change = current_weight - start_weight` for a batch with valid weights. |
| D-02 | Feed Summary | Aggregate feed records by batch, such as total `quantity_kg` per `batch_id`. |
| D-03 | Expense Summary by Batch | Aggregate only batch-linked expense `amount` values by `batch_id`; farm-level rows are excluded from this batch summary. |
| D-04 | Farm-Level Expense Summary by Type | Aggregate NULL-`batch_id` expense amounts by `expense_type` and include a record count in `farm_expense_summary.csv`. |
| D-05 | Vaccination Due Indicator | If required by reporting, derive a due indicator from `next_due_date` relative to the reporting date. |
| D-06 | Batch and Child-Record Relationship | Join feed, vaccination, and batch-linked expense records to their parent using `batch_id`; preserve farm-level expenses without a batch join. |
| D-07 | Filtering and Reporting Controls | Exclude invalid/quarantined records from analytical outputs and document the applied filters. |

### 5.1 Transformation Controls

- Aggregations are calculated only from validated records.
- Batch-level summaries use `batch_id` as the grouping key; farm-level expenses are grouped separately by `expense_type`.
- Date-based indicators use a documented reporting date/time.
- Derived fields are not treated as source fields; their formulas and assumptions are documented.
- Transformation errors are logged and do not silently alter source records.

### 5.2 Output and Traceability

- Each transformation should be reproducible from the cleaned source/staging data.
- The ETL process should retain enough metadata to identify the extraction run and transformation result.
- Records excluded from outputs should have a documented reason, such as validation failure or missing parent batch.

---

## 6. Relationship and Referential Integrity Rules

The documented parent-child structure is:

```text
pig_batches (1)
    ├── feed_records (many)
    ├── vaccination_records (many)
    └── expenses (many)
```

| Rule ID | Check | Required treatment |
|---|---|---|
| R-01 | `feed_records` and `vaccination_records` require a valid `batch_id`; a non-NULL expense `batch_id` must also reference a valid `pig_batches.id` | Quarantine orphan records and log the missing parent reference. Preserve NULL expense `batch_id` as valid farm-level data; do not assign a different batch ID automatically. |
| R-02 | `pig_batches.id` and all child-table `id` values must be unique within their respective tables | Hold the affected dataset if conflicting IDs are found. |
| R-03 | `pig_batches.batch_code` must be unique after trimming whitespace | If trimming creates a collision, hold the conflicting records for review. |
| R-04 | Parent batch data must be validated before child records are joined or aggregated | Process `pig_batches` first, then validate `feed_records`, `vaccination_records`, and `expenses`. |

---

## 7. Transformation Validation and Acceptance Criteria

Stage 2 validates the transformed output before marking the run ready for its documented handover. It does not load the output into a destination database.

| Validation check | Severity | Acceptance criteria | Action if failed |
|---|---|---|---|
| Input handover status | Critical | Extraction Stage handover is `APPROVED` | Stop processing and request an approved handover |
| Input files and schema | Critical | All five CSV files and required metadata are readable and contain the documented columns | Fail the run; do not publish partial output |
| Primary-key uniqueness | Critical | Accepted output contains no missing or duplicate IDs | Quarantine invalid rows; conflicting ID groups are all quarantined |
| Business identifier uniqueness | Critical | `batch_code` is present and unique after trimming | Quarantine blank codes and all colliding batch rows |
| Numeric validation | High | Accepted numeric fields are finite, in range, and use approved precision | Quarantine invalid values and record the rule/reason |
| Date/time validation | High | Accepted dates and timestamps parse and satisfy the extraction-window rule | Quarantine invalid/out-of-window rows |
| Referential integrity | Critical | Every accepted required child reference points to an accepted batch; NULL expense `batch_id` remains valid | Quarantine missing or orphan child rows |
| Count reconciliation | Critical | Per table, input = accepted + quarantined + exact duplicate copies removed | Fail validation if counts do not balance |
| Aggregation validation | High | Summary totals reconcile to the accepted detail records | Fail validation and investigate |
| Idempotency and rerun | High | Re-running the same extraction run replaces its output rather than appending duplicates | Do not hand over until repeat behavior is safe |
| Audit and traceability | High | Run IDs, windows, row counts, applied rules, quarantine reasons, and errors are recorded | Hold handover until traceability is complete |

The automatic-approval rejection-rate threshold is **0% per table**: any quarantined row requires `WARNING / MANUAL REVIEW`, and no quarantined bundle is automatically approved. This conservative threshold avoids silently approving data loss until the project owner approves a different tolerance. Quarantine rows include `pipeline_run_id` (the processing batch), `table_name`, source row and ID, `batch_id` when applicable, rule ID, field, reason, and original record data.

### Acceptance Status

- **PASS:** Required validations succeed and output is ready for handover.
- **WARNING / MANUAL REVIEW:** A non-critical issue requires review before the affected data is approved.
- **FAIL:** A critical schema, identity, completeness, or processing error prevents safe handover.

A dataset with quarantined records may proceed only if the project team approves partial acceptance, the rejected records are documented, and all accepted records pass the required validation checks. Otherwise, the batch remains on hold.

---

## 8. Transformation Metadata and Logging

Stage 2 must produce a transformation log for each run. The log links the input handover to the transformed output and records decisions made during processing.

### 8.1 Required Metadata Fields

| Metadata field | Purpose / example |
|---|---|
| `transformation_run_id` | Unique identifier for the transformation execution |
| `pipeline_run_id` | Extraction Stage extraction run ID, such as `PREPAPIG_20261004_230000` |
| `table_name` | `pig_batches`, `feed_records`, `vaccination_records`, or `expenses` |
| `window_start` | Extraction window start from Extraction Stage metadata |
| `window_end` | Extraction window end from Extraction Stage metadata |
| `transformation_start` | Date/time transformation begins |
| `transformation_end` | Date/time transformation finishes |
| `transformation_status` | `PASS`, `WARNING`, or `FAIL` |
| `input_records` | Number of rows read from the input file |
| `output_records` | Number of accepted transformed detail rows |
| `quarantined_records` | Number of rows excluded for data-quality reasons |
| `duplicates_removed` | Number of exact duplicate copies removed under the documented rule |
| `rules_applied` | Cleaning, standardization, relationship, and derivation rule IDs applied |
| `rejection_policy` | Per-table quarantined percentage and the automatic-approval rejection-rate threshold/action |
| `output_location` | Configured path or destination for the transformed output |
| `error_message` | Safe diagnostic message; must not contain credentials or secrets |
| `transformation_duration` | Elapsed processing time |

### 8.2 Logging and Traceability

1. Read the Extraction Stage `pipeline_run_id`, table names, extraction window, validation result, and record counts.
2. Assign a unique `transformation_run_id`.
3. Record input counts before processing.
4. Record each rule applied and the number of records affected.
5. Record accepted, quarantined, duplicate, and output counts.
6. Record the output location, status, timestamps, and safe error details.
7. Keep the Extraction Stage extraction metadata unchanged and link it to the Stage 2 log using `pipeline_run_id`.
8. Never write passwords, API keys, access tokens, or database connection secrets to transformation logs.

### 8.3 Repository Output Paths

The repository uses `pipeline/data/` as the default data root. Every extraction progress and result log entry is appended to the fixed `pipeline/data/extraction/extraction.log`; machine-readable extraction metadata is stored under `<data-dir>/extraction/audit/`. Raw and transformed run outputs are kept under `<data-dir>/raw/<pipeline_run_id>/` and `<data-dir>/transformed/<pipeline_run_id>/` respectively. `PIPELINE_DATA_DIR` or `--output-dir` can override the data root without moving the extraction log.

These paths describe the current repository defaults.

---

## 9. Failure Handling, Recovery, and Idempotency

1. **Missing or unapproved handover:** Stop the transformation and record the missing file or non-approved extraction status.
2. **Schema mismatch:** Do not guess column meanings or silently drop required columns. Record the mismatch and request review.
3. **Temporary processing failure:** Record the error and rerun the same input handover after the cause is corrected.
4. **Invalid records:** Quarantine affected records with their source ID, file name, rule ID, and reason.
5. **Conflicting duplicate IDs:** Hold the affected dataset for investigation rather than arbitrarily selecting a record.
6. **Partial output:** Write to a temporary output location first. Publish the transformed files only after validation succeeds, so an interrupted run is not mistaken for a complete output.
7. **Safe rerun:** Use the same `pipeline_run_id` and stable source IDs to identify records. Replace or upsert output associated with that run instead of appending another copy.
8. **Independent checkpoints:** Do not advance or modify the Extraction Stage extraction watermark from Stage 2. The transformation log records its own completion status.
9. **Recovery verification:** After rerunning, compare input, accepted, quarantined, and output counts and repeat the validation checks before marking the run as `PASS`.

The same approved input and rule configuration should produce the same transformed detail records and summary results. Any changes to transformation rules should be versioned or recorded in the log so that results can be reproduced.

---

## 10. Stage 2 Output Handover (Future Loading Boundary)

The Transformation Stage writes validated, traceable output files for the next approved stage. For the BAT 405 midterm, the acceptance boundary is the Stage 2 output bundle; PostgreSQL loading is not part of this deliverable and remains disabled.

| Handover item | Description |
|---|---|
| Transformed pig batches | Cleaned and standardized `pig_batches` records |
| Transformed feed records | Cleaned feed details with valid batch relationships |
| Transformed vaccination records | Cleaned vaccination details with standardized dates and values |
| Transformed expenses | Cleaned expense details with valid batch relationships |
| Summary outputs | Approved feed and expense summaries, if generated |
| Data-quality report | Profiling findings, counts, applied rules, and quarantined-record reasons |
| Transformation log | Run IDs, extraction window, counts, rules applied, status, output location, and errors |
| Acceptance status | `PASS`, or approved `WARNING / MANUAL REVIEW` according to project policy |

Before handover, confirm that the output schema is documented, all required validation checks have been completed, counts reconcile, and each output can be traced to the Extraction Stage `pipeline_run_id` and extraction window.

---


## 3. Data Cleaning Rules

### 3.1 Purpose

Data cleaning removes or isolates invalid, incomplete, duplicated, or inconsistent records before they are used for business calculations and reporting. The five datasets covered by this stage are `pig_batches`, `feed_records`, `vaccination_records`, `expenses`, and `market_price_reports`.

Cleaning is performed only on the approved CSV handover received from the Extraction Stage. The original source identifiers are preserved. No record is silently deleted: every rejected or quarantined record is counted and recorded in the data-quality report and transformation log.

A **quarantined record** is excluded from the business-ready output until it has been corrected or approved for use. The quarantine entry records the source file, source record ID when available, rule ID, reason, and transformation run ID.

### 3.2 Cleaning Rule Register

| Rule ID and name | Target | Condition | Action | Justification |
|---|---|---|---|---|
| **C-01 — Missing Primary Key** | `id` in all five tables | The primary key is null, blank, or cannot be interpreted as a valid UUID. | Quarantine the affected record. Do not generate a replacement ID. | The source ID is needed to identify and trace each record reliably. |
| **C-02 — Duplicate Primary Key** | `id` in all five tables | The same ID occurs more than once in a table. | If all field values match, retain the first copy and count later copies as exact duplicates removed. If values differ, quarantine every row in the conflicting ID group with its source row, ID, rule, reason, and run ID; do not retain an arbitrary “first” row. | Prevents conflicting facts from being accepted based on file order. |
| **C-03 — Duplicate Batch Code** | `pig_batches.batch_code` | A batch code is blank after trimming, or two records have the same batch code after trimming. | Trim surrounding whitespace. Quarantine blank values and every row in a post-trim collision group; require manual review before any of those batches are accepted. | `batch_code` is a unique business identifier in the source schema. |
| **C-04 — Missing Required Values** | Required columns: `pig_batches.batch_code`, `pig_batches.pig_count`, `feed_records.batch_id`, `feed_records.feed_type`, `feed_records.quantity_kg`, `feed_records.feeding_date`, `vaccination_records.batch_id`, `vaccination_records.vaccine_name`, `vaccination_records.vaccination_date`, `expenses.expense_type`, `expenses.amount`, and `expenses.expense_date` | A required value is null or blank. | Quarantine the affected record. A NULL `expenses.batch_id` is valid farm-level data, not a missing required value. | Avoids inventing batch, feed, vaccination, or expense information. |
| **C-05 — Invalid Numeric Values** | `pig_batches.pig_count`, `pig_batches.start_weight`, `pig_batches.current_weight`, `feed_records.quantity_kg`, `expenses.amount` | A value cannot be converted to its expected numeric type, is outside the basic permitted range, or has more precision than the approved output precision. | Require `pig_count` to be a non-negative whole number. Require weights and feed quantity to be non-negative decimals. Quarantine non-numeric or negative values. For `expenses.amount`, quarantine negative values unless the project team approves a documented refund or adjustment rule. Do not silently round excess precision. | Prevents invalid counts, weights, quantities, and expense values from distorting reports. |
| **C-06 — Whitespace and Invalid Text** | Text fields in all five tables, including `batch_code`, `breed`, `status`, `feed_type`, `vaccine_name`, `administered_by`, `expense_type`, `price_unit`, `summary`, `sources`, `notes`, and `description` | A text value contains leading or trailing whitespace or consists only of whitespace. | Trim leading and trailing whitespace. Treat whitespace-only required values as missing and quarantine the record under C-04. Preserve meaningful internal spaces and punctuation. | Prevents false mismatches while preserving the original meaning of names and descriptions. |
| **C-07 — Invalid Date or Time** | `date_acquired`, `feeding_date`, `feeding_time`, `vaccination_date`, `next_due_date`, `expense_date`, and `created_at` | A date or time cannot be parsed unambiguously, or a required date is missing. | Quarantine records with invalid required dates or times. An invalid optional date such as `next_due_date` may remain null only if the source contract permits it; record the issue. Do not guess between ambiguous date formats. | Keeps time-based reports accurate and prevents incorrect scheduling information. |
| **R-01 — Orphan Child Record** | Required `batch_id` in `feed_records` and `vaccination_records`; non-NULL `expenses.batch_id` | A required child `batch_id` is missing, or a supplied `batch_id` does not match an accepted `pig_batches.id`. | Quarantine the affected record and log the unmatched `batch_id`. Preserve a NULL expense `batch_id` as farm-level data. | Maintains valid parent-child relationships without discarding legitimate farm costs. |
| **C-09 — Unclassified Category or Status** | `pig_batches.status`, `vaccination_records.status`, `breed`, `feed_type`, `vaccine_name`, and `expense_type` | The source value is not present in an approved reference list; no approved category vocabulary is currently configured. | Profile each observed value with count, sample, and affected percentage. Treat values as unclassified for review, not automatically “unexpected”; preserve them and do not map or quarantine solely for being unfamiliar until an approved reference list exists. | Prevents guessed category mappings and makes the missing reference-data decision explicit. |
| **C-10 — Schema or Required-Column Failure** | All five input files | A file is unreadable, a required column is absent, or the received structure is incompatible with the documented schema. | Stop or hold the batch. Record the file and schema error. Do not silently drop columns or continue with partial input. | Ensures that the transformation uses the agreed Extraction Stage data contract. |

### 3.3 Missing and Null Value Policy

The source schema identifies required fields through `NOT NULL` constraints. The transformation stage applies the following policy:

- **Required fields:** Missing or blank values are not replaced with invented values. The affected record is quarantined.
- **Optional fields:** Fields such as `breed`, `start_weight`, `current_weight`, `date_acquired`, `next_due_date`, `administered_by`, `dosage`, `notes`, and `description` may remain null where permitted by the source schema.
- **Default values:** Source defaults such as `pig_batches.status = 'Active'` and `vaccination_records.status = 'Completed'` are not re-applied to missing extracted values unless the Extraction Stage contract confirms that the source database supplied the default. Stage 2 must not assume a default that is not present in the handover.
- **No fabricated data:** Missing quantities, amounts, dates, IDs, and relationships must not be filled with zero, the current date, or a generated identifier.

### 3.4 Duplicate Detection and Record Retention

Duplicate checks are performed separately for each table:

1. Compare primary key `id` values within the same table.
2. If repeated IDs have identical values in every column, retain one copy and count the remaining copies as exact duplicates removed.
3. If repeated IDs have different values, quarantine every row in that conflicting ID group for review; no row is kept merely because it appeared first. No “latest record” rule is applied because the documented schema does not define an `updated_at` column.
4. Check `pig_batches.batch_code` for uniqueness after whitespace trimming. If trimming creates a collision, quarantine every row in that collision group.
5. Record duplicate counts, retained rows, quarantined group members, and the retention decision in the data-quality report.

### 3.5 Cleaning Output and Audit Requirements

For every input table, the cleaning process records:

- Input row count.
- Accepted row count.
- Quarantined row count.
- Exact duplicate copies removed.
- Rule IDs applied and number of affected records.
- Source record ID and rejection reason for each quarantined record, where an ID is available.

The reconciliation must account for every input row:

`input_records = accepted_records + quarantined_records + exact_duplicate_copies_removed`

If the counts do not reconcile, the batch must not be approved for loading.

---

## 4. Standardization and Data Type Rules

### 4.1 Purpose

Standardization makes values consistent across the five datasets while retaining the field names, identifiers, and meanings defined in the Extraction Stage contract. The output keeps the source table structure and uses the documented PostgreSQL-compatible data types.

### 4.2 Data Type and Format Rules

| Rule ID | Table and column | Source / expected type | Standard output type and format | Conversion and failure handling |
|---|---|---|---|---|
| **S-01** | `id` and `batch_id` in all applicable tables | UUID | UUID, preserving the original value | Validate UUID format without changing the identifier. Quarantine invalid or missing IDs; see C-01 and C-08. |
| **S-02** | `batch_code` | `VARCHAR(50)` | String, maximum 50 characters; trimmed | Preserve intended characters and case. Quarantine blank values and hold uniqueness collisions. |
| **S-03** | `pig_count` | `INTEGER` | Integer | Convert only valid whole-number values. Reject decimals that are not whole numbers, text values, and negative counts. |
| **S-04** | `start_weight`, `current_weight` | `DECIMAL(10,2)` | Decimal with two fractional digits | Convert valid numeric strings to decimal. Reject non-numeric and negative values. Do not silently round excess precision. |
| **S-05** | `quantity_kg` | `DECIMAL(10,2)` | Decimal with two fractional digits, in kilograms | Convert valid values to decimal. Reject non-numeric or negative quantities. Preserve the documented kilogram unit. |
| **S-06** | `amount` | `DECIMAL(10,2)` | Decimal with two fractional digits; configured as PHP | Convert valid numeric values to decimal without conversion. The source app's financial UI displays monetary amounts with `₱`; the ETL records this verified source-level currency configuration and evidence. Quarantine invalid values and negative values unless an approved adjustment rule exists. |
| **S-07** | `date_acquired`, `feeding_date`, `vaccination_date`, `next_due_date`, `expense_date` | `DATE` | `YYYY-MM-DD` | Parse valid dates and write in ISO date format. Quarantine invalid required dates. Preserve null for optional dates when allowed. |
| **S-08** | `created_at` | `TIMESTAMP` | Consistent ISO 8601 timestamp representation | Preserve the source string in output. For extraction-window comparisons, interpret timezone-naive timestamps as UTC, matching the Extraction validator; normalize offset-aware timestamps to UTC for comparison. |
| **S-09** | `feeding_time` | `VARCHAR(20)` | 24-hour `HH:MM` or `HH:MM:SS` | Accept valid 24-hour ISO times and unambiguous 12-hour times with AM/PM, then standardize to 24-hour format. Preserve seconds when supplied; quarantine invalid values. |
| **S-10** | `breed`, `status`, `feed_type`, `vaccine_name`, `administered_by`, `expense_type` | `VARCHAR` fields as defined in the source schema | Trimmed text, preserving meaningful spelling and names | Apply case or spelling mappings only when an approved reference mapping exists. Flag unknown values for review. |
| **S-11** | `notes`, `description` | `TEXT` | Trimmed text; null allowed | Preserve the content and meaningful punctuation. Do not remove meaningful words or replace null with invented descriptions. |
| **S-12** | All columns | Source snake_case names | Retain the exact documented snake_case column names | Do not rename or silently remove source columns. Any schema change requires approval and documentation. |

### 4.3 Text and Reference Value Rules

Text standardization follows these principles:

- Remove leading and trailing whitespace from text fields.
- Preserve internal spaces, punctuation, and meaningful names.
- Normalize known status or category variants only through a mapping approved by the project team.
- Do not automatically convert all names to uppercase or title case because this may change meaningful names.
- Keep unrecognized values visible in the quality report for review.

The technical metadata documents default values of `Active` for `pig_batches.status` and `Completed` for `vaccination_records.status`. These are source defaults, not permission to replace missing values during transformation.

**Reference mapping status:** The supplied technical metadata does not provide an approved list of breed, feed type, vaccine, expense type, or status aliases. Therefore, no specific category mapping is assumed in this document. The team must approve a mapping table before such conversions are applied.

### 4.4 Numeric Precision, Units, and Currency

- `start_weight`, `current_weight`, `quantity_kg`, and `amount` use the documented `DECIMAL(10,2)` precision.
- `pig_count` remains an integer.
- Feed quantity remains measured in kilograms (`kg`).
- `expenses.amount` has no currency column. PrepAPig's financial UI renders monetary amounts with `₱`, so the transformation uses the explicit source-level `PHP` configuration in `pipeline/transformation/business_rules.py` without converting values. The CSV still cannot prove expense-period completeness.
- Values with excess decimal precision must be reviewed or rejected according to the approved precision policy. They must not be silently rounded.

### 4.5 Conversion Failure Handling

If a value cannot be converted to its target type:

1. Do not replace it with a default or guessed value.
2. Quarantine the affected record when the field is required or prevents reliable processing.
3. Record the table, column, source ID if available, rule ID, original value where safe, and conversion error.
4. If the problem affects the file schema or prevents reliable interpretation of the dataset, hold the batch for review.
5. Include the affected count in the data-quality report and transformation log.

---

## 5. Business Transformation Rules

### 5.1 Purpose

Business transformations convert the cleaned and standardized farming records into useful information for reporting and analytics. Calculations and summaries are performed only on accepted records after primary keys, numeric values, dates, and parent-child relationships have been validated.

The original source IDs are retained. Summary outputs are kept separate from detail-level records to prevent downstream users from counting the same information twice.

### 5.2 Business Rule Register

| Rule ID | Input columns | Logic or formula | Output column / dataset | Business reason |
|---|---|---|---|---|
| **B-01 — Batch Weight Change** | `pig_batches.start_weight`, `pig_batches.current_weight` | Calculate `current_weight - start_weight` only when both values are valid and non-null. Do not substitute missing weights with zero. | Optional `weight_change` in the transformed pig batch output | Shows the recorded difference between the batch's initial and current weight. |
| **B-02 — Total Feed per Batch** | `feed_records.batch_id`, `feed_records.quantity_kg` | Group accepted feed records by `batch_id` and sum `quantity_kg` within the defined extraction/reporting window. | `feed_summary.total_feed_kg`, grouped by `batch_id` | Helps measure the feed quantity recorded for each pig batch during the reporting window. |
| **B-03 — Total Expenses per Batch** | Non-NULL `expenses.batch_id`, `expenses.amount` | Group batch-linked accepted expenses by `batch_id` and sum `amount` within the defined extraction/reporting window. | `expense_summary.total_expense`, grouped by `batch_id` | Provides a batch-level view without attributing farm costs to a batch. |
| **B-04 — Farm-Level Expenses by Type** | NULL-`batch_id` `expenses.expense_type`, `expenses.amount` | Group accepted farm-level expenses by `expense_type`; calculate record count and sum `amount` within the reporting window. | `farm_expense_summary.csv` | Reports farm costs separately without inventing a batch association. |
| **B-05 — Vaccination Due Indicator** | `vaccination_records.next_due_date`, processing date | If approved by the project team, compare `next_due_date` with the processing date and assign a separate indicator such as `Overdue`, `Due`, or `Upcoming` using a documented threshold. | Optional `vaccination_due_status` | Helps identify vaccination records that may require attention. It must not overwrite the source `status`. |
| **B-06 — Batch Relationship Lookup** | `pig_batches.id`; `feed_records.batch_id`; `vaccination_records.batch_id`; non-NULL `expenses.batch_id` | Match each required or supplied child `batch_id` to `pig_batches.id`. Use the validated parent dataset as the lookup source. | Validated batch-linked rows; NULL expense rows remain farm-level | Connects only records with a real batch association to that batch. |
| **B-07 — Reporting Window Attribution** | `created_at`, `window_start`, `window_end`, `pipeline_run_id` | Retain the extraction run ID and its recorded window with the transformed output and summaries. Do not use business dates as a substitute for the extraction watermark. | Run and window metadata associated with each output | Makes each result traceable to the exact extraction batch and supports reproducible reporting. |

### 5.3 Joins and Lookup Processing

The source schema defines one parent table and three child tables:

```text
pig_batches (1)
    ├── feed_records (many)
    ├── vaccination_records (many)
    └── expenses (many)
```

The transformation stage applies the following join and lookup rules:

| Parent table | Child table | Join key | Join approach | Handling unmatched records |
|---|---|---|---|---|
| `pig_batches` | `feed_records` | `pig_batches.id = feed_records.batch_id` | Validate the child foreign key against the accepted parent IDs before reporting joins. | Quarantine the feed record under R-01. |
| `pig_batches` | `vaccination_records` | `pig_batches.id = vaccination_records.batch_id` | Validate the child foreign key against the accepted parent IDs before reporting joins. | Quarantine the vaccination record under R-01. |
| `pig_batches` | Batch-linked `expenses` | `pig_batches.id = expenses.batch_id` | Validate each non-NULL expense foreign key against accepted parent IDs before reporting joins. | Quarantine a non-NULL orphan; retain NULL `batch_id` expenses as farm-level records without joining. |

`pig_batches` is processed first. Child records are checked against the accepted parent IDs before they are joined or aggregated. The transformation must not assign an unmatched child record to a different batch.

For detail-level outputs, retain the original child rows and their `batch_id`. If a combined reporting view is created, use the validated relationship and keep the detail and summary datasets clearly separated.

### 5.4 Aggregation Rules

| Summary dataset | Grouping level | Measure | Aggregation | Window |
|---|---|---|---|---|
| `feed_summary.csv` | `batch_id` | `quantity_kg` | Sum | Defined extraction/reporting window |
| `expense_summary.csv` | Non-NULL `batch_id` | `amount` | Sum | Defined extraction/reporting window |
| `farm_expense_summary.csv` | `expense_type` for NULL-`batch_id` rows | `amount` and record count | Sum and count | Defined extraction/reporting window |

Only accepted, validated detail records are included in the summaries. Each summary must retain or be associated with `pipeline_run_id`, `window_start`, and `window_end`. Summary totals must be checked against the accepted detail records before handover.

### 5.5 Filtering and Conditional Logic

The Extraction Stage applies the technical extraction window using the documented `created_at` boundary:

```text
window_start < created_at <= window_end
```

Stage 2 uses the received handover and does not re-extract records or change that watermark. Within Stage 2:

- Records failing cleaning or relationship rules are quarantined and counted.
- Exact duplicate copies are removed only under the documented duplicate rule and are counted.
- No business-status exclusion, such as excluding inactive pig batches or completed vaccination records, is applied unless the project team defines and approves that business rule.
- No cancellation or refund category is assumed because the supplied schema and technical metadata do not define such business statuses.
- Optional vaccination due indicators are generated only after the team approves the status definitions and date thresholds.

This approach ensures that business exclusions are explicit, reviewable, and reported rather than silently applied.

### 5.6 Dimensional Modeling

The supplied Lab 2 technical metadata describes operational farming tables and their relationships. It does not define a dimensional model, fact tables, dimension tables, surrogate keys, or Slowly Changing Dimension (SCD) requirements.

Therefore, Stage 2 will:

- Preserve the source UUID primary keys and foreign keys.
- Keep the five transformed detail datasets aligned with the documented source schema.
- Generate separate summary datasets only where required for reporting.
- Avoid creating surrogate keys or applying SCD Type 1 or Type 2 without an approved downstream data-model design.

### 5.7 Business Transformation Validation

Before the transformed datasets are handed to the Loading Stage, verify that:

1. `weight_change` is calculated only when both source weights are valid.
2. Feed and expense summaries include only accepted detail records.
3. Summary totals match the corresponding detail-level calculations for the same reporting window.
4. Each child record included in a join has a valid `batch_id` matching an accepted `pig_batches.id`.
5. The source IDs and relationships remain unchanged.
6. The extraction run ID and extraction window are retained for traceability.
7. Optional business rules, including vaccination due status or category mappings, have documented approval before being applied.

# 6. Transformed Data Contract and Naming Convention

This section defines the structure, data types, constraints, naming rules, and source-to-target mappings for the data produced by the PrepAPig Transformation Stage. The contract describes the data that the **Loading Stage receives** after cleaning, standardization, relationship validation, and approved business transformations.

The contract follows the documented PrepAPig source datasets: `pig_batches`, `feed_records`, `vaccination_records`, and `expenses`. It also defines the two summary outputs produced by the business transformation rules: `feed_summary` and `expense_summary`.

## 6.1 Required Output Schema

The transformed output preserves the source UUID identifiers and the parent-child relationships. Required fields must contain valid values. Optional fields may remain `NULL` where permitted by the source schema and transformation rules.

### 6.1.1 Transformed Pig Batch Dataset — `pig_batches`

| Column | Data Type | Nullable | Key / Constraint | Source or Derivation |
|---|---|---:|---|---|
| `id` | UUID | No | Primary key | `pig_batches.id`; preserve source ID |
| `batch_code` | VARCHAR(50) | No | Unique business identifier | `pig_batches.batch_code`; trim whitespace |
| `pig_count` | INTEGER | No | Non-negative whole number; apply the approved farm rule | `pig_batches.pig_count` |
| `breed` | VARCHAR(100) | Yes | — | `pig_batches.breed` |
| `status` | VARCHAR(30) | Yes | Preserve source value; map only with an approved reference list | `pig_batches.status` |
| `start_weight` | DECIMAL(10,2) | Yes | Non-negative | `pig_batches.start_weight` |
| `current_weight` | DECIMAL(10,2) | Yes | Non-negative | `pig_batches.current_weight` |
| `date_acquired` | DATE | Yes | Valid date when present | `pig_batches.date_acquired` |
| `created_at` | TIMESTAMP | No | Preserve source timestamp and timezone meaning | `pig_batches.created_at` |
| `weight_change` | DECIMAL(10,2) | Yes | Derived; only when both weights are valid and present | `current_weight - start_weight` (B-01) |

### 6.1.2 Transformed Feed Dataset — `feed_records`

| Column | Data Type | Nullable | Key / Constraint | Source or Derivation |
|---|---|---:|---|---|
| `id` | UUID | No | Primary key | `feed_records.id`; preserve source ID |
| `batch_id` | UUID | No | Foreign key to `pig_batches.id` | `feed_records.batch_id` |
| `feed_type` | VARCHAR(100) | No | Required text; trim whitespace | `feed_records.feed_type` |
| `quantity_kg` | DECIMAL(10,2) | No | Non-negative quantity in kilograms | `feed_records.quantity_kg` |
| `feeding_date` | DATE | No | Valid date | `feed_records.feeding_date` |
| `feeding_time` | TIME | Yes | Valid time when present | `feed_records.feeding_time`; standardize to 24-hour time |
| `created_at` | TIMESTAMP | No | Preserve source timestamp and timezone meaning | `feed_records.created_at` |

### 6.1.3 Feed Summary Dataset — `feed_summary`

| Column | Data Type | Nullable | Key / Constraint | Source or Derivation |
|---|---|---:|---|---|
| `batch_id` | UUID | No | Foreign key to `pig_batches.id`; summary grouping key | `feed_records.batch_id` |
| `total_feed_kg` | DECIMAL(12,2) | No | Non-negative aggregate | `SUM(quantity_kg)` grouped by `batch_id` for the defined processing window (B-02) |
| `pipeline_run_id` | VARCHAR | No | Extraction run lineage identifier | Extraction handover metadata |
| `window_start` | TIMESTAMP | No | Extraction window boundary | Extraction handover metadata |
| `window_end` | TIMESTAMP | No | Extraction window boundary | Extraction handover metadata |

### 6.1.4 Transformed Vaccination Dataset — `vaccination_records`

| Column | Data Type | Nullable | Key / Constraint | Source or Derivation |
|---|---|---:|---|---|
| `id` | UUID | No | Primary key | `vaccination_records.id`; preserve source ID |
| `batch_id` | UUID | No | Foreign key to `pig_batches.id` | `vaccination_records.batch_id` |
| `vaccine_name` | VARCHAR(100) | No | Required text; trim whitespace | `vaccination_records.vaccine_name` |
| `vaccination_date` | DATE | No | Valid date | `vaccination_records.vaccination_date` |
| `next_due_date` | DATE | Yes | Must not be earlier than `vaccination_date` when present | `vaccination_records.next_due_date` |
| `administered_by` | VARCHAR(100) | Yes | — | `vaccination_records.administered_by` |
| `dosage` | VARCHAR(100) | Yes | — | `vaccination_records.dosage` |
| `notes` | TEXT | Yes | — | `vaccination_records.notes` |
| `status` | VARCHAR(30) | Yes | Preserve source value; do not overwrite with a derived due indicator | `vaccination_records.status` |
| `created_at` | TIMESTAMP | No | Preserve source timestamp and timezone meaning | `vaccination_records.created_at` |
| `vaccination_due_status` | VARCHAR(20) | Yes | Optional derived field; apply only after business-rule approval | Derived from `next_due_date` and the documented processing date (B-05) |

### 6.1.5 Transformed Expense Dataset — `expenses`

| Column | Data Type | Nullable | Key / Constraint | Source or Derivation |
|---|---|---:|---|---|
| `id` | UUID | No | Primary key | `expenses.id`; preserve source ID |
| `batch_id` | UUID | Yes | Optional foreign key to `pig_batches.id`; NULL denotes a farm-level expense | `expenses.batch_id` |
| `expense_type` | VARCHAR(100) | No | Required text; trim whitespace | `expenses.expense_type` |
| `amount` | DECIMAL(12,2) | No | Non-negative amount; preserve numeric meaning | `expenses.amount`; standardized from source decimal |
| `expense_date` | DATE | No | Valid date | `expenses.expense_date` |
| `description` | TEXT | Yes | — | `expenses.description` |
| `created_at` | TIMESTAMP | No | Preserve source timestamp and timezone meaning | `expenses.created_at` |

### 6.1.6 Expense Summary Dataset — `expense_summary`

| Column | Data Type | Nullable | Key / Constraint | Source or Derivation |
|---|---|---:|---|---|
| `batch_id` | UUID | No | Foreign key to `pig_batches.id`; summary grouping key | `expenses.batch_id` |
| `total_expense` | DECIMAL(12,2) | No | Non-negative aggregate | `SUM(amount)` grouped by `batch_id` for the defined processing window (B-03) |
| `pipeline_run_id` | VARCHAR | No | Extraction run lineage identifier | Extraction handover metadata |
| `window_start` | TIMESTAMP | No | Extraction window boundary | Extraction handover metadata |
| `window_end` | TIMESTAMP | No | Extraction window boundary | Extraction handover metadata |

### 6.1.7 Farm-Level Expense Summary Dataset — `farm_expense_summary`

| Column | Data Type | Nullable | Key / Constraint | Source or Derivation |
|---|---|---:|---|---|
| `expense_type` | VARCHAR(100) | No | Grouping key | `expenses.expense_type` for rows whose `batch_id` is NULL |
| `record_count` | INTEGER | No | Count of included source rows | Count farm-level expense records per type |
| `total_expense` | DECIMAL(12,2) | No | Non-negative aggregate | Sum of `amount` per type |
| `pipeline_run_id` | VARCHAR | No | Extraction run lineage identifier | Extraction handover metadata |
| `window_start` | TIMESTAMP | Yes | Extraction window boundary | Extraction handover metadata |
| `window_end` | TIMESTAMP | Yes | Extraction window boundary | Extraction handover metadata |

**Schema notes**

- The five transformed detail datasets retain their source primary keys and foreign keys where defined.
- `feed_summary` and `expense_summary` are separate aggregate outputs. They do not replace the detail records.
- Summary calculations use accepted records only and are associated with the extraction run and window used to produce them.
- `weight_change` and `vaccination_due_status` are derived fields. The vaccination due indicator is included only if the business rule and processing-date definition are approved.
- The source does not contain a sales quantity or a single selling price. Financial outputs therefore use the current-weight total and the latest eligible reported liveweight-hog price range, and are explicitly flagged as estimates requiring review when evidence is incomplete.
- No dimensional warehouse model is specified; no fact tables, dimension tables, surrogate keys, or slowly changing dimensions are introduced.

## 6.2 Naming Convention

PrepAPig transformed datasets and columns use **lowercase `snake_case`**. Names must be descriptive, consistent, and traceable to the source data.

### 6.2.1 Table and Dataset Names

| Dataset | Purpose |
|---|---|
| `pig_batches` | Transformed pig batch records |
| `feed_records` | Transformed feed detail records |
| `feed_summary` | Total feed quantity summarized by batch |
| `vaccination_records` | Transformed vaccination records |
| `expenses` | Transformed expense detail records |
| `expense_summary` | Total expenses summarized by batch |

### 6.2.2 Column Naming Examples

| Naming Purpose | Convention / Example |
|---|---|
| Primary key | `id` |
| Foreign key | `<entity>_id`, such as `batch_id` |
| Descriptive fields | `batch_code`, `pig_count`, `feed_type`, `expense_type` |
| Numeric fields with units | `quantity_kg`, `total_feed_kg` |
| Date-only fields | End with `_date`, such as `feeding_date` |
| Time-only fields | End with `_time`, such as `feeding_time` |
| Timestamp fields | End with `_at`, such as `created_at` |
| Derived measures | Descriptive names, such as `weight_change` and `total_expense` |

### 6.2.3 Naming Rules

1. Use lowercase letters for table and column names.
2. Separate words with underscores; do not use spaces.
3. Avoid special characters in identifiers.
4. Use descriptive names that reflect the field's meaning.
5. Preserve source identifiers such as `id` and `batch_id`.
6. Include measurement units in field names where needed, such as `_kg`.
7. Use `_date`, `_time`, and `_at` consistently for date, time, and timestamp fields.
8. Do not introduce `dim_`, `fact_`, or `stg_` prefixes because the documented PrepAPig transformation does not define a dimensional warehouse or separate staging schema.

### 6.2.4 Key Naming Convention

The source UUID primary keys are retained as `id`. Child tables use `batch_id` as the foreign key referencing the parent batch.

```text
pig_batches.id
    ├── feed_records.batch_id
    ├── vaccination_records.batch_id
    └── expenses.batch_id (optional; NULL means farm-level)
```

Summary datasets use `batch_id` as their grouping and relationship field. No new surrogate key is required for the documented relational output.

## 6.3 Source-to-Target Mapping

The mapping below shows how source fields are cleaned, standardized, preserved, or derived for the transformed output. Rule references correspond to the cleaning rules in Section 3, standardization rules in Section 4, and business transformation rules in Section 5.

| Source Column | Target Column | Source Type | Target Type | Transformation Applied |
|---|---|---|---|---|
| `pig_batches.id` | `id` | UUID | UUID | Validate and preserve source primary key (C-01, S-01) |
| `pig_batches.batch_code` | `batch_code` | VARCHAR(50) | VARCHAR(50) | Trim whitespace; validate required value and uniqueness (C-03, C-06, S-02) |
| `pig_batches.pig_count` | `pig_count` | INTEGER | INTEGER | Validate whole-number and non-negative rule (C-05, S-03) |
| `pig_batches.breed` | `breed` | VARCHAR | VARCHAR(100) | Trim whitespace; preserve source meaning (C-06, S-10) |
| `pig_batches.status` | `status` | VARCHAR | VARCHAR(30) | Trim and preserve source value; map only with approved reference values (C-06, C-09, S-10) |
| `pig_batches.start_weight` | `start_weight` | DECIMAL(10,2) | DECIMAL(10,2) | Validate non-negative numeric value and standardize precision (C-05, S-04) |
| `pig_batches.current_weight` | `current_weight` | DECIMAL(10,2) | DECIMAL(10,2) | Validate non-negative numeric value and standardize precision (C-05, S-04) |
| `pig_batches.start_weight`, `pig_batches.current_weight` | `weight_change` | DECIMAL(10,2) | DECIMAL(10,2) | Derive `current_weight - start_weight` when both values are valid and present (B-01) |
| `pig_batches.date_acquired` | `date_acquired` | DATE | DATE | Parse and standardize to `YYYY-MM-DD`; retain NULL when optional (C-07, S-07) |
| `pig_batches.created_at` | `created_at` | TIMESTAMP | TIMESTAMP | Validate and standardize timestamp while preserving timezone meaning (C-07, S-08) |
| `feed_records.id` | `id` | UUID | UUID | Validate and preserve source primary key (C-01, S-01) |
| `feed_records.batch_id` | `batch_id` | UUID | UUID | Preserve foreign key and validate against `pig_batches.id` (C-08, R-01) |
| `feed_records.feed_type` | `feed_type` | VARCHAR | VARCHAR(100) | Trim whitespace; preserve value unless an approved mapping exists (C-04, C-06, C-09, S-10) |
| `feed_records.quantity_kg` | `quantity_kg` | DECIMAL(10,2) | DECIMAL(10,2) | Validate non-negative numeric value and retain kilogram unit (C-05, S-05) |
| `feed_records.feeding_date` | `feeding_date` | DATE | DATE | Parse and standardize to `YYYY-MM-DD` (C-07, S-07) |
| `feed_records.feeding_time` | `feeding_time` | VARCHAR(20) | TIME | Parse valid time and standardize to 24-hour format (C-07, S-09) |
| `feed_records.created_at` | `created_at` | TIMESTAMP | TIMESTAMP | Validate and standardize timestamp (C-07, S-08) |
| `feed_records.batch_id`, `feed_records.quantity_kg` | `feed_summary.batch_id`, `feed_summary.total_feed_kg` | UUID, DECIMAL(10,2) | UUID, DECIMAL(12,2) | Sum accepted `quantity_kg` by `batch_id` for the recorded window (B-02) |
| Extraction metadata | `feed_summary.pipeline_run_id`, `window_start`, `window_end` | Metadata values | VARCHAR, TIMESTAMP, TIMESTAMP | Preserve extraction run and window for lineage (B-07) |
| `vaccination_records.id` | `id` | UUID | UUID | Validate and preserve source primary key (C-01, S-01) |
| `vaccination_records.batch_id` | `batch_id` | UUID | UUID | Preserve foreign key and validate against `pig_batches.id` (C-08, R-01) |
| `vaccination_records.vaccine_name` | `vaccine_name` | VARCHAR | VARCHAR(100) | Validate required value and trim whitespace (C-04, C-06, S-10) |
| `vaccination_records.vaccination_date` | `vaccination_date` | DATE | DATE | Parse and standardize to `YYYY-MM-DD` (C-07, S-07) |
| `vaccination_records.next_due_date` | `next_due_date` | DATE | DATE | Standardize date; validate that it is not earlier than `vaccination_date` (C-07, S-07) |
| `vaccination_records.administered_by` | `administered_by` | VARCHAR | VARCHAR(100) | Trim whitespace; preserve NULL when optional (C-06, S-10) |
| `vaccination_records.dosage` | `dosage` | VARCHAR | VARCHAR(100) | Trim whitespace; preserve NULL when optional (C-06, S-10) |
| `vaccination_records.notes` | `notes` | TEXT | TEXT | Trim surrounding whitespace; preserve content (C-06, S-11) |
| `vaccination_records.status` | `status` | VARCHAR | VARCHAR(30) | Preserve source status; do not overwrite with derived due status (C-09, S-10) |
| `vaccination_records.created_at` | `created_at` | TIMESTAMP | TIMESTAMP | Validate and standardize timestamp (C-07, S-08) |
| `vaccination_records.next_due_date`, processing date | `vaccination_due_status` | DATE, processing date | VARCHAR(20) | Derive due indicator only when the business rule is approved (B-05) |
| `expenses.id` | `id` | UUID | UUID | Validate and preserve source primary key (C-01, S-01) |
| `expenses.batch_id` | `batch_id` | UUID, nullable | UUID, nullable | Preserve NULL for farm-level rows; validate only non-NULL references against `pig_batches.id` (C-08, R-01) |
| `expenses.expense_type` | `expense_type` | VARCHAR | VARCHAR(100) | Validate required value and trim whitespace (C-04, C-06, S-10) |
| `expenses.amount` | `amount` | DECIMAL(10,2) | DECIMAL(12,2) | Validate numeric and non-negative value; preserve amount without assigning an undocumented currency (C-05, S-06) |
| `expenses.expense_date` | `expense_date` | DATE | DATE | Parse and standardize to `YYYY-MM-DD` (C-07, S-07) |
| `expenses.description` | `description` | TEXT | TEXT | Trim surrounding whitespace; preserve content and NULL when optional (C-06, S-11) |
| `expenses.created_at` | `created_at` | TIMESTAMP | TIMESTAMP | Validate and standardize timestamp (C-07, S-08) |
| Non-NULL `expenses.batch_id`, `expenses.amount` | `expense_summary.batch_id`, `expense_summary.total_expense` | UUID, DECIMAL(10,2) | UUID, DECIMAL(12,2) | Sum batch-linked accepted `amount` by `batch_id` (B-03) |
| NULL-`batch_id` `expenses.expense_type`, `expenses.amount` | `farm_expense_summary.expense_type`, `record_count`, `total_expense` | VARCHAR, DECIMAL(10,2) | VARCHAR(100), INTEGER, DECIMAL(12,2) | Group farm-level expenses by type; count and sum (B-04) |
| Extraction metadata | `expense_summary` and `farm_expense_summary` run/window fields | Metadata values | VARCHAR, TIMESTAMP, TIMESTAMP | Preserve extraction run and window for lineage in both summaries (B-07) |

## 6.4 Schema Consistency and Change Handling

The Transformation Stage must check each received input file against the approved Extraction Stage data contract before processing. Unexpected schema changes must be logged and assessed; the process must not silently rename, remove, or reinterpret columns.

| Schema Change | Required Handling |
|---|---|
| Required column is missing | Stop or hold the affected dataset and report a schema validation failure. |
| Required column is renamed | Do not substitute another column automatically. Review and approve the updated source-to-target mapping first. |
| Column data type changes | Check whether the new type can be converted without changing the value's meaning. Update the contract and conversion rule only after approval. |
| New optional column is added | Record the change. Ignore it in the transformed output until its use is reviewed and approved. |
| New required column is added | Hold processing until the source contract, target schema, and validation rules are updated. |
| Column meaning or unit changes | Stop or hold the affected dataset until the meaning, unit, and any required conversion are confirmed. |
| Primary-key or foreign-key structure changes | Fail or hold relationship validation until the key mapping and referential-integrity rules are reviewed. |
| Output schema does not match this contract | Do not hand over the output to the Loading Stage until the contract mismatch is resolved. |

### Schema Change Review Process

1. Receive the approved Extraction Stage handover.
2. Compare the input file names, column names, data types, and required fields with the approved source contract.
3. Record any missing, added, renamed, or changed fields.
4. Assess the impact on cleaning rules, standardization, relationships, business calculations, and output datasets.
5. Obtain approval for any required contract or mapping changes.
6. Update the transformation documentation and version information.
7. Resume processing only after the updated schema passes validation.

**Contract boundary:** The Extraction Stage contract defines the source data received by Transformation. This Transformation Contract defines the cleaned, standardized, and derived outputs passed to the Loading Stage. It may include approved derived fields and summary datasets, but it does not introduce unsupported source fields, sales or profit measures, or dimensional structures that are not defined in the PrepAPig design.


---

## 7. Transformation Validation and Data Quality Checks

The Transformation Stage validates the cleaned, standardized, and transformed PrepAPig datasets before they are handed over to the Loading Stage. Validation confirms that records are complete, accurate, consistent, and suitable for loading.

### 7.1 Validation Check Register

| Check Name | Target | Purpose | Validation Criteria | Severity |
|---|---|---|---|---|
| Input Handover Check | Five input CSV files and extraction metadata | Confirm that Transformation receives an approved and complete handover | Extraction status is `APPROVED`; all five files and required metadata are present and readable | Critical |
| Required Field Check | Required columns in all five datasets | Prevent incomplete records from entering the output | Required fields are not null or blank, based on the rules in Section 3 | Critical |
| Primary Key Uniqueness | `id` in `pig_batches`, `feed_records`, `vaccination_records`, and `expenses` | Prevent missing, duplicate, or conflicting record identifiers | Every accepted record has a valid UUID; no conflicting duplicate IDs remain | Critical |
| Batch Code Uniqueness | `pig_batches.batch_code` | Prevent two pig batch records from using the same business identifier | Batch codes are not blank and are unique after trimming whitespace | Critical |
| Data Type and Format Check | UUID, integer, decimal, date, time, and timestamp fields | Ensure that values follow the transformed data contract | Accepted values conform to the data types and formats defined in Section 4 and Section 6 | Critical |
| Numeric and Business Rule Check | `pig_count`, weights, `quantity_kg`, and `amount` | Prevent invalid values from affecting calculations | Counts and numeric values meet the approved non-negative or positive-value rules; invalid values are quarantined | Critical |
| Date Relationship Check | `vaccination_date` and `next_due_date` | Prevent invalid vaccination date relationships | When `next_due_date` is present, it must not be earlier than `vaccination_date` | Critical |
| Referential Integrity Check | Child-table `batch_id` fields | Prevent orphan records and incorrect batch relationships | Every accepted child record references an accepted `pig_batches.id` | Critical |
| Record Reconciliation | Each input table and its transformed detail output | Detect lost or unaccounted-for records | `input_records = accepted_records + quarantined_records + exact_duplicate_copies_removed` | Critical |
| Aggregation Check | `feed_summary` and `expense_summary` | Ensure summary values are correct | Summary totals equal the sums of the corresponding accepted detail records for the same reporting window | Critical |
| Join Cardinality Check | `pig_batches` joined with feed, vaccination, and expense records | Prevent unexpected row multiplication | Each child record matches no more than one parent batch; unmatched child records are quarantined | Critical |
| Idempotency Check | Output records for the same extraction run | Prevent duplicate output after a rerun | Reprocessing the same `pipeline_run_id` and source IDs does not create additional duplicate records | Critical |
| Audit and Metadata Check | Transformation log and data-quality report | Ensure that the run can be traced and reviewed | Run identifiers, window, counts, rules, validation results, status, and errors are recorded | Critical |

### 7.2 Validation and Reconciliation Rules

- **Row-level cleaning:** Account for every input row as accepted, quarantined, or an exact duplicate copy removed. Do not silently delete records.
- **Aggregation:** Recalculate feed and expense summaries from accepted detail records. Validate both the contributing records and the resulting totals.
- **Joins:** Validate the relationship between `pig_batches.id` and each child table's `batch_id`. Check for unmatched records and unexpected row multiplication.
- **Filtering:** Record the reason and count for every excluded record. Do not silently exclude records based on unapproved business conditions.
- **Modified records:** Track records changed by cleaning or standardization separately. Modified records remain part of the accepted output and are not an additional reconciliation category.

### 7.3 Validation Scope

Validation must cover required fields, primary-key uniqueness, batch-code uniqueness, referential integrity, data types, date relationships, numeric rules, aggregation accuracy, and record reconciliation. The Extraction Stage's source-connectivity and extraction checks are not repeated here. Transformation validates the quality and completeness of the received handover and the resulting transformed output.

---

## 8. Transformation Metadata and Log Specification

The Transformation Stage must create a log for each transformation run. The log connects the transformed output to its Extraction Stage handover and supports monitoring, troubleshooting, auditing, and recovery.

### 8.1 Required Metadata Fields

| Field | Purpose | Example or Format |
|---|---|---|
| `transformation_run_id` | Unique identifier for one transformation execution | `TRN_20261106_0200` |
| `pipeline_run_id` | Links the transformation to the Extraction Stage run | Read from extraction metadata, e.g. `PREPAPIG_20261004_230000` |
| `table_name` | Identifies the dataset being transformed | `pig_batches` |
| `window_start` | Records the beginning of the extraction window | Timestamp from extraction metadata |
| `window_end` | Records the end of the extraction window | Timestamp from extraction metadata |
| `transformation_start` | Records when transformation begins | ISO 8601 timestamp |
| `transformation_end` | Records when transformation finishes | ISO 8601 timestamp |
| `transformation_status` | Records the result of the run | `PASS`, `WARNING`, or `FAIL` |
| `input_records` | Number of rows read from the input file | Integer |
| `output_records` | Number of accepted transformed detail rows | Integer |
| `quarantined_records` | Number of records excluded for data-quality reasons | Integer |
| `duplicates_removed` | Number of exact duplicate copies removed | Integer |
| `records_modified` | Number of accepted records changed by cleaning or standardization | Integer; tracked separately |
| `rules_applied` | Cleaning, standardization, relationship, and business rule IDs applied, with affected counts | `C-06: 12; S-07: 35; B-02: 1` |
| `validation_result` | Records the outcome of required validation checks | `PASS` or `FAIL`, with warning details where applicable |
| `output_location` | Identifies where the transformed output was written | Configured output path |
| `error_message` | Provides a safe diagnostic message when an error occurs | Text; must not contain credentials or secrets |
| `transformation_duration` | Records the elapsed processing time | Seconds |
| `transformation_version` | Identifies the version of the transformation code or rules | Approved version identifier |

### 8.2 Logging Requirements

1. Read and retain the Extraction Stage `pipeline_run_id`, `window_start`, and `window_end`.
2. Generate a unique `transformation_run_id` for each execution.
3. Record the start and end timestamps, status, and duration.
4. Record input, accepted output, quarantined, duplicate, and modified record counts.
5. Record the rule IDs applied and the number of records affected by each rule.
6. Record validation results, output location, and safe error details.
7. Keep the Extraction Stage metadata unchanged; link to it using `pipeline_run_id`.
8. Never include passwords, API keys, access tokens, or database connection secrets in logs.

The transformation log and data-quality report must allow a reviewer to identify the input run, determine what happened to its records, and locate the resulting output.

---

## 9. Log Retention, Rejected Data, and Access

Transformation logs and quarantined records must be retained so that the team can investigate errors, verify processing decisions, and recover records when necessary.

### 9.1 Storage and Retention

- Store transformation logs and data-quality reports in the configured Transformation Stage log location.
- Store quarantined records separately from accepted transformed datasets.
- Retain the source table name, source record ID when available, `pipeline_run_id`, `transformation_run_id`, rule ID, rejection reason, and rejection timestamp for each quarantined record.
- Retain logs and quarantine records according to the approved project or institutional data-retention policy. The exact retention period and deployed storage location must be defined by the project team.
- Archive records that have reached the end of their active retention period when required by the approved policy.

### 9.2 Access Permissions

Access must be limited according to each user's responsibility.

| Role | Permitted Access |
|---|---|
| ETL Developer / Administrator | Read and write transformation outputs, logs, and quarantine records; perform approved recovery and maintenance |
| Project Analyst / Data Reviewer | Read transformation logs, validation results, and quarantine records for review |
| Authorized Project Supervisor | Review acceptance decisions and approve records or batches for handover |
| Unauthorized User | No access to transformation logs or quarantined data |

### 9.3 Archiving and Deletion

- Archive logs and rejected records when required by the approved retention policy.
- Delete records only after the retention period has ended and the responsible project authority has approved deletion.
- Do not delete logs or quarantined records while they are needed for troubleshooting, audit, correction, or recovery.
- Record approved archival or deletion actions for accountability.

---

## 10. Transformation Acceptance and Handover Rules

This section defines whether transformed data may proceed to the Loading Stage. Acceptance decisions are based on the validation criteria established in Section 7, not on assumptions made after processing.

### 10.1 Acceptance Decision Rules

| Overall Condition | Acceptance Decision | Pipeline Action |
|---|---|---|
| All required critical checks pass and no unresolved warning remains | `APPROVED` | Proceed to Loading Stage |
| Critical checks pass, but one or more non-critical warnings require review | `MANUAL REVIEW` | Hold the affected output until an authorized reviewer decides |
| One or more critical checks fail | `REJECTED` | Stop handover; correct, rerun, or quarantine the affected data |

### 10.2 Approval Conditions

**Automatic Approval**

A batch may be approved automatically only when:
- All required input files and metadata are present and approved.
- All critical validation checks pass.
- Record counts reconcile.
- Aggregation and relationship checks pass.
- Required transformation logs and data-quality reports are complete.
- No unresolved warning requires manual review.

**Manual Review**

A batch must be held for review when:
- A non-critical validation warning remains unresolved.
- An unexpected category or status value requires an approved mapping decision.
- A business rule or optional derived field requires confirmation.
- Partial acceptance is being considered because some records were quarantined.

The reviewer and approval decision must be recorded before the affected output proceeds.

**Rejection or Failure**

A batch or affected dataset must be rejected or stopped when:
- A required input file or column is missing or unreadable.
- A critical schema, primary-key, or referential-integrity check fails.
- Record reconciliation does not balance.
- Summary calculations are incorrect.
- Output cannot be traced to its extraction run.
- The transformation produces incomplete or unreliable output.

### 10.3 Handover Package

The Transformation Stage provides the following items to the Loading Stage:

| Handover Item | Description |
|---|---|
| `pig_batches_transformed.csv` | Cleaned and standardized pig batch records, including `weight_change` when valid |
| `feed_records_transformed.csv` | Accepted feed records with valid batch relationships |
| `feed_summary.csv` | Total accepted feed quantity by `batch_id` for the recorded window |
| `vaccination_records_transformed.csv` | Accepted vaccination records with standardized dates and values |
| `expenses_transformed.csv` | Accepted expense records with valid batch relationships |
| `expense_summary.csv` | Total batch-linked expenses by `batch_id` for the recorded window |
| `farm_expense_summary.csv` | Total and record count of farm-level expenses by `expense_type` for the recorded window |
| `market_price_reports_transformed.csv` | Accepted market reports with derived classifications and price-eligibility reasons |
| `batch_revenue_summary.csv` | Per-active-batch weight basis, selected market-price evidence, revenue range, estimate status, and quality indicators |
| `estimated_profit.csv` | Farm-level revenue/expense/profit/margin ranges, expense coverage, approval status, and quality indicators |
| Data-quality report | Profiling results, validation outcomes, record counts, applied rules, and quarantine reasons |
| Transformation log | Run identifiers, extraction window, timestamps, counts, status, output location, and errors |
| Acceptance result | `APPROVED`, `MANUAL REVIEW`, or `REJECTED`, with the decision reason |

Only approved outputs may proceed automatically to the Loading Stage. Outputs under manual review must remain on hold until an authorized decision is recorded. Rejected outputs must not be loaded.

---

## 11. Common Transformation Problems and Mitigation

The following problems are relevant to the PrepAPig batch transformation process. The listed causes and impacts describe possible pipeline risks, not confirmed problems found in the source data.

| Problem | Possible Cause | Impact | Mitigation |
|---|---|---|---|
| Duplicate records after a rerun | The same extraction batch is processed more than once and output is appended without checking source IDs | Duplicate batch, feed, vaccination, or expense records; incorrect summary totals | Make transformation idempotent. Use `pipeline_run_id` and stable source IDs; replace or upsert output for the same run rather than blindly appending |
| Late-arriving records | A source record is created after the current extraction window closes | The record is not included in the current batch and may appear in a later extraction run | Preserve extraction window metadata and process the later approved handover. Do not change the extraction watermark in Transformation |
| Unexpected schema change | A required source column is renamed, removed, or changes data type | Transformation may fail or produce incomplete or incorrect output | Compare input files with the documented data contract before processing. Log the mismatch and hold the affected dataset until the mapping is reviewed and approved |
| Invalid or incomplete records | Required values are missing, numeric values are invalid, or dates cannot be parsed | Records may be excluded or may distort calculations if not handled | Apply the cleaning and standardization rules in Sections 3 and 4. Quarantine affected records and record the rule ID and reason |
| Orphan child records | A feed, vaccination, or expense record references a `batch_id` that does not exist in the accepted `pig_batches` dataset | Records cannot be reliably associated with a pig batch | Validate child `batch_id` values against `pig_batches.id`. Quarantine unmatched records; do not assign another batch ID |
| Row multiplication after a join | A join uses an incorrect or non-unique lookup key | Detail rows and aggregate totals may be overstated | Validate join cardinality and use `pig_batches.id` as the parent key. Check that each child record matches no more than one parent |
| Batch processing takes too long | Input volume increases or transformation and aggregation operations become inefficient | Delayed output and downstream Loading Stage processing | Measure transformation duration, review slow processing steps, and optimize Python processing and joins without changing business rules |
| Summary totals do not match detail records | Invalid records are included, records are counted more than once, or aggregation logic is incorrect | Feed and expense reports become inaccurate | Recalculate summaries using accepted detail records only; compare totals by `batch_id` and reporting window before handover |
| Transformation output is incomplete after a failure | The process stops while output files are being written | The Loading Stage may receive partial or inconsistent files | Write outputs to a temporary location and publish them only after all required validations pass. Record the failure and rerun the same approved input |
| Missing or incomplete transformation logs | Logging fails or required metadata fields are not recorded | The team cannot trace, audit, or recover the affected batch reliably | Validate required log fields before handover. Hold output if run identifiers, counts, status, or validation results are missing |

### 11.1 Problem Monitoring

For each transformation run, review:
- Input, accepted, quarantined, and duplicate counts.
- Validation failures and warnings.
- Rule IDs applied and affected-record counts.
- Transformation duration and processing status.
- Summary reconciliation and join validation results.
- Output completeness and traceability to the Extraction Stage run.

The Transformation Stage is complete only when its outputs have passed the required validation checks, the run has been logged, and the acceptance decision has been recorded. Loading and warehouse performance tuning are outside the scope of this stage.

---

## 12. Market Price, Revenue, and Profit Estimates

This section supersedes earlier four-dataset statements and output lists. Transformation reads the five approved extraction CSVs and does not query or mutate Supabase.

### 12.1 Market Price Report Contract and Validation

The verified `market_price_reports.csv` source columns are `id`, `location`, `price_min`, `price_max`, `price_unit`, `reported_date`, `reported_location`, `summary`, `confidence`, `sources`, `checked_at`, `expires_at`, `status`, `error_message`, and `created_at`. The extraction validator requires `id`, `location`, `summary`, `checked_at`, `expires_at`, `status`, and `created_at`; price bounds and `reported_date` can be blank for a successful report with no result, but then cannot support an estimate. The source has no dedicated price-classification column. The transformation therefore preserves the source fields and derives `price_classification` from the report's own `summary`, retaining that summary as classification evidence. Search-result snippets alone are not used to classify a report.

Market reports use the existing UUID, duplicate-ID, required-value, date/time, numeric precision, profiling, quarantine, and count-reconciliation mechanisms. Negative/non-finite prices, reversed ranges, unsupported price units, malformed dates/timestamps, malformed `sources` JSON, and invalid/conflicting identifiers are quarantined. A report with no price remains in the transformed detail output as unavailable; it is never assigned a substitute price. Retail pork, mixed, unknown, failed, and future-dated reports are not eligible for revenue calculations. `expires_at` is the market-price lookup cache TTL, not a quote-expiration date: PrepAPig's `marketPriceService.js` sets it to `checked_at + 6 hours`. The transformation records cache status separately and does not discard an otherwise valid historical quote solely because that cache entry expired; historical quotes can support explicitly provisional estimates.

A price is eligible only when its summary explicitly identifies a liveweight/live-weight hog or pig price; its status is successful; both price bounds are valid and ordered; `price_unit` is PHP/kg; `reported_date` is not in the future; `checked_at` is not after the transformation time; its cache timestamps are valid; and `error_message` is blank. Select the eligible location-matched report with the latest `reported_date`, then latest `checked_at`. `PIPELINE_FARM_LOCATION` may override the source-level farm-market location in `financial_config.py`; the default is sourced from PrepAPig's `DEFAULT_LOCATION` (`Calaca City, Batangas, Philippines`). This is the application's configured market-query location, not a farm address carried by the batch CSV, so it is recorded with provenance and does not independently prove physical farm location. Do not use retail pork prices. Preserve the reported minimum and maximum as a range; do not invent a midpoint.

The actual extraction's latest price-bearing local report is `d8aca4bf-0df3-4d9a-b88b-50d264a48f6c`: PHP 166.00/kg (min and max), reported 2026-06-01 for Calaca City, Batangas. Its `expires_at` is the cache TTL and does not invalidate the reported quote. Because the report date predates processing and the cache entry has expired, use it only for a provisional estimate and retain those flags in outputs; do not present it as a current price.

### 12.2 Weight Basis and Revenue

`pig_batches.csv` contains `pig_count`, `status`, and `current_weight`, but no weight-basis column. PrepAPig's current pig-sync logic derives an individual pig's weight by dividing `current_weight` by `pig_count`; this confirms `current_weight` is a total batch weight. Therefore, use accepted active batches (`status = Active`, positive `pig_count`) and use `current_weight` directly as `total_batch_weight_kg`; do not multiply it by `pig_count` again. Retain both the recorded weight and this basis in `batch_revenue_summary.csv`.

For an eligible batch, calculate revenue bounds as `total_batch_weight_kg × price_min` and `total_batch_weight_kg × price_max`. Sum eligible batch bounds for farm revenue. A batch with no location-matched valid report or valid weight is marked unavailable; farm revenue is marked incomplete when any active batch is ineligible. Every estimate records the source report ID, report date and age, cache status, location configuration/source, unit, price bounds, and data-quality indicators. Historical reports, expired cache entries, or use of the app's default market-query location without a batch-level farm address make an estimate `PROVISIONAL`; provisional estimates cannot be approved.

### 12.3 Expenses, Profit, and Approval

Expenses with NULL/blank `batch_id` remain valid farm-level expenses. Sum every accepted expense once for the farm-level result and never allocate farm-level amounts to individual batches. The `expense_scope` output explicitly states `ALL_ACCEPTED_EXPENSES_IN_EXTRACTION_UNSCOPED`: there is no source reporting-period field, so all accepted expenses in this extraction are included, not asserted to cover a chosen period. PrepAPig's UI renders expense amounts with `₱`, so the transformation uses the documented source currency `PHP` and records that evidence; no currency conversion occurs. The four actual expense dates span 2026-05-10 through 2026-10-09. These are the minimum and maximum observed transaction dates, not proof that the expense ledger is complete for that interval. Report the observed bounds and keep expense coverage unverified. Batch CSVs have no location field; use the documented farm-market configuration rather than a nonexistent batch field, while flagging that the extraction does not independently record a farm address.

When eligible revenue exists, calculate profit bounds as farm revenue bounds minus the accepted recorded expense total. Negative profit is retained. Calculate each margin as `profit / corresponding revenue × 100`; when revenue is zero, leave the margin blank rather than divide by zero. If required price/weight inputs are unavailable, leave the affected estimate blank. Incomplete or unverified results have `approval_status = NOT_APPROVED`. Financial approval is reported independently and does not by itself change the overall handover decision: the transformation marks the handover `MANUAL REVIEW` when rows are quarantined, and otherwise `APPROVED`.

The transformation adds `market_price_reports_transformed.csv`, `batch_revenue_summary.csv`, and `estimated_profit.csv`, and records financial quality indicators in `data_quality_report.csv` and transformation metadata/log warnings. Existing detail files, feed/expense summaries, quarantine, profiling, and audit mechanisms remain in place.
