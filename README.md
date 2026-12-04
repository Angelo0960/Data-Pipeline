# Data-Pipeline

## Group Members

- De Lunas, Maris N.
- Domingo, Yhuan Miguelle D.
- Elola, Isabella Grace M.
- Patal, Mark Angelo G.

## Pipeline Overview

The **PrepAPig Batch Data Pipeline** extracts accumulated pig-farming data from the PrepAPig operational database, validates and transforms it into run-scoped outputs, and can load approved outputs into a separate PostgreSQL destination. An optional Node.js Cron scheduler runs the stages in order when started with a configured daily time and IANA timezone; no schedule is hard-coded or started automatically.

The pipeline covers these farming-related datasets:

- Pig batches
- Feed records
- Vaccination records
- Expenses
- Market-price reports

An expense may be batch-specific or farm-level. A NULL `expenses.batch_id` is preserved in the transformed detail CSV and summarized separately by `expense_type`; it is not assigned to a pig batch.

User credentials, authentication tokens, and unrelated profile data are outside the ETL scope.

## Pipeline Architecture

The extraction and transformation stages can be run on demand or invoked by the Node.js Cron scheduler. The scheduler is not an always-on service; start it under a process supervisor after configuring its schedule. The pipeline stages perform:

1. Extract accumulated farming records from the PrepAPig operational database.
2. Validate and clean the extracted data.
3. Calculate, transform, and aggregate the records.
4. Write run-scoped transformed CSV files, quality reports, and audit logs.
5. The intended load stage accepts only a PASS/APPROVED run into a separate PostgreSQL destination; end-to-end invocation is currently blocked by missing setup artifacts.

**Load implementation status:** run-scoped loader code exists at `pipeline/transformation/load.py`, but the orchestrator calls a missing `pipeline.load` module and the expected migration `pipeline/migrations/001_pipeline_load.sql` is absent. PostgreSQL loading is not runnable end to end until those gaps are fixed. The intended behavior is transactional replacement of rows for the same `pipeline_run_id`.

### Technologies

| Technology | Role / status |
|---|---|
| PrepAPig operational database | Source of accumulated farming data |
| Python | Implemented extraction, validation, transformation, calculations, summaries, and CSV/audit output |
| Scheduler | Node.js Cron entry point in `scheduler.js`; requires `PREPAPIG_DAILY_TIME` and `PREPAPIG_TIMEZONE`, and runs only when explicitly started |
| PostgreSQL | Intended separate destination in the `prepapig_etl` schema; set `PIPELINE_DATABASE_URL` when configured, but the migration and orchestration entry point are missing |

## Data Lineage

```text
PrepAPig operational database
            │
            ▼
   Python batch extraction
            │
            ▼
 Validation, handover, transformation
            │
            ▼
 Run-scoped CSV outputs and audit logs  [implemented]
             │
             ▼
 Separate PostgreSQL database → reports and analytics  [optional load stage; configured separately]
```

The extraction and transformation stages can be invoked on demand. PostgreSQL loading remains blocked until the loader entry point and migration are supplied or corrected. The scheduler is configurable but is not running unless started by a long-lived host process.

## Extraction run logging

Each run creates a unique `pipeline_run_id`, records `SUCCESS`, `WARNING`, or `FAILED`, and produces table-level metadata, validation results, and a handover decision (`APPROVED`, `MANUAL REVIEW`, or `REJECTED`). Every progress and result log entry is appended to the fixed file `pipeline/data/extraction/extraction.log`, regardless of the current working directory or raw-data output override. Structured run metadata is retained separately under `<data-dir>/extraction/audit/` for scheduler handoff and retry; see [`docs/extraction/data_extraction.md`](docs/extraction/data_extraction.md).

## Current implementation status

- **Implemented:** extraction handover checks, transformation, farm-level expense summaries, quality reports, and run-scoped audit output. Loader code exists, but end-to-end PostgreSQL loading is blocked by the missing entry point and migration described in [`docs/loading/loading.md`](docs/loading/loading.md).
- **Scheduler:** configurable Node.js Cron orchestration is in [`scheduler.js`](scheduler.js); setup, stage order, and retries are documented in [`docs/scheduling.md`](docs/scheduling.md).
- **Manual load:** not currently runnable; `pipeline.load` and its expected migration are absent. Do not treat the intended command as verified until the setup gaps are resolved.
- **Start schedule:** `npm run schedule` after setting `PREPAPIG_DAILY_TIME` and `PREPAPIG_TIMEZONE`; run `npm run validate-schedule` first.
