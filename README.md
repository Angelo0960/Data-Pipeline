# Data-Pipeline

## Group Members

- De Lunas, Maris N.
- Domingo, Yhuan Miguelle D.
- Elola, Isabella Grace M.
- Patal, Mark Angelo G.

## Pipeline Overview

The **PrepAPig Batch Data Pipeline** extracts accumulated pig-farming data from the PrepAPig operational database, validates and transforms it into run-scoped outputs, and can load approved outputs into the Pipeline Supabase project through a single REST RPC transaction. An optional Node.js Cron scheduler runs the stages in order when started with a configured daily time and IANA timezone; no schedule is hard-coded or started automatically.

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
5. For an approved run, the transformation orchestrator can invoke the Supabase RPC Loading stage. The recurring scheduler records and validates each stage, then loads the same approved run-scoped bundle.

**Load implementation status:** `pipeline.load` sends the approved ten-dataset bundle through the Loading API client to a single atomic Supabase RPC. `pipeline.transformation.orchestrate` loads by default; pass `--no-load` for transform-only operation. Install and verify the SQL functions before enabling loads. The RPC replaces rows only for the same `pipeline_run_id`; there is no direct PostgreSQL connection in normal Loading execution. Live deployment and loading have not been verified.

### Technologies

| Technology | Role / status |
|---|---|
| PrepAPig operational database | Source of accumulated farming data |
| Python | Implemented extraction, validation, transformation, calculations, summaries, and CSV/audit output |
| Scheduler | Node.js Cron entry point in `scheduler.js`; requires `PREPAPIG_DAILY_TIME` and `PREPAPIG_TIMEZONE`, and runs only when explicitly started |
| Supabase REST API | Pipeline destination at `https://tmrsedhrwirmzqkfsjaj.supabase.co`; backend-only key and manually installed RPC migrations are required |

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
 Supabase project via HTTPS REST RPC → reports and analytics  [Loading implementation; database migration is not yet deployed]
```

The extraction and transformation stages can be invoked on demand. The transformation orchestrator loads an approved bundle automatically by default; use `--no-load` for file-only transformation. The recurring scheduler is configurable but does not run unless started by a long-lived host process.

## Extraction run logging

Each run creates a unique `pipeline_run_id`, records `SUCCESS`, `WARNING`, or `FAILED`, and produces table-level metadata, validation results, and a handover decision (`APPROVED`, `MANUAL REVIEW`, or `REJECTED`). Every progress and result log entry is appended to the fixed file `pipeline/data/extraction/extraction.log`, regardless of the current working directory or raw-data output override. Structured run metadata is retained separately under `<data-dir>/extraction/audit/` for scheduler handoff and retry; see [`docs/extraction/data_extraction.md`](docs/extraction/data_extraction.md).

## Current implementation status

- **Implemented:** extraction handover checks, transformation, farm-level expense summaries, quality reports, run-scoped audit output, and the Supabase REST/RPC loader. The orchestrator loads approved bundles by default; install the RPC migrations and configure the backend-only key before using the destination.
- **Scheduler:** configurable Node.js Cron orchestration is in [`scheduler.js`](scheduler.js); setup, stage order, and retries are documented in [`docs/scheduling.md`](docs/scheduling.md).
- **Transform only:** pass `--no-load` to `pipeline.transformation.orchestrate`; direct `pipeline.transformation.transform` runs remain file-only.
- **Start schedule:** `npm run schedule` after setting `PREPAPIG_DAILY_TIME` and `PREPAPIG_TIMEZONE`; run `npm run validate-schedule` first.
