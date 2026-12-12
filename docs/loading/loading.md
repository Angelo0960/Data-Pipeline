
## Stage 3: Data Load Documentation

## Objective

The Loading stage accepts only a validated, approved transformation handover. It uses the destination Pipeline Supabase project's HTTPS REST endpoint and a backend-only API key. Python validates and serializes the complete ten-dataset bundle, then calls one database-side RPC. The RPC performs schema/policy checks, run-scoped replacement, insertion, and persisted-row reconciliation within a single PostgreSQL transaction. Normal loading does not use Psycopg, a PostgreSQL DSN, database password, or pooler hostname.

The SQL functions are not installed by the loader. Apply and verify the versioned migrations manually as described in the current-implementation section below. This repository has not been connected to the live destination and no migration or load has been executed there.

The pipeline uses batch processing, where data is loaded in scheduled and bounded batches. Streaming, micro-batch, and real-time loading are outside the scope of this stage.

> **Document status:** Earlier sections describe target requirements and historical design. For operational setup, commands, and currently implemented behavior, use the current implementation and deployment guide in the final section; it supersedes earlier references to direct PostgreSQL client loading.

### 1. Load Source and Target Specification

#### 1.1 Load Input

The load stage receives the approved, transformed output produced by the
data transformation process. It uses the transformed files only. It does
not retrieve new records from the operational database or repeat
data-cleaning and transformation operations.

The expected input files are:

  ---------------------------------------------------------------------------
  Transformed file                        Description
  --------------------------------------- -----------------------------------
  `pig_batches_transformed.csv`           Validated pig batch records

  `feed_records_transformed.csv`          Validated feed records

  `vaccination_records_transformed.csv`   Validated vaccination records

  `expenses_transformed.csv`              Validated expense records

  `feed_summary.csv`                      Feed-consumption totals grouped by
                                          batch and reporting window

  `expense_summary.csv`                   Expense totals grouped by batch and
                                          reporting window

  `farm_expense_summary.csv`              Farm-level expense totals grouped by
                                          expense type, including record count
  ---------------------------------------------------------------------------

The bundle also requires two run-control files: `transformation_metadata.json`
and `transformation_log.csv`. These are not data CSVs. Other transformation
outputs are not load inputs unless the project separately approves their scope.

Each load must be associated with its transformation run ID, pipeline
run ID, batch ID, and reporting window. These identifiers are recorded
so that the loaded records can be traced to the correct transformed
output.

The transformed files are expected to be stored in the run-specific
output directory:

``` text
pipeline/data/transformed/<pipeline_run_id>/
```

Only a complete and approved handover is accepted for loading. If a
required file is missing, unreadable, or has an incompatible structure,
the load is stopped and the issue is recorded.

#### 1.2 Target System

  -----------------------------------------------------------------------
  Item                                Specification
  ----------------------------------- -----------------------------------
  Target system                       PrepAPig reporting database

  Database management system          PostgreSQL

  Target database                     Configured PostgreSQL database

  Target schema                       `prepapig_etl`

  Purpose                             Store validated detail records and
                                      summary data for reporting and
                                      analysis
  -----------------------------------------------------------------------

The load process uses a database account with only the permissions
required to write to the target schema and read the information needed
for validation. Credentials and connection secrets are stored in
environment variables and are not included in this document or in log
files.

#### 1.3 Load Method

The load is performed by the Python loading module (`pipeline.load`). It
reads the approved transformed files and writes the records to the
PostgreSQL target.

The load is batch-based. A batch is started after the transformed output
is ready and approved. The process does not use streaming, micro-batch,
or real-time loading.

The proposed write method is a bulk or batch insert with upsert behavior
for records that already exist. This reduces repeated row-by-row
database operations and allows a batch to be safely rerun.

The load schedule is dependent on the completion and approval of the
transformation output. A fixed execution time should only be configured
when the project schedule and operating environment have been finalized.

#### 1.4 Load Scope and Order

The load covers the four detail tables and the summary outputs listed
below.

  ---------------------------------------------------------------------------
                    Load order Target table or output   Purpose
  ---------------------------- ------------------------ ---------------------
                             1 `pig_batches`            Parent records for
                                                        pig batches

                             2 `feed_records`           Feed records
                                                        associated with pig
                                                        batches

                             3 `vaccination_records`    Vaccination records
                                                        associated with pig
                                                        batches

                             4 `expenses`               Expense records,
                                                        including records
                                                        that may not be
                                                        assigned to a
                                                        specific batch

                             5 `feed_summary`           Feed-consumption
                                                        totals grouped by
                                                        batch and reporting
                                                        window

                             6 `expense_summary`        Expense totals
                                                        grouped by batch and
                                                        reporting window

                             7 `farm_expense_summary`   Expense totals
                                                        grouped by expense
                                                        type and reporting
                                                        window
  ---------------------------------------------------------------------------

The parent table is loaded before its related detail tables. Summary
tables are loaded after their contributing detail records. The expected
record count for each table is taken from the transformation handover
metadata rather than estimated in the load stage.

The load must complete within the batch processing window established by
the project. The actual expected duration and record volume should be
monitored and adjusted using recorded load results.

#### 1.5 Limitations and Assumptions

-   The load uses only the approved transformed handover.
-   The target PostgreSQL database and `prepapig_etl` schema must exist
    before loading.
-   The loading account must have the required insert, update, and
    select permissions.
-   The load depends on valid database connectivity and sufficient
    target storage.
-   A load must not begin while another load for the same batch is still
    running.
-   The load does not perform new extraction, cleaning, or business
    calculations.
-   The load schedule and exact batch time depend on the configured
    execution environment.

### 2. Target Tables and Column Specification

The target schema stores detail-level farming records and separately
generated summaries. Original UUID identifiers are preserved. The
`batch_id` field links child records to their parent pig batch.

#### 2.1 Detail Tables

  -------------------------------------------------------------------------------------------------------------------------
  Target table            Type            Primary key Important columns and data types  Foreign keys and    Purpose
                                                                                        constraints         
  ----------------------- --------------- ----------- --------------------------------- ------------------- ---------------
  `pig_batches`           Parent/detail   `id UUID`   `batch_code VARCHAR(50)`,         `id` is primary     Stores pig
                                                      `pig_count INTEGER`,              key; `batch_code`   batch
                                                      `start_weight DECIMAL(10,2)`,     is unique; required information
                                                      `current_weight DECIMAL(10,2)`,   identifiers and     
                                                      `date_acquired DATE`,             required values     
                                                      `created_at TIMESTAMP`            must not be null    

  `feed_records`          Detail/child    `id UUID`   `batch_id UUID`,                  `batch_id`          Stores feed
                                                      `feed_type VARCHAR`,              references          records
                                                      `quantity_kg DECIMAL(10,2)`,      `pig_batches.id`;   associated with
                                                      `feeding_date DATE`,              quantity must be    a batch
                                                      `feeding_time VARCHAR(20)`,       non-negative        
                                                      `created_at TIMESTAMP`                                

  `vaccination_records`   Detail/child    `id UUID`   `batch_id UUID`,                  `batch_id`          Stores
                                                      `vaccine_name VARCHAR`,           references          vaccination
                                                      `vaccination_date DATE`,          `pig_batches.id`;   history and
                                                      `next_due_date DATE`,             optional fields may due-date
                                                      `dosage VARCHAR`,                 remain null when    information
                                                      `administered_by VARCHAR`,        permitted           
                                                      `created_at TIMESTAMP`                                

  `expenses`              Detail/child    `id UUID`   `batch_id UUID`,                  `batch_id`          Stores
                                                      `expense_type VARCHAR`,           references          farm-level and
                                                      `amount DECIMAL(10,2)`,           `pig_batches.id`    batch-related
                                                      `expense_date DATE`,              when supplied;      expenses
                                                      `description VARCHAR`,            `batch_id` may be   
                                                      `created_at TIMESTAMP`            null for farm-level 
                                                                                        expenses; amount    
                                                                                        must follow the     
                                                                                        approved numeric    
                                                                                        rules               
  -------------------------------------------------------------------------------------------------------------------------

The load uses each table's source UUID `id` as its match key. The
original UUID values are preserved; new identifiers are not generated
during loading.

The `batch_id` relationship is checked before child records are written.
A child record with a non-null `batch_id` that does not match a row in
`pig_batches.id` must not be loaded.

#### 2.2 Summary Tables

  ------------------------------------------------------------------------------------------
  Target table             Type           Key fields        Important columns Purpose
  ------------------------ -------------- ----------------- ----------------- --------------
  `feed_summary`           Aggregate      `batch_id`,       `total_feed_kg`   Stores total
                                          `window_start`,                     feed quantity
                                          `window_end`,                       for each batch
                                          `run_id`                            and reporting
                                                                              window

  `expense_summary`        Aggregate      `batch_id`,       `total_expense`   Stores total
                                          `window_start`,                     expenses for
                                          `window_end`,                       each batch and
                                          `run_id`                            reporting
                                                                              window

  `farm_expense_summary`   Aggregate      `expense_type`,   `total_amount`    Stores expense
                                          `window_start`,                     totals grouped
                                          `window_end`,                       by expense
                                          `run_id`                            type
  ------------------------------------------------------------------------------------------

Summary records must retain the reporting window and run ID. These
fields identify the data included in each aggregate and help prevent
records from different processing windows from being mixed.

#### 2.3 Constraints and Indexes

The following constraints are required for reliable loading:

-   Primary key constraints prevent duplicate record identifiers.
-   Unique constraints apply to business identifiers that must be
    unique, such as `pig_batches.batch_code`.
-   Foreign key constraints maintain the relationship between
    `pig_batches` and its child tables.
-   Required columns must satisfy their `NOT NULL` constraints.
-   Numeric fields such as `pig_count`, `quantity_kg`, weights, and
    `amount` must satisfy the applicable data rules.
-   Indexes should be maintained on primary keys and frequently used
    relationship or matching fields, especially `batch_id`.
-   Summary tables should have a unique key covering the grouping fields
    and reporting window so that a repeated batch does not create
    duplicate summaries.

Only constraints and indexes required by the target schema should be
created. Any schema change must be applied and checked before the load
begins.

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

### Historical Direct-PostgreSQL Implementation Note — Superseded

The following paragraphs are retained for project-history context only. Their Psycopg/DSN instructions and status are stale and must not be used; Section 10 below describes the current REST/RPC implementation. No live destination operation is verified.

#### Current Loader Contract

- The active entry point is `pipeline/load.py` (`python -m pipeline.load`), backed by the modular package under `pipeline/loading/`; migration assets are under `pipeline/loading/migrations/`, and the PostgreSQL driver is declared in `requirements.txt`. `pipeline.transformation.orchestrate` automatically calls the loader for approved bundles by default; `--no-load` skips database writes. The destination must be verified and migrated before use. No live PostgreSQL load is verified.
- The bundle directory is `pipeline/data/transformed/<pipeline_run_id>/`. It requires ten CSV outputs: the four operational detail files, `market_price_reports_transformed.csv`, `feed_summary.csv`, `expense_summary.csv`, `farm_expense_summary.csv`, `batch_revenue_summary.csv`, and `estimated_profit.csv`, plus transformation metadata and log files.
- The loader requires matching run IDs, a `PASS` / `APPROVED` handover, zero quarantined rows, all ten required CSV outputs, and matching detail counts when accepted counts are supplied in metadata. It validates detail IDs and references, summary arithmetic, and publication policy before database writes.
- The loader persists the four operational detail tables and six additional data tables for market prices, feed/expense/farm-expense summaries, batch revenue, and estimated profit. Quality reports and quarantine/audit files remain in the bundle; they are not destination tables.
- The target contract covers ten run-scoped data tables plus the `load_runs` ledger. Farm-level expenses retain a NULL `batch_id` and are summarized separately. The loader writes `pipeline_run_id`, `transformation_run_id`, typed columns, and original CSV rows in `source_record` JSONB. Migration definitions are present but have not been applied or verified against a live database.

#### Run, Replacement, and Failure Semantics

- `pipeline_run_id` is the loader's replacement scope; `transformation_run_id` identifies the transformation. The loader does not consume a separate `batch_id` or validate a batch reporting window from metadata. Add those fields through the handover, loader, and audit schema only if required by the final project contract.
- The loader replaces rows for the selected `pipeline_run_id` in one transaction: it deletes that run's summaries and detail rows, then inserts the parent batches, child details, and summaries. Other run IDs are untouched. This is not source-ID upsert behavior. A transaction failure rolls back the replacement and preserves the previously committed rows for that run.
- The loader rejects an invalid bundle as a whole; it does not write individual rejected rows or maintain row-level inserted, updated, and rejected counts. The `records_received = records_inserted + records_updated + records_rejected` equation must not be presented as an implemented row-level reconciliation.
- Retries are not automatic inside the loader; use the documented retry command after correcting the cause and revalidating the saved approved extraction. The loader acquires a transaction-scoped lock for same-run replacement.

#### Implemented Checks and Remaining Validation Gaps

The loader performs full-bundle validation and target preflight, including required tables/columns, types, constraints/indexes, and table-specific privileges. Same-run replacement is transaction-locked; persistence uses a transaction and verifies stored rows against the input. Mocked tests cover these paths, but they do not prove the real database schema or network behavior. No live database connection or load has been verified.

#### Current Audit and Status

Each attempt has a `load_run_id` and records the pipeline/transformation run IDs, `SUCCESS` / `FAILED`, timestamps, per-table received/inserted/updated/rejected counts, batch IDs, pre/post-load results, duration, publication status, and sanitized errors. The local JSON audit defaults to `data/logs/load/audit/` and can be redirected with `PIPELINE_LOAD_LOG_DIR`; the database ledger is written to `prepapig_etl.load_runs` when its migration is applied. `APPROVED` is the transformation handover decision, while load status and financial publication status are recorded separately.

Retention periods such as 90 days for operational logs and one year for audit history are proposed policies, not implemented cleanup behavior. Confirm them with the project lead/database administrator. The loader does not create individual rejected-row files; logs must not expose credentials or connection strings.

#### Readiness Items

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