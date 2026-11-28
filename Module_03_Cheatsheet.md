# Module 03 Cheatsheet --- Airflow DAG Development

Project: Northstar Retail Data Platform\
Environment: Apache Airflow 3.3.1, Docker Compose, CeleryExecutor\
DAG: `retail_daily_ingestion`

## 1. Core mental models

  -----------------------------------------------------------------------
  Concept                             Meaning
  ----------------------------------- -----------------------------------
  DAG                                 Workflow definition: tasks plus
                                      dependency structure

  Task                                A unit of work declared in a DAG

  Task Instance                       One task's execution for one DAG
                                      run

  DAG parse time                      Airflow imports the Python file and
                                      builds the DAG/task graph

  Task runtime                        A worker executes a task instance

  TaskGroup                           Organizes related tasks visually;
                                      it is not a separate DAG

  TaskFlow                            `@task` turns a Python function
                                      into an Airflow task

  XCom                                Carries small values/metadata
                                      between task instances
  -----------------------------------------------------------------------

**Parse time vs runtime:** Keep task execution, file reads, network
calls, and expensive work inside task functions. DAG files are imported
repeatedly; avoid side effects at module scope.

## 2. Airflow 3.x authoring

Use the Airflow 3 public authoring interface:

``` python
from airflow.sdk import DAG, task, TaskGroup
```

A TaskFlow task is declared with:

``` python
@task
def validate_source():
    ...
```

Calling the decorated function in the DAG context creates a task
definition. It does not execute the Python function immediately.

Use provider operators/hooks when integrating with external systems. Use
TaskFlow for Python logic. Keep Airflow 2.x import patterns separate and
label them as legacy when discussing migration.

## 3. Task dependencies

``` python
first_task >> second_task >> third_task
```

This establishes execution order. It does not mean Python functions run
sequentially while the DAG file is parsed.

TaskGroups help organize a large graph:

``` python
with TaskGroup(group_id="validation_group") as validation:
    ...
```

Groups do not isolate XCom. A task in one group can pass a small XCom
value to a task in another group.

## 4. Northstar Module 03 pipeline

``` text
validation_group
  check_source_files
       |
  validate_schema
       |
  record_manifest
       |
       v
transformation_group
  prepare_raw_data
       |
  transform_sales_data
       |
       v
quality_group
  validate_row_counts
       |
  check_data_quality
       |
       v
publication_group
  publish_curated_data
       |
  record_audit_summary
```

Nine tasks, four TaskGroups: - Validation: source existence, schema,
manifest - Transformation: prepare and transform sales data - Quality:
compare row counts and validate required/valid values - Publication:
local mock publication and audit summary

## 5. XCom and manifest

Pass a TaskFlow output by passing the returned XComArg to another task:

``` python
manifest = record_manifest()
prepare_raw_data(manifest)
```

Good XCom payload: - file name - file size - record count - status -
output path

Avoid sending full dataframes, large CSV contents, or datasets through
XCom. Store data in files/object storage and pass references plus small
metadata.

TaskFlow dependencies can be created by passing upstream task outputs.
Explicit `>>` dependencies can also be used for ordering.

## 6. Jinja templating and logical dates

-   Jinja templating works in operator fields declared as templated
    fields.
-   A normal TaskFlow Python argument containing a string such as
    `{{ ds }}` is not automatically rendered as a template.
-   For TaskFlow tasks, obtain runtime values from Airflow task context
    when needed.
-   A DAG run's logical date identifies its data interval context; it is
    not necessarily the wall-clock time when the task executes.
-   For a daily pipeline, reason about `data_interval_start` and
    `data_interval_end`, not just the time the worker starts.

Module 03 DAG uses `schedule=None`, so it is manually triggered.
Scheduling is a Module 04 topic.

## 7. Idempotency and safe file output

Idempotency means retrying or rerunning the same logical work does not
create duplicate or incorrect results.

Useful local-file pattern: 1. Write to a temporary file. 2. Validate the
completed temporary output. 3. Replace the final output only after
validation succeeds. 4. Clean up the temporary file after failure.

Avoid deleting a valid previous output before a replacement is ready.

**Concurrency caution:** A unique temporary filename prevents
temporary-file collisions, but a shared final output path can still
cause concurrent runs to overwrite each other. Use run-specific
destinations or controlled publication before enabling concurrent runs.

## 8. Pools and queues

-   A **Pool** limits concurrency for a constrained resource, such as a
    database or API. Pool slots represent available capacity.
-   `pool_slots` can make a task consume more than one slot.
-   A **Queue** routes tasks to workers configured to consume that
    queue.
-   Pools control how much work may run; queues control where work is
    sent.

These were introduced conceptually in Module 03; this local DAG does not
configure a custom pool or queue.

## 9. Northstar local file locations

  ----------------------------------------------------------------------------------------------------------
  Purpose                 Host path                          Container path
  ----------------------- ---------------------------------- -----------------------------------------------
  Input CSV               `data/orders.csv`                  `/opt/airflow/data/orders.csv`

  Transformed output      `output/orders_transformed.csv`    `/opt/airflow/output/orders_transformed.csv`

  DAG source              `dags/retail_daily_ingestion.py`   `/opt/airflow/dags/retail_daily_ingestion.py`
  ----------------------------------------------------------------------------------------------------------

The sample CSV has three order records. The exercise applies a 10% tax
calculation.

## 10. Useful commands

Run from the repository root:

``` bash
# Check repository state
git status

# Compile the DAG Python file
python -m py_compile dags/retail_daily_ingestion.py

# Check DAG import errors
docker compose exec airflow-scheduler airflow dags list-import-errors

# List registered DAGs
docker compose exec airflow-scheduler airflow dags list

# Confirm scheduler can see the DAG file
docker compose exec airflow-scheduler ls -la /opt/airflow/dags/

# Confirm scheduler can see input data
docker compose exec airflow-scheduler ls -la /opt/airflow/data/

# Confirm worker can see output directory
docker compose exec airflow-worker ls -la /opt/airflow/output/

# Print transformed output on the host
cat output/orders_transformed.csv

# Count lines (header plus data rows)
wc -l output/orders_transformed.csv

# Inspect DAG-related volume configuration
grep -n -A 8 "volumes:" docker-compose.yaml

# Validate Compose configuration
docker compose config --quiet
```

If your Compose service name differs, check it with:

``` bash
docker compose ps
```

## 11. Troubleshooting guide

  ------------------------------------------------------------------------
  Symptom                             What to check
  ----------------------------------- ------------------------------------
  DAG missing in UI/list              DAG file location, volume mount,
                                      scheduler parsing

  Import error                        `airflow dags list-import-errors`,
                                      Python syntax, imports

  Source file not found               Host `data/orders.csv`, Compose data
                                      mount, container path

  Output directory missing            Host `output/`, Compose output
                                      mount, worker path

  Downstream tasks skipped            Find the earliest failed upstream
                                      task and inspect its log

  XCom value missing/wrong            Confirm upstream task returned the
                                      value and downstream receives its
                                      XComArg

  Output row count differs            Compare manifest count, transformed
                                      file rows, and CSV header handling

  Old output remains after failure    Expected when replacement happens
                                      only after successful validation;
                                      inspect task log and temp files
  ------------------------------------------------------------------------

## 12. Acceptance checks for this module

-   DAG imports without recorded errors.
-   DAG is registered in Airflow.
-   Graph contains four TaskGroups and nine expected tasks.
-   Dependencies follow validation → transformation → quality →
    publication.
-   Source existence and schema checks fail when their conditions are
    invalid.
-   Manifest carries small metadata through XCom.
-   Transformation checks processed count before replacing final output.
-   Quality tasks perform real local checks.
-   Publication is explicitly documented as a local mock.
-   Successful manual DAG run and task logs are inspected.

## 13. Known scope boundaries

-   `schedule=None`: no daily schedule yet.
-   No S3, Glue, or Athena calls.
-   No custom pool or queue configured.
-   Publication is local/mock only.
-   Shared final output path is not safe for concurrent runs.
-   No claim of production readiness: retries, backfills, run-specific
    output paths, automated tests, and cloud integration are later
    topics.

## 14. Git workflow

``` bash
git status
git add README.md Module_03_Cheatsheet.md
git commit -m "Document Module 03 Airflow DAG development"
git push
```

If you also changed the DAG after the previous commit, include it:

``` bash
git add dags/retail_daily_ingestion.py README.md Module_03_Cheatsheet.md
```
