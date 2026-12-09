# Northstar Retail Data Platform

## 1. Project Overview

Northstar Retail Data Platform is a data engineering project designed to build and orchestrate retail data pipelines using Apache Airflow.

This repository contains the local Airflow development environment used to develop, test and validate workflows before integrating with AWS services.

The initial focus is on establishing a reliable and reproducible Airflow development environment.

### Project Objectives

- Build and orchestrate data pipelines using Apache Airflow.
- Develop and test DAGs locally.
- Understand task dependencies, scheduling and execution.
- Implement failure handling, retries and logging.
- Prepare for integration with AWS S3, Glue, Athena and other services.
- Maintain a secure and reproducible development environment.

---

## 2. Technology Stack

| Component | Version / Configuration |
|---|---|
| Operating System | Windows 11 |
| Linux Environment | WSL 2 - Ubuntu |
| IDE | Visual Studio Code |
| Container Platform | Docker Desktop |
| Docker Engine | 29.9.3 (verified during setup) |
| Docker Compose | 5.7.1 (verified during setup) |
| Apache Airflow | 3.3.1 |
| Executor | CeleryExecutor |
| Metadata Database | PostgreSQL 16 |
| Message Broker | Redis 7.2-bookworm |
| Amazon Provider | 9.34.0 |
| Standard Provider | 1.17.0 |
| PostgreSQL Provider | 7.0.1 |
| Celery Provider | 3.23.1 |

Note: Provider versions above represent the versions observed in the local environment. A separate explicit provider constraints/lock file has not yet been established.

---

## 3. Project Directory Structure

```text
northstar-retail-airflow/
│
├── dags/
│   ├── northstar_hello_world.py
│   ├── northstar_retail_etl.py
│   ├── retail_daily_ingestion.py
│   ├── northstar_xcom_explicit_demo.py
│   ├── northstar_context_inspector.py
│   ├── northstar_dynamic_mapping_demo.py
│   ├── northstar_xcom_objectstorage_demo.py
│   └── northstar_glue_idempotency_demo.py
├── docs/
│   └── module-05-metadata-contract.md  # Add the prepared contract here
├── M0_airflow_architecture.md
├── Module_03_Cheatsheet.md
│
├── data/
│   ├── xcom/                          # Local Object Storage XCom POC
│   └── glue_execution_ledger.json     # Simulated execution ledger (runtime)
│
├── logs/
│
├── plugins/
│
├── config/
│
├── docker-compose.yaml
├── .env
└── README.md
```

### Directory Purpose

| Directory / File | Purpose |
|---|---|
| dags/ | Contains Airflow DAG Python files |
| logs/ | Stores Airflow task and service logs |
| plugins/ | Custom Airflow plugins |
| config/ | Airflow configuration files |
| docker-compose.yaml | Defines Airflow services and infrastructure |
| .env | Stores local environment configuration |
| README.md | Project documentation |

---

## 4. Local Airflow Architecture

The local environment uses Docker Compose to run the Airflow services.

### Architecture Components

**Apache Airflow**

Responsible for workflow orchestration, DAG parsing, scheduling and execution coordination.

**Scheduler**

Determines which tasks should be scheduled for execution.

**DAG Processor**

Scans and parses Python DAG files from the configured DAG folder.

**API Server**

Provides the Airflow web interface and API.

**Worker**

Executes the scheduled tasks.

**Triggerer**

Handles deferrable tasks.

**PostgreSQL**

Stores Airflow metadata, including DAG runs, task instances and execution states.

**Redis**

Acts as the Celery message broker, distributing task messages to workers.

**CeleryExecutor**

Allows Airflow to distribute task execution through workers using a message broker.

### Architecture Design Decision

CeleryExecutor is used in this local development setup.

It provides practical exposure to distributed task execution and worker-based architecture.

PostgreSQL is used for persistent metadata storage, while Redis is used for task message distribution.

A simpler executor could reduce local infrastructure requirements, but CeleryExecutor provides useful experience with distributed Airflow deployments.

This Docker Compose environment is intended for local development and learning, not production deployment.

---

## 5. Prerequisites

The following software is required:

1. Windows 11.
2. WSL 2.
3. Ubuntu distribution installed in WSL.
4. Docker Desktop with WSL integration enabled.
5. Visual Studio Code.
6. VS Code WSL extension.
7. Git and curl utilities available in Ubuntu.

The project is maintained inside the Ubuntu Linux filesystem for better compatibility with Docker and WSL.

Project location:

```bash
/home/kovilapu/projects/northstar-retail-airflow
```

---

## 6. Initial Airflow Installation

The local environment uses the official Apache Airflow Docker Compose configuration for Airflow 3.3.1.

### Step 1: Create the project directory

```bash
mkdir -p ~/projects/northstar-retail-airflow

cd ~/projects/northstar-retail-airflow
```

### Step 2: Download the official Compose file

```bash
curl -LfO 'https://airflow.apache.org/docs/apache-airflow/3.3.1/docker-compose.yaml'
```

### Step 3: Create the environment file

Generate the Airflow UID:

```bash
echo "AIRFLOW_UID=$(id -u)" > .env
```

Generate a Fernet key:

```bash
FERNET_KEY=$(python3 -c 'import base64,os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())') && printf 'FERNET_KEY=%s\n' "$FERNET_KEY" >> .env
```

Important:
- Do not share the actual Fernet key.
- Preserve the same Fernet key across restarts.
- Do not commit `.env` to a public repository.

### Step 4: Validate the Compose configuration

```bash
docker compose config --quiet
```

No output indicates successful validation.

### Step 5: Initialize Airflow

```bash
docker compose up airflow-init
```

Wait for initialization to complete successfully.

Expected result:

```text
airflow-init exited with code 0
```

### Step 6: Start Airflow

```bash
docker compose up -d
```

### Step 7: Verify running services

```bash
docker compose ps
```

Check the health and status of the Airflow services, PostgreSQL and Redis.

---

## 7. Accessing Airflow Web UI

Open the following URL:

http://localhost:8080

Default local development credentials:

| Field | Value |
|---|---|
| Username | airflow |
| Password | airflow |

Security note: These are development credentials. They must not be used in a production environment.

---

## 8. Environment Management Commands

Run these commands from the project directory in the Ubuntu terminal.

### Check container status

```bash
docker compose ps
```

### Start Airflow services

```bash
docker compose start
```

### Stop Airflow services

```bash
docker compose stop
```

### Start services in detached mode

```bash
docker compose up -d
```

### View all service logs

```bash
docker compose logs -f
```

### View DAG Processor logs

```bash
docker compose logs --tail=80 airflow-dag-processor
```

### Restart services

```bash
docker compose restart
```

### Stop and remove containers and networks

```bash
docker compose down
```

This removes the Compose containers and network but does not request removal of named volumes.

### Complete local reset - use with caution

```bash
docker compose down --volumes
```

Warning: This removes Compose-managed volumes and can permanently delete the local PostgreSQL metadata database and other persisted data.

Use this only when you intentionally want a fresh environment and have considered the data you will lose.

After a reset, initialize Airflow again before starting the services.

---

## 9. DAG Development

Airflow DAG files are stored inside:

```text
dags/
```

### DAG 1: Hello World

File:

```text
dags/northstar_hello_world.py
```

Purpose:

- Understand basic DAG structure.
- Create a Python function.
- Execute a Python function using PythonOperator.
- Observe task execution and logs.

### DAG 2: Northstar Retail ETL

File:

```text
dags/northstar_retail_etl.py
```

Purpose:

- Understand multiple tasks.
- Define task dependencies.
- Use PythonOperator.
- Retrieve configuration from Airflow Variables.
- Observe successful and failed task executions.

Workflow:

```text
Extract Sales
     |
     v
Transform Sales
     |
     v
Load Sales
     |
     v
Check Environment
```

### Task Dependency Example

```python
extract_task >> transform_task >> load_task
```

This defines the execution order between dependent tasks.

---

## 10. Airflow Variables and Connections

### Variables

Airflow Variables store configurable values that DAGs can retrieve at runtime.

Example:

| Variable Key | Value |
|---|---|
| northstar_environment | dev |

Example usage:

```python
from airflow.sdk import Variable

environment = Variable.get("northstar_environment")
```

### Connections

Airflow Connections store configuration required to connect to external systems.

Examples include:

- AWS
- PostgreSQL
- MySQL
- HTTP APIs

Actual AWS Connection configuration is deferred to the AWS integration module.

No production AWS credentials are configured in this local environment.

---

## 11. Verification and Troubleshooting

### Check Airflow version

```bash
docker compose exec airflow-apiserver airflow version
```

### List installed providers

```bash
docker compose exec airflow-apiserver airflow providers list
```

### Check DAG import errors

```bash
docker compose exec airflow-apiserver airflow dags list-import-errors
```

### List registered DAGs

```bash
docker compose exec airflow-apiserver airflow dags list
```

### Check a specific DAG

```bash
docker compose exec airflow-apiserver airflow dags list | grep northstar
```

### Verify DAG folder mounting

```bash
docker compose exec airflow-dag-processor ls -l /opt/airflow/dags/
```

### Common issues

**DAG not appearing in the UI**

- Check that the Python file is inside the `dags/` folder.
- Verify that the file is visible inside the DAG Processor container.
- Check DAG Processor logs.
- Check import errors.
- Confirm the DAG has been registered.

**Container not healthy**

- Run `docker compose ps`.
- Inspect the relevant service logs.
- Check Docker Desktop resources.

**Task failure**

- Open the DAG in Airflow.
- Select the failed task.
- Inspect its task logs.
- Identify the Python exception or execution error.

---

## 12. Security and Development Practices

The following practices apply to this environment:

- Do not commit passwords, API keys or other secrets.
- Keep `.env` out of public version control.
- Preserve the Fernet key securely.
- Do not use default development credentials in production.
- Avoid placing large datasets or credentials in XCom.
- Avoid expensive external operations during DAG parsing.
- Use synthetic/local data for initial testing.
- Keep task execution and data transformation separate from scheduling logic.
- Use stable Airflow 3.x public interfaces.
- Keep XCom payloads small, serializable and limited to task-to-task metadata.
- Keep business datasets and large files in object storage rather than passing them through XCom.
- Make external operations retry-safe; do not assume an Airflow retry is automatically idempotent.
- Use a durable execution record to identify and recover previously submitted external jobs.

Airflow 3.x DAG authoring uses `airflow.sdk`.

Provider import paths and versions should be checked for compatibility with the installed Airflow release.

---

## 13. Known Limitations and Future Improvements

The current environment is intended for local development.

The following improvements remain relevant:

1. Establish explicit provider constraints or a reproducible dependency lock.
2. Add a documented `.gitignore` and verify that secrets are excluded.
3. Add automated DAG validation and testing.
4. Configure AWS Connections using an appropriate credential method.
5. Introduce retries, timeouts and idempotency in production-style DAGs.
6. Prepare deployment-specific configuration before any production use.
7. The Module 05 Object Storage XCom POC used the local filesystem backend; AWS S3-backed XCom was not configured or tested.
8. The Module 05 Glue submission POC simulated an external Glue job. Its JSON execution ledger is for a single-process learning demonstration and is not concurrency-safe for production.
9. Python unit tests for the Module 05 metadata contract were deferred by learner choice and remain outstanding.
10. The Module 05 local XCom object files and simulated execution ledger are runtime artifacts; do not treat them as source-controlled business data.

---

## 14. Module 02 Learning Outcomes

Completed practical exercises:

- Installed and configured local Airflow.
- Understood Docker Compose services.
- Verified PostgreSQL and Redis.
- Created and executed a basic DAG.
- Built a multi-task ETL workflow.
- Defined task dependencies.
- Inspected Graph view and task logs.
- Simulated and investigated task failures.
- Used Airflow Variables.
- Practised stopping and restarting Airflow services.

### Module 02 Completion

The local development environment and core hands-on exercises have been completed.

Formal module acceptance remains subject to final configuration, security, reproducibility and documentation verification.

---

## 15. Next Learning Milestone

**Module 03 — Airflow DAG Development**

The next module will build on this environment and focus on developing more robust Airflow workflows for the Northstar Retail Data Platform.


## Provider Version Management

The project uses the official Apache Airflow 3.3.1 Docker image.

The installed Airflow provider versions are recorded in `provider-versions.txt`.

To regenerate this inventory:

```bash
docker compose exec -T airflow-apiserver python -m pip freeze | grep '^apache-airflow-providers-' > provider-versions.txt
```

**Reproducibility note:** This file records provider versions only. It is not a complete Python dependency lock file. The Airflow image tag is pinned to 3.3.1; full dependency-level reproducibility has not yet been established.

---

## 16. Module 03 — Airflow DAG Development

**Project DAG:** `retail_daily_ingestion`  
**Airflow version:** 3.3.1  
**Implementation status:** Completed and successfully executed  
**Formal module status:** Pending final knowledge check

### 16.1 Deliverables

- `dags/retail_daily_ingestion.py` — local retail ingestion DAG.
- `M0_airflow_architecture.md` — architecture notes prepared during Module 01.
- `Module_03_Cheatsheet.md` — Module 03 concepts, commands and troubleshooting reference.

### 16.2 DAG structure

The DAG is authored using the Airflow 3.x public interface from `airflow.sdk` and contains nine tasks organized into four TaskGroups.

| TaskGroup | Tasks | Responsibility |
|---|---|---|
| `validation_group` | `check_source_files`, `validate_schema`, `record_manifest` | Verify source file and schema; create a compact manifest |
| `transformation_group` | `prepare_raw_data`, `transform_sales_data` | Prepare and transform local order data |
| `quality_group` | `validate_row_counts`, `check_data_quality` | Verify output row count and basic data quality |
| `publication_group` | `publish_curated_data`, `record_audit_summary` | Perform local mock publication checks and record an audit summary |

Overall dependency flow:

```text
validation_group
       |
       v
transformation_group
       |
       v
quality_group
       |
       v
publication_group
```

### 16.3 Local data flow

- Input CSV on the host: `data/orders.csv`
- Input CSV in the Airflow container: `/opt/airflow/data/orders.csv`
- Output CSV on the host: `output/orders_transformed.csv`
- Output CSV in the Airflow container: `/opt/airflow/output/orders_transformed.csv`

The exercise calculates `amount_with_tax` using a 10% tax assumption. The transformation checks the processed record count against the manifest before replacing the final output file.

Small metadata such as file name, record count, status and output path is passed between tasks using XCom. The data file itself is not passed through XCom.

### 16.4 Verification evidence

The following checks were completed:

- `airflow dags list-import-errors` returned `No data found`.
- `retail_daily_ingestion` appeared in the registered DAG list.
- Airflow UI Graph view showed all four TaskGroups and nine tasks with the intended dependency flow.
- A manual DAG run completed successfully.
- The final audit task log reported the source file, source record count, quality status, published filename and publication status.

### 16.5 Scope and limitations

- The DAG currently uses `schedule=None` and is manually triggered. Scheduling and data intervals are addressed in Module 04.
- Publication is a local mock operation. No S3 upload, AWS Glue job or Athena query is performed.
- The exercise uses local synthetic/sample data; no AWS resources or AWS spend were introduced.
- The final output path is shared between runs. Avoid concurrent runs until run-specific output paths and publication behavior are implemented.
- The unique temporary file reduces temporary-file collisions, but it does not make the shared final output path safe for concurrent runs.
- This is a learning implementation, not a production-ready pipeline.

### 16.6 Git record

Module 03 implementation commit:

```text
e09b873 Implement local retail ingestion DAG
```

The commit was pushed to the GitHub `main` branch. README and cheatsheet documentation updates should be committed separately after review.

---

## 17. Module 04 — Scheduling, Data Intervals, Dependencies and Timetables

**Airflow version:** 3.3.1  
**Business timezone:** `Asia/Kolkata`  
**Learning status:** Practical exercises completed; knowledge assessment passed (5/5); repository closeout pending.

### 17.1 Scheduling contract

The Northstar business day follows India Standard Time (IST), from midnight to midnight.

| Decision | Northstar configuration |
|---|---|
| Production frequency | Daily |
| Production cron | `0 0 * * *` |
| Business timezone | `Asia/Kolkata` |
| Data interval timetable | `CronDataIntervalTimetable` |
| Automatic catchup | `False` |
| Maximum active DAG runs | `1` |
| Historical recovery | Explicit Airflow backfill |
| Default dependency trigger rule | `all_success` |

Production schedule example:

```python
schedule=CronDataIntervalTimetable(
    "0 0 * * *",
    timezone=pendulum.timezone("Asia/Kolkata"),
)
```

For a scheduled run at 30 November 00:00 IST, the completed interval is 29 November 00:00 IST (inclusive) to 30 November 00:00 IST (exclusive). The business date processed is 29 November. Internally, the corresponding UTC boundary is 29 November 18:30 UTC.

### 17.2 Practical DAGs and experiments

The following temporary learning DAGs were created and tested:

| DAG / exercise | Purpose | Evidence / result |
|---|---|---|
| `northstar_schedule_inspector` | Inspect manual-run context | Manual run showed a point-in-time interval; used to distinguish manual execution context from scheduled data intervals |
| `northstar_daily_schedule_test` | Validate timezone and timetable behavior | Hourly `CronDataIntervalTimetable` produced a one-hour interval: 09:00–10:00 IST; task executed later at approximately 10:36 IST |
| `northstar_catchup_true` | Demonstrate historical scheduling | Four eligible daily runs were visible for 29 Nov–2 Dec 2026 |
| `northstar_catchup_false` | Compare catchup behavior | Latest eligible scheduled run only (2 Dec 2026) |
| `northstar_catchup_false` backfill | Explicitly recover historical intervals | Backfill for 29–30 Nov 2026 created two runs with `Missing Runs`; completed successfully with max active runs set to 1 |
| `northstar_dependency_test` | Validate sequential dependencies and failure propagation | Five tasks succeeded in sequence; a deliberate validation failure caused downstream tasks to become `upstream_failed` |

The hourly schedule was a temporary test configuration to avoid waiting for a daily boundary. Restore the intended daily schedule before reusing the schedule-test DAG for a production-style demonstration. The test DAGs are learning artifacts and are not the production `retail_daily_ingestion` DAG.

### 17.3 Concepts demonstrated

- Cron fields and common presets.
- Timezone-aware DAG start dates and schedules.
- UTC timestamps versus India business time.
- `logical_date`, `data_interval_start`, `data_interval_end`, and actual task execution time.
- Difference between trigger-based scheduling and data-interval scheduling.
- `CronDataIntervalTimetable` and `CronTriggerTimetable`.
- `catchup=True` versus `catchup=False`.
- Explicit historical backfill and reprocessing behavior.
- `max_active_runs` as a DAG-run concurrency limit.
- Sequential dependencies using `>>`.
- Default `all_success` behavior and downstream `upstream_failed` states.

### 17.4 Knowledge assessment

**Result: 5/5 (100%)**

All five answers were correct:

1. A run at 1 December 00:00 IST processes the 30 November business interval.
2. `CronDataIntervalTimetable` is used for completed data intervals.
3. `catchup=False` does not automatically create all missed historical runs.
4. A downstream task whose upstream dependency fails becomes `upstream_failed` under the default `all_success` rule.
5. `max_active_runs=1` allows at most one active DAG run at a time.

### 17.5 Production considerations and limitations

- `catchup=False` does not prevent an explicitly requested backfill.
- Backfill date ranges must be interpreted against the DAG's timetable and data intervals.
- `max_active_runs=1` limits active DAG runs; it is not a database lock and does not by itself serialize every task across different DAGs.
- A successful task run does not by itself prove that the intended business data interval was selected; inspect runtime context and task logs.
- The temporary test DAGs do not replace validation of the production retail ingestion DAG.
- Validate idempotency and source-data availability before production backfills.

### 17.6 Module 04 closeout

Practical scheduling, catchup, backfill, dependency, and failure-propagation exercises are complete. The knowledge assessment is passed (5/5). Update the repository documentation, review `git status`, and commit the Module 04 documentation and learning DAGs before marking the module formally Passed.

---

## 18. Module 05 — XCom, Metadata Handoffs, Retries and Dynamic Task Mapping

**Airflow version:** 3.3.1  
**Learning status:** Learning complete; practical POCs and final knowledge check completed  
**Knowledge check:** 7/8 (87.5%)  
**Formal repository closeout:** Pending Git review and commit

### 18.1 Learning outcomes

- Automatic TaskFlow XCom return values.
- Explicit XCom communication using `xcom_push()` and `xcom_pull()`.
- Runtime task context using `get_current_context()`.
- XCom serialization and metadata contract design.
- XCom lifecycle and retry considerations.
- Idempotency keys and durable execution records.
- Dynamic Task Mapping using `.expand()`.
- Object Storage XCom Backend and threshold-based offloading.
- Separation of orchestration metadata from business datasets.

### 18.2 Practical POCs

| POC / DAG | Purpose | Result |
|---|---|---|
| `northstar_xcom_explicit_demo.py` | Demonstrate explicit XCom push/pull between validation, Glue-submission simulation and Athena-verification tasks | All three tasks executed successfully; accepted |
| `northstar_context_inspector.py` | Inspect task instance, DAG run, try number, map index, logical date and data interval context | Successful manual execution |
| `northstar_dynamic_mapping_demo.py` | Discover four regional manifest metadata entries and expand one processing task into four mapped instances | All four mapped instances succeeded; map indexes 0–3 |
| `northstar_xcom_objectstorage_demo.py` | Compare small metadata XCom with a larger payload using Object Storage XCom Backend | Local filesystem offloading and downstream retrieval verified |
| `northstar_glue_idempotency_demo.py` | Simulate a Glue submission, persist its job ID, deliberately fail the first attempt and reuse the same ID on retry | Retry succeeded without creating a second simulated execution |

### 18.3 XCom metadata contract

The Northstar task handoff design uses XCom for small, serializable metadata such as:

- `manifest_ref`
- `record_count`
- `validation_status`
- `transformation_id`
- `glue_job_id`
- `curated_prefix`

Business datasets, CSV files and large DataFrames remain in external storage. XCom communicates references and execution metadata rather than transporting the datasets themselves.

The prepared metadata contract should be retained in the repository under `docs/module-05-metadata-contract.md`.

### 18.4 Object Storage XCom Backend configuration and evidence

The local environment was verified with:

| Setting / component | Verified value |
|---|---|
| Common IO provider | `apache-airflow-providers-common-io` 1.8.0 |
| Backend class | `airflow.providers.common.io.xcom.backend.XComObjectStorageBackend` |
| Storage path | `file:///opt/airflow/data/xcom` |
| Offload threshold | 1024 bytes |
| Compression | `gzip` |
| Storage implementation tested | Local filesystem |

The provider was verified in the API server, scheduler, DAG processor and worker containers. The backend class import succeeded, Compose configuration validated, the shared storage directory was writable by scheduler and worker, and the large XCom payload was offloaded and retrieved successfully.

**Scope limitation:** This POC used local filesystem storage. An AWS S3-backed XCom configuration and AWS connection were not tested.

### 18.5 Retry and idempotency design

The simulated Glue POC generated a deterministic transformation ID from the manifest reference and data interval using SHA-256.

The task then:

1. Checked a local JSON execution ledger.
2. Created and persisted a simulated Glue job ID when no record existed.
3. Deliberately failed after persisting the job ID.
4. Retried and found the existing transformation record.
5. Reused the original job ID and returned metadata through XCom.

The execution evidence showed the same job ID across both attempts and one ledger entry for the transformation.

**Production limitation:** The JSON file is a learning ledger, not a concurrency-safe production execution registry. A production implementation requires durable, transactional and concurrency-safe persistence, such as a database table with a uniqueness constraint on the transformation identifier. The POC simulated Glue submission; it did not start a real AWS Glue job.

### 18.6 Knowledge assessment

**Result: 7/8 (87.5%) — Passed**

The assessment covered:

- XCom versus business data storage.
- Retry recovery and durable execution records.
- Dynamic Task Mapping.
- Object Storage XCom threshold behavior.
- Metadata serialization and payload design.
- XCom lifecycle and retry safety.
- Runtime `map_index`.
- End-to-end Northstar architecture.

The incorrect response concerned relying on a previous attempt's XCom value. The correct design is to verify external execution state through a durable record rather than depend solely on prior-attempt XCom.

### 18.7 Deferred items and closeout

- Python unit tests for the metadata contract were deferred by learner choice. They are not marked complete.
- AWS S3-backed XCom integration was not performed; local filesystem offloading was demonstrated instead.
- The simulated execution ledger is not production-ready for concurrent submissions.
- Review the Module 05 DAGs and documentation, confirm generated runtime artifacts are excluded from Git, and commit the intended learning artifacts.
- The metadata contract file was prepared separately and should be added to the repository under `docs/`.

### 18.8 Module 05 completion decision

The six assignment areas were covered, the practical POCs were successful, and the final knowledge check was passed. Module 05 learning is complete. Formal repository closeout remains pending until the README, metadata contract and selected DAG artifacts are reviewed and committed.

---

------------------------------------------------------------------------

## 19. Module 06 --- Sensors, Deferrable Operators and Event-Driven Workflows

**Airflow version:** 3.3.1\
**Business timezone:** `Asia/Kolkata`\
**Learning status:** PASSED --- all seven assignment areas completed;
practical evidence and repository changes reviewed.\
**Git branch:** `module6`\
**Documentation:**
`docs/module-06-sensors-deferrable-event-driven-workflows.md`

### 19.1 Learning outcomes

-   Compared sensor `poke` and `reschedule` modes.
-   Distinguished sensor `timeout`, task `execution_timeout`, and retry
    behaviour.
-   Tested `soft_fail=True` and the resulting `skipped` state.
-   Implemented a deferrable `FileSensor` and observed Triggerer
    behaviour.
-   Tested multiple concurrent deferred waits and Triggerer
    outage/recovery.
-   Integrated AWS role assumption, an Airflow AWS connection, and S3
    readiness detection.
-   Implemented Airflow Asset producer-consumer orchestration.
-   Evaluated polling frequency, worker-slot occupancy, Triggerer
    dependency and event-driven design trade-offs.

### 19.2 Module 06 DAG deliverables

  ------------------------------------------------------------------------
  DAG                                  Purpose
  ------------------------------------ -----------------------------------
  `northstar_sensor_modes_demo`        Compare PythonSensor `poke` and
                                       `reschedule` modes

  `northstar_sensor_timeout_demo`      Demonstrate sensor timeout and
                                       `soft_fail` behaviour

  `northstar_sensor_retry_demo`        Demonstrate retry after a transient
                                       callable exception

  `northstar_deferrable_sensor_demo`   Demonstrate deferrable FileSensor
                                       and Triggerer

  `northstar_aws_connection_test`      Verify AWS role identity from an
                                       Airflow task using `AwsBaseHook`

  `northstar_s3_readiness`             Wait for the Northstar orders
                                       object in S3 using a deferrable
                                       S3KeySensor and publish an Asset

  `northstar_orders_consumer`          Run downstream processing when the
                                       orders Asset is updated
  ------------------------------------------------------------------------

### 19.3 Sensor and timeout findings

-   `poke` keeps a worker occupied while waiting.
-   `reschedule` releases the worker between checks; the scheduler
    schedules a later attempt.
-   A deferrable sensor hands the wait to a Triggerer and releases the
    worker while deferred.
-   Sensor `timeout` limits total sensor waiting time.
    `AirflowSensorTimeout` does not become retryable merely because
    `retries` is configured.
-   `execution_timeout` is a per-task execution limit and is distinct
    from sensor timeout.
-   A transient exception such as `ConnectionError` can follow the
    configured task retry policy.
-   `soft_fail=True` makes a sensor timeout result in `skipped`, not a
    successful delivery. It is appropriate only when skipping an
    optional dependency is an accepted business outcome.

### 19.4 Deferrable execution evidence

The FileSensor used `fs_default` with the shared local orders directory.
A path configuration containing leading whitespace initially caused a
timeout; correcting the path allowed the Triggerer to detect the file
and resume the task.

Experiments demonstrated: - A deferred FileSensor resumed successfully
after the file appeared. - Two independent DAG runs could have deferred
triggers active concurrently; both resumed after the file appeared. - A
task remained deferred while the Triggerer was stopped. After the
Triggerer restarted and became healthy, the file was created and the
task resumed successfully.

The outage test demonstrated recovery after Triggerer restart; it did
not test file detection while the Triggerer was offline.

### 19.5 AWS and S3 readiness POC

-   POC bucket: `northstar-retail-poc-airflow`
-   Region: `us-east-1`
-   Airflow connection ID: `northstar-aws`
-   Assumed role: `NorthstarAirflowRole`
-   AWS profile: `northstar-airflow`
-   AWS configuration directory: `~/.aws-northstar`, outside the Git
    repository
-   Container mount: `/home/airflow/.aws:ro`

The AWS role identity was verified from an actual Airflow task using
`AwsBaseHook`.

The S3 readiness DAG used a deferrable `S3KeySensor` for:

`retail/raw/orders/orders.csv`

Tests covered: - Existing object detection. - Late-arriving object
detection after the task deferred. - Missing object timeout and failure.

The sensor used an explicit timeout and `retries=0` for the readiness
POC.

**Security limitation:** The POC role policy currently grants bucket
listing and broad object-level read/write/delete permissions within the
project bucket. This was an intentional learning choice, not a
production least-privilege policy. Narrow permissions to required
prefixes and actions before production use. AWS credentials remained
outside the repository and were mounted read-only.

### 19.6 Asset producer-consumer design

The producer `northstar_s3_readiness` publishes:

`s3://northstar-retail-poc-airflow/retail/raw/orders/orders.csv`

through the sensor's `outlets` parameter after successful readiness
detection.

The consumer `northstar_orders_consumer` subscribes to the same Asset
using `schedule=[orders_asset]`. It does not run its own S3 sensor.

One producer can publish an Asset consumed by multiple independent
downstream DAGs. This avoids duplicating the same S3 readiness polling
in every consumer.

**Scope distinction:** The consumer was verified through Airflow Asset
scheduling. Native S3 Event Notifications → SQS → Airflow was not
implemented. The producer still polls S3 through its deferrable sensor.

### 19.7 Polling and operational design

Approximate logical sensor checks per hour:

`number_of_sensors × 3600 / poke_interval_seconds`

For 100 sensors: - 10-second interval: 36,000 logical checks/hour. -
30-second interval: 12,000 logical checks/hour. - 60-second interval:
6,000 logical checks/hour. - 300-second interval: 1,200 logical
checks/hour.

These are logical checks, not guaranteed one-to-one AWS API request
counts.

Design guidance: - Use poke for short waits. - Use reschedule when
deferrable waiting is unavailable and worker-slot release is needed. -
Prefer deferrable sensors for long, unpredictable waits, while
monitoring Triggerer health and capacity. - Use Assets to coordinate
downstream DAGs without duplicate external readiness sensors. - Evaluate
S3 Event Notifications and SQS for a higher-volume event-driven
ingestion design.

### 19.8 Verification and completion

-   Docker Compose configuration validation succeeded.
-   `airflow dags list-import-errors` returned `No data found`.
-   All seven Module 06 DAG IDs appeared in the registered DAG listing.
-   Triggerer service was reported `Up` and `healthy`.
-   Producer-to-consumer Asset scheduling was exercised successfully.
-   Module 06 documentation was added at
    `docs/module-06-sensors-deferrable-event-driven-workflows.md`.
-   Changes were committed and pushed on branch `module6` (commit hash
    not recorded in this README update).

**Module 06 status: PASSED.**

### 19.9 Remaining considerations

-   Tighten the POC IAM policy before production use.
-   Native S3 Event Notifications → SQS ingestion remains a future
    design option, not an implemented feature.
-   The AWS connection test DAG is a diagnostic learning artifact;
    review whether to retain it or move it out of the production DAG
    folder when preparing a deployment.
-   Continue to distinguish learning POC evidence from production
    readiness.

------------------------------------------------------------------------

## 20. Module 07 — Hooks, Connections, Providers and AWS Authentication

**Airflow version:** 3.3.1  
**Amazon provider:** 9.34.0  
**Learning status:** PASSED — hands-on exercises, benchmark validation and final knowledge check completed.  
**AWS connection ID:** `northstar-aws`  
**AWS region:** `us-east-1`  
**Cheatsheet:** `docs/module-07-hooks-connections-providers-aws-authentication-cheatsheet.md`

### 20.1 Learning outcomes

- Distinguished provider packages, Hooks, Operators and Sensors.
- Used Airflow Connections to centralize external-system configuration.
- Configured and used the `northstar-aws` connection for AWS access.
- Practised S3 access using `S3Hook`.
- Waited for S3 object readiness using `S3KeySensor`.
- Orchestrated AWS Glue using `GlueJobOperator`.
- Executed Athena SQL using `AthenaOperator`.
- Used `AthenaHook` and its underlying boto3 client for controlled query submission, polling and result retrieval.
- Reviewed AWS credential-chain behavior, local profile use, IAM role authentication and least-privilege design.
- Implemented Athena query-submission idempotency and query execution monitoring.
- Compared CSV, Parquet and partitioned Parquet performance using an automated Athena benchmark.

### 20.2 Provider and connection conventions

| Item | Northstar configuration |
|---|---|
| Airflow core | `3.3.1` |
| Amazon provider | `9.34.0` |
| AWS connection ID | `northstar-aws` |
| Local AWS profile | `northstar-airflow` |
| AWS region | `us-east-1` |
| Airflow IAM role | `NorthstarAirflowRole` |

Provider versions are observed environment versions. Continue to pin compatible dependencies and verify provider APIs against the installed version. A complete dependency lock file has not been established.

### 20.3 AWS integration patterns exercised

| Integration | Interface | Business purpose |
|---|---|---|
| S3 object inspection | `S3Hook` | List, check and inspect objects |
| S3 file readiness | `S3KeySensor` | Wait for an expected source object |
| Glue ETL execution | `GlueJobOperator` | Launch and monitor a Glue job |
| Athena SQL execution | `AthenaOperator` | Execute validation and analytics SQL |
| Custom Athena workflow | `AthenaHook` | Submit, poll and retrieve query results |
| Low-level AWS API | `AwsBaseHook` / boto3 | Access AWS APIs not exposed by a higher-level hook |

The relevant provider imports and short business-case syntax examples are maintained in the Module 07 cheatsheet.

### 20.4 AWS authentication and security decisions

- The Airflow AWS connection ID is `northstar-aws`.
- Local development uses the `northstar-airflow` profile and role-assumption chain.
- AWS role identity was verified from an Airflow task.
- Credentials and AWS configuration remain outside the Git repository and are mounted read-only in the local container environment.
- DAG code references the connection ID rather than embedding AWS access keys.
- Airflow's AWS permissions and the Glue job's execution-role permissions are separate responsibilities.
- Create AWS clients and perform network calls inside task execution, not during DAG parsing.

**Production security follow-up:** The POC IAM permissions are broader than a production least-privilege design. Restrict S3 access to required prefixes and actions, review Glue/Athena permissions, and document the deployed workload-identity strategy before production use. A production Secrets Backend configuration was covered conceptually but was not completed as a deployment exercise.

### 20.5 Athena query idempotency and recovery

A deterministic SHA-256 token was derived from the DAG ID, run ID, task ID and SQL statement and supplied as Athena's `ClientRequestToken`.

Key findings:

- Reusing the same token with the same request parameters can return the same Athena query execution ID.
- Query-submission idempotency does not guarantee idempotent downstream data writes.
- Submission and monitoring can be separated so a retry does not blindly submit another query.
- A failed Athena execution cannot be resumed; a new logical execution requires a new token.
- Small execution identifiers and metrics belong in XCom; query datasets do not.

`AthenaHook` methods exercised included `run_query`, `poll_query_status`, `get_query_results` and `get_conn`. The underlying boto3 client was used for `get_query_execution`.

### 20.6 Athena monitoring

The monitoring exercise captured:

- `DataScannedInBytes`
- `EngineExecutionTimeInMillis`
- `TotalExecutionTimeInMillis`
- `QueryQueueTimeInMillis`
- `QueryPlanningTimeInMillis`

These metrics help distinguish data scanned, engine execution, queue delay and query planning overhead. Scan reduction should not be reported as an equivalent runtime improvement.

### 20.7 Automated benchmark evidence

The benchmark used 21.25 million synthetic order records across CSV, nonpartitioned Parquet and partitioned Parquet datasets.

| Dataset | Approximate stored size |
|---|---:|
| Source CSV | 2.02 GiB |
| Nonpartitioned Parquet | 534 MiB |
| Partitioned Parquet | 548 MiB |

For the January 2026 filtered query:

| Format | Data scanned |
|---|---:|
| CSV | 2067.38 MB |
| Parquet | 127.94 MB |
| Partitioned Parquet | 4.34 MB |

This represents approximately 99.79% less data scanned for the tested January query when comparing CSV with partitioned Parquet.

Validation evidence:
- Full record counts matched across all three formats: 21,250,000.
- January 2026 record counts matched: 900,323.
- January revenue reconciled across formats.
- Category aggregations matched.
- The automated benchmark executed nine queries and all validations passed.
- The JSON benchmark report was uploaded to the S3 benchmark reports prefix.

**Interpretation notes:** Athena may use metadata/statistics optimizations for `COUNT(*)`; a reported zero scanned MB does not mean no physical work occurred. Query queue and planning time can affect total runtime. The scan reduction applies to the tested query and data layout, not every workload.

### 20.8 Key architecture decisions

- Use Hooks for direct interaction with external systems from Python task logic.
- Use Operators for standard task-level integrations.
- Use Sensors when a workflow must wait for an external condition.
- Use an Airflow Connection ID instead of embedding credentials in DAG source.
- Prefer IAM roles/workload identity and temporary credentials over long-lived access keys.
- Keep distributed Spark transformation in AWS Glue; keep orchestration, dependencies, retries and monitoring in Airflow.
- Keep large datasets in S3 and pass only small metadata/references through XCom.
- Pin compatible provider versions and verify exact method signatures.
- Avoid AWS network calls during DAG parsing.

### 20.9 Completion and deferred hardening

**Module 07 status: PASSED.** The final knowledge check was passed. The learner demonstrated understanding of Hooks versus Operators, IAM role-based authentication and the Airflow/Glue orchestration boundary.

Deferred production-hardening items:
- Narrow POC IAM policies to the exact required resources and actions.
- Finalize local versus deployed authentication documentation.
- Implement and verify a production Secrets Backend if required by the target deployment.
- Review diagnostic DAG placement and complete repository/Git closeout.
- Establish reproducible provider/dependency constraints.

These items are documented follow-ups and do not block learning completion.

------------------------------------------------------------------------

## 21. Next Learning Milestone

**Module 08 — Branching, Trigger Rules, Retries, Callbacks and Failure Recovery**

Focus: conditional workflow paths, downstream trigger behavior, retry policies, callbacks, failure handling and safe recovery patterns for the Northstar Retail Data Platform.
