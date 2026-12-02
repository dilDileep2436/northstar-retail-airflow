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
│   └── retail_daily_ingestion.py
├── M0_airflow_architecture.md
├── Module_03_Cheatsheet.md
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

## 18. Next Learning Milestone

**Module 05 — XCom, Task Context and Inter-Task Communication**

Module 05 will build on the TaskFlow and dependency patterns from Modules 03 and 04. It will focus on passing small metadata between tasks, understanding XCom behavior and lifecycle, and using runtime task context safely. Large datasets must remain in files or object storage rather than being passed through XCom.
