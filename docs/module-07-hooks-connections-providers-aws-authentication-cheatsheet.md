# Module 07 — Airflow Hooks, Connections, Providers & AWS Authentication

**Project:** Northstar Retail Data Platform  
**Environment:** Apache Airflow 3.3.1 | Amazon Provider 9.34.0  
**Status:** PASSED

---

## 1. Provider packages

**Business case:** Use AWS integrations maintained by the Airflow Amazon provider instead of writing every AWS integration from scratch.

```bash
pip install apache-airflow-providers-amazon==9.34.0
```

Check installed versions:

```bash
pip show apache-airflow
pip show apache-airflow-providers-amazon
```

List provider packages:

```bash
pip list | grep apache-airflow-providers
```

**Remember**
- Airflow core and provider versions must be compatible.
- Pin provider versions in requirements.
- Verify imports and operator parameters against the installed provider version.

## 2. Airflow Connections

**Business case:** Store connection configuration centrally so DAGs do not contain credentials or endpoint details.

Example connection ID:

```python
aws_conn_id = "northstar-aws"
```

Use the connection in an AWS operator:

```python
aws_conn_id="northstar-aws"
region_name="us-east-1"
```

Inspect connections:

```bash
airflow connections list
```

Add a connection through the CLI (example using a local profile):

```bash
airflow connections add northstar-aws \
  --conn-type aws \
  --conn-extra '{"profile_name":"northstar-airflow","region_name":"us-east-1"}'
```

**Remember**
- A connection ID is a reference to connection configuration.
- It is not the IAM role itself.
- Do not commit passwords, access keys, secret keys or connection exports to Git.
- In production, prefer workload identity or an IAM role over long-lived credentials.

## 3. Hooks vs Operators vs Sensors

| Component | Responsibility | Example |
|---|---|---|
| Hook | Interact with an external system | `S3Hook` |
| Operator | Execute a defined workflow task | `GlueJobOperator` |
| Sensor | Wait for a condition | `S3KeySensor` |

**Business case:** Check whether a source file exists, inspect S3, and then launch a Glue transformation.

## 4. S3Hook — inspect or interact with S3

**Business cases**
- List objects under a prefix.
- Check whether an object exists.
- Read a small object.
- Upload a control or manifest file.

Import:

```python
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
```

Create hook inside task execution:

```python
hook = S3Hook(aws_conn_id="northstar-aws")
```

Check object existence:

```python
exists = hook.check_for_key(
    key="retail/raw/orders/orders.csv",
    bucket_name="my-bucket"
)
```

List objects:

```python
keys = hook.list_keys(
    bucket_name="my-bucket",
    prefix="retail/raw/orders/"
)
```

Read a small text object:

```python
content = hook.read_key(
    key="retail/control/manifest.json",
    bucket_name="my-bucket"
)
```

Upload a local file:

```python
hook.load_file(
    filename="/tmp/manifest.json",
    key="retail/control/manifest.json",
    bucket_name="my-bucket",
    replace=True
)
```

**Production notes**
- Do not read huge datasets into Airflow memory.
- Do not push file contents into XCom.
- Use S3Hook for S3 interaction; use Glue or another processing engine for large transformations.
- Check the installed provider version for exact method signatures.

## 5. S3KeySensor — wait for a source file

**Business case:** A daily orders file may arrive late. Do not start the Glue job until the expected file exists.

Import:

```python
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
```

Essential syntax:

```python
wait_for_orders = S3KeySensor(
    task_id="wait_for_orders",
    bucket_name="my-bucket",
    bucket_key="retail/raw/orders/orders.csv",
    aws_conn_id="northstar-aws",
    poke_interval=60,
    timeout=3600,
    mode="reschedule"
)
```

**Important**
- `poke_interval`: time between checks.
- `timeout`: maximum time allowed for waiting.
- `mode="reschedule"`: releases the worker slot between checks.
- Use deferrable mode when the installed sensor/provider supports it and the Triggerer is configured.
- Use wildcard matching only when the business rule permits it.

## 6. GlueJobOperator — launch an AWS Glue job

**Business case:** Once raw orders are ready, launch the Glue Spark ETL job.

Import:

```python
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
```

Essential syntax:

```python
run_glue = GlueJobOperator(
    task_id="run_orders_glue",
    job_name="northstar_orders_raw_to_curated",
    aws_conn_id="northstar-aws",
    region_name="us-east-1",
    wait_for_completion=True,
    deferrable=False,
    verbose=False,
    job_poll_interval=15,
    stop_job_run_on_kill=True
)
```

**Useful parameters**
- `job_name`: existing Glue job.
- `aws_conn_id`: AWS connection.
- `wait_for_completion`: wait for the Glue run to finish.
- `deferrable`: use deferrable execution when supported and configured.
- `job_poll_interval`: polling interval.
- `stop_job_run_on_kill`: request job termination when the Airflow task is killed.

**Production notes**
- Set task-level execution timeouts and appropriate retries.
- Keep Spark transformations inside Glue, not inside Airflow workers.
- `verbose=True` may require additional CloudWatch permissions.
- Glue's execution role and Airflow's execution role have different responsibilities.

## 7. AthenaOperator — execute SQL

**Business case:** After Glue completes, execute SQL to validate curated data.

Import:

```python
from airflow.providers.amazon.aws.operators.athena import AthenaOperator
```

Essential syntax:

```python
run_validation = AthenaOperator(
    task_id="validate_orders",
    query="SELECT COUNT(*) FROM orders",
    database="northstar_retail",
    output_location="s3://my-bucket/athena-results/",
    aws_conn_id="northstar-aws",
    workgroup="primary",
    region_name="us-east-1"
)
```

**Use cases**
- Validate record counts.
- Check whether a partition is queryable.
- Compare raw and curated counts.
- Run reconciliation queries.

**Remember:** Athena query results and execution metadata are different from the actual business dataset. Avoid moving large result sets through XCom.

## 8. AthenaHook — submit, monitor and retrieve query results

**Business case:** Use a custom Python task when query submission and monitoring need to be controlled separately.

Import:

```python
from airflow.providers.amazon.aws.hooks.athena import AthenaHook
```

Create hook:

```python
hook = AthenaHook(
    aws_conn_id="northstar-aws",
    region_name="us-east-1"
)
```

Submit query:

```python
query_execution_id = hook.run_query(
    query="SELECT COUNT(*) FROM orders",
    query_context={"Database": "northstar_retail"},
    result_configuration={
        "OutputLocation": "s3://my-bucket/athena-results/"
    },
    workgroup="primary"
)
```

Poll query:

```python
status = hook.poll_query_status(
    query_execution_id=query_execution_id,
    max_polling_attempts=30,
    sleep_time=10
)
```

Retrieve results:

```python
results = hook.get_query_results(
    query_execution_id=query_execution_id
)
```

Access the underlying boto3 client for operations not exposed by the hook:

```python
client = hook.get_conn()

response = client.get_query_execution(
    QueryExecutionId=query_execution_id
)
```

**Important**
- `AthenaHook` exposes methods such as `run_query`, `poll_query_status`, `get_query_results` and `get_conn`.
- It does not expose a `get_query_execution()` method in the version exercised in this project.
- Use the underlying client when you need the boto3 `get_query_execution` API.

## 9. Boto3 through an Airflow AWS connection

**Business case:** Use an AWS API that a particular hook or operator does not expose.

Example:

```python
from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook

aws_hook = AwsBaseHook(
    aws_conn_id="northstar-aws",
    client_type="sts",
    region_name="us-east-1"
)

sts_client = aws_hook.get_conn()

identity = sts_client.get_caller_identity()
```

For S3:

```python
s3_client = AwsBaseHook(
    aws_conn_id="northstar-aws",
    client_type="s3",
    region_name="us-east-1"
).get_conn()
```

**Remember**
- Prefer a provider hook when it already offers the needed operation.
- Use `AwsBaseHook` and boto3 for lower-level AWS API access.
- Create clients inside task execution, not at DAG parse time.

## 10. AWS credential chain and authentication

**Business case:** Run the same DAG locally and in a deployed AWS environment without putting credentials into the DAG.

### Local development

Example AWS profile configuration:

```ini
[profile northstar-airflow]
role_arn = arn:aws:iam::<account-id>:role/NorthstarAirflowRole
source_profile = default
region = us-east-1
```

Airflow connection extra:

```json
{
  "profile_name": "northstar-airflow",
  "region_name": "us-east-1"
}
```

### Deployed environment

Use the execution environment's IAM role or supported workload identity.

```python
aws_conn_id="northstar-aws"
```

The AWS SDK credential chain resolves credentials. Depending on the environment and connection configuration, it can use role credentials, environment credentials, shared profiles or other supported providers.

**Never**
- Hardcode access keys in DAGs.
- Commit `~/.aws/credentials`.
- Print credentials in logs.
- Assume a local profile will exist in production.

## 11. IAM least privilege

**Business case:** Airflow needs permission to start Glue jobs and submit Athena queries, but should not receive unrestricted access to every AWS resource.

Think in terms of an action/resource matrix:

| Workflow operation | Example permission |
|---|---|
| Verify AWS identity | `sts:GetCallerIdentity` |
| List required S3 prefix | `s3:ListBucket` |
| Read source object | `s3:GetObject` |
| Write control/report object | `s3:PutObject` |
| Start Glue job | `glue:StartJobRun` |
| Check Glue job | `glue:GetJobRun` |
| Submit Athena query | `athena:StartQueryExecution` |
| Check Athena query | `athena:GetQueryExecution` |
| Read Athena results | `athena:GetQueryResults` |

**Important**
- Scope permissions to required resources and prefixes.
- Athena also needs appropriate S3 result-location permissions and relevant Glue Catalog permissions.
- Airflow role permissions and Glue job execution role permissions are separate.
- A working POC policy is not automatically production-ready.

## 12. Secrets Backend

**Business case:** Retrieve connections and secrets from a central secrets manager rather than storing sensitive values in the Airflow metadata database.

Conceptual configuration:

```ini
[secrets]
backend = <provider-specific-secrets-backend-class>
backend_kwargs = {"connections_prefix": "airflow/connections"}
```

Retrieve a connection by ID through Airflow's connection resolution:

```python
aws_conn_id = "northstar-aws"
```

**Remember**
- Configure a supported backend and its required permissions.
- Use the exact backend class and configuration for your chosen provider.
- Do not retrieve secrets manually and hardcode them into DAG source.
- The project scope covered the Secrets Backend concept; a production secrets-backend deployment was not a completed hands-on deliverable.

## 13. Athena query idempotency

**Business case:** A task retries after an uncertain response. Avoid accidentally submitting the same Athena query as a new execution.

Create a deterministic client request token:

```python
import hashlib

token_source = f"{dag_id}:{run_id}:{task_id}:{sql}"

client_request_token = hashlib.sha256(
    token_source.encode()
).hexdigest()
```

Submit through boto3:

```python
response = client.start_query_execution(
    QueryString=sql,
    QueryExecutionContext={"Database": "northstar_retail"},
    ResultConfiguration={
        "OutputLocation": "s3://my-bucket/athena-results/"
    },
    ClientRequestToken=client_request_token
)
```

Get execution ID:

```python
query_execution_id = response["QueryExecutionId"]
```

**Critical distinction**
- Same token + same request parameters can return the same Athena execution ID.
- Query submission idempotency is not the same as data-write idempotency.
- A failed Athena execution cannot simply be resumed; a new logical execution needs a new token.
- For reliable recovery, persist the execution ID and separate submission from monitoring.

## 14. Monitor Athena query execution

**Business case:** Record query performance and data scanned for operational monitoring and cost analysis.

```python
response = client.get_query_execution(
    QueryExecutionId=query_execution_id
)

execution = response["QueryExecution"]
status = execution["Status"]["State"]
statistics = execution["Statistics"]
```

Useful metrics:

```python
data_scanned = statistics["DataScannedInBytes"]

engine_time = statistics["EngineExecutionTimeInMillis"]

total_time = statistics["TotalExecutionTimeInMillis"]

queue_time = statistics["QueryQueueTimeInMillis"]

planning_time = statistics["QueryPlanningTimeInMillis"]
```

Log a compact JSON record:

```python
import json

logger.info(
    json.dumps(metrics, default=str)
)
```

**Remember**
- Store small metrics and query IDs in XCom.
- Do not push large query result sets into XCom.
- Separate queue time, planning time and engine execution time when investigating performance.

## 15. Airflow XCom — what to return from AWS tasks

**Business case:** Pass a reference to a Glue run or Athena execution to a downstream task.

Good XCom payload:

```python
return {
    "query_execution_id": query_execution_id,
    "status": status,
    "data_scanned_bytes": data_scanned
}
```

Avoid:

```python
return huge_dataframe
```

**Rule:** XCom is for small metadata and references, not datasets or large payloads.

## 16. Airflow orchestration vs Glue transformation

**Business case:** Process millions of retail orders.

| Airflow | AWS Glue |
|---|---|
| Schedule workflows | Execute Spark transformations |
| Manage dependencies | Distributed processing |
| Launch and monitor jobs | Read and write large datasets |
| Retry and recover tasks | Apply ETL logic |
| Record operational metadata | Produce curated data |

**Architecture rule:**

```text
Airflow
  -> S3 readiness
  -> Glue job
  -> Data quality checks
  -> Athena validation
  -> Publish / notify
```

Keep heavy Spark processing in Glue. Airflow is the orchestration control plane.

## 17. Benchmark findings — CSV vs Parquet vs partitioned Parquet

**Business case:** Determine whether a columnar and partitioned format reduces Athena scan volume.

Our benchmark:
- 21.25 million synthetic orders.
- CSV source: approximately 2.02 GiB.
- Nonpartitioned Parquet: approximately 534 MiB.
- Partitioned Parquet: approximately 548 MiB.
- 24 year/month partitions.

January 2026 query scan:

| Format | Data scanned |
|---|---:|
| CSV | 2067.38 MB |
| Parquet | 127.94 MB |
| Partitioned Parquet | 4.34 MB |

Approximate scan reduction from CSV to partitioned Parquet:

```python
reduction_pct = (
    (csv_scanned - partitioned_scanned)
    / csv_scanned
) * 100
```

Result: approximately **99.79% less data scanned** for that January query.

**Important qualifications**
- Counts and revenue reconciled across all three datasets.
- The automated benchmark ran nine queries; all validations passed.
- Scan reduction does not guarantee the same percentage of runtime improvement.
- Athena may optimize `COUNT(*)` using metadata/statistics; a reported zero scanned MB does not mean no physical work occurred.
- Queue and planning time can affect total query duration.

## 18. Common errors and lessons from this module

| Problem | Lesson |
|---|---|
| Missing CloudWatch permission with Glue verbose logs | Disable verbose logs if not needed, or grant narrowly scoped permissions |
| Glue overwrite failed | The job role may require `s3:DeleteObject` for the target path |
| Athena query submission permission denied | Check workgroup-scoped Athena permissions |
| Athena cannot access query results | Check S3 result-bucket permissions |
| Glue Catalog access denied | Check required Glue Catalog read permissions |
| Hook method not found | Inspect the installed provider's actual API |
| AWS call during DAG parsing | Move client creation and network calls inside task execution |

## 19. Airflow 3.3.1 quick rules

```python
from airflow.sdk import dag, task, Variable
```

- Use `airflow.sdk` for Airflow 3 DAG authoring.
- Import AWS hooks/operators/sensors from the installed provider.
- Avoid direct metadata database access from task code.
- Do not make AWS network calls during DAG parsing.
- Prefer TaskGroups over SubDAGs.
- Keep credentials and large datasets out of XCom.
- Verify provider method signatures against the installed version.

## 20. Module 07 interview revision

1. **Hook vs Operator:** Hook interacts with an external system; Operator defines an Airflow task.
2. **Hook vs Sensor:** Hook performs an operation; Sensor waits for a condition.
3. **Why AWS Connection?** Centralized connection resolution and credential configuration.
4. **Why IAM role?** Temporary credentials, reduced secret exposure and least-privilege access.
5. **Why Glue instead of Airflow Python processing?** Glue provides distributed Spark processing; Airflow orchestrates.
6. **Why AthenaHook instead of AthenaOperator?** Hook allows custom submission, polling and result handling inside Python logic.
7. **What belongs in XCom?** Small metadata, IDs, status and references.
8. **What is Athena idempotency?** Reusing a deterministic client request token for the same query submission.
9. **Does idempotent submission guarantee idempotent data writes?** No.
10. **Why pin provider versions?** Provider APIs and dependencies vary by version.

---

## Module 07 completion record

**Status: PASSED — learning completion.**

Hands-on areas completed:
- AWS connection and authentication.
- S3Hook.
- GlueJobOperator.
- AthenaOperator.
- AthenaHook and boto3.
- Athena query idempotency and recovery design.
- Athena monitoring metrics.
- Automated benchmark and validation.

**Deferred production hardening**
- Narrow the POC IAM policies to exact required resources and actions.
- Finalize local vs deployed authentication documentation.
- Evaluate a production Secrets Backend configuration.
- Review diagnostic DAG cleanup and repository closeout.

**Environment reference**
- Airflow: `3.3.1`
- Amazon provider: `9.34.0`
- AWS connection ID: `northstar-aws`
- AWS region: `us-east-1`
- Glue job: `northstar_orders_raw_to_curated`
- Athena database used in project: `northstar_retail`

**Next module:** Module 08 — Branching, Trigger Rules, Retries, Callbacks and Failure Recovery.
