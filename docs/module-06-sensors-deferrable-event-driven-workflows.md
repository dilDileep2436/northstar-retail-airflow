# Module 06 — Sensors, Deferrable Operators and Event-Driven Workflows

**Project:** Northstar Retail Data Platform  
**Module:** 06  
**Status:** Completed — all assignments passed  
**Environment:** Apache Airflow 3.3.1  
**Executor:** CeleryExecutor  
**Python:** 3.13  
**Business timezone:** Asia/Kolkata  
**AWS Region:** us-east-1

---

## 1. Module Objective

Understand how Airflow waits for external conditions, handles delayed data arrivals, and coordinates downstream workflows without unnecessarily occupying worker resources.

The module focused on:

- Sensor fundamentals and execution modes.
- Sensor timeout, retries and soft-fail behaviour.
- Deferrable operators and the Triggerer.
- S3 file readiness detection.
- Asset-based producer-consumer orchestration.
- Polling cost and operational design.

**Business scenario:** Retail suppliers deliver files at unpredictable times. Airflow must detect file availability, handle late or missing deliveries, and trigger downstream processing efficiently.

---

## 2. Assignment Summary

| Assignment | Topic | Result |
|---|---|---|
| A01 | Sensor fundamentals and modes | Passed |
| A02 | Timeout, retry and soft_fail | Passed |
| A03 | Deferrable sensors and Triggerer | Passed |
| A04 | AWS S3 readiness integration | Passed |
| A05 | Event-driven orchestration using Assets | Passed |
| A06 | Polling cost and operational design | Passed |
| A07 | Integrated assessment | Passed |

---

## 3. A01 — Sensor Fundamentals and Modes

Implemented DAG:

`northstar_sensor_modes_demo`

File monitored:

`/opt/airflow/data/retail/raw/orders/orders.csv`

Implemented two PythonSensors:

### Poke mode

```python
PythonSensor(
    task_id="sensor_poke",
    python_callable=check_delivery,
    mode="poke",
    poke_interval=30,
    timeout=300,
    retries=0,
)
```

**Behaviour:**

- Sensor checks the condition.
- If false, it waits for the configured interval.
- Worker remains occupied while waiting.

### Reschedule mode

```python
PythonSensor(
    task_id="sensor_reschedule",
    python_callable=check_delivery,
    mode="reschedule",
    poke_interval=30,
    timeout=300,
    retries=0,
)
```

**Behaviour:**

- Sensor checks the condition.
- If false, the task is rescheduled.
- Worker slot is released between checks.
- Scheduler schedules the next attempt.

### Observed evidence

- Poke sensor remained in `running` state while waiting.
- Reschedule sensor entered `up_for_reschedule`.
- Both sensors succeeded after the file was created.

**Learning:** Poke is appropriate for short waits. Reschedule is more resource-efficient for longer waits when deferrable implementations are unavailable.

---

## 4. A02 — Timeout, Retry and Soft Fail

Implemented DAGs:

- `northstar_sensor_timeout_demo`
- `northstar_sensor_retry_demo`

### Sensor timeout

Tested a sensor with:

```python
timeout=60
retries=1
retry_delay=15
soft_fail=False
```

When the file did not arrive, the sensor raised:

`AirflowSensorTimeout`

The task ultimately failed.

**Important finding:** Sensor `timeout` is the total waiting limit. An `AirflowSensorTimeout` does not trigger a retry simply because `retries` is configured.

### Transient failure and retry

Simulated a temporary dependency failure using `ConnectionError`.

The first attempt raised an exception. The task entered `up_for_retry`. The second attempt succeeded.

This demonstrated ordinary task retry behaviour.

### Soft fail

Tested:

```python
soft_fail=True
```

When the sensor timed out, the task entered `skipped` state rather than `failed`.

**Important distinction:**

- Mandatory business data should normally fail when unavailable.
- Optional dependencies may use soft-fail behaviour.
- A DAG with only skipped tasks may appear successful, so skipped status must not be mistaken for successful data delivery.

### Three timeout/retry concepts

| Setting | Meaning |
|---|---|
| Sensor `timeout` | Maximum total sensor waiting period |
| `execution_timeout` | Maximum allowed task execution duration |
| `retries` | Reattempts after eligible task failures |

---

## 5. A03 — Deferrable Sensors and Triggerer

Implemented DAG:

`northstar_deferrable_sensor_demo`

Used:

```python
FileSensor(
    task_id="wait_for_orders_file",
    filepath="orders.csv",
    deferrable=True,
    poke_interval=10,
    timeout=300,
    retries=0,
)
```

Configured filesystem connection:

`fs_default`

Filesystem connection Extra:

```json
{
  "path": "/opt/airflow/data/retail/raw/orders"
}
```

### Deferrable execution lifecycle

1. Sensor starts on a worker.
2. Sensor defers its execution.
3. Triggerer asynchronously monitors the condition.
4. Worker slot is released.
5. Triggerer emits a trigger event when the condition is satisfied.
6. Airflow resumes the task on a worker.
7. Task completes.

### Experiments performed

**A03A — Deferrable FileSensor**

- Initially encountered missing `fs_default` connection.
- Corrected the connection.
- Fixed an accidental leading tab in the filesystem path.
- Triggerer detected the file and resumed the task successfully.

**A03B — Multiple concurrent triggers**

- Started two independent DAG runs.
- Both tasks entered deferred state.
- Triggerer reported two running triggers.
- Created the file.
- Both tasks resumed and succeeded.

**A03C — Triggerer failure and recovery**

- Deferred a sensor.
- Stopped the Triggerer.
- Observed the task remain deferred during the outage.
- Restarted the Triggerer.
- Waited for health recovery.
- Created the file after restart.
- Task resumed and succeeded.

**Learning:** Deferrable sensors reduce worker-slot occupancy during long waits, but introduce a dependency on Triggerer availability and capacity.

---

## 6. A04 — AWS S3 Readiness Integration

Created a dedicated POC S3 bucket:

`northstar-retail-poc-airflow`

Region:

`us-east-1`

Versioning was enabled. A test object was uploaded and its metadata verified, including SSE-S3 encryption.

### AWS IAM architecture

Created:

- IAM user: `northstar-airflow-bootstrap`
- IAM role: `NorthstarAirflowRole`
- IAM policy: `NorthstarAirflowS3Policy`
- Airflow connection: `northstar-aws`

The IAM user assumes the role through AWS STS.

The Airflow environment uses the role profile:

`northstar-airflow`

Verified identity using:

`aws sts get-caller-identity --profile northstar-airflow`

The resulting identity was an assumed-role ARN for `NorthstarAirflowRole`.

### Credential isolation

AWS configuration was stored outside the Git repository:

`~/.aws-northstar`

Docker Compose mounts it into Airflow containers as:

`/home/airflow/.aws:ro`

The mount is read-only.

Configuration is shared with the Airflow services through the common Compose configuration.

### Airflow AWS connection

Connection ID:

`northstar-aws`

Connection type:

`aws`

Extra:

```json
{
  "profile_name": "northstar-airflow"
}
```

A real Airflow task using `AwsBaseHook` successfully retrieved the AWS caller identity and verified the expected role.

### S3 readiness DAG

Implemented DAG:

`northstar_s3_readiness`

Final sensor configuration:

```python
S3KeySensor(
    task_id="wait_for_orders_file",
    bucket_name="northstar-retail-poc-airflow",
    bucket_key="retail/raw/orders/orders.csv",
    aws_conn_id="northstar-aws",
    deferrable=True,
    poke_interval=30,
    timeout=300,
    retries=0,
    outlets=[orders_asset],
)
```

### S3 experiments

| Experiment | Observed result |
|---|---|
| Existing object | Sensor succeeded |
| Late-arriving object | Sensor deferred, detected uploaded object and succeeded |
| Missing object | Sensor timed out and failed |

The missing-object test demonstrated that the sensor does not wait indefinitely.

### IAM security consideration

The POC role has bucket-level listing and object permissions, including read, write and delete operations across the project bucket.

This was an intentional POC decision.

For production, permissions should be narrowed to the required prefixes and actions. Avoid unnecessary delete privileges.

---

## 7. A05 — Event-Driven Orchestration with Airflow Assets

Implemented:

- Producer DAG: `northstar_s3_readiness`
- Consumer DAG: `northstar_orders_consumer`

Shared Asset:

```python
orders_asset = Asset(
    "s3://northstar-retail-poc-airflow/retail/raw/orders/orders.csv"
)
```

### Producer

The S3 readiness sensor publishes the Asset through:

```python
outlets=[orders_asset]
```

The Asset is updated when the sensor task succeeds.

### Consumer

The consumer subscribes to the same Asset:

```python
@dag(
    dag_id="northstar_orders_consumer",
    schedule=[orders_asset],
    catchup=False,
)
```

No separate S3 sensor is required in the consumer.

### Verified execution

- Producer DAG was manually triggered.
- S3 object readiness check succeeded.
- Producer updated the Asset.
- Consumer was automatically scheduled.
- Consumer task succeeded.

Observed consumer log:

```text
Northstar orders asset event received.
Starting downstream orders processing.
```

### One producer and multiple consumers

One producer can publish the same Asset for multiple downstream DAGs.

Example:

```text
                    S3 readiness producer
                            |
                       Asset update
                            |
                 Shared orders Asset
                    /       |       \
                   /        |        \
             Orders ETL  Analytics  Data Quality
```

Each consumer can use the same Asset URI and run its own processing logic.

**Important:** This implementation uses Airflow Asset scheduling. It does not implement native S3 Event Notifications or SQS-based event ingestion.

---

## 8. A06 — Polling Cost and Operational Design

### Execution-mode comparison

| Mode | Worker occupied while waiting? | Triggerer required? |
|---|---|---|
| Poke | Yes | No |
| Reschedule | No, between checks | No |
| Deferrable | No, while deferred | Yes |
| Asset consumer | No independent sensor polling | No, for Asset scheduling itself |

### Approximate polling calculations

Formula:

`Checks per hour = Number of sensors × 3600 / Poll interval in seconds`

For 100 sensors:

| Poll interval | Approximate logical checks/hour |
|---|---:|
| 10 seconds | 36,000 |
| 30 seconds | 12,000 |
| 60 seconds | 6,000 |
| 300 seconds | 1,200 |

These are logical sensor checks, not guaranteed one-to-one AWS API request counts.

### Trade-off

- Shorter intervals: faster detection, more polling activity.
- Longer intervals: reduced polling activity, increased detection latency.

### Design recommendations

- Use poke mode for short waits.
- Use reschedule mode when deferrable sensors are unavailable.
- Prefer deferrable sensors for long, unpredictable waits.
- Use Assets for downstream orchestration.
- Monitor Triggerer health, capacity and deferred-task age.
- For large-scale external file ingestion, evaluate S3 Event Notifications with SQS.

---

## 9. Final Architecture

```text
                  AWS S3
                    |
             orders.csv arrives
                    |
                    v
          northstar_s3_readiness
                    |
              S3KeySensor
               Deferrable
                    |
                    v
             Airflow Triggerer
                    |
              File detected
                    |
                    v
              Asset update
                    |
          Shared orders Asset
                    |
          +---------+---------+
          |         |         |
          v         v         v
       Orders    Analytics  Data Quality
        ETL       Consumer    Consumer
```

The producer owns external file readiness detection. The Asset communicates data readiness. Downstream consumers own their respective processing logic.

---

## 10. Operational and Security Checklist

- [x] Sensor waits have explicit timeouts.
- [x] Mandatory missing-file scenario tested.
- [x] Retry behaviour tested with a transient exception.
- [x] Soft-fail behaviour tested.
- [x] Poke and reschedule modes compared.
- [x] Deferrable sensor successfully tested.
- [x] Multiple concurrent triggers tested.
- [x] Triggerer outage and recovery tested.
- [x] AWS role assumption verified.
- [x] S3 existing, late and missing object scenarios tested.
- [x] Asset producer-consumer scheduling verified.
- [x] Docker Compose configuration validated.
- [x] DAG import-error check returned `No data found`.
- [x] All seven Module 06 DAGs registered.
- [x] Triggerer health confirmed.
- [x] AWS credentials kept outside the repository and mounted read-only.

---

## 11. Key Lessons Learned

1. Poke and reschedule are different worker-slot management strategies.
2. Sensor timeout does not automatically trigger a retry.
3. `soft_fail=True` produces a skipped task, not a successful delivery.
4. Deferrable sensors use the Triggerer for asynchronous waiting.
5. Triggerer health is important for deferred workloads.
6. AWS role assumption avoids placing long-lived AWS credentials in DAG code.
7. S3 readiness can be handled by one producer.
8. Airflow Assets allow multiple downstream consumers to react to one upstream update.
9. Duplicate polling can be avoided by separating data detection from downstream processing.
10. Polling interval is an operational trade-off between detection latency and polling activity.

---

## 12. Final Module Verdict

**Module 06 — PASSED**

All seven assignments were completed.

The implementation demonstrated sensor execution modes, timeout and retry semantics, deferrable execution, Triggerer recovery, AWS S3 readiness, Asset-based orchestration and polling-cost considerations.

The Northstar project now has a working POC pattern for asynchronous external data readiness and downstream event-driven orchestration.

**Next module:** Continue with the next topic in the Northstar Airflow learning roadmap.
