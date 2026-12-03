# Northstar Retail --- Module 05 Metadata Contract and XCom Design

**Project:** Northstar Retail Data Platform\
**Module:** 05 --- XCom, Task Context and Inter-Task Communication\
**Target Airflow version:** 3.3.1\
**Status:** Draft for review\
**Scope:** Metadata-only communication between validation, Glue
transformation, and Athena verification tasks

------------------------------------------------------------------------

## 1. Purpose and orchestration boundary

Airflow coordinates the Northstar workflow. XCom is used to exchange
small, serializable metadata between task instances in the same DAG run.

XCom is not a data transport layer or a permanent business audit store.

  -----------------------------------------------------------------------
  Component                           Responsibility
  ----------------------------------- -----------------------------------
  Amazon S3                           Stores source files, manifests,
                                      curated datasets, and audit
                                      artifacts

  Airflow                             Orchestrates tasks, dependencies,
                                      retries, run state, and
                                      observability

  XCom                                Passes small metadata and storage
                                      references between tasks

  AWS Glue                            Performs distributed data
                                      transformations

  Amazon Athena                       Performs SQL-based verification and
                                      analytics-readiness checks
  -----------------------------------------------------------------------

**Design rule:** Pass an S3 object or manifest reference through XCom,
not the contents of the referenced file.

Do not pass datasets, credentials, Boto3 clients, database connections,
or other large/runtime objects through XCom.

## 2. Producer and consumer mapping

The intended metadata flow is:

``` text
validate_orders_delivery
        |
        | manifest reference, record count, validation result, run ID
        v
submit_glue_transformation
        |
        | Glue run ID, curated output prefix
        v
verify_athena_results
```

  -----------------------------------------------------------------------------------------------------
  Producer task                  Published metadata    Consumer task                  Consumer purpose
  ------------------------------ --------------------- ------------------------------ -----------------
  `validate_orders_delivery`     `manifest_ref`        `submit_glue_transformation`   Identify the
                                                                                      validated input
                                                                                      manifest

  `validate_orders_delivery`     `record_count`        `submit_glue_transformation`   Know the input
                                                                                      record count

  `validate_orders_delivery`     `validation_status`   Optional downstream gate       Apply the
                                                                                      business
                                                                                      validation
                                                                                      outcome

  `validate_orders_delivery`     `current_run_id`      Operational diagnostics when   Correlate
                                                       needed                         metadata with the
                                                                                      DAG run

  `submit_glue_transformation`   `glue_run_id`         `verify_athena_results`        Identify the Glue
                                                                                      execution

  `submit_glue_transformation`   `curated_prefix`      `verify_athena_results`        Identify the
                                                                                      curated output
                                                                                      location

  `verify_athena_results`        Quality summary       Downstream                     Communicate
                                                       publication/notification       verification
                                                       tasks, if added                outcome
  -----------------------------------------------------------------------------------------------------

The first two practical DAGs demonstrate both TaskFlow automatic
return-value XCom and explicit XCom keys. The runtime-context inspector
demonstrates reading execution context without using XCom.

## 3. Metadata schema

The following is the proposed Northstar contract. Examples are synthetic
and are not real AWS resource identifiers.

  -------------------------------------------------------------------------------------------------------------
  Field                  Type           Example                                 Producer       Intended
                                                                                               consumer
  ---------------------- -------------- --------------------------------------- -------------- ----------------
  `source`               string         `orders`                                Validation     Diagnostics /
                                                                                               downstream tasks

  `manifest_ref`         string         `retail/control/orders/manifest.json`   Validation     Glue

  `record_count`         integer        `1500`                                  Validation     Glue /
                                                                                               reconciliation

  `validation_status`    string         `VALID`                                 Validation     Quality gate /
                                                                                               orchestration

  `current_run_id`       string         `manual__example-run-id`                Validation or  Diagnostics /
                                                                                runtime        correlation
                                                                                context        

  `glue_run_id`          string         `jr_northstar_001`                      Glue           Athena
                                                                                submission     verification /
                                                                                               diagnostics

  `curated_prefix`       string         `retail/curated/orders/`                Glue           Athena
                                                                                submission     verification

  `quality_status`       string         `PASSED`                                Athena         Publication /
                                                                                verification   notification

  `verified_row_count`   integer        `1495`                                  Athena         Reconciliation /
                                                                                verification   reporting

  `rejected_row_count`   integer        `5`                                     Athena         Reconciliation /
                                                                                verification   reporting
  -------------------------------------------------------------------------------------------------------------

### Contract conventions

-   Use stable, descriptive `snake_case` field names.
-   Use strings for identifiers, statuses, and object references.
-   Use integers for whole-record counts.
-   Define allowed status values consistently (for example, `VALID`,
    `INVALID`, `PASSED`, and `FAILED`).
-   Treat object references as identifiers, not as file contents.
-   Keep the schema small and version it if downstream consumers need a
    coordinated change.
-   Do not include credentials, access tokens, account secrets, or
    environment-specific secrets.

The examples above describe a proposed contract. The current learning
DAGs use synthetic values and do not yet implement a production schema
validator.

## 4. Serialization and payload design

### 4.1 JSON-compatible values

Prefer simple JSON-compatible values:

-   strings
-   integers
-   finite floating-point numbers where appropriate
-   booleans
-   `None`
-   lists and dictionaries containing compatible values

For example:

``` python
metadata = {
    "source": "orders",
    "manifest_ref": "retail/control/orders/manifest.json",
    "record_count": 1500,
    "validation_status": "VALID",
}
```

A basic JSON serialization round-trip test is:

``` python
import json

serialized = json.dumps(metadata)
restored = json.loads(serialized)

assert restored == metadata
```

This verifies that the example payload can be represented as JSON and
reconstructed. It is a unit-level compatibility check; it does **not**
by itself test Airflow's configured XCom backend or prove that every
Python object is supported by that backend.

### 4.2 Values to convert or avoid

  -----------------------------------------------------------------------
  Value                               Design decision
  ----------------------------------- -----------------------------------
  `datetime`                          Convert to a documented ISO-8601
                                      string before placing it in a JSON
                                      contract

  `set`                               Convert to a list if
                                      order/uniqueness semantics are
                                      explicitly understood

  Pandas DataFrame                    Do not place in XCom; store data in
                                      S3 and pass a reference

  CSV/Parquet contents                Do not place in XCom; keep the
                                      dataset in S3

  Boto3 client/resource               Do not place in XCom; create
                                      clients inside the task that needs
                                      them

  Database connection/session         Do not place in XCom

  Credentials or tokens               Never place in XCom
  -----------------------------------------------------------------------

### 4.3 Payload size policy

Northstar uses a **small-metadata-only** policy. Payloads should contain
only the fields required by downstream tasks.

There is no universal safe XCom size limit that should be assumed for
every Airflow deployment. Actual limits and performance depend on the
configured backend, metadata database, object-storage configuration, and
deployment resources.

For this project:

1.  Keep routine XCom payloads to a few scalar fields and short
    lists/dictionaries.
2.  Do not use XCom to transport rows, files, DataFrames, or API
    response bodies.
3.  If metadata becomes unexpectedly large, store the detailed artifact
    in S3 and pass its reference.
4.  Treat any future object-storage XCom backend as a storage
    implementation detail, not permission to pass datasets through XCom.
5.  Record and review the deployed backend and its configuration before
    relying on backend-specific size behavior.

No numeric payload-size threshold has been approved for this project
yet.

## 5. XCom lifecycle, retries, and idempotency

### 5.1 Lifecycle and scope

-   XCom values are associated with task instances and DAG runs.
-   A downstream task normally pulls values from the relevant upstream
    task in the current DAG run.
-   TaskFlow return values are automatically published under the
    `return_value` key when return-value XCom pushing is enabled.
-   Explicit XCom uses application-defined keys with `xcom_push()` and
    `xcom_pull()`.
-   XCom is not the authoritative long-term record of business
    processing or audit history.

### 5.2 Retry behavior

Airflow clears a task's prior XComs when that task is retried, helping
prevent an earlier attempt's XCom output from being mistaken for the new
attempt's result.

However, clearing XCom does not reverse an external side effect. For
example, a task may submit a Glue job successfully and then fail before
completing its own work. A retry could submit another job unless the
task is designed to handle that situation.

### 5.3 Idempotency expectations

-   Derive a stable business operation identity from the source,
    business date/interval, and delivery identity where appropriate.
-   Check whether an equivalent external operation has already been
    submitted before repeating it.
-   Use Glue job arguments or an external run/audit record to correlate
    a submission with the Airflow run.
-   Make output writes safe for reruns; avoid uncontrolled duplicate
    publication.
-   Do not rely on the presence or absence of an XCom record as the only
    proof that an external operation did or did not happen.
-   Store durable business audit information in an appropriate
    persistent system, such as S3 audit manifests or a governed
    operational store.

The learning DAGs use synthetic Glue identifiers. They do not yet
implement real Glue submission, deduplication, or external-side-effect
recovery.

## 6. Task context versus XCom

Task context provides information about the currently executing task and
DAG run. It is not the same as inter-task XCom communication.

Examples used in the runtime-context inspector:

  Context value                      Meaning
  ---------------------------------- ---------------------------------------------------
  `context["ti"]`                    Current TaskInstance
  `context["dag_run"]`               Current DAG Run
  `ti.dag_id`                        DAG identifier
  `ti.task_id`                       Current task identifier
  `ti.run_id` / `dag_run.run_id`     DAG run identifier
  `ti.try_number`                    Attempt number for the task instance
  `ti.map_index`                     Mapping index; `-1` for an ordinary unmapped task
  `context["logical_date"]`          Logical date of the run
  `context["data_interval_start"]`   Start of the data interval
  `context["data_interval_end"]`     End of the data interval

Use `get_current_context()` inside a running task. Use XCom when one
task needs to communicate a small value to another task.

For Airflow 3, use supported public interfaces from `airflow.sdk`; do
not access the metadata database directly from task code.

## 7. Object-storage XCom backend --- future consideration

Airflow supports an object-storage XCom backend through the appropriate
provider and configuration. Depending on configuration, values may be
stored in the metadata database or object storage according to a
configured threshold.

This is a future design consideration, not part of the current local
learning DAG implementation.

Before adopting it, Northstar must:

-   Verify compatible Airflow 3.3.1 and provider versions.
-   Confirm the exact configuration and connection requirements.
-   Define least-privilege access to the storage location.
-   Consider encryption, retention, cleanup, and operational monitoring.
-   Test serialization, retrieval, retries, and failure behavior.
-   Continue to keep datasets in S3 rather than using XCom as a dataset
    transport mechanism.

No object-storage XCom backend has been enabled as part of these
exercises.

## 8. Evidence and implementation status

### Learning artifacts reviewed

  --------------------------------------------------------------------------------
  Artifact                         Evidence reviewed       Status
  -------------------------------- ----------------------- -----------------------
  `northstar_xcom_metadata_demo`   Three successful tasks; Demonstrated
                                   validation and Athena   
                                   return-value XCom       
                                   records; Glue           
                                   return-value was        
                                   visible in its task log 

  `northstar_xcom_explicit_demo`   Three successful tasks; Demonstrated
                                   four validation keys    
                                   and two Glue keys       
                                   visible in XCom         
                                   storage; Athena logs    
                                   show pulled values      

  `northstar_context_inspector`    Successful task log     Demonstrated
                                   showing all eight       
                                   requested runtime       
                                   values                  

  JSON serialization round-trip    Not yet submitted       Pending
  test                                                     

  Production schema validation     Not implemented         Not tested

  Real Glue/Athena integration and Synthetic/local         Not tested
  idempotent recovery              exercise only           

  Object-storage XCom backend      Not configured          Not tested
  --------------------------------------------------------------------------------

### Known limitations

-   The learning DAGs use synthetic values and do not call AWS.
-   The metadata contract is a proposed design and requires review
    before production adoption.
-   No numeric payload-size threshold has been approved.
-   No real external-side-effect idempotency test has been performed.
-   The JSON round-trip test does not replace an Airflow XCom backend
    integration test.

## 9. Completion checklist for Module 05

-   [x] TaskFlow automatic return-value XCom demonstrated.
-   [x] Explicit XCom push/pull demonstrated.
-   [x] Task context and runtime metadata inspected.
-   [ ] Metadata contract reviewed and committed to the repository.
-   [ ] JSON serialization round-trip test implemented and executed.
-   [ ] XCom lifecycle, retry, and idempotency knowledge check
    completed.
-   [ ] Mapping metadata and object-storage backend concepts reviewed.
-   [ ] Final practical assessment completed.

**Module status:** In Progress. Do not mark Module 05 Passed until the
outstanding evidence, knowledge check, and practical assessment are
complete.
