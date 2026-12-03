# Module 05 — XCom Test Guide

This companion guide completes the local test deliverable for the Northstar
Module 05 metadata contract.

## 1. Files

```text
northstar-retail-airflow/
├── docs/
│   ├── module-05-metadata-contract.md
│   └── module-05-xcom-test-guide.md
└── tests/
    └── test_northstar_xcom_contract.py
```

Copy the supplied Python test into the repository's `tests/` directory.

## 2. Run the tests

From the repository root, using the Python interpreter in your Airflow
development environment:

```bash
python -m unittest discover -s tests -p "test_*.py" -v
```

Expected result: five tests pass.

The tests cover:
- Required metadata fields and expected Python types.
- The validation, Glue, and Athena metadata payload shapes.
- JSON serialization/deserialization round-trip compatibility.
- Rejection of representative non-JSON-compatible runtime values.

## 3. What these tests prove — and what they do not

These are standard-library unit tests. They prove that the example metadata
contracts are JSON-compatible and have the expected field types.

They do **not**:
- Instantiate an Airflow DAG or execute a task.
- Write to or read from the configured Airflow XCom backend.
- Verify Airflow's backend-specific serializer behavior.
- Test task retries, XCom clearing, or external Glue side effects.
- Prove that an arbitrary Python object is safe or supported by XCom.

The Airflow UI evidence collected in the learning exercises separately
demonstrates successful TaskFlow return-value storage and explicit XCom
push/pull behavior in the local Airflow environment.

## 4. Airflow-level evidence checklist

Use the existing learning DAGs and a successful manual DAG run to retain:

- [ ] Graph view showing producer-to-consumer dependencies.
- [ ] TaskFlow DAG: `return_value` visible for producer tasks.
- [ ] Explicit-XCom DAG: expected custom keys visible in task XCom storage.
- [ ] Consumer logs showing the values retrieved with `xcom_pull()`.
- [ ] Context-inspector logs showing the runtime fields.

Do not manually add or edit XCom records in the UI as part of this test;
the evidence should come from task execution.

## 5. Future integration tests

A later test layer can execute DAG tasks or a controlled DAG run using the
Airflow 3.3.1 testing interfaces available in the pinned environment. Before
writing those tests, inspect the installed Airflow version and the exact
public testing APIs. Do not copy Airflow 2.x ORM-based examples or access the
metadata database directly from task code.

A separate retry/idempotency test should simulate the boundary where an
external job may have been submitted before the Airflow task fails. XCom
cleanup alone cannot undo that external side effect.
