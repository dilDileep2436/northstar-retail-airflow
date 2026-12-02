# Module 04 — Northstar Scheduling Contract

## 1. Business Requirement

Northstar Retail operates in India. The business day follows India Standard Time (IST), from midnight to midnight.

## 2. Scheduling Configuration

- Business timezone: Asia/Kolkata
- Production frequency: Daily
- Cron expression: `0 0 * * *`
- Timetable: `CronDataIntervalTimetable`
- Catchup: False
- Maximum active DAG runs: 1

## 3. Data Interval

Each scheduled DAG run processes the previous completed business day.

Example:

- Run boundary: 30 November, 00:00 IST
- Data interval start: 29 November, 00:00 IST
- Data interval end: 30 November, 00:00 IST
- Business date processed: 29 November

## 4. Recovery Strategy

- Automatic historical scheduling: Disabled.
- Historical recovery: Explicit Airflow backfill.
- Backfill must use the required business date range.
- Reprocessing must account for data availability and idempotency.

## 5. Task Dependencies

Northstar ingestion follows a sequential workflow:

1. Check S3 files.
2. Validate incoming data.
3. Execute Glue processing.
4. Run quality checks.
5. Publish processed data.

Default trigger rule: `all_success`.

Downstream tasks must not process or publish data when upstream validation fails.

## 6. Concurrency

`max_active_runs=1` prevents multiple active DAG runs for this pipeline.

## 7. Testing Completed

- Daily scheduling and timezone validation.
- Hourly data interval validation.
- Catchup True versus False comparison.
- Historical backfill execution.
- Sequential task dependencies.
- Failure propagation testing.

## 8. Production Considerations

Before production deployment, validate source data availability, idempotency, retry strategy, concurrency requirements and recovery procedures.