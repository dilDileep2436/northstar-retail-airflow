"""
Northstar Retail Athena benchmark suite.
Runs 9 queries: full count, January 2026 filter, and category aggregation
against CSV, non-partitioned Parquet, and partitioned Parquet.
"""

import json
import logging
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

from airflow.sdk import dag, task
from airflow.providers.amazon.aws.hooks.athena import AthenaHook
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

AWS_CONN_ID = "northstar-aws"
AWS_REGION = "us-east-1"
DATABASE = "northstar_benchmark"
WORKGROUP = "primary"
ATHENA_OUTPUT = "s3://northstar-retail-poc-airflow/athena-results/"
REPORT_BUCKET = "northstar-retail-poc-airflow"
REPORT_PREFIX = "retail/benchmark/orders_v1/reports"

TABLES = {
    "csv": "northstar_benchmark.raw",
    "parquet": "northstar_benchmark.np_parquet",
    "partitioned_parquet": "northstar_benchmark.p_partitioned",
}


def decimal_value(value):
    try:
        return Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return Decimal("0")


def query_rows(response):
    rows = []
    for row in response.get("ResultSet", {}).get("Rows", []):
        rows.append([cell.get("VarCharValue") for cell in row.get("Data", [])])
    if not rows:
        return []
    headers = rows[0]
    return [dict(zip(headers, row)) for row in rows[1:]]


def execute_query(hook, scenario, dataset, sql):
    logging.info("Running %s for %s:\n%s", scenario, dataset, sql)
    query_id = hook.run_query(
        query=sql,
        query_context={"Database": DATABASE},
        result_configuration={"OutputLocation": ATHENA_OUTPUT},
        workgroup=WORKGROUP,
    )
    state = hook.poll_query_status(
        query_execution_id=query_id,
        max_polling_attempts=180,
        sleep_time=5,
    )
    client = hook.get_conn()
    execution = client.get_query_execution(
        QueryExecutionId=query_id
    )["QueryExecution"]
    status = execution.get("Status", {})
    final_state = status.get("State", state)

    if final_state != "SUCCEEDED":
        raise RuntimeError(
            f"{scenario}/{dataset} query {query_id}: {final_state}; "
            f"{status.get('StateChangeReason', 'No reason returned')}"
        )

    results = hook.get_query_results(
        query_execution_id=query_id,
        max_results=1000,
    )
    statistics = execution.get("Statistics", {})
    scanned_bytes = statistics.get("DataScannedInBytes", 0)

    metrics = {
        "query_execution_id": query_id,
        "state": final_state,
        "data_scanned_bytes": scanned_bytes,
        "data_scanned_mb": round(scanned_bytes / (1024 * 1024), 2),
        "engine_execution_time_ms": statistics.get("EngineExecutionTimeInMillis", 0),
        "total_execution_time_ms": statistics.get("TotalExecutionTimeInMillis", 0),
        "query_queue_time_ms": statistics.get("QueryQueueTimeInMillis", 0),
        "query_planning_time_ms": statistics.get("QueryPlanningTimeInMillis", 0),
        "result_rows": query_rows(results),
    }
    logging.info(
        "%s/%s metrics: %s",
        scenario,
        dataset,
        json.dumps(metrics, default=str),
    )
    return metrics


@dag(
    dag_id="northstar_athena_benchmark_suite",
    description="Compare Athena CSV, Parquet, and partitioned Parquet performance.",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["northstar", "aws", "athena", "benchmark"],
)
def northstar_athena_benchmark_suite():

    @task
    def run_benchmark():
        hook = AthenaHook(aws_conn_id=AWS_CONN_ID, region_name=AWS_REGION)
        report = {
            "benchmark": "Northstar Retail Athena format comparison",
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "database": DATABASE,
            "workgroup": WORKGROUP,
            "datasets": {},
        }

        for dataset, table in TABLES.items():
            report["datasets"][dataset] = {}
            report["datasets"][dataset]["full_count"] = execute_query(
                hook,
                "full_count",
                dataset,
                f"SELECT COUNT(*) AS total_orders FROM {table}",
            )

        january_queries = {
            "csv": """
                SELECT COUNT(*) AS total_orders,
                       SUM(total_amount) AS total_revenue
                FROM northstar_benchmark.raw
                WHERE order_date >= '2026-01-01'
                  AND order_date < '2026-02-01'
            """,
            "parquet": """
                SELECT COUNT(*) AS total_orders,
                       SUM(total_amount) AS total_revenue
                FROM northstar_benchmark.np_parquet
                WHERE order_date >= DATE '2026-01-01'
                  AND order_date < DATE '2026-02-01'
            """,
            "partitioned_parquet": """
                SELECT COUNT(*) AS total_orders,
                       SUM(total_amount) AS total_revenue
                FROM northstar_benchmark.p_partitioned
                WHERE year = '2026' AND month = '1'
            """,
        }
        for dataset, sql in january_queries.items():
            report["datasets"][dataset]["january_2026"] = execute_query(
                hook, "january_2026", dataset, sql
            )

        for dataset, table in TABLES.items():
            sql = f"""
                SELECT category,
                       COUNT(*) AS order_count,
                       SUM(total_amount) AS total_revenue
                FROM {table}
                GROUP BY category
                ORDER BY total_revenue DESC
            """
            report["datasets"][dataset]["category_aggregation"] = execute_query(
                hook, "category_aggregation", dataset, sql
            )

        # Validate full counts, January results, and category aggregates.
        full_counts = {}
        january_counts = {}
        january_revenues = {}
        category_results = {}

        for dataset, scenarios in report["datasets"].items():
            count_rows = scenarios["full_count"]["result_rows"]
            full_counts[dataset] = int(count_rows[0]["total_orders"])

            jan_rows = scenarios["january_2026"]["result_rows"]
            january_counts[dataset] = int(jan_rows[0]["total_orders"])
            january_revenues[dataset] = decimal_value(jan_rows[0]["total_revenue"])

            category_rows = scenarios["category_aggregation"]["result_rows"]
            category_results[dataset] = {
                row["category"]: (
                    int(row["order_count"]),
                    decimal_value(row["total_revenue"]),
                )
                for row in category_rows
            }

        full_count_match = len(set(full_counts.values())) == 1
        january_count_match = len(set(january_counts.values())) == 1

        baseline = category_results["csv"]
        category_match = True
        for dataset in ("parquet", "partitioned_parquet"):
            candidate = category_results[dataset]
            if set(candidate) != set(baseline):
                category_match = False
                continue
            for category, (base_count, base_revenue) in baseline.items():
                count, revenue = candidate[category]
                if count != base_count or abs(revenue - base_revenue) > Decimal("0.01"):
                    category_match = False

        report["validation"] = {
            "full_count_by_dataset": full_counts,
            "full_count_matches": full_count_match,
            "january_2026_count_by_dataset": january_counts,
            "january_2026_count_matches": january_count_match,
            "january_2026_revenue_by_dataset": {
                key: str(value) for key, value in january_revenues.items()
            },
            "category_aggregation_matches": category_match,
            "all_validations_passed": (
                full_count_match and january_count_match and category_match
            ),
        }

        report["comparison"] = {}
        for scenario in ("full_count", "january_2026", "category_aggregation"):
            report["comparison"][scenario] = {}
            for dataset, scenarios in report["datasets"].items():
                metrics = scenarios[scenario]
                report["comparison"][scenario][dataset] = {
                    key: metrics[key]
                    for key in (
                        "data_scanned_mb",
                        "engine_execution_time_ms",
                        "total_execution_time_ms",
                        "query_queue_time_ms",
                        "query_planning_time_ms",
                        "query_execution_id",
                    )
                }

        report_json = json.dumps(report, indent=2, default=str)
        logging.info("NORTHSTAR ATHENA BENCHMARK REPORT:\n%s", report_json)

        timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        report_key = f"{REPORT_PREFIX}/athena_benchmark_{timestamp}.json"
        S3Hook(aws_conn_id=AWS_CONN_ID).load_string(
            string_data=report_json,
            key=report_key,
            bucket_name=REPORT_BUCKET,
            replace=True,
            encoding="utf-8",
        )
        report_uri = f"s3://{REPORT_BUCKET}/{report_key}"
        logging.info("Benchmark report uploaded to %s", report_uri)

        return {
            "report_s3_uri": report_uri,
            "validation": report["validation"],
            "comparison": report["comparison"],
        }

    run_benchmark()


northstar_athena_benchmark_suite()
