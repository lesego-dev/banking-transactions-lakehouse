"""Data quality metrics: one row per run, table and metric, kept as a history table."""
from datetime import datetime

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

from .silver import CleanResult

METRICS_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("run_ts", TimestampType(), False),
    StructField("layer", StringType(), False),
    StructField("table_name", StringType(), False),
    StructField("metric", StringType(), False),
    StructField("value", LongType(), False),
])


def collect_clean_metrics(run_id: str, run_ts: datetime, table: str, result: CleanResult) -> list:
    valid_n = result.valid.count()
    rows = [
        (run_id, run_ts, "silver", table, "rows_in", result.rows_in),
        (run_id, run_ts, "silver", table, "duplicates_removed", result.duplicates_removed),
        (run_id, run_ts, "silver", table, "rows_valid", valid_n),
        (run_id, run_ts, "silver", table, "rows_quarantined", result.quarantine.count()),
    ]
    failures = (
        result.quarantine.select(F.explode("_reject_reasons").alias("rule"))
        .groupBy("rule").count().collect()
    )
    for r in sorted(failures, key=lambda r: -r["count"]):
        rows.append((run_id, run_ts, "silver", table, f"rule:{r['rule']}", r["count"]))
    return rows


def to_dataframe(spark: SparkSession, rows: list):
    return spark.createDataFrame(rows, METRICS_SCHEMA)
