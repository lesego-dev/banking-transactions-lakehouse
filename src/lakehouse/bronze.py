"""Bronze layer: raw files landed as-is (all strings) plus ingestion metadata."""
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType

from .config import Config
from .io import write_table


def _string_schema(fields):
    return StructType([StructField(f, StringType(), True) for f in fields])


SCHEMAS = {
    "customers": _string_schema(
        ["customer_id", "first_name", "last_name", "email", "phone",
         "date_of_birth", "province", "signup_date", "updated_at"]
    ),
    "accounts": _string_schema(
        ["account_id", "customer_id", "account_type", "status", "opened_date", "branch_code"]
    ),
    "transactions": _string_schema(
        ["txn_id", "account_id", "txn_ts", "txn_type", "amount", "currency", "channel", "merchant"]
    ),
}
SOURCES = {
    "customers": "customers.csv",
    "accounts": "accounts.csv",
    "transactions": "transactions_batch_*.csv",
}


def read_raw(spark: SparkSession, cfg: Config, dataset: str) -> DataFrame:
    df = (
        spark.read.option("header", True)
        .option("mode", "PERMISSIVE")
        .schema(SCHEMAS[dataset])
        .csv(str(cfg.raw_dir / SOURCES[dataset]))
    )
    return df.select(
        "*",
        F.current_timestamp().alias("_ingested_at"),
        F.col("_metadata.file_path").alias("_source_file"),
    )


def ingest_all(spark: SparkSession, cfg: Config) -> dict:
    counts = {}
    for dataset in SCHEMAS:
        df = read_raw(spark, cfg, dataset)
        write_table(df, cfg, "bronze", dataset)
        counts[dataset] = df.count()
    return counts
