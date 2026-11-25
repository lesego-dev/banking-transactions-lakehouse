import os
from datetime import datetime

import pytest
from pyspark.sql.types import StringType, StructField, StructType

from lakehouse.spark_session import get_spark

TABLE_FORMAT = os.getenv("TABLE_FORMAT", "delta")


@pytest.fixture(scope="session")
def spark():
    session = get_spark(TABLE_FORMAT, app_name="lakehouse-tests")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def table_format():
    return TABLE_FORMAT


def make_bronze(spark, columns, rows):
    """Build a bronze-style DataFrame (all strings) with ingestion metadata."""
    schema = StructType([StructField(c, StringType(), True) for c in columns])
    data = [tuple(r.get(c) for c in columns) for r in rows]
    from pyspark.sql import functions as F

    return (
        spark.createDataFrame(data, schema)
        .withColumn("_ingested_at", F.lit(datetime(2024, 10, 1)).cast("timestamp"))
        .withColumn("_source_file", F.lit("test.csv"))
    )


CUSTOMER_COLS = ["customer_id", "first_name", "last_name", "email", "phone", "date_of_birth", "province", "signup_date", "updated_at"]
ACCOUNT_COLS = ["account_id", "customer_id", "account_type", "status", "opened_date", "branch_code"]
TXN_COLS = ["txn_id", "account_id", "txn_ts", "txn_type", "amount", "currency", "channel", "merchant"]


def customer(**overrides):
    row = {
        "customer_id": "C000001", "first_name": "Thabo", "last_name": "Nkosi",
        "email": "thabo.nkosi@gmail.com", "phone": "061 680 1986", "date_of_birth": "1990-05-17",
        "province": "Gauteng", "signup_date": "2020-01-15", "updated_at": "2024-03-01 10:00:00",
    }
    row.update(overrides)
    return row


def account(**overrides):
    row = {
        "account_id": "A0000001", "customer_id": "C000001", "account_type": "CHEQUE",
        "status": "ACTIVE", "opened_date": "2021-02-01", "branch_code": "012",
    }
    row.update(overrides)
    return row


def txn(**overrides):
    row = {
        "txn_id": "T00000001", "account_id": "A0000001", "txn_ts": "2024-05-01 12:30:00",
        "txn_type": "DEPOSIT", "amount": "250.00", "currency": "ZAR", "channel": "APP", "merchant": "M0001",
    }
    row.update(overrides)
    return row
