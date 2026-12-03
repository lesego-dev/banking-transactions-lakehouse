"""Gold layer: star schema (facts and dimensions) and a reporting mart."""
from pyspark.sql import DataFrame, SparkSession, functions as F


def build_dim_customer(customers: DataFrame) -> DataFrame:
    return customers.select(
        F.xxhash64("customer_id").alias("customer_key"),
        "customer_id",
        "first_name",
        "last_name",
        F.concat_ws(" ", "first_name", "last_name").alias("full_name"),
        "email",
        "phone",
        "province",
        "date_of_birth",
        "signup_date",
    )


def build_dim_account(accounts: DataFrame) -> DataFrame:
    return accounts.select(
        F.xxhash64("account_id").alias("account_key"),
        "account_id",
        F.xxhash64("customer_id").alias("customer_key"),
        "account_type",
        "status",
        "opened_date",
        "branch_code",
    )


def build_dim_date(spark: SparkSession, transactions: DataFrame) -> DataFrame:
    bounds = transactions.agg(
        F.min(F.to_date("txn_ts")).alias("lo"), F.max(F.to_date("txn_ts")).alias("hi")
    ).collect()[0]
    if bounds["lo"] is None:
        return spark.createDataFrame([], "date_key int, date date")
    days = spark.range(1).select(
        F.explode(F.sequence(F.lit(bounds["lo"]), F.lit(bounds["hi"]), F.expr("interval 1 day"))).alias("date")
    )
    return days.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.month("date").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.dayofmonth("date").alias("day"),
        F.date_format("date", "EEEE").alias("day_name"),
        F.dayofweek("date").isin(1, 7).alias("is_weekend"),
    )


def build_fact_transactions(transactions: DataFrame, dim_account: DataFrame) -> DataFrame:
    accounts = dim_account.select("account_id", "account_key", "customer_key")
    signed = F.when(F.col("txn_type") == "DEPOSIT", F.col("amount")).otherwise(-F.col("amount"))
    return (
        transactions.join(accounts, "account_id", "inner")
        .select(
            "txn_id",
            "account_key",
            "customer_key",
            F.date_format("txn_ts", "yyyyMMdd").cast("int").alias("date_key"),
            "txn_ts",
            "txn_type",
            "channel",
            "merchant",
            "currency",
            "amount",
            signed.alias("signed_amount"),
        )
    )


def build_daily_summary(fact: DataFrame, dim_date: DataFrame) -> DataFrame:
    return (
        fact.groupBy("date_key", "txn_type", "currency")
        .agg(
            F.count("*").alias("txn_count"),
            F.sum("amount").alias("total_amount"),
            F.round(F.avg("amount"), 2).alias("avg_amount"),
            F.countDistinct("account_key").alias("active_accounts"),
        )
        .join(dim_date.select("date_key", "date", "is_weekend"), "date_key", "left")
        .select("date", "date_key", "is_weekend", "txn_type", "currency",
                "txn_count", "total_amount", "avg_amount", "active_accounts")
    )
