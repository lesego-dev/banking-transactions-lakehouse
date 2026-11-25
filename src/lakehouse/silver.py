"""Silver layer: cleansing, deduplication and rule-based validation.

Every rule is a named condition that is True when a row VIOLATES it. Rows that
break any rule go to a quarantine table with the list of broken rules, instead
of being silently dropped. A NULL result is treated as a violation.
"""
from dataclasses import dataclass
from functools import reduce

from pyspark.sql import Column, DataFrame, Window, functions as F

EMAIL_REGEX = r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"
VALID_ACCOUNT_TYPES = ["CHEQUE", "SAVINGS", "CREDIT"]
VALID_STATUSES = ["ACTIVE", "CLOSED", "DORMANT"]
VALID_TXN_TYPES = ["DEPOSIT", "WITHDRAWAL", "TRANSFER", "PAYMENT", "FEE"]
VALID_CURRENCIES = ["ZAR", "USD", "EUR", "GBP"]

# Synthetic dataset is evaluated against a fixed business date so seeded runs
# remain reproducible and age/future-date rules do not change over time.
DATASET_AS_OF_DATE = "2025-01-01"


@dataclass(frozen=True)
class Rule:
    name: str
    violated: Column


@dataclass
class CleanResult:
    valid: DataFrame
    quarantine: DataFrame
    rows_in: int
    duplicates_removed: int


def blank_to_null(col_name: str) -> Column:
    trimmed = F.trim(F.col(col_name))
    return F.when(trimmed == "", F.lit(None)).otherwise(trimmed)


def deduplicate(df: DataFrame, key_cols: list, order_cols: list) -> DataFrame:
    """Keep the latest row per key. Rows with a missing key are kept so the rules can reject them."""
    has_key = reduce(lambda a, b: a & b, [F.col(k).isNotNull() for k in key_cols])
    stable_tiebreaker = F.xxhash64(*[F.col(name) for name in df.columns])
    window = Window.partitionBy(*key_cols).orderBy(
        *[c.desc_nulls_last() for c in order_cols], stable_tiebreaker.desc()
    )
    kept = df.filter(has_key).withColumn("_rn", F.row_number().over(window)).filter("_rn = 1").drop("_rn")
    return kept.unionByName(df.filter(~has_key))


def apply_rules(df: DataFrame, rules: list):
    reasons = F.filter(
        F.array(*[
            F.when(F.coalesce(r.violated, F.lit(True)), F.lit(r.name)).otherwise(F.lit(None))
            for r in rules
        ]),
        lambda x: x.isNotNull(),
    )
    flagged = df.withColumn("_reject_reasons", reasons)
    valid = flagged.filter(F.size("_reject_reasons") == 0).drop("_reject_reasons")
    quarantine = flagged.filter(F.size("_reject_reasons") > 0)
    return valid, quarantine


def _normalise_phone() -> Column:
    digits = F.regexp_replace(F.col("phone"), r"\D", "")
    return (
        F.when(digits.rlike(r"^27\d{9}$"), F.concat(F.lit("+"), digits))
        .when(digits.rlike(r"^0\d{9}$"), F.concat(F.lit("+27"), F.substring(digits, 2, 9)))
        .otherwise(F.lit(None))
    )


def clean_customers(bronze: DataFrame) -> CleanResult:
    df = (
        bronze
        .withColumn("customer_id", F.upper(blank_to_null("customer_id")))
        .withColumn("first_name", F.initcap(blank_to_null("first_name")))
        .withColumn("last_name", F.initcap(blank_to_null("last_name")))
        .withColumn("email", F.lower(blank_to_null("email")))
        .withColumn("phone", _normalise_phone())
        .withColumn("province", blank_to_null("province"))
        .withColumn("date_of_birth", F.to_date(F.trim("date_of_birth"), "yyyy-MM-dd"))
        .withColumn("signup_date", F.to_date(F.trim("signup_date"), "yyyy-MM-dd"))
        .withColumn("updated_at", F.to_timestamp(F.trim("updated_at"), "yyyy-MM-dd HH:mm:ss"))
    )
    rows_in = df.count()
    deduped = deduplicate(df, ["customer_id"], [F.col("updated_at"), F.col("_ingested_at")])
    dob = F.col("date_of_birth")
    rules = [
        Rule("customer_id_missing", F.col("customer_id").isNull()),
        Rule("first_name_missing", F.col("first_name").isNull()),
        Rule("last_name_missing", F.col("last_name").isNull()),
        Rule("email_invalid", ~F.col("email").rlike(EMAIL_REGEX)),
        Rule("date_of_birth_invalid", dob.isNull()),
        Rule(
            "customer_under_18",
            F.when(dob.isNotNull(), F.floor(F.months_between(F.lit(DATASET_AS_OF_DATE).cast("date"), dob) / 12) < 18).otherwise(F.lit(False)),
        ),
    ]
    valid, quarantine = apply_rules(deduped, rules)
    return CleanResult(valid, quarantine, rows_in, rows_in - deduped.count())


def clean_accounts(bronze: DataFrame, valid_customers: DataFrame) -> CleanResult:
    df = (
        bronze
        .withColumn("account_id", F.upper(blank_to_null("account_id")))
        .withColumn("customer_id", F.upper(blank_to_null("customer_id")))
        .withColumn("account_type", F.upper(blank_to_null("account_type")))
        .withColumn("status", F.upper(blank_to_null("status")))
        .withColumn("opened_date", F.to_date(F.trim("opened_date"), "yyyy-MM-dd"))
        .withColumn("branch_code", blank_to_null("branch_code"))
    )
    rows_in = df.count()
    deduped = deduplicate(df, ["account_id"], [F.col("_ingested_at"), F.col("opened_date")])
    known = valid_customers.select("customer_id").distinct().withColumn("_customer_found", F.lit(True))
    joined = deduped.join(known, "customer_id", "left")
    rules = [
        Rule("account_id_missing", F.col("account_id").isNull()),
        Rule("customer_id_missing", F.col("customer_id").isNull()),
        Rule("account_type_invalid", ~F.col("account_type").isin(VALID_ACCOUNT_TYPES)),
        Rule("status_invalid", ~F.col("status").isin(VALID_STATUSES)),
        Rule("opened_date_invalid", F.col("opened_date").isNull()),
        Rule(
            "customer_not_found",
            F.when(F.col("customer_id").isNotNull(), F.col("_customer_found").isNull()).otherwise(F.lit(False)),
        ),
    ]
    valid, quarantine = apply_rules(joined, rules)
    return CleanResult(
        valid.drop("_customer_found"), quarantine.drop("_customer_found"), rows_in, rows_in - deduped.count()
    )


def clean_transactions(bronze: DataFrame, valid_accounts: DataFrame) -> CleanResult:
    df = (
        bronze
        .withColumn("txn_id", blank_to_null("txn_id"))
        .withColumn("account_id", F.upper(blank_to_null("account_id")))
        .withColumn("txn_ts_raw", F.col("txn_ts"))
        .withColumn("amount_raw", F.col("amount"))
        .withColumn(
            "txn_ts",
            F.coalesce(
                F.to_timestamp(F.trim("txn_ts_raw"), "yyyy-MM-dd HH:mm:ss"),
                F.to_timestamp(F.trim("txn_ts_raw"), "dd/MM/yyyy HH:mm"),
            ),
        )
        .withColumn("amount", F.trim("amount_raw").cast("decimal(18,2)"))
        .withColumn("txn_type", F.upper(blank_to_null("txn_type")))
        .withColumn("currency", F.upper(blank_to_null("currency")))
        .withColumn("channel", F.upper(blank_to_null("channel")))
        .withColumn("merchant", blank_to_null("merchant"))
    )
    rows_in = df.count()
    deduped = deduplicate(df, ["txn_id"], [F.col("_ingested_at"), F.col("txn_ts")])
    known = valid_accounts.select("account_id").distinct().withColumn("_account_found", F.lit(True))
    joined = deduped.join(known, "account_id", "left")
    rules = [
        Rule("txn_id_missing", F.col("txn_id").isNull()),
        Rule("account_id_missing", F.col("account_id").isNull()),
        Rule("amount_not_numeric", F.col("amount").isNull()),
        Rule(
            "amount_not_positive",
            F.when(F.col("amount").isNotNull(), F.col("amount") <= 0).otherwise(F.lit(False)),
        ),
        Rule("currency_invalid", ~F.col("currency").isin(VALID_CURRENCIES)),
        Rule("txn_type_invalid", ~F.col("txn_type").isin(VALID_TXN_TYPES)),
        Rule("txn_ts_invalid", F.col("txn_ts").isNull()),
        Rule(
            "txn_in_future",
            F.when(F.col("txn_ts").isNotNull(), F.col("txn_ts") > F.lit(f"{DATASET_AS_OF_DATE} 00:00:00").cast("timestamp")).otherwise(F.lit(False)),
        ),
        Rule(
            "account_not_found",
            F.when(F.col("account_id").isNotNull(), F.col("_account_found").isNull()).otherwise(F.lit(False)),
        ),
    ]
    valid, quarantine = apply_rules(joined, rules)
    return CleanResult(
        valid.drop("_account_found", "txn_ts_raw", "amount_raw"),
        quarantine.drop("_account_found"),
        rows_in,
        rows_in - deduped.count(),
    )
