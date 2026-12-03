from pyspark.sql import functions as F
from conftest import ACCOUNT_COLS, TXN_COLS, account, make_bronze, txn
from lakehouse import silver


def valid_accounts(spark, ids=("A0000001",)):
    rows = [account(account_id=i) for i in ids]
    return make_bronze(spark, ACCOUNT_COLS, rows).select("account_id")


def run(spark, rows, accounts=None):
    return silver.clean_transactions(
        make_bronze(spark, TXN_COLS, rows), accounts if accounts is not None else valid_accounts(spark)
    )


def reasons(result):
    return {r["txn_id"]: set(r["_reject_reasons"]) for r in result.quarantine.collect()}


def test_clean_transaction_passes(spark):
    result = run(spark, [txn()])
    assert result.quarantine.count() == 0
    row = result.valid.collect()[0]
    assert str(row["amount"]) == "250.00"
    assert "amount_raw" not in result.valid.columns


def test_alternate_timestamp_format_is_parsed_not_rejected(spark):
    result = run(spark, [txn(txn_ts="01/05/2024 12:30")])
    assert result.quarantine.count() == 0
    row = result.valid.select(F.date_format("txn_ts", "yyyy-MM-dd HH:mm").alias("ts")).first()
    assert row.ts == "2024-05-01 12:30"

def test_bad_amounts_are_quarantined_with_reason(spark):
    rows = [
        txn(txn_id="T1", amount="-50.00"),
        txn(txn_id="T2", amount="0.00"),
        txn(txn_id="T3", amount="abc"),
        txn(txn_id="T4", amount="R1,200.00"),
    ]
    assert reasons(run(spark, rows)) == {
        "T1": {"amount_not_positive"},
        "T2": {"amount_not_positive"},
        "T3": {"amount_not_numeric"},
        "T4": {"amount_not_numeric"},
    }


def test_future_timestamp_currency_and_type(spark):
    rows = [
        txn(txn_id="T1", txn_ts="2999-01-01 00:00:00"),
        txn(txn_id="T2", currency="XXX"),
        txn(txn_id="T3", txn_type="UNKNOWN"),
    ]
    assert reasons(run(spark, rows)) == {
        "T1": {"txn_in_future"},
        "T2": {"currency_invalid"},
        "T3": {"txn_type_invalid"},
    }


def test_orphan_and_missing_account(spark):
    rows = [txn(txn_id="T1", account_id="A9999999"), txn(txn_id="T2", account_id="")]
    assert reasons(run(spark, rows)) == {
        "T1": {"account_not_found"},
        "T2": {"account_id_missing"},
    }


def test_exact_duplicates_across_batches_are_removed(spark):
    result = run(spark, [txn(), txn(), txn(txn_id="T00000002")])
    assert result.duplicates_removed == 1
    assert result.valid.count() == 2
    assert result.rows_in == 3


def test_valid_and_quarantine_partition_the_input(spark):
    rows = [txn(txn_id=f"T{i}", amount=("-1" if i % 3 == 0 else "10")) for i in range(30)]
    result = run(spark, rows)
    assert result.valid.count() + result.quarantine.count() == result.rows_in - result.duplicates_removed
