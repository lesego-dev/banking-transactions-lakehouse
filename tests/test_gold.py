from conftest import ACCOUNT_COLS, CUSTOMER_COLS, TXN_COLS, account, customer, make_bronze, txn
from lakehouse import gold, silver


def build(spark, txn_rows):
    customers = silver.clean_customers(make_bronze(spark, CUSTOMER_COLS, [customer()])).valid
    accounts = silver.clean_accounts(make_bronze(spark, ACCOUNT_COLS, [account()]), customers).valid
    txns = silver.clean_transactions(make_bronze(spark, TXN_COLS, txn_rows), accounts).valid
    dim_account = gold.build_dim_account(accounts)
    return txns, dim_account, gold.build_dim_customer(customers)


def test_fact_has_keys_and_signed_amounts(spark):
    txns, dim_account, _ = build(spark, [
        txn(txn_id="T1", txn_type="DEPOSIT", amount="100.00"),
        txn(txn_id="T2", txn_type="WITHDRAWAL", amount="40.00"),
    ])
    fact = gold.build_fact_transactions(txns, dim_account)
    rows = {r["txn_id"]: r for r in fact.collect()}
    assert str(rows["T1"]["signed_amount"]) == "100.00"
    assert str(rows["T2"]["signed_amount"]) == "-40.00"
    assert rows["T1"]["date_key"] == 20240501
    assert all(r["account_key"] is not None and r["customer_key"] is not None for r in rows.values())


def test_fact_customer_key_matches_dim_customer(spark):
    txns, dim_account, dim_customer = build(spark, [txn()])
    fact = gold.build_fact_transactions(txns, dim_account)
    joined = fact.join(dim_customer, "customer_key")
    assert joined.count() == fact.count() == 1


def test_dim_date_covers_every_day_in_range(spark):
    txns, _, _ = build(spark, [
        txn(txn_id="T1", txn_ts="2024-05-01 10:00:00"),
        txn(txn_id="T2", txn_ts="2024-05-10 10:00:00"),
    ])
    dim_date = gold.build_dim_date(spark, txns)
    assert dim_date.count() == 10
    assert dim_date.filter("date_key = 20240504").collect()[0]["is_weekend"] is True  # Saturday


def test_daily_summary_aggregates(spark):
    txns, dim_account, _ = build(spark, [
        txn(txn_id="T1", amount="100.00"),
        txn(txn_id="T2", amount="50.00"),
    ])
    fact = gold.build_fact_transactions(txns, dim_account)
    summary = gold.build_daily_summary(fact, gold.build_dim_date(spark, txns)).collect()
    assert len(summary) == 1
    assert summary[0]["txn_count"] == 2
    assert str(summary[0]["total_amount"]) == "150.00"
    

def test_daily_summary_keeps_currencies_separate(spark):
    txns, dim_account, _ = build(spark, [
        txn(txn_id="T1", amount="100.00", currency="ZAR"),
        txn(txn_id="T2", amount="10.00", currency="USD"),
    ])
    fact = gold.build_fact_transactions(txns, dim_account)
    summary = {r["currency"]: r for r in gold.build_daily_summary(fact, gold.build_dim_date(spark, txns)).collect()}
    assert str(summary["ZAR"]["total_amount"]) == "100.00"
    assert str(summary["USD"]["total_amount"]) == "10.00"
