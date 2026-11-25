from lakehouse import silver
from conftest import ACCOUNT_COLS, make_bronze, customer, account


def test_valid_account_passes_and_is_standardised(spark):
    customers = silver.clean_customers(make_bronze(spark, [
        "customer_id", "first_name", "last_name", "email", "phone", "date_of_birth", "province", "signup_date", "updated_at"
    ], [customer()]))
    result = silver.clean_accounts(
        make_bronze(spark, ACCOUNT_COLS, [account(account_type=" savings ", status=" active ")]),
        customers.valid,
    )
    row = result.valid.first()
    assert row.account_type == "SAVINGS"
    assert row.status == "ACTIVE"
    assert result.quarantine.count() == 0


def test_invalid_account_rules_are_recorded(spark):
    customers = silver.clean_customers(make_bronze(spark, [
        "customer_id", "first_name", "last_name", "email", "phone", "date_of_birth", "province", "signup_date", "updated_at"
    ], [customer()]))
    result = silver.clean_accounts(
        make_bronze(spark, ACCOUNT_COLS, [account(account_type="UNKNOWN", status="PAUSED", opened_date="not-a-date")]),
        customers.valid,
    )
    reasons = set(result.quarantine.first()["_reject_reasons"])
    assert {"account_type_invalid", "status_invalid", "opened_date_invalid"}.issubset(reasons)
