from conftest import CUSTOMER_COLS, customer, make_bronze
from lakehouse import silver


def run(spark, rows):
    return silver.clean_customers(make_bronze(spark, CUSTOMER_COLS, rows))


def reasons(result):
    return {r["customer_id"]: set(r["_reject_reasons"]) for r in result.quarantine.collect()}


def test_clean_row_passes_and_is_standardised(spark):
    result = run(spark, [customer(first_name="  THABO ", email="Thabo.Nkosi@Gmail.com")])
    row = result.valid.collect()[0]
    assert result.quarantine.count() == 0
    assert row["first_name"] == "Thabo"
    assert row["email"] == "thabo.nkosi@gmail.com"


def test_phone_formats_are_normalised(spark):
    rows = [
        customer(customer_id="C1", phone="0616801986"),
        customer(customer_id="C2", phone="061 680 1986"),
        customer(customer_id="C3", phone="+27 61 680 1986"),
        customer(customer_id="C4", phone="12345"),
    ]
    phones = {r["customer_id"]: r["phone"] for r in run(spark, rows).valid.collect()}
    assert phones["C1"] == phones["C2"] == phones["C3"] == "+27616801986"
    assert phones["C4"] is None  # unusable phone is nulled, not a rejection


def test_invalid_and_missing_email_are_quarantined(spark):
    rows = [
        customer(customer_id="C1", email="no-at-sign.gmail.com"),
        customer(customer_id="C2", email=""),
    ]
    result = run(spark, rows)
    assert result.valid.count() == 0
    assert reasons(result) == {"C1": {"email_invalid"}, "C2": {"email_invalid"}}


def test_under_18_and_unparseable_dob(spark):
    rows = [
        customer(customer_id="C1", date_of_birth="2020-01-01"),
        customer(customer_id="C2", date_of_birth="unknown"),
    ]
    assert reasons(run(spark, rows)) == {
        "C1": {"customer_under_18"},
        "C2": {"date_of_birth_invalid"},
    }


def test_duplicates_keep_latest_update(spark):
    rows = [
        customer(email="old@gmail.com", updated_at="2024-01-01 09:00:00"),
        customer(email="new@gmail.com", updated_at="2024-06-01 09:00:00"),
    ]
    result = run(spark, rows)
    assert result.duplicates_removed == 1
    assert [r["email"] for r in result.valid.collect()] == ["new@gmail.com"]


def test_missing_ids_are_not_collapsed_by_deduplication(spark):
    rows = [customer(customer_id=""), customer(customer_id=""), customer(customer_id="  ")]
    result = run(spark, rows)
    assert result.quarantine.count() == 3
    assert result.duplicates_removed == 0


def test_multiple_broken_rules_are_all_recorded(spark):
    result = run(spark, [customer(email="bad", last_name="", date_of_birth="unknown")])
    assert reasons(result)["C000001"] == {"email_invalid", "last_name_missing", "date_of_birth_invalid"}
