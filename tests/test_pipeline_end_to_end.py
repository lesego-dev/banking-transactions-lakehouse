import json

from lakehouse import pipeline
from lakehouse.config import Config
from lakehouse.io import read_table


def make_cfg(tmp_path, fmt):
    return Config(base_dir=tmp_path / "lake", table_format=fmt)


def test_pipeline_end_to_end_and_idempotent(spark, tmp_path, table_format, monkeypatch):
    monkeypatch.chdir(tmp_path)  # report is written to ./docs relative to cwd
    cfg = make_cfg(tmp_path, table_format)
    sizes = dict(n_customers=300, n_accounts=450, n_txns=4000)

    pipeline.run(spark, cfg, **sizes)
    silver_txns = read_table(spark, cfg, "silver", "transactions")
    fact = read_table(spark, cfg, "gold", "fact_transactions")
    quarantine = read_table(spark, cfg, "quarantine", "transactions")

    # No duplicate keys survive, and gold only holds validated silver rows.
    assert silver_txns.count() == silver_txns.select("txn_id").distinct().count()
    assert fact.count() == silver_txns.count()
    assert fact.filter("account_key IS NULL OR customer_key IS NULL OR date_key IS NULL").count() == 0
    # Planted defects were actually caught.
    assert quarantine.count() > 0
    manifest = json.loads((cfg.raw_dir / "_manifest.json").read_text())
    planted = manifest["injected_defects"]["txn_amount_not_numeric"]
    caught = quarantine.filter("array_contains(_reject_reasons, 'amount_not_numeric')").count()
    assert planted > 0 and caught >= planted - 2  # an unlucky overlapping duplicate can hide a row
    first_count = fact.count()

    # Re-running on the same seed gives the same gold output; metrics history grows.
    pipeline.run(spark, cfg, **sizes)
    assert read_table(spark, cfg, "gold", "fact_transactions").count() == first_count
    runs = read_table(spark, cfg, "governance", "quality_metrics").select("run_id").distinct().count()
    assert runs == 2
    assert (tmp_path / "docs" / "quality_report.md").exists()
