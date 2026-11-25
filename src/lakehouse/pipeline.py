"""End-to-end run: generate -> bronze -> silver -> gold -> quality metrics -> report."""
import argparse
import json
import uuid
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F

from . import bronze, generator, gold, quality, report, silver
from .config import Config
from .io import read_table, write_table
from .spark_session import get_spark


def run(spark: SparkSession, cfg: Config, generate: bool = True, n_customers=2000, n_accounts=3000, n_txns=50000, seed=42) -> str:
    run_id = uuid.uuid4().hex[:8]
    run_ts = datetime.now(timezone.utc)

    if generate:
        generator.generate(cfg.raw_dir, n_customers, n_accounts, n_txns, seed=seed)
    manifest_file = cfg.raw_dir / "_manifest.json"
    manifest = json.loads(manifest_file.read_text()) if manifest_file.exists() else None

    # Bronze
    bronze.ingest_all(spark, cfg)

    # Silver (accounts depend on valid customers, transactions on valid accounts)
    customers = silver.clean_customers(read_table(spark, cfg, "bronze", "customers"))
    write_table(customers.valid, cfg, "silver", "customers")
    write_table(customers.quarantine, cfg, "quarantine", "customers")
    valid_customers = read_table(spark, cfg, "silver", "customers")

    accounts = silver.clean_accounts(read_table(spark, cfg, "bronze", "accounts"), valid_customers)
    write_table(accounts.valid, cfg, "silver", "accounts")
    write_table(accounts.quarantine, cfg, "quarantine", "accounts")
    valid_accounts = read_table(spark, cfg, "silver", "accounts")

    txns = silver.clean_transactions(read_table(spark, cfg, "bronze", "transactions"), valid_accounts)
    write_table(txns.valid, cfg, "silver", "transactions")
    write_table(txns.quarantine, cfg, "quarantine", "transactions")

    # Gold
    s_customers = read_table(spark, cfg, "silver", "customers")
    s_accounts = read_table(spark, cfg, "silver", "accounts")
    s_txns = read_table(spark, cfg, "silver", "transactions")
    dim_customer = gold.build_dim_customer(s_customers)
    dim_account = gold.build_dim_account(s_accounts)
    dim_date = gold.build_dim_date(spark, s_txns)
    fact = gold.build_fact_transactions(s_txns, dim_account)
    summary = gold.build_daily_summary(fact, dim_date)
    gold_tables = {
        "dim_customer": dim_customer,
        "dim_account": dim_account,
        "dim_date": dim_date,
        "fact_transactions": fact,
        "mart_daily_summary": summary,
    }
    gold_rows = []
    for name, df in gold_tables.items():
        write_table(df, cfg, "gold", name)
        gold_rows.append((run_id, run_ts, "gold", "gold", name, read_table(spark, cfg, "gold", name).count()))

    # Quality metrics (history table, appended each run) and report
    metric_rows = []
    for name, result in [("customers", customers), ("accounts", accounts), ("transactions", txns)]:
        metric_rows += quality.collect_clean_metrics(run_id, run_ts, name, result)
    metric_rows += gold_rows
    write_table(quality.to_dataframe(spark, metric_rows), cfg, "governance", "quality_metrics", mode="append")
    metrics = read_table(spark, cfg, "governance", "quality_metrics")
    report.write_report(report.build_report(metrics, run_id, manifest), cfg.report_path)
    return run_id


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the banking lakehouse pipeline")
    parser.add_argument("--base-dir", default=None)
    parser.add_argument("--format", choices=["delta", "parquet"], default=None)
    parser.add_argument("--customers", type=int, default=2000)
    parser.add_argument("--accounts", type=int, default=3000)
    parser.add_argument("--txns", type=int, default=50000)
    parser.add_argument("--seed", type=int, default=42, help="random seed for reproducible synthetic data")
    parser.add_argument("--skip-generate", action="store_true", help="reuse existing raw files")
    args = parser.parse_args()

    cfg = Config.from_env()
    if args.base_dir or args.format:
        cfg = Config(
            base_dir=type(cfg.base_dir)(args.base_dir) if args.base_dir else cfg.base_dir,
            table_format=args.format or cfg.table_format,
        )
    spark = get_spark(cfg.table_format)
    run_id = run(spark, cfg, not args.skip_generate, args.customers, args.accounts, args.txns, args.seed)
    print(f"Run {run_id} complete. Report: {cfg.report_path}")


if __name__ == "__main__":
    main()
