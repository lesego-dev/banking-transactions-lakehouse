# Banking Transactions Lakehouse

![PySpark](https://img.shields.io/badge/PySpark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.2.1-00A1E0)
![License](https://img.shields.io/badge/License-MIT-green)

A PySpark and Delta Lake pipeline that takes messy retail-banking data (customers, accounts and transactions) and turns it into clean tables you can actually report on. It follows the usual bronze / silver / gold layout.

I built it to practise the parts of data engineering that don't show up in tutorials: dirty input, duplicates, records that point at things that don't exist, and proving that the pipeline caught what it was supposed to catch. All the data is generated, so there's nothing real in here.

## How it works

```mermaid
flowchart LR
    A[Generated CSVs] --> B[Bronze]
    B --> C[Silver]
    C -->|valid| D[Gold]
    C -->|rejected| Q[Quarantine]
    C --> M[Quality metrics]
    M --> P[Report]
```

1. **Generate.** A seeded generator writes customers, accounts and two batches of transactions to CSV. It deliberately breaks some of them (bad emails, under-18 customers, negative or non-numeric amounts, unknown currencies, future dates, orphan IDs, duplicates) and records exactly what it broke in `_manifest.json`.
2. **Bronze.** Files are loaded as-is, every column as a string, with `_ingested_at` and `_source_file` added.
3. **Silver.** Values are cleaned up, duplicates are removed, and each row is checked against a set of named rules. Rows that fail go to a quarantine table with a list of the rules they broke instead of being dropped. Some problems are just fixed: messy name casing, different phone formats and a second timestamp format are normalised rather than rejected.
4. **Gold.** A small star schema: `dim_customer`, `dim_account`, `dim_date`, `fact_transactions`, plus `mart_daily_summary` (daily totals by transaction type and currency).
5. **Quality.** Each run appends its counts to a metrics table and writes `docs/quality_report.md`, which puts what the pipeline caught next to what the generator planted.

Referential integrity runs down the chain: an account needs a valid customer and a transaction needs a valid account.

## Results

With the default settings (2,000 customers, 3,000 accounts, 50,000 transactions, seed 42):

| Dataset | Rows in | Duplicates | Valid | Quarantined | Pass rate |
|---|---:|---:|---:|---:|---:|
| Customers | 2,071 | 71 | 1,796 | 204 | 89.8% |
| Accounts | 3,061 | 61 | 2,532 | 468 | 84.4% |
| Transactions | 51,500 | 1,500 | 38,580 | 11,420 | 77.2% |

Pass rate is valid rows over rows left after removing duplicates. The transaction rate is lower partly because rejections cascade: if an account is quarantined, its transactions are too. The full breakdown by rule is in [`docs/quality_report.md`](docs/quality_report.md).

## Running it

You'll need Python 3.10–3.12, Java 17+ and internet access the first time (Spark downloads the Delta Lake jars). On Windows, use WSL.

```bash
git clone https://github.com/lesego-dev/banking-transactions-lakehouse.git
cd banking-transactions-lakehouse
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

make run    # generate data and run the whole pipeline
make test   # run the tests
```

Some other options:

```bash
# smaller run
PYTHONPATH=src python -m lakehouse.pipeline --customers 500 --accounts 800 --txns 10000

# reuse the existing CSVs instead of regenerating them
PYTHONPATH=src python -m lakehouse.pipeline --skip-generate

# Parquet instead of Delta (no extra jars needed)
TABLE_FORMAT=parquet make run
```

The same seed always produces the same data. Age and future-date checks use a fixed date (2025-01-01), so the results don't change depending on when you run it.

## Tests and CI

The tests cover the cleaning rules, deduplication, phone and timestamp parsing, the gold tables, and a full end-to-end run. The end-to-end test runs the pipeline twice and checks the output is the same both times. GitHub Actions runs the tests and a small pipeline run on every push.

## Project layout

```text
src/lakehouse/
  generator.py      synthetic data + planted defects
  bronze.py         raw ingestion
  silver.py         cleaning, dedup, validation rules
  gold.py           star schema and daily mart
  quality.py        metrics table
  report.py         markdown report
  pipeline.py       runs everything
  io.py, config.py, spark_session.py
tests/              unit and end-to-end tests
docs/               latest quality report
```

## Things to know

- Silver and gold are fully overwritten each run. Only the metrics table is appended.
- Deposits count as positive and everything else as negative. That's fine for reporting but it isn't proper double-entry accounting.
- Tables are written by path, not registered in a catalog.
- It runs locally. There's no cloud deployment yet.

## What's next

- Incremental loads with Delta `MERGE`
- Keeping customer history (type 2 SCD)
- Quality thresholds that fail the run when too much data is rejected
- Freshness and reconciliation checks
- Tests for malformed files
- Deploying to Microsoft Fabric with a Power BI report on top

## License

MIT. See [`LICENSE`](LICENSE).
