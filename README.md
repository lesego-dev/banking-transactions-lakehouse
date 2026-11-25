# Banking Transactions Lakehouse

![CI](https://img.shields.io/badge/CI-GitHub%20Actions-blue)
![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.2.1-00A1E0)
![License](https://img.shields.io/badge/License-MIT-green)

An end-to-end **PySpark and Delta Lake data engineering portfolio project** that transforms deliberately messy, synthetic retail-banking data into validated, analytics-ready datasets using the medallion architecture.

The project demonstrates batch ingestion, data cleansing, deduplication, rule-based validation, quarantine handling, dimensional modelling, data-quality metrics, automated tests and continuous integration. It uses fictional data only; it does not contain real customer or banking information.

> **Project status:** Local batch pipeline and automated tests are implemented. Cloud deployment, incremental Delta `MERGE`, production orchestration and alerting are documented as future enhancements—not as completed features.

## Architecture

```mermaid
flowchart LR
    A[Generated CSV data\nCustomers, accounts, transactions] --> B[Bronze\nRaw strings + ingestion metadata]
    B --> C[Silver\nStandardise, deduplicate, validate]
    C -->|Valid records| D[Gold\nDimensions, fact table, daily mart]
    C -->|Rejected records| Q[Quarantine\nReject reasons]
    C --> M[Governance\nQuality metrics by run]
    D --> R[Analytics-ready outputs]
    M --> P[Markdown quality report]
```

### Data layers

| Layer | Purpose | Main outputs |
|---|---|---|
| Bronze | Preserve source values and attach ingestion metadata | `customers`, `accounts`, `transactions` |
| Silver | Standardise, parse, deduplicate and validate records | Clean `customers`, `accounts`, `transactions` |
| Quarantine | Retain rejected records with one or more rejection reasons | `customers`, `accounts`, `transactions` |
| Gold | Create analytics-ready dimensional models | `dim_customer`, `dim_account`, `dim_date`, `fact_transactions`, `mart_daily_summary` |
| Governance | Keep run-level data-quality and output metrics | `quality_metrics` |

## What the pipeline does

1. Generates deterministic synthetic customers, accounts and transaction CSV files, including two transaction batches.
2. Plants known data issues such as missing values, malformed email addresses, invalid amounts, duplicate records, orphan foreign keys and future-dated transactions.
3. Ingests source files into Bronze with explicit string schemas, `_ingested_at` and `_source_file` metadata.
4. Cleans and validates records in Silver. Rejected rows are written to Quarantine with `_reject_reasons`; they are not silently discarded.
5. Builds Gold dimensions, a transaction fact table and a daily summary mart.
6. Appends data-quality metrics to a governance table and writes a Markdown report.

### Validation examples

| Dataset | Example rules |
|---|---|
| Customers | Required identifiers and names, valid email, valid date of birth, minimum age |
| Accounts | Required identifiers, allowed account type/status, valid opening date, customer exists |
| Transactions | Required identifiers, numeric positive amount, valid currency/type/timestamp, account exists |

Some issues are corrected rather than quarantined. Examples include whitespace and name casing, supported phone-number formats, and an alternate transaction timestamp format.

### Gold model

| Gold table | Built from | Description |
|---|---|---|
| `dim_customer` | `silver.customers` | Customer dimension with a deterministic hashed key |
| `dim_account` | `silver.accounts` | Account dimension with account and customer keys |
| `dim_date` | `silver.transactions` | Calendar dimension covering transaction dates |
| `fact_transactions` | `silver.transactions` + `dim_account` | Validated transaction facts and signed amount |
| `mart_daily_summary` | Fact + date dimension | Daily transaction count and amount summaries |

**Accounting assumption:** the current demonstration treats deposits as positive and all other transaction types as negative. This is a simplified analytical convention, not a complete double-entry accounting model. Transfers may require paired debit/credit entries in a production design.

## Example data-quality results

The checked-in [`docs/quality_report.md`](docs/quality_report.md) contains an example run using the default generator settings (2,000 customers, 3,000 accounts and 50,000 base transactions, seed `42`). The report illustrates how planted defects are measured against validation outcomes. Exact counts can change if the generator logic or parameters change.

| Dataset | Rows ingested | Duplicates removed | Valid rows | Quarantined | Pass rate* |
|---|---:|---:|---:|---:|---:|
| Customers | 2,071 | 71 | 1,796 | 204 | 89.8% |
| Accounts | 3,061 | 61 | 2,532 | 468 | 84.4% |
| Transactions | 51,500 | 1,500 | 38,580 | 11,420 | 77.2% |

*Pass rate is valid rows divided by rows remaining after deduplication. A row can fail multiple validation rules. Referential-integrity failures can cascade: transactions linked to quarantined accounts are also rejected.

## Technology stack

- **Python 3.10+** — project code and synthetic data generation
- **Apache Spark / PySpark 3.5.3** — distributed data processing (local mode for this demo)
- **Delta Lake 3.2.1** — ACID table storage in the default local run
- **pytest** — unit and end-to-end tests
- **GitHub Actions** — continuous integration
- **Parquet** — optional storage mode for environments where Delta's Maven dependencies cannot be downloaded

## Run locally

### Prerequisites

- Python 3.10 or newer
- Java 17 or newer (required by Spark)
- Git
- Internet access on the first Delta Lake run so Spark can resolve its Maven dependencies

### 1. Clone the repository

Replace the placeholder with your GitHub username after creating the repository.

```bash
git clone https://github.com/<YOUR_GITHUB_USERNAME>/banking-transactions-lakehouse.git
cd banking-transactions-lakehouse
```

### 2. Create and activate a virtual environment

**macOS / Linux**

```bash
python -m venv .venv
source .venv/bin/activate
```

**Windows PowerShell**

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
```

### 3. Install dependencies

```bash
python -m pip install --upgrade pip
pip install -r requirements.txt
```

### 4. Run the pipeline

```bash
make run
```

This generates the synthetic source files under `data/raw/`, executes Bronze → Silver → Gold, appends quality metrics, and writes `docs/quality_report.md`.

To run a smaller dataset:

```bash
PYTHONPATH=src python -m lakehouse.pipeline --customers 500 --accounts 800 --txns 10000 --seed 42
```

To use Parquet instead of Delta Lake:

```bash
TABLE_FORMAT=parquet make run
```

To rerun the pipeline without regenerating source CSVs:

```bash
PYTHONPATH=src python -m lakehouse.pipeline --skip-generate
```

Useful configuration:

| Option | Default | Description |
|---|---|---|
| `--customers` | `2000` | Number of base customer records |
| `--accounts` | `3000` | Number of base account records |
| `--txns` | `50000` | Number of base transaction records |
| `--seed` | `42` | Random seed for reproducible generated data |
| `--format` | `delta` | Storage format: `delta` or `parquet` |
| `--base-dir` | `data` | Local directory for generated and processed data |
| `--skip-generate` | off | Reuse existing raw CSV files |

The same seed and parameters generate the same source records. Age and future-date validation use a fixed synthetic business date (`2025-01-01`), so results do not drift as calendar time passes. Pipeline run IDs and ingestion timestamps are intentionally runtime-specific.

## Run tests

```bash
make test
```

The test suite includes customer and transaction cleaning rules, deduplication, phone and timestamp normalisation, Gold transformations, and an end-to-end pipeline test. The end-to-end test checks key uniqueness, validated Gold records, defect detection, repeat-run output consistency and quality-metric history.

For a Parquet test run:

```bash
TABLE_FORMAT=parquet make test
```

## Continuous integration

GitHub Actions runs on pushes and pull requests. The workflow installs Java and Python, installs the pinned Spark/Delta dependencies, runs the pytest suite, executes a smaller pipeline run and uploads the generated quality report as a workflow artifact.

The workflow is a CI validation run; it does not deploy the project to Azure, Microsoft Fabric or Databricks.

## Repository structure

```text
banking-transactions-lakehouse/
├── .github/
│   └── workflows/
│       └── ci.yml
├── docs/
│   └── quality_report.md
├── src/
│   └── lakehouse/
│       ├── __init__.py
│       ├── bronze.py
│       ├── config.py
│       ├── generator.py
│       ├── gold.py
│       ├── io.py
│       ├── pipeline.py
│       ├── quality.py
│       ├── report.py
│       ├── silver.py
│       └── spark_session.py
├── tests/
│   ├── conftest.py
│   ├── test_gold.py
│   ├── test_pipeline_end_to_end.py
│   ├── test_silver_customers.py
│   └── test_silver_transactions.py
├── .gitignore
├── LICENSE
├── Makefile
├── pytest.ini
└── requirements.txt
```

## Design decisions and limitations

- Bronze schemas use strings to preserve raw source values before parsing and validation.
- Invalid records are retained in Quarantine with explicit rule names for traceability.
- Silver processing enforces referential integrity from customers to accounts to transactions.
- The current implementation is a local batch pipeline and writes tables by path.
- Silver and Gold outputs are overwritten on each run; the governance metrics table is appended.
- The model is a portfolio simulation using synthetic data, not a banking production system.
- No cloud credentials, real personal information or production banking data are required.

## Roadmap

- [ ] Add incremental ingestion and idempotent Delta `MERGE` operations.
- [ ] Add deterministic tie-breakers for every deduplication window.
- [ ] Add explicit account validation and malformed-file tests.
- [ ] Add pipeline duration, freshness and source-to-target reconciliation metrics.
- [ ] Add configurable quality thresholds and failure notifications.
- [ ] Add a Databricks or Microsoft Fabric deployment implementation.
- [ ] Add a Power BI dashboard over the Gold outputs.

## License

Distributed under the MIT License. See [`LICENSE`](LICENSE) for details.
