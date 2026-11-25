"""Synthetic retail-banking data with deliberately injected defects.

The injected defect counts are written to _manifest.json so the pipeline's
quality results can be compared with what was planted.
"""
import csv
import json
import random
import re
from collections import Counter
from datetime import date, datetime, timedelta
from pathlib import Path

FIRST_NAMES = [
    "Thabo", "Lesedi", "Naledi", "Sipho", "Ayanda", "Zanele", "Pieter", "Johan", "Fatima", "Yusuf",
    "Nomvula", "Kagiso", "Lerato", "Mpho", "Themba", "Aisha", "Sarah", "David", "Palesa", "Bongani",
]
LAST_NAMES = [
    "Nkosi", "Dlamini", "Khumalo", "Molefe", "Naidoo", "Pillay", "van der Merwe", "Botha", "Mokoena",
    "Sithole", "Ndlovu", "Smith", "Jacobs", "Mahlangu", "Zulu", "Moloi", "Cele", "Abrahams", "Mthembu", "Venter",
]
PROVINCES = [
    "Gauteng", "Western Cape", "KwaZulu-Natal", "Eastern Cape", "Limpopo",
    "Mpumalanga", "Free State", "North West", "Northern Cape",
]
DOMAINS = ["gmail.com", "outlook.com", "yahoo.com", "icloud.com", "webmail.co.za"]
TXN_TYPES = ["DEPOSIT", "WITHDRAWAL", "TRANSFER", "PAYMENT", "FEE"]
CHANNELS = ["APP", "ATM", "BRANCH", "ONLINE", "POS"]
CURRENCIES = ["ZAR"] * 17 + ["USD", "EUR", "GBP"]
ACCOUNT_TYPES = ["CHEQUE", "SAVINGS", "CREDIT"]
STATUSES = ["ACTIVE"] * 8 + ["DORMANT", "CLOSED"]

CUSTOMER_FIELDS = [
    "customer_id", "first_name", "last_name", "email", "phone",
    "date_of_birth", "province", "signup_date", "updated_at",
]
ACCOUNT_FIELDS = ["account_id", "customer_id", "account_type", "status", "opened_date", "branch_code"]
TXN_FIELDS = ["txn_id", "account_id", "txn_ts", "txn_type", "amount", "currency", "channel", "merchant"]

# Fixed reference date keeps seeded demo data reproducible across calendar days.
REFERENCE_DATE = date(2025, 1, 1)
REFERENCE_DATETIME = datetime(2025, 1, 1)


def _phone(rng: random.Random) -> str:
    digits = "0" + rng.choice("678") + "".join(rng.choice("0123456789") for _ in range(8))
    style = rng.choice(["plain", "spaced", "intl"])
    if style == "plain":
        return digits
    if style == "spaced":
        return f"{digits[:3]} {digits[3:6]} {digits[6:]}"
    return f"+27 {digits[1:3]} {digits[3:6]} {digits[6:]}"


def _write_csv(path: Path, fields: list, rows: list) -> None:
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def generate_customers(rng, n, defects):
    rows = []
    dob_start, dob_end = date(1950, 1, 1), date(2006, 12, 31)
    for i in range(1, n + 1):
        first, last = rng.choice(FIRST_NAMES), rng.choice(LAST_NAMES)
        slug = re.sub(r"[^a-z0-9.]", "", f"{first}.{last}{i}".lower())
        row = {
            "customer_id": f"C{i:06d}",
            "first_name": first,
            "last_name": last,
            "email": f"{slug}@{rng.choice(DOMAINS)}",
            "phone": _phone(rng),
            "date_of_birth": (dob_start + timedelta(days=rng.randint(0, (dob_end - dob_start).days))).isoformat(),
            "province": rng.choice(PROVINCES),
            "signup_date": (date(2015, 1, 1) + timedelta(days=rng.randint(0, 3000))).isoformat(),
            "updated_at": (datetime(2024, 1, 1) + timedelta(minutes=rng.randint(0, 200000))).strftime("%Y-%m-%d %H:%M:%S"),
        }
        if rng.random() < 0.03:
            row["email"] = ""
            defects["customer_email_missing"] += 1
        elif rng.random() < 0.03:
            row["email"] = row["email"].replace("@", "")
            defects["customer_email_malformed"] += 1
        if rng.random() < 0.02:
            row["date_of_birth"] = "unknown"
            defects["customer_dob_invalid"] += 1
        elif rng.random() < 0.02:
            row["date_of_birth"] = (REFERENCE_DATE - timedelta(days=365 * rng.randint(5, 16))).isoformat()
            defects["customer_under_18"] += 1
        if rng.random() < 0.01:
            row["last_name"] = ""
            defects["customer_name_missing"] += 1
        if rng.random() < 0.03:
            row["first_name"] = f"  {first.upper()} "  # messy but fixable: cleaned, not rejected
            defects["customer_name_messy_fixable"] += 1
        rows.append(row)
        if rng.random() < 0.04:  # later update of the same customer
            dup = dict(row)
            dup["email"] = f"{slug}.new@{rng.choice(DOMAINS)}"
            dup["updated_at"] = (datetime(2024, 9, 1) + timedelta(minutes=rng.randint(0, 100000))).strftime("%Y-%m-%d %H:%M:%S")
            rows.append(dup)
            defects["customer_duplicate_rows"] += 1
    return rows


def generate_accounts(rng, n, n_customers, defects):
    rows = []
    for j in range(1, n + 1):
        row = {
            "account_id": f"A{j:07d}",
            "customer_id": f"C{rng.randint(1, n_customers):06d}",
            "account_type": rng.choice(ACCOUNT_TYPES),
            "status": rng.choice(STATUSES),
            "opened_date": (date(2016, 1, 1) + timedelta(days=rng.randint(0, 3000))).isoformat(),
            "branch_code": f"{rng.randint(1, 60):03d}",
        }
        if rng.random() < 0.03:
            row["customer_id"] = "C999999"
            defects["account_orphan_customer"] += 1
        elif rng.random() < 0.01:
            row["customer_id"] = ""
            defects["account_customer_missing"] += 1
        if rng.random() < 0.02:
            row["account_type"] = "UNKNOWN"
            defects["account_type_invalid"] += 1
        rows.append(row)
        if rng.random() < 0.02:
            rows.append(dict(row))
            defects["account_duplicate_rows"] += 1
    return rows


def generate_transactions(rng, n, n_accounts, defects):
    rows = []
    start = datetime(2024, 1, 1)
    for k in range(1, n + 1):
        ts = start + timedelta(seconds=rng.randint(0, 300 * 86400))
        row = {
            "txn_id": f"T{k:08d}",
            "account_id": f"A{rng.randint(1, n_accounts):07d}",
            "txn_ts": ts.strftime("%Y-%m-%d %H:%M:%S"),
            "txn_type": rng.choice(TXN_TYPES),
            "amount": f"{max(1.0, round(rng.lognormvariate(5.0, 1.2), 2)):.2f}",
            "currency": rng.choice(CURRENCIES),
            "channel": rng.choice(CHANNELS),
            "merchant": f"M{rng.randint(1, 400):04d}",
        }
        if rng.random() < 0.05:
            row["txn_ts"] = ts.strftime("%d/%m/%Y %H:%M")  # alternate format: fixable
            defects["txn_alt_timestamp_format_fixable"] += 1
        if rng.random() < 0.01:
            row["account_id"] = ""
            defects["txn_account_missing"] += 1
        elif rng.random() < 0.02:
            row["account_id"] = "A9999999"
            defects["txn_orphan_account"] += 1
        r = rng.random()
        if r < 0.01:
            row["amount"] = rng.choice(["abc", "N/A", "R1,200.00"])
            defects["txn_amount_not_numeric"] += 1
        elif r < 0.025:
            row["amount"] = "-" + row["amount"]
            defects["txn_amount_negative"] += 1
        elif r < 0.03:
            row["amount"] = "0.00"
            defects["txn_amount_zero"] += 1
        if rng.random() < 0.01:
            row["currency"] = rng.choice(["ZAAR", "XXX"])
            defects["txn_currency_invalid"] += 1
        if rng.random() < 0.01:
            row["txn_type"] = "UNKNOWN"
            defects["txn_type_invalid"] += 1
        if rng.random() < 0.01:
            row["txn_ts"] = (REFERENCE_DATETIME + timedelta(days=rng.randint(2, 60))).strftime("%Y-%m-%d %H:%M:%S")
            defects["txn_future_timestamp"] += 1
        rows.append(row)
    dups = [dict(r) for r in rng.sample(rows, int(n * 0.03))]
    defects["txn_duplicate_rows"] += len(dups)
    return rows + dups


def generate(raw_dir: Path, n_customers=2000, n_accounts=3000, n_txns=50000, seed=42) -> dict:
    """Write raw CSV files into raw_dir and return the injected-defect manifest."""
    rng = random.Random(seed)
    raw_dir = Path(raw_dir)
    raw_dir.mkdir(parents=True, exist_ok=True)
    for old in raw_dir.glob("*"):
        old.unlink()
    defects: Counter = Counter()

    customers = generate_customers(rng, n_customers, defects)
    accounts = generate_accounts(rng, n_accounts, n_customers, defects)
    txns = generate_transactions(rng, n_txns, n_accounts, defects)

    _write_csv(raw_dir / "customers.csv", CUSTOMER_FIELDS, customers)
    _write_csv(raw_dir / "accounts.csv", ACCOUNT_FIELDS, accounts)
    cut = int(len(txns) * 0.6)  # two batches, so duplicates can arrive across files
    _write_csv(raw_dir / "transactions_batch_1.csv", TXN_FIELDS, txns[:cut])
    _write_csv(raw_dir / "transactions_batch_2.csv", TXN_FIELDS, txns[cut:])

    manifest = {
        "seed": seed,
        "rows_written": {"customers": len(customers), "accounts": len(accounts), "transactions": len(txns)},
        "injected_defects": dict(sorted(defects.items())),
    }
    (raw_dir / "_manifest.json").write_text(json.dumps(manifest, indent=2))
    return manifest
