# Data quality report (run `aa9b049f`)

| Dataset | Rows in | Duplicates removed | Valid (silver) | Quarantined | Pass rate |
|---|---:|---:|---:|---:|---:|
| customers | 2,071 | 71 | 1,796 | 204 | 89.8% |
| accounts | 3,061 | 61 | 2,532 | 468 | 84.4% |
| transactions | 51,500 | 1,500 | 38,580 | 11,420 | 77.2% |

Pass rate = valid rows / rows left after deduplication.

## Rule failures

| Dataset | Rule | Rows failing |
|---|---|---:|
| customers | `email_invalid` | 103 |
| customers | `date_of_birth_invalid` | 45 |
| customers | `customer_under_18` | 40 |
| customers | `last_name_missing` | 20 |
| accounts | `customer_not_found` | 383 |
| accounts | `account_type_invalid` | 60 |
| accounts | `customer_id_missing` | 32 |
| transactions | `account_not_found` | 8,485 |
| transactions | `amount_not_positive` | 983 |
| transactions | `amount_not_numeric` | 536 |
| transactions | `account_id_missing` | 524 |
| transactions | `txn_in_future` | 501 |
| transactions | `txn_type_invalid` | 497 |
| transactions | `currency_invalid` | 471 |

A row can fail more than one rule, so rule counts can add up to more than the quarantined total.

## Gold tables written

| Table | Rows |
|---|---:|
| dim_customer | 1,796 |
| dim_account | 2,532 |
| dim_date | 300 |
| fact_transactions | 38,580 |
| mart_daily_summary | 1,500 |

## Injected defects (from the data generator)

| Defect | Rows planted |
|---|---:|
| `account_customer_missing` | 32 |
| `account_duplicate_rows` | 61 |
| `account_orphan_customer` | 96 |
| `account_type_invalid` | 60 |
| `customer_dob_invalid` | 45 |
| `customer_duplicate_rows` | 71 |
| `customer_email_malformed` | 53 |
| `customer_email_missing` | 54 |
| `customer_name_messy_fixable` | 56 |
| `customer_name_missing` | 20 |
| `customer_under_18` | 40 |
| `txn_account_missing` | 524 |
| `txn_alt_timestamp_format_fixable` | 2,476 |
| `txn_amount_negative` | 725 |
| `txn_amount_not_numeric` | 536 |
| `txn_amount_zero` | 258 |
| `txn_currency_invalid` | 471 |
| `txn_duplicate_rows` | 1,500 |
| `txn_future_timestamp` | 501 |
| `txn_orphan_account` | 1,000 |
| `txn_type_invalid` | 497 |
