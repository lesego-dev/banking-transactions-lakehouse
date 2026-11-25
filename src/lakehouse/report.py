"""Render the latest run's quality metrics as a Markdown report."""
from pathlib import Path

from pyspark.sql import DataFrame, functions as F

DATASETS = ["customers", "accounts", "transactions"]


def build_report(metrics: DataFrame, run_id: str, manifest: dict | None = None) -> str:
    rows = metrics.filter(F.col("run_id") == run_id).collect()
    by_table: dict = {}
    for r in rows:
        by_table.setdefault(r["table_name"], {})[r["metric"]] = r["value"]

    lines = [f"# Data quality report (run `{run_id}`)", ""]
    lines += [
        "| Dataset | Rows in | Duplicates removed | Valid (silver) | Quarantined | Pass rate |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for t in DATASETS:
        m = by_table.get(t, {})
        considered = m.get("rows_in", 0) - m.get("duplicates_removed", 0)
        rate = f"{100 * m.get('rows_valid', 0) / considered:.1f}%" if considered else "n/a"
        lines.append(
            f"| {t} | {m.get('rows_in', 0):,} | {m.get('duplicates_removed', 0):,} | "
            f"{m.get('rows_valid', 0):,} | {m.get('rows_quarantined', 0):,} | {rate} |"
        )
    lines += ["", "Pass rate = valid rows / rows left after deduplication.", "", "## Rule failures", ""]
    lines += ["| Dataset | Rule | Rows failing |", "|---|---|---:|"]
    for t in DATASETS:
        for metric, value in by_table.get(t, {}).items():
            if metric.startswith("rule:"):
                lines.append(f"| {t} | `{metric[5:]}` | {value:,} |")
    lines += ["", "A row can fail more than one rule, so rule counts can add up to more than the quarantined total.", ""]
    gold = by_table.get("gold", {})
    if gold:
        lines += ["## Gold tables written", "", "| Table | Rows |", "|---|---:|"]
        for k, v in gold.items():
            lines.append(f"| {k} | {v:,} |")
        lines.append("")
    if manifest:
        lines += ["## Injected defects (from the data generator)", "", "| Defect | Rows planted |", "|---|---:|"]
        for k, v in manifest["injected_defects"].items():
            lines.append(f"| `{k}` | {v:,} |")
        lines.append("")
    return "\n".join(lines)


def write_report(text: str, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
