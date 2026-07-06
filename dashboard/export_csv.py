"""Export gold analytics tables as BI-ready CSVs for Tableau or Power BI.

The gold tables are small aggregate outputs, so they are exported to
dashboard/exports/ as clean single-file CSVs suitable for connecting a business
intelligence tool. This is separate from the raw 100M-row lake, which is never
exported or committed.

Run:
    python dashboard/export_csv.py
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
GOLD_DIR = ROOT / "data" / "gold"
EXPORT_DIR = Path(__file__).resolve().parent / "exports"

GOLD_TABLES: tuple[str, ...] = (
    "fleet_availability",
    "failure_modes",
    "alert_frequency",
    "firmware_cohort_performance",
    "backlog_risk",
    "technician_prioritization",
)


def export_table(table: str) -> int:
    """Read one gold Parquet table and write it as a CSV.

    Returns:
        The number of rows written.
    """
    df = pd.read_parquet(GOLD_DIR / table)
    out_path = EXPORT_DIR / f"{table}.csv"
    df.to_csv(out_path, index=False)
    return len(df)


def main() -> None:
    """Export all gold tables to CSV for BI tools."""
    EXPORT_DIR.mkdir(parents=True, exist_ok=True)
    for table in GOLD_TABLES:
        rows = export_table(table)
        print(f"exported {table}.csv ({rows:,} rows)")
    print(f"CSVs written to {EXPORT_DIR}")


if __name__ == "__main__":
    main()
