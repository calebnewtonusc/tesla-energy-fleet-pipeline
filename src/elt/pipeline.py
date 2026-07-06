"""End-to-end ELT pipeline runner.

Composes the bronze, silver, and gold stages with data-quality gates between
them. This module is callable both from the command line and from Airflow tasks
so the same code path runs in local development and in the orchestrated DAG.
"""

from __future__ import annotations

import argparse

from src.common.spark import ensure_dirs, get_spark
from src.dq import checks
from src.elt import bronze, gold, silver


def run_bronze() -> dict[str, int]:
    """Run the bronze load stage."""
    spark = get_spark("tesla-energy-bronze")
    try:
        return bronze.run(spark)
    finally:
        spark.stop()


def run_bronze_dq() -> list[checks.CheckResult]:
    """Run data-quality checks against the bronze telemetry, gating silver."""
    spark = get_spark("tesla-energy-dq-bronze")
    try:
        from src.common.spark import BRONZE_DIR

        telemetry = spark.read.parquet(str(BRONZE_DIR / "telemetry"))
        devices = spark.read.parquet(str(BRONZE_DIR / "devices"))
        # Raw telemetry legitimately carries a small fraction of duplicate
        # device_id + event_ts events from at-least-once ingestion; the bronze
        # gate tolerates that natural rate and reports it, while the silver gate
        # (post-deduplication) enforces zero. Sensor outliers are injected at a
        # low rate by the source and are nulled in silver, so a 1% ceiling here
        # reports them without blocking.
        results = [
            checks.check_schema_drift(telemetry),
            checks.check_duplicate_events(telemetry, max_duplicates=1_000_000),
            checks.check_sensor_outliers(telemetry, max_outlier_pct=1.0),
            checks.check_missing_telemetry(telemetry, devices, min_report_pct=90.0),
            checks.check_stale_reports(telemetry, stale_hours=6.0, max_stale_pct=25.0),
            checks.check_site_downtime(telemetry, sigma=3.0, min_flagged_pct=10.0),
        ]
        checks.persist_results(spark, results, stage="bronze")
        for result in results:
            verdict = "PASS" if result.passed else "FAIL"
            print(f"[{verdict}] {result.check_name}: {result.detail}")
        checks.enforce(results)
        return results
    finally:
        spark.stop()


def run_silver() -> dict[str, int]:
    """Run the silver transform stage."""
    spark = get_spark("tesla-energy-silver")
    try:
        return silver.run(spark)
    finally:
        spark.stop()


def run_gold() -> dict[str, int]:
    """Run the gold analytics stage."""
    spark = get_spark("tesla-energy-gold")
    try:
        return gold.run(spark)
    finally:
        spark.stop()


def run_gold_dq() -> list[checks.CheckResult]:
    """Run data-quality checks against the silver telemetry, gating gold."""
    spark = get_spark("tesla-energy-dq-silver")
    try:
        from src.common.spark import SILVER_DIR

        telemetry = spark.read.parquet(str(SILVER_DIR / "telemetry"))
        devices = spark.read.parquet(str(SILVER_DIR / "devices"))
        results = [
            checks.check_duplicate_events(telemetry),
            checks.check_missing_telemetry(telemetry, devices, min_report_pct=90.0),
        ]
        checks.persist_results(spark, results, stage="silver")
        for result in results:
            verdict = "PASS" if result.passed else "FAIL"
            print(f"[{verdict}] {result.check_name}: {result.detail}")
        checks.enforce(results)
        return results
    finally:
        spark.stop()


def run_all() -> None:
    """Run the full pipeline: bronze, DQ gate, silver, DQ gate, gold."""
    ensure_dirs()
    run_bronze()
    run_bronze_dq()
    run_silver()
    run_gold_dq()
    run_gold()
    print("Pipeline complete: bronze -> DQ -> silver -> DQ -> gold")


def main() -> None:
    """CLI entry point for running individual stages or the whole pipeline."""
    parser = argparse.ArgumentParser(description="Run the Tesla Energy ELT pipeline.")
    parser.add_argument(
        "stage",
        choices=["bronze", "bronze_dq", "silver", "gold_dq", "gold", "all"],
        help="Pipeline stage to run.",
    )
    args = parser.parse_args()

    dispatch = {
        "bronze": run_bronze,
        "bronze_dq": run_bronze_dq,
        "silver": run_silver,
        "gold_dq": run_gold_dq,
        "gold": run_gold,
        "all": run_all,
    }
    dispatch[args.stage]()


if __name__ == "__main__":
    main()
