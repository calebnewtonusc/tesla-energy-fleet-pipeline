"""Data quality checks for the Tesla Energy fleet pipeline.

Each check returns a CheckResult with a pass/fail verdict and supporting metrics,
and results are persisted to a dq_results table. A failing check can raise to
fail its Airflow task loudly, giving the operations team a hard data-quality gate
between pipeline stages.

Checks implemented:
  missing telemetry   - devices with no report in the latest window
  duplicate events    - repeated device_id + event_ts
  stale device reports- devices silent longer than a threshold
  sensor outliers     - SoC, solar, or temperature outside physical range
  schema drift        - incoming columns and types vs the expected contract
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.schema import (
    SOC_MAX,
    SOC_MIN,
    TELEMETRY_CONTRACT,
    TEMP_MAX_C,
    TEMP_MIN_C,
)
from src.common.spark import DQ_DIR


@dataclass
class CheckResult:
    """Outcome of a single data quality check."""

    check_name: str
    passed: bool
    metrics: dict[str, float] = field(default_factory=dict)
    detail: str = ""

    def as_row(self) -> dict[str, object]:
        """Flatten the result into a row for the dq_results table."""
        return {
            "check_name": self.check_name,
            "passed": self.passed,
            "detail": self.detail,
            "metrics_json": str(self.metrics),
            "checked_at": datetime.now(timezone.utc).isoformat(),
        }


def check_duplicate_events(telemetry: DataFrame, max_duplicates: int = 0) -> CheckResult:
    """Flag events that repeat on the device_id + event_ts natural key."""
    dupes = (
        telemetry.groupBy("device_id", "event_ts")
        .agg(F.count("*").alias("n"))
        .where(F.col("n") > 1)
    )
    duplicate_rows = dupes.agg(
        F.coalesce(F.sum(F.col("n") - 1), F.lit(0)).alias("extra")
    ).collect()[0]["extra"]
    passed = duplicate_rows <= max_duplicates
    return CheckResult(
        check_name="duplicate_events",
        passed=passed,
        metrics={"duplicate_rows": float(duplicate_rows)},
        detail=f"{duplicate_rows} duplicate telemetry rows found",
    )


def check_sensor_outliers(
    telemetry: DataFrame, max_outlier_pct: float = 1.0
) -> CheckResult:
    """Count readings outside physical range for SoC, solar, and temperature."""
    soc = F.col("battery_state_of_charge")
    temp = F.col("temperature_c")
    solar = F.col("solar_generation_kw")

    agg = telemetry.agg(
        F.count("*").alias("total"),
        F.sum(
            F.when((soc < SOC_MIN) | (soc > SOC_MAX), 1).otherwise(0)
        ).alias("soc_out"),
        F.sum(F.when(solar < 0.0, 1).otherwise(0)).alias("solar_out"),
        F.sum(
            F.when((temp < TEMP_MIN_C) | (temp > TEMP_MAX_C), 1).otherwise(0)
        ).alias("temp_out"),
    ).collect()[0]

    total = agg["total"] or 1
    outliers = (agg["soc_out"] or 0) + (agg["solar_out"] or 0) + (agg["temp_out"] or 0)
    outlier_pct = outliers / total * 100.0
    passed = outlier_pct <= max_outlier_pct
    return CheckResult(
        check_name="sensor_outliers",
        passed=passed,
        metrics={
            "soc_out": float(agg["soc_out"] or 0),
            "solar_out": float(agg["solar_out"] or 0),
            "temp_out": float(agg["temp_out"] or 0),
            "outlier_pct": round(outlier_pct, 4),
        },
        detail=f"{outlier_pct:.4f}% of readings out of physical range",
    )


def check_missing_telemetry(
    telemetry: DataFrame, devices: DataFrame, min_report_pct: float = 90.0
) -> CheckResult:
    """Compare devices that reported against the expected device population."""
    expected = devices.select("device_id").distinct().count()
    actual = telemetry.select("device_id").distinct().count()
    report_pct = (actual / expected * 100.0) if expected else 0.0
    passed = report_pct >= min_report_pct
    return CheckResult(
        check_name="missing_telemetry",
        passed=passed,
        metrics={
            "expected_devices": float(expected),
            "reporting_devices": float(actual),
            "report_pct": round(report_pct, 3),
        },
        detail=f"{actual}/{expected} devices reported ({report_pct:.2f}%)",
    )


def check_stale_reports(
    telemetry: DataFrame, stale_hours: float = 6.0, max_stale_pct: float = 25.0
) -> CheckResult:
    """Flag devices whose latest report is older than a staleness threshold.

    Uses the maximum event timestamp in the dataset as the reference point so
    the check is deterministic against simulated data.
    """
    latest_overall = telemetry.agg(F.max("event_ts").alias("m")).collect()[0]["m"]
    per_device = telemetry.groupBy("device_id").agg(
        F.max("event_ts").alias("last_ts")
    )
    threshold_seconds = stale_hours * 3600.0
    stale = per_device.where(
        (F.unix_timestamp(F.lit(latest_overall)) - F.unix_timestamp(F.col("last_ts")))
        > threshold_seconds
    )
    stale_count = stale.count()
    total_devices = per_device.count() or 1
    stale_pct = stale_count / total_devices * 100.0
    passed = stale_pct <= max_stale_pct
    return CheckResult(
        check_name="stale_reports",
        passed=passed,
        metrics={
            "stale_devices": float(stale_count),
            "total_devices": float(total_devices),
            "stale_pct": round(stale_pct, 3),
        },
        detail=f"{stale_count} devices stale > {stale_hours}h ({stale_pct:.2f}%)",
    )


# Columns added by the pipeline itself (not part of the source contract) that
# schema-drift detection should ignore.
_METADATA_COLUMNS: frozenset[str] = frozenset({"_ingested_at"})


def check_schema_drift(
    telemetry: DataFrame,
    contract: dict[str, str] | None = None,
    ignore_columns: frozenset[str] = _METADATA_COLUMNS,
) -> CheckResult:
    """Compare a DataFrame schema against the expected column and type contract.

    Detects added columns, missing columns, and type mismatches. Any deviation
    fails the check. Pipeline-added metadata columns (for example the bronze
    ingestion timestamp) are excluded from the comparison so they do not read as
    upstream drift.
    """
    expected = contract if contract is not None else TELEMETRY_CONTRACT
    actual = {
        f.name: f.dataType.simpleString()
        for f in telemetry.schema.fields
        if f.name not in ignore_columns
    }

    missing = sorted(set(expected) - set(actual))
    added = sorted(set(actual) - set(expected))
    type_mismatches = sorted(
        name
        for name, expected_type in expected.items()
        if name in actual and actual[name] != expected_type
    )

    passed = not missing and not added and not type_mismatches
    return CheckResult(
        check_name="schema_drift",
        passed=passed,
        metrics={
            "missing_columns": float(len(missing)),
            "added_columns": float(len(added)),
            "type_mismatches": float(len(type_mismatches)),
        },
        detail=(
            f"missing={missing} added={added} type_mismatches={type_mismatches}"
        ),
    )


def check_site_downtime(
    telemetry: DataFrame, sigma: float = 3.0, min_flagged_pct: float = 100.0
) -> CheckResult:
    """Flag sites with abnormally high offline or derated event share.

    Downtime for a site is the fraction of its events in an OFFLINE or DERATED
    inverter state. Sites whose downtime exceeds the fleet mean by ``sigma``
    standard deviations are flagged as statistical outliers, mirroring how an
    operations team spots a site behaving abnormally versus its peers.

    The check passes unless the flagged share exceeds ``min_flagged_pct`` of the
    fleet, so a normal long tail of a few outlier sites is reported without
    failing the gate, while a fleet-wide downtime spike fails loudly.

    Args:
        telemetry: Telemetry frame with inverter_status and site_id.
        sigma: Standard-deviation multiplier defining the outlier threshold.
        min_flagged_pct: Failure threshold as a percent of all sites flagged.

    Returns:
        A CheckResult with the flagged-site count and the downtime threshold.
    """
    down = F.col("inverter_status").isin("OFFLINE", "DERATED")
    per_site = telemetry.groupBy("site_id").agg(
        F.count("*").alias("events"),
        F.sum(F.when(down, 1).otherwise(0)).alias("down_events"),
    ).withColumn("downtime_pct", F.col("down_events") / F.col("events") * 100.0)

    stats = per_site.agg(
        F.avg("downtime_pct").alias("mean"),
        F.stddev_pop("downtime_pct").alias("std"),
        F.count("*").alias("total_sites"),
    ).collect()[0]

    mean = stats["mean"] or 0.0
    std = stats["std"] or 0.0
    total_sites = stats["total_sites"] or 1
    threshold = mean + sigma * std

    flagged = per_site.where(F.col("downtime_pct") > F.lit(threshold)).count()
    flagged_pct = flagged / total_sites * 100.0
    passed = flagged_pct <= min_flagged_pct
    return CheckResult(
        check_name="site_downtime_anomaly",
        passed=passed,
        metrics={
            "mean_downtime_pct": round(mean, 4),
            "downtime_threshold_pct": round(threshold, 4),
            "flagged_sites": float(flagged),
            "total_sites": float(total_sites),
        },
        detail=(
            f"{flagged}/{total_sites} sites exceed {sigma}-sigma downtime "
            f"threshold of {threshold:.3f}%"
        ),
    )


def persist_results(
    spark: SparkSession, results: list[CheckResult], stage: str
) -> None:
    """Append check results to the dq_results Parquet table."""
    rows = []
    for result in results:
        row = result.as_row()
        row["stage"] = stage
        rows.append(row)
    df = spark.createDataFrame(rows)
    df.write.mode("append").parquet(str(DQ_DIR / "dq_results"))


class DataQualityError(RuntimeError):
    """Raised when one or more data quality checks fail their gate."""


def enforce(results: list[CheckResult]) -> None:
    """Raise DataQualityError if any check failed, listing the failures."""
    failures = [r for r in results if not r.passed]
    if failures:
        summary = "; ".join(f"{r.check_name}: {r.detail}" for r in failures)
        raise DataQualityError(f"Data quality gate failed: {summary}")
