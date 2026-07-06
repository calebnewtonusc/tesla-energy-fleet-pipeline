"""Unit tests for data-quality check functions."""

from __future__ import annotations

from datetime import datetime

from pyspark.sql import SparkSession

from src.dq.checks import (
    DataQualityError,
    check_duplicate_events,
    check_missing_telemetry,
    check_schema_drift,
    check_sensor_outliers,
    check_site_downtime,
    check_stale_reports,
    enforce,
)


def _clean_telemetry(spark: SparkSession):
    """Telemetry frame matching the expected schema contract, no issues."""
    rows = [
        (1, "DEV-1", "SITE-1", "us-west", datetime(2025, 6, 1, 10, 0), datetime(2025, 6, 1).date(), 50.0, "OK", 10.0, 5.0, "2.2.3", 20.0),
        (2, "DEV-2", "SITE-1", "us-west", datetime(2025, 6, 1, 11, 0), datetime(2025, 6, 1).date(), 60.0, "OK", 12.0, 4.0, "2.2.3", 22.0),
    ]
    cols = [
        "event_id", "device_id", "site_id", "region", "event_ts", "event_date",
        "battery_state_of_charge", "inverter_status", "solar_generation_kw",
        "grid_import_kw", "firmware_version", "temperature_c",
    ]
    return spark.createDataFrame(rows, schema=cols)


def test_duplicate_events_detects_repeats(spark: SparkSession) -> None:
    """A repeated device_id + event_ts fails the duplicate check."""
    base = _clean_telemetry(spark)
    dup = base.where(base.event_id == 1)
    result = check_duplicate_events(base.unionByName(dup))
    assert not result.passed
    assert result.metrics["duplicate_rows"] == 1.0


def test_duplicate_events_passes_when_unique(spark: SparkSession) -> None:
    """Unique natural keys pass the duplicate check."""
    result = check_duplicate_events(_clean_telemetry(spark))
    assert result.passed


def test_sensor_outliers_flag_out_of_range(spark: SparkSession) -> None:
    """An out-of-range SoC value trips the outlier check at zero tolerance."""
    base = _clean_telemetry(spark)
    bad = base.withColumn("battery_state_of_charge", base.battery_state_of_charge + 200.0)
    result = check_sensor_outliers(bad, max_outlier_pct=0.0)
    assert not result.passed
    assert result.metrics["soc_out"] == 2.0


def test_missing_telemetry_detects_gap(spark: SparkSession) -> None:
    """Fewer reporting devices than expected fails the missing check."""
    telemetry = _clean_telemetry(spark)
    devices = spark.createDataFrame(
        [("DEV-1",), ("DEV-2",), ("DEV-3",), ("DEV-4",)], ["device_id"]
    )
    result = check_missing_telemetry(telemetry, devices, min_report_pct=90.0)
    assert not result.passed
    assert result.metrics["report_pct"] == 50.0


def test_stale_reports_flags_old_devices(spark: SparkSession) -> None:
    """A device silent beyond the threshold is flagged stale."""
    rows = [
        (1, "DEV-1", datetime(2025, 6, 1, 12, 0)),
        (2, "DEV-2", datetime(2025, 6, 1, 0, 0)),  # 12h behind DEV-1
    ]
    telemetry = spark.createDataFrame(rows, ["event_id", "device_id", "event_ts"])
    result = check_stale_reports(telemetry, stale_hours=6.0, max_stale_pct=0.0)
    assert not result.passed
    assert result.metrics["stale_devices"] == 1.0


def test_schema_drift_passes_on_contract(spark: SparkSession) -> None:
    """A frame matching the contract passes drift detection."""
    result = check_schema_drift(_clean_telemetry(spark))
    assert result.passed


def test_schema_drift_detects_added_and_missing(spark: SparkSession) -> None:
    """Dropping a contracted column and adding a new one both trip drift."""
    base = _clean_telemetry(spark)
    drifted = base.drop("temperature_c").withColumn(
        "unexpected_col", base.event_id.cast("string")
    )
    result = check_schema_drift(drifted)
    assert not result.passed
    assert result.metrics["missing_columns"] >= 1.0
    assert result.metrics["added_columns"] >= 1.0


def test_site_downtime_flags_statistical_outlier(spark: SparkSession) -> None:
    """A site with far more offline events than peers is flagged, gate fails."""
    rows = []
    # Nine healthy sites, all OK.
    for s in range(9):
        rows += [(f"SITE-{s}", "OK") for _ in range(10)]
    # One site fully offline: a clear downtime outlier.
    rows += [("SITE-9", "OFFLINE") for _ in range(10)]
    telemetry = spark.createDataFrame(rows, ["site_id", "inverter_status"])
    result = check_site_downtime(telemetry, sigma=2.0, min_flagged_pct=0.0)
    assert not result.passed
    assert result.metrics["flagged_sites"] == 1.0


def test_site_downtime_passes_uniform_fleet(spark: SparkSession) -> None:
    """A uniform fleet with no outlier sites passes the downtime check."""
    rows = []
    for s in range(10):
        rows += [(f"SITE-{s}", "OK") for _ in range(9)]
        rows += [(f"SITE-{s}", "OFFLINE")]
    telemetry = spark.createDataFrame(rows, ["site_id", "inverter_status"])
    result = check_site_downtime(telemetry, sigma=3.0, min_flagged_pct=10.0)
    assert result.passed


def test_enforce_raises_on_failure(spark: SparkSession) -> None:
    """enforce raises DataQualityError when any check failed."""
    telemetry = _clean_telemetry(spark)
    devices = spark.createDataFrame([("DEV-1",), ("DEV-2",), ("DEV-3",)], ["device_id"])
    failing = check_missing_telemetry(telemetry, devices, min_report_pct=100.0)
    try:
        enforce([failing])
        assert False, "expected DataQualityError"
    except DataQualityError:
        pass
