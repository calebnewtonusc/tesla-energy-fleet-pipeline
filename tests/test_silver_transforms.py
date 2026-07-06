"""Unit tests for silver-layer transform functions."""

from __future__ import annotations

from datetime import datetime

from pyspark.sql import SparkSession

from src.elt.silver import (
    add_device_latest_flag,
    clean_telemetry,
    deduplicate_telemetry,
)


def _telemetry(spark: SparkSession):
    """Build a small telemetry frame with duplicates and outliers."""
    rows = [
        (1, "DEV-1", datetime(2025, 6, 1, 10, 0, 0), 50.0, -5.0, 20.0),
        (2, "DEV-1", datetime(2025, 6, 1, 10, 0, 0), 55.0, 10.0, 20.0),  # dup key
        (3, "DEV-1", datetime(2025, 6, 1, 12, 0, 0), 150.0, 10.0, 200.0),  # outliers
        (4, "DEV-2", datetime(2025, 6, 1, 9, 0, 0), 80.0, 5.0, 25.0),
    ]
    return spark.createDataFrame(
        rows,
        schema=[
            "event_id",
            "device_id",
            "event_ts",
            "battery_state_of_charge",
            "solar_generation_kw",
            "temperature_c",
        ],
    )


def test_deduplicate_removes_duplicate_natural_keys(spark: SparkSession) -> None:
    """Duplicate device_id + event_ts collapse to one row, keeping max event_id."""
    result = deduplicate_telemetry(_telemetry(spark))
    assert result.count() == 3
    dev1_early = result.where(
        (result.device_id == "DEV-1")
        & (result.event_ts == datetime(2025, 6, 1, 10, 0, 0))
    ).collect()
    assert len(dev1_early) == 1
    assert dev1_early[0]["event_id"] == 2  # highest event_id retained


def test_clean_nulls_out_of_range_values(spark: SparkSession) -> None:
    """Out-of-range SoC, negative solar, and extreme temperature become null."""
    result = clean_telemetry(_telemetry(spark))
    row = result.where(result.event_id == 3).collect()[0]
    assert row["battery_state_of_charge"] is None  # 150 out of 0-100
    assert row["temperature_c"] is None  # 200 out of range
    negative_solar = result.where(result.event_id == 1).collect()[0]
    assert negative_solar["solar_generation_kw"] is None  # -5 negative


def test_latest_flag_marks_one_row_per_device(spark: SparkSession) -> None:
    """Exactly one row per device is flagged as the latest report."""
    result = add_device_latest_flag(_telemetry(spark))
    latest = result.where(result.is_latest_report)
    assert latest.count() == 2  # one per device
    dev1_latest = latest.where(latest.device_id == "DEV-1").collect()[0]
    assert dev1_latest["event_ts"] == datetime(2025, 6, 1, 12, 0, 0)
