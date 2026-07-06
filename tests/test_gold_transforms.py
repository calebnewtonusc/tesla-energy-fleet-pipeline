"""Unit tests for gold-layer analytics transforms."""

from __future__ import annotations

from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.elt.gold import (
    build_alert_frequency,
    build_backlog_risk,
    build_firmware_cohort_performance,
    build_fleet_availability,
    build_technician_prioritization,
)

_TICKET_SCHEMA = StructType(
    [
        StructField("ticket_id", StringType()),
        StructField("site_id", StringType()),
        StructField("opened_ts", TimestampType()),
        StructField("closed_ts", TimestampType()),
        StructField("priority", StringType()),
        StructField("category", StringType()),
        StructField("sla_hours", IntegerType()),
    ]
)

_ALERT_SCHEMA = StructType(
    [
        StructField("device_id", StringType()),
        StructField("severity", StringType()),
        StructField("resolved_ts", TimestampType()),
    ]
)


def test_fleet_availability_computes_online_pct(spark: SparkSession) -> None:
    """Availability percentage reflects the OK/DERATED share of events."""
    rows = [
        ("DEV-1", "us-west", datetime(2025, 6, 1).date(), "OK"),
        ("DEV-2", "us-west", datetime(2025, 6, 1).date(), "OFFLINE"),
        ("DEV-3", "us-west", datetime(2025, 6, 1).date(), "DERATED"),
        ("DEV-4", "us-west", datetime(2025, 6, 1).date(), "FAULT"),
    ]
    telemetry = spark.createDataFrame(
        rows, ["device_id", "region", "event_date", "inverter_status"]
    )
    result = build_fleet_availability(telemetry).collect()[0]
    assert result["devices_reporting"] == 4
    assert result["availability_pct"] == 50.0  # OK + DERATED = 2 of 4


def test_backlog_risk_flags_sla_breach(spark: SparkSession) -> None:
    """An old open P1 ticket is flagged breached with a positive risk score."""
    rows = [
        ("TKT-1", "SITE-1", datetime(2025, 6, 1, 0, 0), None, "P1", "electrical", 24),
    ]
    tickets = spark.createDataFrame(
        rows,
        _TICKET_SCHEMA,
    )
    now = F.lit(datetime(2025, 6, 5, 0, 0)).cast("timestamp")
    result = build_backlog_risk(tickets, now_ts=now).collect()[0]
    assert result["sla_breached"] is True
    assert result["age_hours"] == 96.0
    assert result["risk_score"] > 0.0


def test_backlog_risk_excludes_closed_tickets(spark: SparkSession) -> None:
    """Closed tickets do not appear in the backlog risk table."""
    rows = [
        ("TKT-1", "SITE-1", datetime(2025, 6, 1, 0, 0), datetime(2025, 6, 2, 0, 0), "P2", "inspection", 72),
    ]
    tickets = spark.createDataFrame(
        rows,
        _TICKET_SCHEMA,
    )
    assert build_backlog_risk(tickets).count() == 0


def test_alert_frequency_aggregates_by_day_type(spark: SparkSession) -> None:
    """Alerts collapse to one row per day, type, and severity with counts."""
    alerts = spark.createDataFrame(
        [
            ("A1", "DEV-1", "inverter_fault", "high", datetime(2025, 6, 1, 3, 0)),
            ("A2", "DEV-2", "inverter_fault", "high", datetime(2025, 6, 1, 9, 0)),
            ("A3", "DEV-1", "over_temperature", "medium", datetime(2025, 6, 2, 3, 0)),
        ],
        ["alert_id", "device_id", "alert_type", "severity", "raised_ts"],
    )
    devices = spark.createDataFrame(
        [("DEV-1", "SITE-1"), ("DEV-2", "SITE-2")], ["device_id", "site_id"]
    )
    result = build_alert_frequency(alerts, devices)
    fault_row = result.where(
        (result.alert_type == "inverter_fault")
    ).collect()[0]
    assert fault_row["alert_count"] == 2
    assert fault_row["sites_affected"] == 2


def test_firmware_cohort_performance_ranks_worst_first(spark: SparkSession) -> None:
    """The firmware version with the higher fault rate sorts to the top."""
    telemetry = spark.createDataFrame(
        [
            ("DEV-1", "1.0.0", "FAULT"),
            ("DEV-1", "1.0.0", "FAULT"),
            ("DEV-2", "2.0.0", "OK"),
            ("DEV-2", "2.0.0", "OK"),
        ],
        ["device_id", "firmware_version", "inverter_status"],
    )
    alerts = spark.createDataFrame(
        [("A1", "DEV-1")], ["alert_id", "device_id"]
    )
    devices = spark.createDataFrame(
        [("DEV-1", "SITE-1"), ("DEV-2", "SITE-2")], ["device_id", "site_id"]
    )
    result = build_firmware_cohort_performance(telemetry, alerts, devices).collect()
    assert result[0]["firmware_version"] == "1.0.0"
    assert result[0]["fault_rate_pct"] == 100.0
    assert result[0]["alerts_per_device"] == 1.0


def test_technician_prioritization_ranks_by_risk(spark: SparkSession) -> None:
    """The site with more faults and breaches ranks above a healthy site."""
    telemetry = spark.createDataFrame(
        [
            ("SITE-1", "OK"),
            ("SITE-1", "FAULT"),
            ("SITE-2", "OK"),
            ("SITE-2", "OK"),
        ],
        ["site_id", "inverter_status"],
    )
    alerts = spark.createDataFrame(
        [("DEV-1", "critical", None)],
        _ALERT_SCHEMA,
    )
    devices = spark.createDataFrame(
        [("DEV-1", "SITE-1"), ("DEV-2", "SITE-2")], ["device_id", "site_id"]
    )
    tickets = spark.createDataFrame(
        [("TKT-1", "SITE-1", datetime(2025, 6, 1, 0, 0), None, "P1", "electrical", 1)],
        _TICKET_SCHEMA,
    )
    now = F.lit(datetime(2025, 6, 10, 0, 0)).cast("timestamp")
    ranked = build_technician_prioritization(
        telemetry, alerts, tickets, devices, now_ts=now
    ).collect()
    assert ranked[0]["site_id"] == "SITE-1"
    assert ranked[0]["priority_score"] > ranked[-1]["priority_score"]
