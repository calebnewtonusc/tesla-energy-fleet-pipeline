"""Generate simulated Tesla Energy fleet data as partitioned Parquet.

The telemetry generator produces the large fact table (100M+ rows by default)
entirely inside Spark using ``spark.range`` plus native SQL expressions. No rows
are ever materialized in the Python driver, so generation scales to hundreds of
millions of events on a single machine.

Dimensions (sites, devices, firmware_versions), site_alerts, and service_tickets
are much smaller and are generated in the same run.

Usage:
    python scripts/generate_telemetry.py --rows 100000000
    python scripts/generate_telemetry.py --rows 100000   # quick dev sample
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.common.schema import (  # noqa: E402
    ALERT_TYPES,
    DEVICE_TYPES,
    INVERTER_STATUSES,
    REGIONS,
    TICKET_CATEGORIES,
)
from src.common.spark import RAW_DIR, ensure_dirs, get_spark  # noqa: E402

# Fleet shape. Sites and devices are fixed so the fact table joins cleanly.
NUM_SITES = 2_000
DEVICES_PER_SITE = 6
NUM_DEVICES = NUM_SITES * DEVICES_PER_SITE

FIRMWARE_VERSIONS = (
    "1.44.0",
    "1.45.2",
    "1.46.0",
    "2.0.1",
    "2.1.0",
    "2.2.3",
)

# Simulation window. event_ts is spread across this many days.
WINDOW_DAYS = 30
BASE_DATE = "2025-06-01"


def _sql_choice(index_col: str, values: tuple[str, ...]) -> F.Column:
    """Build a CASE expression that maps a modulo index to a string value."""
    col = F.col(index_col) % F.lit(len(values))
    expr = F.when(col == F.lit(0), F.lit(values[0]))
    for i, value in enumerate(values[1:], start=1):
        expr = expr.when(col == F.lit(i), F.lit(value))
    return expr.otherwise(F.lit(values[-1]))


def generate_sites(spark: SparkSession) -> DataFrame:
    """Generate the sites dimension."""
    return (
        spark.range(NUM_SITES)
        .withColumn("site_id", F.format_string("SITE-%05d", F.col("id")))
        .withColumn("region", _sql_choice("id", REGIONS))
        .withColumn(
            "capacity_kwh",
            F.round(F.lit(250.0) + (F.rand(seed=11) * F.lit(9750.0)), 1),
        )
        .withColumn(
            "install_date",
            F.expr(
                f"date_add(to_date('2019-01-01'), cast(rand(7) * 2000 as int))"
            ),
        )
        .select("site_id", "region", "capacity_kwh", "install_date")
    )


def generate_devices(spark: SparkSession) -> DataFrame:
    """Generate the devices dimension, six devices per site."""
    return (
        spark.range(NUM_DEVICES)
        .withColumn("device_id", F.format_string("DEV-%07d", F.col("id")))
        .withColumn(
            "site_index", (F.col("id") / F.lit(DEVICES_PER_SITE)).cast("long")
        )
        .withColumn("site_id", F.format_string("SITE-%05d", F.col("site_index")))
        .withColumn("device_type", _sql_choice("id", DEVICE_TYPES))
        .withColumn(
            "model",
            F.concat(
                F.initcap(F.regexp_replace(F.col("device_type"), "_", " ")),
                F.lit(" v"),
                ((F.col("id") % F.lit(3)) + F.lit(1)).cast("string"),
            ),
        )
        .select("device_id", "site_id", "device_type", "model")
    )


def generate_firmware_versions(spark: SparkSession) -> DataFrame:
    """Generate the firmware_versions dimension with known-issue flags."""
    rows = [
        (v, f"2024-{(i % 12) + 1:02d}-15", "yes" if v in ("1.44.0", "2.0.1") else "no")
        for i, v in enumerate(FIRMWARE_VERSIONS)
    ]
    df = spark.createDataFrame(
        rows, schema=["version", "release_date", "known_issues"]
    )
    return df.withColumn("release_date", F.to_date("release_date"))


def generate_telemetry(spark: SparkSession, num_rows: int) -> DataFrame:
    """Generate the telemetry fact table without driver-side materialization.

    All columns derive from the monotonic ``id`` and Spark ``rand``/``expr``
    functions, so the generator scales to any row count Spark can shuffle.

    Args:
        spark: Active Spark session.
        num_rows: Number of telemetry events to produce.

    Returns:
        A DataFrame partitioned logically by event_date and region.
    """
    base = spark.range(num_rows)

    df = (
        base
        # Spread events across the device fleet.
        .withColumn("device_index", F.col("id") % F.lit(NUM_DEVICES))
        .withColumn("device_id", F.format_string("DEV-%07d", F.col("device_index")))
        .withColumn(
            "site_index", (F.col("device_index") / F.lit(DEVICES_PER_SITE)).cast("long")
        )
        .withColumn("site_id", F.format_string("SITE-%05d", F.col("site_index")))
        .withColumn("region", _sql_choice("site_index", REGIONS))
        # Timestamp spread across the simulation window.
        .withColumn("day_offset", (F.rand(seed=1) * F.lit(WINDOW_DAYS)).cast("int"))
        .withColumn("sec_offset", (F.rand(seed=2) * F.lit(86400)).cast("int"))
        .withColumn("event_date", F.expr(f"date_add(to_date('{BASE_DATE}'), day_offset)"))
        .withColumn(
            "event_ts",
            F.expr(
                f"to_timestamp('{BASE_DATE} 00:00:00') "
                "+ make_interval(0, 0, 0, day_offset, 0, 0, sec_offset)"
            ),
        )
        # Battery state of charge, mostly valid with a small outlier fraction.
        .withColumn("soc_base", F.round(F.rand(seed=3) * F.lit(100.0), 2))
        .withColumn(
            "battery_state_of_charge",
            F.when(F.rand(seed=13) < F.lit(0.0005), F.round(F.lit(100.0) + F.rand(seed=14) * F.lit(40.0), 2))
            .when(F.rand(seed=15) < F.lit(0.0005), F.round(F.lit(-1.0) - F.rand(seed=16) * F.lit(10.0), 2))
            .otherwise(F.col("soc_base")),
        )
        # Firmware assigned per device so cohorts are comparable.
        .withColumn("firmware_version", _sql_choice("device_index", FIRMWARE_VERSIONS))
        # Known-bad firmware releases carry an elevated fault and offline rate,
        # so the firmware-cohort dashboard surfaces an underperforming version.
        .withColumn(
            "fault_bias",
            F.when(F.col("firmware_version").isin("1.44.0", "2.0.1"), F.lit(0.06)).otherwise(
                F.lit(0.0)
            ),
        )
        .withColumn("status_roll", F.rand(seed=4))
        .withColumn(
            "inverter_status",
            F.when(F.col("status_roll") < F.lit(0.90) - F.col("fault_bias"), F.lit("OK"))
            .when(F.col("status_roll") < F.lit(0.95) - F.col("fault_bias"), F.lit("DERATED"))
            .when(F.col("status_roll") < F.lit(0.98), F.lit("FAULT"))
            .otherwise(F.lit("OFFLINE")),
        )
        # Solar generation depends on inverter status; small negative-outlier rate.
        .withColumn(
            "solar_generation_kw",
            F.when(F.col("inverter_status") == F.lit("OFFLINE"), F.lit(0.0))
            .when(F.rand(seed=17) < F.lit(0.0003), F.round(F.lit(-1.0) - F.rand(seed=18) * F.lit(5.0), 2))
            .otherwise(F.round(F.rand(seed=5) * F.lit(250.0), 2)),
        )
        .withColumn("grid_import_kw", F.round(F.rand(seed=6) * F.lit(120.0), 2))
        # Temperature with a small out-of-range outlier fraction.
        .withColumn(
            "temperature_c",
            F.when(F.rand(seed=19) < F.lit(0.0004), F.round(F.lit(90.0) + F.rand(seed=20) * F.lit(30.0), 1))
            .otherwise(F.round(F.lit(-5.0) + F.rand(seed=7) * F.lit(55.0), 1)),
        )
        .withColumnRenamed("id", "event_id")
    )

    return df.select(
        "event_id",
        "device_id",
        "site_id",
        "region",
        "event_ts",
        "event_date",
        "battery_state_of_charge",
        "inverter_status",
        "solar_generation_kw",
        "grid_import_kw",
        "firmware_version",
        "temperature_c",
    )


def generate_site_alerts(spark: SparkSession, num_alerts: int) -> DataFrame:
    """Generate the site_alerts table."""
    return (
        spark.range(num_alerts)
        .withColumn("alert_id", F.format_string("ALT-%08d", F.col("id")))
        .withColumn("device_index", F.col("id") % F.lit(NUM_DEVICES))
        .withColumn("device_id", F.format_string("DEV-%07d", F.col("device_index")))
        .withColumn("alert_type", _sql_choice("id", ALERT_TYPES))
        .withColumn(
            "severity",
            F.when(F.rand(seed=8) < F.lit(0.15), F.lit("critical"))
            .when(F.rand(seed=8) < F.lit(0.45), F.lit("high"))
            .otherwise(F.lit("medium")),
        )
        .withColumn(
            "raised_ts",
            F.expr(
                f"to_timestamp('{BASE_DATE} 00:00:00') "
                "+ make_interval(0, 0, 0, cast(rand(9) * 30 as int), cast(rand(10) * 24 as int), 0, 0)"
            ),
        )
        .withColumn(
            "resolved_ts",
            F.when(
                F.rand(seed=21) < F.lit(0.7),
                F.expr("raised_ts + make_interval(0, 0, 0, 0, cast(rand(22) * 72 as int), 0, 0)"),
            ).otherwise(F.lit(None).cast("timestamp")),
        )
        .select("alert_id", "device_id", "alert_type", "severity", "raised_ts", "resolved_ts")
    )


def generate_service_tickets(spark: SparkSession, num_tickets: int) -> DataFrame:
    """Generate the service_tickets table."""
    return (
        spark.range(num_tickets)
        .withColumn("ticket_id", F.format_string("TKT-%07d", F.col("id")))
        .withColumn("site_index", F.col("id") % F.lit(NUM_SITES))
        .withColumn("site_id", F.format_string("SITE-%05d", F.col("site_index")))
        .withColumn(
            "opened_ts",
            F.expr(
                f"to_timestamp('{BASE_DATE} 00:00:00') "
                "+ make_interval(0, 0, 0, cast(rand(23) * 30 as int), 0, 0, 0)"
            ),
        )
        .withColumn(
            "priority",
            F.when(F.rand(seed=24) < F.lit(0.2), F.lit("P1"))
            .when(F.rand(seed=24) < F.lit(0.5), F.lit("P2"))
            .otherwise(F.lit("P3")),
        )
        .withColumn("category", _sql_choice("id", TICKET_CATEGORIES))
        .withColumn(
            "sla_hours",
            F.when(F.col("priority") == F.lit("P1"), F.lit(24))
            .when(F.col("priority") == F.lit("P2"), F.lit(72))
            .otherwise(F.lit(168)),
        )
        # ~55% of tickets remain open, producing realistic backlog aging.
        .withColumn(
            "closed_ts",
            F.when(
                F.rand(seed=25) < F.lit(0.45),
                F.expr("opened_ts + make_interval(0, 0, 0, 0, cast(rand(26) * 200 as int), 0, 0)"),
            ).otherwise(F.lit(None).cast("timestamp")),
        )
        .select(
            "ticket_id", "site_id", "opened_ts", "closed_ts", "priority", "category", "sla_hours"
        )
    )


def _write(df: DataFrame, subdir: str, partition_cols: list[str] | None = None) -> None:
    """Write a DataFrame to the raw layer as Parquet, optionally partitioned."""
    writer = df.write.mode("overwrite")
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.parquet(str(RAW_DIR / subdir))


def main() -> None:
    """Generate all raw datasets and verify the telemetry row count."""
    parser = argparse.ArgumentParser(description="Generate Tesla Energy fleet data.")
    parser.add_argument(
        "--rows",
        type=int,
        default=100_000_000,
        help="Number of telemetry events to generate (default 100,000,000).",
    )
    parser.add_argument(
        "--driver-memory",
        type=str,
        default="6g",
        help="Spark driver memory (default 6g).",
    )
    args = parser.parse_args()

    ensure_dirs()
    spark = get_spark(
        "tesla-energy-generate", driver_memory=args.driver_memory, shuffle_partitions=64
    )

    # Scale alerts and tickets proportionally but keep them dimension-sized.
    num_alerts = max(5_000, min(args.rows // 1_000, 200_000))
    num_tickets = max(2_000, min(args.rows // 2_000, 50_000))

    print(f"Generating {args.rows:,} telemetry events plus dimensions...")
    start = time.time()

    telemetry = generate_telemetry(spark, args.rows)
    _write(telemetry, "telemetry", partition_cols=["event_date", "region"])

    _write(generate_sites(spark), "sites")
    _write(generate_devices(spark), "devices")
    _write(generate_firmware_versions(spark), "firmware_versions")
    _write(generate_site_alerts(spark, num_alerts), "site_alerts")
    _write(generate_service_tickets(spark, num_tickets), "service_tickets")

    gen_seconds = time.time() - start

    # Verify by reading back and counting the persisted rows.
    verify_start = time.time()
    persisted = spark.read.parquet(str(RAW_DIR / "telemetry"))
    row_count = persisted.count()
    verify_seconds = time.time() - verify_start

    print("=" * 60)
    print(f"VERIFIED telemetry rows written: {row_count:,}")
    print(f"Generation + write time: {gen_seconds:,.1f}s")
    print(f"Read-back count time: {verify_seconds:,.1f}s")
    print(f"Alerts: {num_alerts:,}  Tickets: {num_tickets:,}")
    print("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()
