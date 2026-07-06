"""Silver layer transforms: clean, type, and deduplicate bronze telemetry.

The silver layer applies the business rules that make raw telemetry trustworthy:
deduplication on the natural key, physically invalid readings are nulled out
rather than dropped so downstream data quality checks can still count them, and
a device-level window derives the latest known state for each device.

The transform functions are pure DataFrame-to-DataFrame operations so they can
be unit tested with small in-memory frames.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.common.schema import SOC_MAX, SOC_MIN, TEMP_MAX_C, TEMP_MIN_C
from src.common.spark import BRONZE_DIR, SILVER_DIR


def deduplicate_telemetry(df: DataFrame) -> DataFrame:
    """Remove duplicate events sharing the same device_id and event_ts.

    Keeps the row with the highest event_id, which represents the most recently
    ingested copy of a duplicated event.
    """
    window = Window.partitionBy("device_id", "event_ts").orderBy(
        F.col("event_id").desc()
    )
    return (
        df.withColumn("_rn", F.row_number().over(window))
        .where(F.col("_rn") == 1)
        .drop("_rn")
    )


def clean_telemetry(df: DataFrame) -> DataFrame:
    """Null out physically impossible sensor readings.

    Out-of-range values are set to null rather than dropped so the sensor
    outlier data quality check can still quantify how many were seen, while
    silver consumers get clean, in-range numbers.
    """
    soc = F.col("battery_state_of_charge")
    temp = F.col("temperature_c")
    solar = F.col("solar_generation_kw")

    return (
        df.withColumn(
            "battery_state_of_charge",
            F.when((soc >= F.lit(SOC_MIN)) & (soc <= F.lit(SOC_MAX)), soc).otherwise(
                F.lit(None)
            ),
        )
        .withColumn(
            "temperature_c",
            F.when(
                (temp >= F.lit(TEMP_MIN_C)) & (temp <= F.lit(TEMP_MAX_C)), temp
            ).otherwise(F.lit(None)),
        )
        .withColumn(
            "solar_generation_kw",
            F.when(solar >= F.lit(0.0), solar).otherwise(F.lit(None)),
        )
    )


def add_device_latest_flag(df: DataFrame) -> DataFrame:
    """Flag the most recent telemetry row per device with is_latest_report.

    Uses a device-partitioned window ordered by event timestamp. Downstream
    availability metrics read only the latest row per device.
    """
    window = Window.partitionBy("device_id").orderBy(F.col("event_ts").desc())
    return df.withColumn("_rn", F.row_number().over(window)).withColumn(
        "is_latest_report", F.col("_rn") == 1
    ).drop("_rn")


def build_silver_telemetry(bronze: DataFrame) -> DataFrame:
    """Compose the full silver telemetry transform."""
    deduped = deduplicate_telemetry(bronze)
    cleaned = clean_telemetry(deduped)
    return add_device_latest_flag(cleaned)


def run(spark: SparkSession) -> dict[str, int]:
    """Build silver telemetry and pass dimension tables through.

    Returns:
        A mapping of silver table name to row count.
    """
    bronze_telemetry = spark.read.parquet(str(BRONZE_DIR / "telemetry"))
    silver_telemetry = build_silver_telemetry(bronze_telemetry)
    (
        silver_telemetry.write.mode("overwrite")
        .partitionBy("event_date", "region")
        .parquet(str(SILVER_DIR / "telemetry"))
    )

    counts: dict[str, int] = {}
    counts["telemetry"] = spark.read.parquet(str(SILVER_DIR / "telemetry")).count()
    print(f"silver.telemetry: {counts['telemetry']:,} rows")

    # Dimensions and event tables pass through unchanged into silver.
    for table in ("sites", "devices", "firmware_versions", "site_alerts", "service_tickets"):
        df = spark.read.parquet(str(BRONZE_DIR / table)).drop("_ingested_at")
        df.write.mode("overwrite").parquet(str(SILVER_DIR / table))
        counts[table] = df.count()
        print(f"silver.{table}: {counts[table]:,} rows")

    return counts
