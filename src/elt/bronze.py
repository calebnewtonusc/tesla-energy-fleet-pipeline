"""Bronze layer load: ingest raw Parquet into the bronze lake with lineage.

In an ELT design the bronze layer is a faithful copy of the source data plus
ingestion metadata. No business logic is applied here. Keeping load separate
from transform lets the pipeline reprocess silver and gold without re-reading
the source system.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.spark import BRONZE_DIR, RAW_DIR

RAW_TABLES: dict[str, list[str] | None] = {
    "telemetry": ["event_date", "region"],
    "sites": None,
    "devices": None,
    "firmware_versions": None,
    "site_alerts": None,
    "service_tickets": None,
}


def load_table(spark: SparkSession, table: str, partitions: list[str] | None) -> int:
    """Load one raw table into bronze, adding an ingestion timestamp.

    Args:
        spark: Active Spark session.
        table: Table name matching a raw subdirectory.
        partitions: Partition columns to preserve, or None.

    Returns:
        The row count written to bronze.
    """
    df: DataFrame = spark.read.parquet(str(RAW_DIR / table))
    df = df.withColumn("_ingested_at", F.current_timestamp())

    writer = df.write.mode("overwrite")
    if partitions:
        writer = writer.partitionBy(*partitions)
    writer.parquet(str(BRONZE_DIR / table))

    return spark.read.parquet(str(BRONZE_DIR / table)).count()


def run(spark: SparkSession) -> dict[str, int]:
    """Load all raw tables into bronze.

    Returns:
        A mapping of table name to bronze row count.
    """
    counts: dict[str, int] = {}
    for table, partitions in RAW_TABLES.items():
        counts[table] = load_table(spark, table, partitions)
        print(f"bronze.{table}: {counts[table]:,} rows")
    return counts
