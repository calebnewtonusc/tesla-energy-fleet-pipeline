"""Shared Spark session and path configuration for the Tesla Energy ELT pipeline.

Centralizes Spark session construction so that every job in the pipeline uses
identical memory, shuffle, and Python interpreter settings. Building 100M+ row
jobs requires deterministic tuning, so this module is the single source of truth.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from pyspark.sql import SparkSession

# Repository root, resolved relative to this file so jobs run from any cwd.
PROJECT_ROOT = Path(__file__).resolve().parents[2]

DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"
DQ_DIR = DATA_DIR / "dq"


def _resolve_java_home() -> str | None:
    """Return the JAVA_HOME to use, preferring an already-set value.

    Falls back to macOS java_home discovery so Spark can find Java 21 without
    the caller needing to export the variable manually.
    """
    existing = os.environ.get("JAVA_HOME")
    if existing:
        return existing
    try:
        result = subprocess.run(
            ["/usr/libexec/java_home"],
            capture_output=True,
            text=True,
            check=True,
        )
        return result.stdout.strip()
    except (subprocess.CalledProcessError, FileNotFoundError):
        return None


def get_spark(
    app_name: str,
    driver_memory: str = "6g",
    shuffle_partitions: int = 64,
) -> SparkSession:
    """Create or return a tuned SparkSession for pipeline jobs.

    Args:
        app_name: Human-readable name shown in the Spark UI.
        driver_memory: Driver heap size. 6g comfortably holds the shuffle
            bookkeeping for 100M-row generation and transforms on a laptop.
        shuffle_partitions: Number of shuffle partitions. Tuned down from the
            default 200 to reduce small-file overhead at this data scale.

    Returns:
        A configured SparkSession.
    """
    java_home = _resolve_java_home()
    if java_home:
        os.environ["JAVA_HOME"] = java_home

    # Force driver and workers to use the same interpreter as the caller so the
    # active virtual environment (pyspark 3.5.4) is honored on both sides.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.files.maxRecordsPerFile", "5000000")
        .config("spark.local.dir", str(DATA_DIR / "spark-tmp"))
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def ensure_dirs() -> None:
    """Create the data lake layer directories if they do not yet exist."""
    for path in (RAW_DIR, BRONZE_DIR, SILVER_DIR, GOLD_DIR, DQ_DIR):
        path.mkdir(parents=True, exist_ok=True)
