"""Gold layer: analytics tables backing the operations dashboards.

Four gold tables are produced, each mapping to one dashboard view:
  fleet_availability        - device reporting and online rate per day/region
  failure_modes             - alert-type and inverter-status distribution vs firmware
  backlog_risk              - open service tickets aging against SLA
  technician_prioritization - ranked sites by severity, SLA breach, and fault density

Each builder is a pure DataFrame transform so the logic is unit testable.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.spark import GOLD_DIR, SILVER_DIR


def build_fleet_availability(telemetry: DataFrame) -> DataFrame:
    """Compute daily fleet availability per region.

    Availability is the share of reporting devices whose latest status is OK or
    DERATED (producing) versus FAULT or OFFLINE.
    """
    online = F.col("inverter_status").isin("OK", "DERATED")
    return (
        telemetry.groupBy("event_date", "region")
        .agg(
            F.countDistinct("device_id").alias("devices_reporting"),
            F.sum(F.when(online, 1).otherwise(0)).alias("online_events"),
            F.sum(F.when(F.col("inverter_status") == "OFFLINE", 1).otherwise(0)).alias(
                "offline_events"
            ),
            F.sum(F.when(F.col("inverter_status") == "DERATED", 1).otherwise(0)).alias(
                "derated_events"
            ),
            F.count("*").alias("total_events"),
        )
        .withColumn(
            "availability_pct",
            F.round(F.col("online_events") / F.col("total_events") * 100.0, 2),
        )
        .orderBy("event_date", "region")
    )


def build_failure_modes(telemetry: DataFrame, alerts: DataFrame, devices: DataFrame) -> DataFrame:
    """Distribution of fault events and alerts correlated with firmware version.

    Joins telemetry fault counts and alert counts per firmware version to expose
    which firmware releases correlate with elevated failure rates.
    """
    fault_by_fw = (
        telemetry.groupBy("firmware_version")
        .agg(
            F.count("*").alias("total_events"),
            F.sum(F.when(F.col("inverter_status") == "FAULT", 1).otherwise(0)).alias(
                "fault_events"
            ),
            F.sum(F.when(F.col("inverter_status") == "OFFLINE", 1).otherwise(0)).alias(
                "offline_events"
            ),
        )
        .withColumn(
            "fault_rate_pct",
            F.round(F.col("fault_events") / F.col("total_events") * 100.0, 3),
        )
    )

    alerts_by_fw = (
        alerts.join(devices.select("device_id"), "device_id", "left")
        .groupBy("alert_type")
        .agg(F.count("*").alias("alert_count"))
    )

    # Cross-tab of alert types is small; collect it into a labeled long form.
    alert_summary = alerts_by_fw.withColumn("dimension", F.lit("alert_type")).select(
        F.col("alert_type").alias("category"),
        F.col("alert_count").alias("event_count"),
        "dimension",
    )
    fault_summary = fault_by_fw.select(
        F.col("firmware_version").alias("category"),
        F.col("fault_events").alias("event_count"),
        F.lit("firmware_faults").alias("dimension"),
    )
    return fault_summary.unionByName(alert_summary).orderBy(
        "dimension", F.col("event_count").desc()
    )


def build_backlog_risk(tickets: DataFrame, now_ts: F.Column | None = None) -> DataFrame:
    """Age open service tickets against SLA and assign a backlog risk score.

    Args:
        tickets: Silver service_tickets frame.
        now_ts: Reference "current" timestamp. Defaults to the pipeline run time.

    Returns:
        Per-ticket backlog risk with an age, SLA breach flag, and risk score.
    """
    reference = now_ts if now_ts is not None else F.current_timestamp()
    open_tickets = tickets.where(F.col("closed_ts").isNull())

    age_hours = (
        F.unix_timestamp(reference) - F.unix_timestamp(F.col("opened_ts"))
    ) / F.lit(3600.0)

    priority_weight = (
        F.when(F.col("priority") == "P1", F.lit(3.0))
        .when(F.col("priority") == "P2", F.lit(2.0))
        .otherwise(F.lit(1.0))
    )

    return (
        open_tickets.withColumn("age_hours", F.round(age_hours, 1))
        .withColumn("sla_breached", F.col("age_hours") > F.col("sla_hours"))
        .withColumn(
            "sla_overage_ratio",
            F.round(F.col("age_hours") / F.col("sla_hours"), 3),
        )
        .withColumn(
            "risk_score",
            F.round(priority_weight * F.col("sla_overage_ratio"), 3),
        )
        .select(
            "ticket_id",
            "site_id",
            "priority",
            "category",
            "sla_hours",
            "age_hours",
            "sla_breached",
            "sla_overage_ratio",
            "risk_score",
        )
        .orderBy(F.col("risk_score").desc())
    )


def build_technician_prioritization(
    telemetry: DataFrame,
    alerts: DataFrame,
    tickets: DataFrame,
    devices: DataFrame,
    now_ts: F.Column | None = None,
) -> DataFrame:
    """Rank sites for technician dispatch by combined operational risk.

    Combines open-critical alert count, SLA-breached ticket count, and telemetry
    fault density per site into a single priority score, then ranks descending.
    """
    reference = now_ts if now_ts is not None else F.current_timestamp()

    fault_density = (
        telemetry.groupBy("site_id")
        .agg(
            F.count("*").alias("site_events"),
            F.sum(F.when(F.col("inverter_status") == "FAULT", 1).otherwise(0)).alias(
                "site_faults"
            ),
        )
        .withColumn(
            "fault_density_pct",
            F.round(F.col("site_faults") / F.col("site_events") * 100.0, 3),
        )
        .select("site_id", "fault_density_pct")
    )

    open_critical = (
        alerts.where(F.col("resolved_ts").isNull() & (F.col("severity") == "critical"))
        .join(devices.select("device_id", "site_id"), "device_id", "left")
        .groupBy("site_id")
        .agg(F.count("*").alias("open_critical_alerts"))
    )

    age_hours = (
        F.unix_timestamp(reference) - F.unix_timestamp(F.col("opened_ts"))
    ) / F.lit(3600.0)
    breached = (
        tickets.where(F.col("closed_ts").isNull())
        .withColumn("sla_breached", age_hours > F.col("sla_hours"))
        .groupBy("site_id")
        .agg(
            F.sum(F.when(F.col("sla_breached"), 1).otherwise(0)).alias(
                "sla_breached_tickets"
            )
        )
    )

    sites = devices.select("site_id").distinct()
    joined = (
        sites.join(fault_density, "site_id", "left")
        .join(open_critical, "site_id", "left")
        .join(breached, "site_id", "left")
        .fillna(
            {
                "fault_density_pct": 0.0,
                "open_critical_alerts": 0,
                "sla_breached_tickets": 0,
            }
        )
    )

    return (
        joined.withColumn(
            "priority_score",
            F.round(
                F.col("open_critical_alerts") * F.lit(5.0)
                + F.col("sla_breached_tickets") * F.lit(3.0)
                + F.col("fault_density_pct") * F.lit(2.0),
                2,
            ),
        )
        .orderBy(F.col("priority_score").desc())
    )


def build_alert_frequency(alerts: DataFrame, devices: DataFrame) -> DataFrame:
    """Alert frequency over time, broken out by day, alert type, and severity.

    Joins alerts to their device's site so operations can slice alert volume by
    site region as well as by type. One row per day, alert type, and severity.
    """
    enriched = alerts.join(
        devices.select("device_id", "site_id"), "device_id", "left"
    ).withColumn("alert_date", F.to_date("raised_ts"))
    return (
        enriched.groupBy("alert_date", "alert_type", "severity")
        .agg(
            F.count("*").alias("alert_count"),
            F.countDistinct("device_id").alias("devices_affected"),
            F.countDistinct("site_id").alias("sites_affected"),
        )
        .orderBy("alert_date", "alert_type")
    )


def build_firmware_cohort_performance(
    telemetry: DataFrame, alerts: DataFrame, devices: DataFrame
) -> DataFrame:
    """Compare fault rate, availability, and alert rate across firmware cohorts.

    Each firmware_version is a cohort. Availability and fault rate come from
    telemetry; alert rate is alerts per device in the cohort. This surfaces a
    firmware release that underperforms its peers.
    """
    telem_stats = (
        telemetry.groupBy("firmware_version")
        .agg(
            F.count("*").alias("events"),
            F.countDistinct("device_id").alias("devices"),
            F.sum(F.when(F.col("inverter_status") == "FAULT", 1).otherwise(0)).alias(
                "fault_events"
            ),
            F.sum(
                F.when(F.col("inverter_status").isin("OK", "DERATED"), 1).otherwise(0)
            ).alias("online_events"),
        )
        .withColumn(
            "fault_rate_pct",
            F.round(F.col("fault_events") / F.col("events") * 100.0, 3),
        )
        .withColumn(
            "availability_pct",
            F.round(F.col("online_events") / F.col("events") * 100.0, 3),
        )
    )

    # Attribute each alert to its device's firmware via the telemetry mapping.
    device_firmware = telemetry.select("device_id", "firmware_version").distinct()
    alert_stats = (
        alerts.join(device_firmware, "device_id", "left")
        .groupBy("firmware_version")
        .agg(F.count("*").alias("alert_count"))
    )

    return (
        telem_stats.join(alert_stats, "firmware_version", "left")
        .fillna({"alert_count": 0})
        .withColumn(
            "alerts_per_device",
            F.round(F.col("alert_count") / F.col("devices"), 4),
        )
        .select(
            "firmware_version",
            "devices",
            "events",
            "fault_rate_pct",
            "availability_pct",
            "alert_count",
            "alerts_per_device",
        )
        .orderBy(F.col("fault_rate_pct").desc())
    )


def run(spark: SparkSession) -> dict[str, int]:
    """Build and persist all gold analytics tables.

    Returns:
        A mapping of gold table name to row count.
    """
    telemetry = spark.read.parquet(str(SILVER_DIR / "telemetry"))
    alerts = spark.read.parquet(str(SILVER_DIR / "site_alerts"))
    tickets = spark.read.parquet(str(SILVER_DIR / "service_tickets"))
    devices = spark.read.parquet(str(SILVER_DIR / "devices"))

    tables = {
        "fleet_availability": build_fleet_availability(telemetry),
        "failure_modes": build_failure_modes(telemetry, alerts, devices),
        "alert_frequency": build_alert_frequency(alerts, devices),
        "firmware_cohort_performance": build_firmware_cohort_performance(
            telemetry, alerts, devices
        ),
        "backlog_risk": build_backlog_risk(tickets),
        "technician_prioritization": build_technician_prioritization(
            telemetry, alerts, tickets, devices
        ),
    }

    counts: dict[str, int] = {}
    for name, df in tables.items():
        df.write.mode("overwrite").parquet(str(GOLD_DIR / name))
        counts[name] = spark.read.parquet(str(GOLD_DIR / name)).count()
        print(f"gold.{name}: {counts[name]:,} rows")

    return counts
