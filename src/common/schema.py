"""Expected schema contracts for the Tesla Energy fleet pipeline.

These contracts are the source of truth for schema-drift detection. The data
quality layer compares incoming DataFrame schemas against the column and type
maps declared here and flags any additions, removals, or type mismatches.
"""

from __future__ import annotations

# Column name to Spark SQL type name, matching the raw telemetry contract.
# Types use Spark's simpleString() names (bigint, not long) so schema-drift
# comparisons line up with what spark.read reports.
TELEMETRY_CONTRACT: dict[str, str] = {
    "event_id": "bigint",
    "device_id": "string",
    "site_id": "string",
    "region": "string",
    "event_ts": "timestamp",
    "event_date": "date",
    "battery_state_of_charge": "double",
    "inverter_status": "string",
    "solar_generation_kw": "double",
    "grid_import_kw": "double",
    "firmware_version": "string",
    "temperature_c": "double",
}

INVERTER_STATUSES: tuple[str, ...] = ("OK", "FAULT", "OFFLINE", "DERATED")

REGIONS: tuple[str, ...] = (
    "us-west",
    "us-east",
    "us-central",
    "eu-west",
    "apac",
)

DEVICE_TYPES: tuple[str, ...] = ("powerwall", "megapack", "solar_inverter")

ALERT_TYPES: tuple[str, ...] = (
    "over_temperature",
    "inverter_fault",
    "communication_loss",
    "state_of_charge_low",
    "grid_disconnect",
    "firmware_mismatch",
)

TICKET_CATEGORIES: tuple[str, ...] = (
    "hardware_replacement",
    "firmware_update",
    "inspection",
    "electrical",
    "commissioning",
)

# Valid physical ranges used by the sensor-outlier data quality check.
SOC_MIN, SOC_MAX = 0.0, 100.0
TEMP_MIN_C, TEMP_MAX_C = -40.0, 85.0
