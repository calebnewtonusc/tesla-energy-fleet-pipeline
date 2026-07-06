# Runbook: Sensor Outliers

## What this detects

Telemetry readings that fall outside physically possible ranges: battery
state-of-charge outside 0 to 100 percent, negative solar generation, or
temperature outside the operating band of -40 to 85 C.

## How it is detected

`src/dq/checks.py::check_sensor_outliers` counts out-of-range readings for each
sensor and computes the combined outlier percentage. It fails when that
percentage exceeds the ceiling (default 1 percent). Metrics recorded: soc_out,
solar_out, temp_out, outlier_pct.

## Likely root causes

- Sensor drift or calibration fault on a specific device or model.
- Analog-to-digital converter glitch producing spurious extreme values.
- Unit or scaling error introduced upstream (for example a firmware change that
  reports the wrong unit).
- Genuine transient during a fault condition, which should correlate with a
  FAULT or OFFLINE inverter status.

## Response and remediation

1. Read outlier_pct and the per-sensor counts from dq_results. The generator
   injects roughly 0.17 percent outliers, so treat that as the baseline.
2. The silver transform nulls out-of-range readings rather than dropping the
   rows, so downstream aggregates are not skewed while the event is retained for
   audit. Confirm silver.telemetry shows nulls for the affected columns.
3. If outliers cluster on one device_id or model, flag that hardware for
   calibration or replacement and open a service ticket.
4. If outliers appeared after a firmware release, cross-check
   firmware_cohort_performance and consider rolling the release back.
5. Re-run the gate after remediation to confirm the rate returns to baseline.

## Escalation

- Within baseline and nulled by silver: no page.
- Sustained rate above the ceiling, or a sudden step change tied to a firmware
  release: page the data platform on-call and notify firmware engineering.
