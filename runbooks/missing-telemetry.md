# Runbook: Missing Telemetry

## What this detects

Devices in the fleet that are expected to report telemetry but produced no
events in the processing window. The check compares the count of distinct
reporting devices against the expected device population from the devices
dimension.

## How it is detected

`src/dq/checks.py::check_missing_telemetry` runs in the bronze and silver
data-quality gates. It computes the reporting percentage as reporting devices
divided by expected devices and fails when that percentage falls below the
threshold (default 90 percent). Metrics recorded: expected_devices,
reporting_devices, report_pct. Results are written to the dq_results table.

## Likely root causes

- Gateway or cellular modem outage at one or more sites, cutting device uplink.
- Ingestion job partially failed and dropped a partition of events.
- A newly commissioned device batch not yet present in the telemetry stream.
- Upstream Kafka or message-bus lag delaying delivery past the window.
- Device firmware crash loop that stops the reporting agent.

## Response and remediation

1. Open the dq_results row and read report_pct and reporting_devices to gauge
   the size of the gap.
2. Group the missing devices by site and region. A gap concentrated on a few
   sites points to a site-level connectivity problem; a fleet-wide gap points to
   an ingestion or pipeline problem.
3. If ingestion is suspect, re-run the bronze load for the affected window and
   re-check. Confirm the source object store or topic actually contains the
   events for that window.
4. If connectivity is suspect, correlate with the site_alerts communication_loss
   alerts and dispatch per the technician prioritization output.
5. Once the gap is closed, re-run the data-quality gate to confirm the check
   passes before releasing downstream silver and gold builds.

## Escalation

- Gap under 10 percent and isolated to a few sites: field operations queue.
- Gap over 10 percent or fleet-wide: page the data platform on-call, since it
  usually indicates an ingestion or pipeline fault rather than field hardware.
