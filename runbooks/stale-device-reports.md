# Runbook: Stale Device Reports

## What this detects

Devices whose most recent telemetry is older than a staleness threshold, meaning
the device was reporting earlier in the window but has since gone quiet.

## How it is detected

`src/dq/checks.py::check_stale_reports` takes the maximum event timestamp in the
dataset as the reference point, computes the latest event timestamp per device,
and flags devices whose last report is older than the threshold (default 6
hours). It fails when the stale share exceeds the ceiling (default 25 percent).
Metrics recorded: stale_devices, total_devices, stale_pct.

## Likely root causes

- Intermittent connectivity: the device reported early then lost its uplink.
- Device entered a fault or offline state and stopped its reporting agent.
- Power event at the site that took the gateway down mid-window.
- Firmware update in progress that paused telemetry.

## Response and remediation

1. Read stale_pct and stale_devices from dq_results. A handful of stale devices
   is normal operational noise; a large share signals a systemic issue.
2. Join the stale device list to site_alerts. Devices with an open
   communication_loss or grid_disconnect alert explain themselves; those without
   an alert warrant a closer look.
3. For firmware-related staleness, check firmware_cohort_performance and the
   firmware_versions known_issues flag: a bad release can silence a cohort.
4. Dispatch field response for devices stale beyond one full expected reporting
   interval with no self-explaining alert, using technician prioritization.
5. After recovery, confirm the devices resume reporting and re-run the gate.

## Escalation

- Stale share under the ceiling: monitor, no page.
- Stale share over the ceiling, or a full site gone stale: page the operations
  on-call and open a site incident.
