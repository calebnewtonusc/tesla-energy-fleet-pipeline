# Runbook: Abnormal Site Downtime

## What this detects

Sites whose devices spend an abnormally large share of the window in an OFFLINE
or DERATED state relative to the rest of the fleet. This surfaces a site behaving
unusually versus its peers, even when no single device tripped a hard threshold.

## How it is detected

`src/dq/checks.py::check_site_downtime` computes per-site downtime as the fraction
of events in an OFFLINE or DERATED inverter state, then computes the fleet mean
and standard deviation of that downtime. Sites whose downtime exceeds the mean by
a configurable number of standard deviations (default 3 sigma) are flagged as
statistical outliers. The gate fails when the flagged share exceeds the ceiling
(default 10 percent of sites). Metrics recorded: mean_downtime_pct,
downtime_threshold_pct, flagged_sites, total_sites.

## Likely root causes

- A grid event or utility outage affecting a specific site.
- A site-level inverter or transformer fault taking multiple devices derated.
- A bad firmware release concentrated at a site, degrading its inverters.
- Environmental stress (heat event) pushing a site into repeated derating.

## Response and remediation

1. Read flagged_sites and downtime_threshold_pct from dq_results to see how many
   sites are outliers and by how much.
2. For each flagged site, pull its recent site_alerts (grid_disconnect,
   inverter_fault, over_temperature) to characterize the downtime.
3. Cross-reference firmware_cohort_performance: if the flagged sites share a
   known-bad firmware version, treat it as a firmware incident and coordinate a
   rollback.
4. Rank the flagged sites through technician_prioritization and dispatch field
   response to the highest-risk sites first.
5. After remediation, confirm the site downtime returns below the threshold and
   re-run the gate.

## Escalation

- Flagged share within the ceiling and explained by existing alerts: field queue.
- Flagged share over the ceiling, or a firmware-linked cluster: page the
  operations on-call and open a fleet incident, since correlated site downtime
  can indicate a systemic firmware or grid issue.
