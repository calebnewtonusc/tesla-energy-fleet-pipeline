# Runbook: Duplicate Events

## What this detects

Telemetry events that repeat on the natural key of device_id plus event_ts.
At-least-once ingestion and device retransmits produce a small, expected volume
of duplicates in the raw layer. The check quantifies them so an abnormal spike
is visible.

## How it is detected

`src/dq/checks.py::check_duplicate_events` groups telemetry by device_id and
event_ts, counts groups with more than one row, and reports the number of extra
(duplicate) rows. The bronze gate tolerates the normal duplicate rate and reports
it; the silver gate runs the same check after deduplication and enforces zero.
Metric recorded: duplicate_rows.

## Likely root causes

- Normal at-least-once delivery: device or gateway retransmits an event that was
  already delivered. This is expected at a low rate.
- Ingestion job re-ran a window without idempotent writes, doubling a partition.
- A device clock reset causing repeated event_ts values for distinct readings.
- Backfill overlapping a live load for the same window.

## Response and remediation

1. Read duplicate_rows from the dq_results bronze row. Compare against the
   historical baseline (the generator produces roughly 0.16 percent duplicates
   at 100M rows).
2. If the count is within the normal band, no action is required: the silver
   deduplication step removes them via a row_number window keyed on device_id
   and event_ts, and the silver gate confirms zero remaining.
3. If the count is far above baseline, inspect recent ingestion runs for a
   non-idempotent re-run or an overlapping backfill. Identify the duplicated
   window and confirm the bronze write used overwrite semantics per partition.
4. Re-run the affected bronze partition, then re-run silver and the gates.

## Escalation

- Within baseline: no escalation, silver handles it.
- Sustained spike across multiple runs: page the data platform on-call to review
  ingestion idempotency, since duplicated partitions inflate every downstream
  aggregate.
