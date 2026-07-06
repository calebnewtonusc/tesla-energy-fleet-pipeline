# Runbook: Schema Drift

## What this detects

A mismatch between the incoming telemetry schema and the declared contract:
added columns, missing columns, or type changes on contracted columns.

## How it is detected

`src/dq/checks.py::check_schema_drift` compares the DataFrame schema against
`src/common/schema.py::TELEMETRY_CONTRACT`, using Spark simpleString type names.
Known pipeline metadata columns (for example the bronze ingestion timestamp) are
excluded so they do not read as upstream drift. Any added column, missing
column, or type mismatch fails the check. Metrics recorded: missing_columns,
added_columns, type_mismatches. The detail field lists the exact column names.

## Likely root causes

- A device firmware or telemetry-format change adding or renaming fields.
- An upstream producer changing a column type (for example an integer that
  becomes a string).
- A generation or ingestion code change that altered the output schema without
  updating the contract.
- A partition written by an older or newer producer version mixed into the load.

## Response and remediation

1. Read the detail field from the dq_results row to see exactly which columns
   were added, missing, or type-mismatched.
2. For an added column that is a legitimate new field, update TELEMETRY_CONTRACT
   to include it and adjust any downstream transform that should consume it, then
   re-run.
3. For a missing column, determine whether the producer dropped it (a real
   upstream regression, escalate) or whether a code change removed it (fix the
   code).
4. For a type mismatch, cast at the bronze or silver boundary to restore the
   contracted type and open a ticket with the producer to correct the source.
5. Never silently widen the contract to make the check pass. Treat drift as a
   coordination event with the upstream owner.

## Escalation

- Contract change owned by this pipeline: fix in code, no page.
- Unexpected drift from an upstream producer: page the data platform on-call and
  notify the producing team, since drift can corrupt every downstream table.
