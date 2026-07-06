# Runbook: DAG Failure

## What this detects

Any task in the tesla_energy_elt Airflow DAG that exhausts its retries and fails,
including a data-quality gate that raised DataQualityError.

## How it is detected

Each task carries retry logic: three retries with exponential backoff starting at
one minute and capped at ten minutes. When retries are exhausted, the
`on_failure_callback` in `dags/tesla_energy_elt_dag.py::alert_on_failure` fires
and emits a structured alert line:

```
DATA_PIPELINE_ALERT dag_id=... task_id=... execution_date=... status=FAILED severity=high
```

In production this callback posts to the paging channel (for example PagerDuty
or the Energy operations Slack). A monitoring sink scrapes the alert line.

## Likely root causes

- A data-quality gate failed and raised, correctly stopping the pipeline. Use the
  matching check runbook (missing telemetry, duplicates, outliers, stale reports,
  schema drift, or abnormal site downtime).
- Spark job ran out of memory on the full 100M row job. Check the driver memory
  configuration in `src/common/spark.py`.
- Source data for the window was missing when the generate or ingest task ran.
- Infrastructure fault: worker lost, disk full at the Spark local directory, or
  the Airflow metadata database unreachable.

## Response and remediation

1. Read the alert line to identify the failed task_id and execution_date.
2. Open the task logs in the Airflow UI. If the failure is a DataQualityError,
   go to the corresponding check runbook and follow it, then clear and re-run the
   task from the gate onward.
3. If the failure is a Spark OutOfMemory, lower the requested row count for the
   run or raise spark.driver.memory, then re-run.
4. If the failure is infrastructure, resolve the underlying issue (free disk,
   restart the worker, restore the metadata database) and clear the task.
5. Confirm the downstream tasks complete and the run reaches build_gold.

## Escalation

- Data-quality gate failure: follow the specific check runbook; page only if that
  runbook's escalation criteria are met.
- Repeated infrastructure failures or a stuck scheduler: page the data platform
  on-call.
