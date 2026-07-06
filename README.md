# Tesla Energy Fleet ELT Pipeline

An Airflow and Spark ELT pipeline that processes 100M+ simulated Tesla Energy
fleet telemetry events (Powerwall, Megapack, and solar inverters across thousands
of sites), applies data-quality checks at every stage, and serves operations
dashboards for fleet availability, failure modes, backlog risk, and technician
prioritization.

This project was built to run at real scale. The telemetry fact table is
generated and processed end to end at 100,000,000 rows, verified by a persisted
row count, not asserted on paper.

## Verified scale

- Telemetry events generated and processed: 100,000,000 (verified by read-back count)
- Silver telemetry after deduplication: 99,839,134 rows (160,866 duplicate events removed)
- Raw telemetry footprint on disk: about 2.5 GB partitioned Snappy Parquet
- Generation and write time (100M rows): about 106 seconds
- Full ELT run (bronze load, both data-quality gates, silver, all gold tables)
  over 100M rows: about 942 seconds (roughly 15.7 minutes) of wall-clock time,
  measured with /usr/bin/time

All numbers above were measured on a 14-core, 24 GB machine with Spark in
local mode and a 6 GB driver. The generator uses `spark.range` plus native SQL
expressions, so no rows are ever built in Python driver memory and the job
scales linearly with the requested row count. Every data-quality gate passed on
the verified run.

## Architecture

```mermaid
flowchart LR
  subgraph Sources
    T[Telemetry events]
    D[Sites, devices, firmware]
    A[Site alerts]
    S[Service tickets]
  end

  subgraph Airflow[Airflow orchestration]
    G[generate / ingest]
    B[load bronze]
    DQ1{{DQ gate: schema, duplicates, outliers, missing, stale, site downtime}}
    SV[silver: dedupe, clean, latest-state]
    DQ2{{DQ gate: duplicates, missing}}
    GD[gold analytics]
  end

  subgraph Lake[Data lake]
    BR[(bronze parquet)]
    SL[(silver parquet)]
    GL[(gold parquet)]
    DR[(dq_results)]
  end

  T --> G
  D --> G
  A --> G
  S --> G
  G --> B --> BR --> DQ1 --> SV --> SL --> DQ2 --> GD --> GL
  DQ1 -.-> DR
  DQ2 -.-> DR
  GL --> DASH[Streamlit dashboards + PNG snapshots]
```

The design is ELT, not ETL. Raw data lands in a bronze layer unchanged (plus an
ingestion timestamp), transforms run in-warehouse to produce a cleaned and
deduplicated silver layer, and gold analytics tables are derived from silver.
Data-quality gates sit between the layers and can fail a stage loudly.

## Tech stack

- Apache Spark 3.5.4 (PySpark) for generation and all ELT transforms
- Apache Airflow 2.10.3 for orchestration, with TaskGroups, retries with
  exponential backoff, and an on-failure alert callback
- Parquet as the storage format, partitioned by event_date and region
- Streamlit for the interactive operations dashboard
- Matplotlib for static PNG dashboard snapshots
- pytest for unit tests on the transforms and data-quality functions
- Docker Compose for a local Airflow stack

## Data model

Fact table (the 100M+ rows):

- telemetry: event_id, device_id, site_id, region, event_ts, event_date,
  battery_state_of_charge, inverter_status (OK, FAULT, OFFLINE, DERATED),
  solar_generation_kw, grid_import_kw, firmware_version, temperature_c

Dimensions and operational tables:

- sites: site_id, region, capacity_kwh, install_date
- devices: device_id, site_id, device_type, model
- firmware_versions: version, release_date, known_issues
- site_alerts: alert_id, device_id, alert_type, severity, raised_ts, resolved_ts
- service_tickets: ticket_id, site_id, opened_ts, closed_ts, priority, category,
  sla_hours

## Data-quality checks

Each check writes a pass or fail result plus metrics to the `dq_results` table
and can fail its Airflow task to gate the pipeline.

- Missing telemetry: reporting device count versus the expected device population
- Duplicate events: repeated device_id and event_ts natural key
- Stale device reports: devices with no telemetry within the last N intervals
- Sensor outliers: state-of-charge outside 0 to 100, negative solar generation,
  temperature outside the operating range
- Schema drift: incoming columns and types compared against a declared contract,
  ignoring known pipeline metadata columns
- Abnormal site downtime: sites whose offline or derated share exceeds the fleet
  mean by a configurable number of standard deviations, flagged as statistical
  outliers
- Failed-DAG alerting: an Airflow on-failure callback that represents the
  operations paging hook, backed by retry logic (three retries with exponential
  backoff) on every task

Each failure class has an operational runbook in `runbooks/` covering what the
check detects, how it is detected, likely root causes, step-by-step remediation,
and escalation: `missing-telemetry.md`, `duplicate-events.md`,
`stale-device-reports.md`, `sensor-outliers.md`, `schema-drift.md`,
`abnormal-site-downtime.md`, and `dag-failure.md`.

## Gold analytics and dashboards

Six gold tables back the operations dashboard:

- fleet_availability: percent of devices reporting online per day and region
- failure_modes: fault and alert distribution correlated with firmware version
- alert_frequency: alert volume over time by type, severity, device, and site
- firmware_cohort_performance: fault rate, availability, and alert rate compared
  across firmware version cohorts to surface an underperforming release. In the
  verified run, the two known-issue firmware versions show roughly a 9 percent
  fault rate against about 3 percent for healthy versions, which is exactly the
  kind of signal this panel exists to catch
- backlog_risk: open service tickets aged against SLA with a risk score
- technician_prioritization: sites ranked by open critical alerts, SLA-breached
  tickets, and telemetry fault density

### Dashboard snapshots

![Fleet availability](reports/fleet_availability.png)
![Failure modes](reports/failure_modes.png)
![Alert frequency](reports/alert_frequency.png)
![Firmware cohort performance](reports/firmware_cohort_performance.png)
![Backlog risk](reports/backlog_risk.png)
![Technician prioritization](reports/technician_prioritization.png)

## Running the pipeline

Use the shared virtual environment with PySpark 3.5.4, pandas, pyarrow,
matplotlib, and streamlit installed (see `requirements.txt`). Java 21 is
required for Spark.

1. Generate data and verify the row count:

   ```bash
   python scripts/generate_telemetry.py --rows 100000000
   # or a quick development sample:
   python scripts/generate_telemetry.py --rows 100000
   ```

2. Run the full ELT (bronze, data-quality gate, silver, data-quality gate, gold):

   ```bash
   python -m src.elt.pipeline all
   ```

   Individual stages are also runnable: `bronze`, `bronze_dq`, `silver`,
   `gold_dq`, `gold`.

3. Render static PNG dashboard snapshots:

   ```bash
   python dashboard/snapshots.py
   ```

4. Launch the interactive dashboard:

   ```bash
   streamlit run dashboard/app.py
   ```

5. Export BI-ready CSVs and build a Tableau dashboard:

   ```bash
   python dashboard/export_csv.py
   ```

   This writes one CSV per gold table to `dashboard/exports/`. Follow
   `dashboard/BUILD-TABLEAU-DASHBOARD.md` to connect Tableau Public (free,
   Mac-friendly) to these CSVs and recreate all six panels in about 20 minutes.
   Power BI Desktop is Windows-only; the same CSVs work there on Windows.

6. Run the tests:

   ```bash
   pytest -q
   ```

## Airflow

`dags/tesla_energy_elt_dag.py` orchestrates the pipeline: generate, load bronze,
bronze data-quality gate, build silver, silver data-quality gate, build gold.
Data-quality gates are wrapped in TaskGroups. Tasks retry three times with
exponential backoff, and an on-failure callback emits a structured alert line
representing the operations paging hook.

The DAG parses cleanly against Apache Airflow 2.10.3 (validated with a DagBag
load reporting zero import errors and six tasks). It defaults to a small sample
for orchestration smoke runs via the `TESLA_ENERGY_ROWS` environment variable
and scales to the full 100M-row Spark job by raising that value; the 100M run is
verified standalone.

Local Airflow stack:

```bash
docker compose up airflow-init
docker compose up
# Airflow UI at http://localhost:8080 (admin / admin)
```

## Project layout

```
scripts/generate_telemetry.py   Spark data generator (fact table + dimensions)
src/common/                     Spark session, paths, and schema contracts
src/elt/                        bronze, silver, gold transforms and the runner
src/dq/                         data-quality checks and the dq_results writer
dags/                           Airflow DAG
dashboard/                      Streamlit app, PNG snapshots, CSV export, Tableau guide
dashboard/exports/              BI-ready CSVs for Tableau or Power BI
runbooks/                       operational runbook per failure class
tests/                          pytest suite over transforms and DQ functions
docker-compose.yaml             local Airflow stack
```

All glory to God! ✝️❤️
