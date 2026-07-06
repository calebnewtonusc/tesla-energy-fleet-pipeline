# Build the Tesla Energy Operations Dashboard in Tableau

This guide connects Tableau Public (free and Mac-friendly) to the BI-ready CSVs
in `dashboard/exports/` and recreates the six operations panels in about 20
minutes. Power BI Desktop is Windows-only, so on macOS use Tableau Public; the
same CSVs work in Power BI if you are on Windows.

## Prerequisites

1. Generate the CSVs first:

   ```bash
   python -m src.elt.pipeline all
   python dashboard/export_csv.py
   ```

   This writes six CSVs to `dashboard/exports/`.

2. Download and install Tableau Public (free) from the Tableau site and create a
   free Tableau Public account so you can save and publish.

## Connect the data

1. Open Tableau Public. Under Connect, choose Text file.
2. Select `dashboard/exports/fleet_availability.csv`. Tableau opens the data
   source tab with the table.
3. To bring in the other tables, click Add next to Connections and add each
   remaining CSV: failure_modes, alert_frequency, firmware_cohort_performance,
   backlog_risk, technician_prioritization. Keep them as separate data sources
   (no joins needed; each backs its own panel).
4. Confirm field types: dates (event_date, alert_date) should be Date, percentage
   and count fields should be Number. Fix any that imported as string via the
   field type dropdown.

## Build the six panels

Create one worksheet per panel, then combine them into a dashboard.

### 1. Fleet availability (line)

- Data source: fleet_availability.
- Columns: event_date (continuous). Rows: availability_pct (Average or Sum,
  use Average). Color: region. Mark type: Line.

### 2. Failure modes (bar)

- Data source: failure_modes. Filter dimension to firmware_faults.
- Columns: event_count. Rows: category. Mark type: Bar. Sort descending.

### 3. Alert frequency (line)

- Data source: alert_frequency.
- Columns: alert_date (continuous). Rows: SUM(alert_count). Color: alert_type.
  Mark type: Line.

### 4. Firmware cohort performance (bar)

- Data source: firmware_cohort_performance.
- Columns: firmware_version. Rows: fault_rate_pct. Mark type: Bar.
- Add a second sheet with the same columns and alerts_per_device on Rows to
  compare fault rate against alert rate. The known-issue versions (1.44.0 and
  2.0.1) stand out with roughly triple the fault rate.

### 5. Backlog risk (bar)

- Data source: backlog_risk.
- Columns: priority. Rows: AVG(risk_score). Mark type: Bar.
- Optional: drag sla_breached to Color to split breached versus in-SLA.

### 6. Technician prioritization (bar)

- Data source: technician_prioritization.
- Columns: site_id. Rows: priority_score. Mark type: Bar. Sort descending and
  filter to the Top 20 by priority_score so the panel stays readable.

## Assemble the dashboard

1. Click New Dashboard.
2. Drag each worksheet onto the canvas in a two-column grid.
3. Add a title: Tesla Energy Fleet Operations.
4. Add a region filter from the fleet availability sheet and apply it to the
   relevant worksheets via Use as Filter.
5. File, Save to Tableau Public to publish and get a shareable link.

## Refreshing the data

Re-run the pipeline and the export, then in Tableau use Data, Refresh on each
data source (or reconnect the CSVs). The panels update in place.
