"""Render static PNG snapshots of the four dashboard views.

Reads the gold Parquet tables with pandas and writes matplotlib charts to the
reports directory so the README can display the dashboards without a running
Streamlit server.

Run:
    python dashboard/snapshots.py
"""

from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
GOLD_DIR = ROOT / "data" / "gold"
REPORTS_DIR = ROOT / "reports"

DARK_BG = "#0a0a0a"
PANEL = "#18181b"
ACCENT = "#6366f1"
TEXT = "#e4e4e7"


def _style_axes(ax: plt.Axes, title: str) -> None:
    """Apply a consistent dark theme to a matplotlib axes."""
    ax.set_title(title, color=TEXT, fontsize=14, fontweight="bold", pad=12)
    ax.set_facecolor(PANEL)
    ax.tick_params(colors=TEXT, labelsize=9)
    for spine in ax.spines.values():
        spine.set_color("#3f3f46")
    ax.xaxis.label.set_color(TEXT)
    ax.yaxis.label.set_color(TEXT)


def _save(fig: plt.Figure, name: str) -> None:
    """Persist a figure to the reports directory as a PNG."""
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    fig.patch.set_facecolor(DARK_BG)
    fig.tight_layout()
    fig.savefig(REPORTS_DIR / name, dpi=130, facecolor=DARK_BG)
    plt.close(fig)


def render_fleet_availability() -> None:
    """Line chart of availability percentage by region over time."""
    df = pd.read_parquet(GOLD_DIR / "fleet_availability")
    pivot = df.pivot_table(
        index="event_date", columns="region", values="availability_pct"
    )
    fig, ax = plt.subplots(figsize=(10, 5))
    for column in pivot.columns:
        ax.plot(pivot.index, pivot[column], label=column, linewidth=1.6)
    _style_axes(ax, "Fleet Availability by Region (percent of online events)")
    ax.set_ylabel("Availability %")
    ax.legend(facecolor=PANEL, labelcolor=TEXT, edgecolor="#3f3f46", fontsize=8)
    _save(fig, "fleet_availability.png")


def render_failure_modes() -> None:
    """Bar chart of firmware fault counts."""
    df = pd.read_parquet(GOLD_DIR / "failure_modes")
    faults = df[df["dimension"] == "firmware_faults"].sort_values(
        "event_count", ascending=True
    )
    fig, ax = plt.subplots(figsize=(10, 5))
    ax.barh(faults["category"], faults["event_count"], color=ACCENT)
    _style_axes(ax, "Failure Modes: Fault Events by Firmware Version")
    ax.set_xlabel("Fault events")
    _save(fig, "failure_modes.png")


def render_alert_frequency() -> None:
    """Line chart of alert counts over time by alert type."""
    df = pd.read_parquet(GOLD_DIR / "alert_frequency")
    pivot = df.pivot_table(
        index="alert_date", columns="alert_type", values="alert_count", aggfunc="sum"
    )
    fig, ax = plt.subplots(figsize=(10, 5))
    for column in pivot.columns:
        ax.plot(pivot.index, pivot[column], label=column, linewidth=1.4)
    _style_axes(ax, "Alert Frequency Over Time by Type")
    ax.set_ylabel("Alerts per day")
    ax.legend(facecolor=PANEL, labelcolor=TEXT, edgecolor="#3f3f46", fontsize=7, ncol=2)
    _save(fig, "alert_frequency.png")


def render_firmware_cohort_performance() -> None:
    """Grouped bars comparing fault rate and alert rate across firmware cohorts."""
    df = pd.read_parquet(GOLD_DIR / "firmware_cohort_performance").sort_values(
        "firmware_version"
    )
    fig, ax = plt.subplots(figsize=(10, 5))
    x = range(len(df))
    width = 0.4
    ax.bar([i - width / 2 for i in x], df["fault_rate_pct"], width,
           label="Fault rate %", color=ACCENT)
    ax.bar([i + width / 2 for i in x], df["alerts_per_device"], width,
           label="Alerts per device", color="#f59e0b")
    ax.set_xticks(list(x))
    ax.set_xticklabels(df["firmware_version"])
    _style_axes(ax, "Firmware Cohort Performance: Fault Rate vs Alert Rate")
    ax.legend(facecolor=PANEL, labelcolor=TEXT, edgecolor="#3f3f46", fontsize=8)
    _save(fig, "firmware_cohort_performance.png")


def render_backlog_risk() -> None:
    """Bar chart of average backlog risk score by ticket priority."""
    df = pd.read_parquet(GOLD_DIR / "backlog_risk")
    grouped = df.groupby("priority")["risk_score"].mean().sort_index()
    fig, ax = plt.subplots(figsize=(10, 5))
    ax.bar(grouped.index, grouped.values, color=ACCENT, width=0.5)
    _style_axes(ax, "Backlog Risk: Average Risk Score by Priority")
    ax.set_ylabel("Average risk score")
    _save(fig, "backlog_risk.png")


def render_technician_prioritization() -> None:
    """Bar chart of the top sites by technician priority score."""
    df = pd.read_parquet(GOLD_DIR / "technician_prioritization").head(15)
    fig, ax = plt.subplots(figsize=(10, 5))
    ax.bar(df["site_id"], df["priority_score"], color=ACCENT)
    _style_axes(ax, "Technician Prioritization: Top 15 Sites by Risk")
    ax.set_ylabel("Priority score")
    plt.setp(ax.get_xticklabels(), rotation=60, ha="right", fontsize=7)
    _save(fig, "technician_prioritization.png")


def main() -> None:
    """Render all four dashboard snapshots."""
    render_fleet_availability()
    render_failure_modes()
    render_alert_frequency()
    render_firmware_cohort_performance()
    render_backlog_risk()
    render_technician_prioritization()
    print(f"Snapshots written to {REPORTS_DIR}")


if __name__ == "__main__":
    main()
