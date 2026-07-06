"""Streamlit operations dashboard for the Tesla Energy fleet pipeline.

Reads the gold analytics tables directly with pandas and pyarrow (no Spark
runtime needed) and renders the four operations views:
  Fleet availability, Failure modes, Backlog risk, Technician prioritization.

Run:
    streamlit run dashboard/app.py
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import streamlit as st

GOLD_DIR = Path(__file__).resolve().parents[1] / "data" / "gold"


@st.cache_data(show_spinner=False)
def load_gold(table: str) -> pd.DataFrame:
    """Load a gold table from Parquet into a pandas DataFrame."""
    return pd.read_parquet(GOLD_DIR / table)


def main() -> None:
    """Render the four-view Energy operations dashboard."""
    st.set_page_config(page_title="Tesla Energy Fleet Operations", layout="wide")
    st.title("Tesla Energy Fleet Operations")
    st.caption(
        "Gold analytics over simulated Powerwall, Megapack, and solar inverter "
        "telemetry. Built on an Airflow and Spark ELT pipeline."
    )

    (
        tab_avail,
        tab_fail,
        tab_alerts,
        tab_firmware,
        tab_backlog,
        tab_tech,
    ) = st.tabs(
        [
            "Fleet Availability",
            "Failure Modes",
            "Alert Frequency",
            "Firmware Cohorts",
            "Backlog Risk",
            "Technician Priority",
        ]
    )

    with tab_avail:
        st.subheader("Fleet availability by region and day")
        df = load_gold("fleet_availability")
        regions = sorted(df["region"].unique())
        picked = st.multiselect("Region", regions, default=regions)
        view = df[df["region"].isin(picked)]
        pivot = view.pivot_table(
            index="event_date", columns="region", values="availability_pct"
        )
        st.line_chart(pivot)
        st.dataframe(view, use_container_width=True, hide_index=True)

    with tab_fail:
        st.subheader("Failure modes: firmware faults and alert distribution")
        df = load_gold("failure_modes")
        for dimension in df["dimension"].unique():
            st.markdown(f"**{dimension.replace('_', ' ').title()}**")
            sub = df[df["dimension"] == dimension].set_index("category")["event_count"]
            st.bar_chart(sub)

    with tab_alerts:
        st.subheader("Alert frequency over time")
        df = load_gold("alert_frequency")
        by_day_type = df.pivot_table(
            index="alert_date", columns="alert_type", values="alert_count", aggfunc="sum"
        )
        st.line_chart(by_day_type)
        st.markdown("**Total alerts by type**")
        st.bar_chart(df.groupby("alert_type")["alert_count"].sum())
        st.dataframe(df, use_container_width=True, hide_index=True)

    with tab_firmware:
        st.subheader("Firmware cohort performance")
        df = load_gold("firmware_cohort_performance")
        st.caption(
            "Compare fault rate, availability, and alert rate across firmware "
            "versions to spot an underperforming release."
        )
        col_a, col_b = st.columns(2)
        with col_a:
            st.bar_chart(df.set_index("firmware_version")["fault_rate_pct"])
        with col_b:
            st.bar_chart(df.set_index("firmware_version")["alerts_per_device"])
        st.dataframe(df, use_container_width=True, hide_index=True)

    with tab_backlog:
        st.subheader("Service ticket backlog risk")
        df = load_gold("backlog_risk")
        breached = int(df["sla_breached"].sum())
        st.metric("Open tickets in SLA breach", f"{breached:,}", f"of {len(df):,} open")
        st.bar_chart(
            df.groupby("priority")["risk_score"].mean().rename("avg_risk_score")
        )
        st.dataframe(
            df.head(200), use_container_width=True, hide_index=True
        )

    with tab_tech:
        st.subheader("Technician dispatch prioritization")
        df = load_gold("technician_prioritization").head(50)
        st.bar_chart(df.set_index("site_id")["priority_score"].head(20))
        st.dataframe(df, use_container_width=True, hide_index=True)


if __name__ == "__main__":
    main()
