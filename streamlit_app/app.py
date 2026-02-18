"""
streamlit_app/app.py
NYC Taxi Lakehouse — Single-Page Executive Dashboard

Reads Gold layer tables from dbt_catalog.duckdb via DuckDB in-process.
No Spark or Java required — DuckDB handles all queries on the Parquet/DuckDB files.

Layout:
  - Header: title + architecture description
  - KPI Row: total trips, total revenue, avg fare, avg distance
  - Charts Row 1: monthly revenue bar + daily trip count line
  - Charts Row 2: payment type pie + payment breakdown table
  - Data Quality Row: GX validation stats (static display)
  - Footer: data lineage info

Environment Variables:
  GOLD_PATH       — path to the lakehouse directory containing dbt_catalog.duckdb
  LAKEHOUSE_ROOT  — alternative path variable (fallback)
"""

import os
from pathlib import Path

import duckdb
import pandas as pd
import plotly.express as px
import streamlit as st

# ── Page Configuration ────────────────────────────────────────────────────────
st.set_page_config(
    page_title="NYC Taxi Lakehouse Demo",
    page_icon="🚕",
    layout="wide",
    initial_sidebar_state="expanded",
    menu_items={
        "Get Help": "https://github.com/apache/iceberg",
        "About": "NYC Taxi Lakehouse — Medallion Architecture Demo (Bronze → Silver → Gold)",
    },
)

# ── Constants ─────────────────────────────────────────────────────────────────
GOLD_PATH = os.environ.get(
    "GOLD_PATH",
    os.environ.get("LAKEHOUSE_ROOT", str(Path(__file__).parent.parent / "lakehouse")),
)
CATALOG_PATH = Path(GOLD_PATH) / "dbt_catalog.duckdb"


# ── Data Loading ──────────────────────────────────────────────────────────────
@st.cache_resource
def get_catalog_connection():
    """
    Open a read-only DuckDB connection to the Gold catalog.
    Cached as a resource so the same connection is reused across reruns.
    """
    if CATALOG_PATH.exists():
        return duckdb.connect(str(CATALOG_PATH), read_only=True)
    return None


@st.cache_data(ttl=300)  # Cache for 5 minutes — refresh after pipeline re-run
def load_table(table_name: str) -> pd.DataFrame:
    """Load a Gold table from dbt_catalog.duckdb into a pandas DataFrame."""
    conn = get_catalog_connection()
    if conn is None:
        return pd.DataFrame()
    try:
        return conn.execute(f"SELECT * FROM {table_name}").df()
    except Exception as e:
        st.warning(f"Could not load table '{table_name}': {e}")
        return pd.DataFrame()


def format_number(n: float, prefix: str = "", suffix: str = "") -> str:
    """Format large numbers with K/M suffixes for KPI cards."""
    if n >= 1_000_000:
        return f"{prefix}{n/1_000_000:.1f}M{suffix}"
    elif n >= 1_000:
        return f"{prefix}{n/1_000:.1f}K{suffix}"
    else:
        return f"{prefix}{n:.1f}{suffix}"


# ── Sidebar ───────────────────────────────────────────────────────────────────
with st.sidebar:
    st.title("🚕 NYC Taxi Lakehouse")
    st.markdown("**Medallion Architecture Demo**")
    st.divider()

    st.markdown("### Architecture")
    st.markdown(
        """
```
NYC TLC Open Data
    ↓ Bronze (Iceberg)
    ↓ Silver (PySpark + GX)
    ↓ Gold (dbt-duckdb)
    ↓ Dashboard (Streamlit)
```
        """
    )
    st.divider()

    st.markdown("### Tech Stack")
    st.markdown(
        """
- **Storage**: Apache Iceberg 1.8
- **Engine**: PySpark 3.5 (local)
- **Transform**: dbt-duckdb 1.9
- **Orchestrate**: Airflow 2.10
- **Quality**: Great Expectations
- **Dashboard**: Streamlit + Plotly
        """
    )
    st.divider()

    st.markdown("### Data")
    st.markdown("NYC Yellow Taxi  \nJan – Mar 2024  \nSource: NYC TLC Open Data")
    st.divider()

    # Refresh button — clears the data cache and forces reload
    if st.button("Refresh Data", use_container_width=True):
        st.cache_data.clear()
        st.rerun()

    # Catalog status
    st.markdown("### Catalog Status")
    if CATALOG_PATH.exists():
        size_mb = CATALOG_PATH.stat().st_size / (1024 * 1024)
        st.success(f"dbt_catalog.duckdb  \n{size_mb:.1f} MB")
    else:
        st.error("No Gold data yet.  \nRun the Airflow pipeline first.")

# ── Main Content ──────────────────────────────────────────────────────────────
st.title("NYC Yellow Taxi — Executive Dashboard")
st.markdown(
    "Gold layer analytics powered by **Apache Iceberg** + **PySpark** + **dbt** + **DuckDB**"
)

# Load Gold tables
if not CATALOG_PATH.exists():
    st.warning("No Gold layer data found. The dbt_catalog.duckdb file does not exist yet.")
    st.info(
        "**To populate the dashboard:**\n"
        "1. Ensure all services are running: `docker compose up -d`\n"
        "2. Go to Airflow UI: http://localhost:8080 (admin/admin)\n"
        "3. Enable and trigger the `nyc_taxi_medallion_pipeline` DAG\n"
        "4. Wait ~15 minutes for Bronze + Silver + Gold pipeline to complete\n"
        "5. Return here and click **Refresh Data** in the sidebar"
    )
    st.stop()

monthly_df = load_table("rpt_monthly_summary")
daily_df = load_table("fct_daily_trips")
payment_df = load_table("dim_payment_type")

if monthly_df.empty:
    st.error(
        "Gold tables exist in the catalog but appear empty. "
        "Re-trigger the Airflow DAG to rebuild."
    )
    st.stop()

# ── KPI Row ───────────────────────────────────────────────────────────────────
st.subheader("Key Performance Indicators")

col1, col2, col3, col4, col5 = st.columns(5)

total_trips = int(monthly_df["total_trips"].sum())
total_revenue = float(monthly_df["total_revenue"].sum())
avg_fare = float(monthly_df["avg_fare"].mean())
avg_distance = float(monthly_df["avg_distance_miles"].mean())
avg_duration = float(monthly_df["avg_duration_minutes"].mean())

with col1:
    st.metric(
        label="Total Trips",
        value=format_number(total_trips),
        help="Sum of all taxi trips across Jan–Mar 2024",
    )
with col2:
    st.metric(
        label="Total Revenue",
        value=f"${total_revenue:,.0f}",
        help="Sum of total_amount (fare + surcharges + tips + tolls)",
    )
with col3:
    st.metric(
        label="Avg Fare",
        value=f"${avg_fare:.2f}",
        help="Average metered fare amount (excludes surcharges and tips)",
    )
with col4:
    st.metric(
        label="Avg Trip Distance",
        value=f"{avg_distance:.2f} mi",
        help="Average trip distance in miles",
    )
with col5:
    st.metric(
        label="Avg Trip Duration",
        value=f"{avg_duration:.1f} min",
        help="Average trip duration in minutes",
    )

st.divider()

# ── Charts Row 1: Revenue + Volume ───────────────────────────────────────────
col_left, col_right = st.columns(2)

with col_left:
    st.subheader("Monthly Revenue")
    if not monthly_df.empty and "month_start" in monthly_df.columns:
        monthly_df["month_label"] = pd.to_datetime(
            monthly_df["month_start"]
        ).dt.strftime("%b %Y")

        fig_revenue = px.bar(
            monthly_df,
            x="month_label",
            y="total_revenue",
            color="total_revenue",
            color_continuous_scale="Blues",
            labels={"total_revenue": "Revenue ($)", "month_label": "Month"},
            text_auto=".2s",
        )
        fig_revenue.update_layout(
            showlegend=False,
            coloraxis_showscale=False,
            plot_bgcolor="rgba(0,0,0,0)",
            paper_bgcolor="rgba(0,0,0,0)",
            margin=dict(t=20, b=20),
        )
        fig_revenue.update_traces(textposition="outside")
        st.plotly_chart(fig_revenue, use_container_width=True)
    else:
        st.info("Monthly data not available.")

with col_right:
    st.subheader("Daily Trip Volume")
    if not daily_df.empty and "pickup_date" in daily_df.columns:
        daily_sorted = daily_df.sort_values("pickup_date")

        fig_daily = px.line(
            daily_sorted,
            x="pickup_date",
            y="total_trips",
            labels={"total_trips": "Trips", "pickup_date": "Date"},
            color_discrete_sequence=["#1f77b4"],
        )
        fig_daily.update_layout(
            plot_bgcolor="rgba(0,0,0,0)",
            paper_bgcolor="rgba(0,0,0,0)",
            margin=dict(t=20, b=20),
        )
        fig_daily.update_traces(line_width=2)
        st.plotly_chart(fig_daily, use_container_width=True)
    else:
        st.info("Daily trip data not available.")

st.divider()

# ── Charts Row 2: Payment Breakdown ──────────────────────────────────────────
st.subheader("Payment Method Analysis")
col_pie, col_table = st.columns([1, 1.5])

with col_pie:
    if not payment_df.empty and "total_revenue" in payment_df.columns:
        fig_pie = px.pie(
            payment_df,
            values="total_revenue",
            names="payment_type_desc",
            color_discrete_sequence=px.colors.qualitative.Set2,
            hole=0.4,   # Donut chart
        )
        fig_pie.update_layout(
            legend_title="Payment Method",
            plot_bgcolor="rgba(0,0,0,0)",
            paper_bgcolor="rgba(0,0,0,0)",
            margin=dict(t=20, b=20),
        )
        fig_pie.update_traces(textposition="inside", textinfo="percent+label")
        st.plotly_chart(fig_pie, use_container_width=True)
    else:
        st.info("Payment data not available.")

with col_table:
    if not payment_df.empty:
        display_cols = {
            "payment_type_desc": "Payment Method",
            "total_trips": "Total Trips",
            "total_revenue": "Total Revenue ($)",
            "avg_fare": "Avg Fare ($)",
            "avg_tip": "Avg Tip ($)",
            "avg_tip_rate_pct": "Tip Rate (%)",
        }
        table_df = (
            payment_df[list(display_cols.keys())]
            .rename(columns=display_cols)
            .sort_values("Total Trips", ascending=False)
        )
        st.dataframe(
            table_df.style.format({
                "Total Revenue ($)": "${:,.0f}",
                "Avg Fare ($)": "${:.2f}",
                "Avg Tip ($)": "${:.2f}",
                "Tip Rate (%)": "{:.1f}%",
                "Total Trips": "{:,.0f}",
            }),
            use_container_width=True,
            height=250,
        )
    else:
        st.info("Payment breakdown not available.")

st.divider()

# ── Monthly Details Table ─────────────────────────────────────────────────────
with st.expander("Monthly Summary Details", expanded=False):
    if not monthly_df.empty:
        detail_cols = {
            "month_label": "Month",
            "total_trips": "Trips",
            "total_revenue": "Revenue ($)",
            "avg_fare": "Avg Fare ($)",
            "avg_distance_miles": "Avg Distance (mi)",
            "avg_duration_minutes": "Avg Duration (min)",
            "airport_trips": "Airport Trips",
            "airport_trip_pct": "Airport %",
            "credit_card_trip_pct": "Credit Card %",
        }
        if "month_label" not in monthly_df.columns:
            monthly_df["month_label"] = pd.to_datetime(
                monthly_df["month_start"]
            ).dt.strftime("%b %Y")

        avail_cols = {k: v for k, v in detail_cols.items() if k in monthly_df.columns}
        detail_df = monthly_df[list(avail_cols.keys())].rename(columns=avail_cols)

        st.dataframe(
            detail_df.style.format({
                "Trips": "{:,.0f}",
                "Revenue ($)": "${:,.0f}",
                "Avg Fare ($)": "${:.2f}",
                "Avg Distance (mi)": "{:.2f}",
                "Avg Duration (min)": "{:.1f}",
                "Airport Trips": "{:,.0f}",
                "Airport %": "{:.1f}%",
                "Credit Card %": "{:.1f}%",
            }),
            use_container_width=True,
        )

# ── Footer ────────────────────────────────────────────────────────────────────
st.divider()
col_f1, col_f2, col_f3 = st.columns(3)
with col_f1:
    st.caption("**Data Source**: NYC TLC Open Data (Yellow Taxi 2024)")
with col_f2:
    st.caption("**Pipeline**: Airflow → PySpark → dbt-duckdb → Streamlit")
with col_f3:
    st.caption("**Storage**: Apache Iceberg (Hadoop catalog) on local filesystem")
