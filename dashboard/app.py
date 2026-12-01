"""QuakeWatch dashboard home page."""

from __future__ import annotations

import streamlit as st
from services.database import database_health, query_scalar
from utils.formatting import number, timestamp
from utils.theme import setup_page

setup_page("Home")
st.title("QuakeWatch")
st.subheader("Real-time global earthquake intelligence")

st.markdown(
    """
QuakeWatch turns the public USGS earthquake feed into an observable analytical
product: validated ingestion through NiFi, a Kafka event backbone, Spark
Structured Streaming into Bronze/Silver Parquet and PostgreSQL, and a
PostgreSQL-only dashboard. Airflow adds daily Gold analytics.

**Observational analytics only.** QuakeWatch reports events published by USGS
and analyzes recorded activity. It does not predict earthquakes and is not a
substitute for official emergency services or hazard assessments.
"""
)

healthy, error = database_health()
if healthy:
    st.markdown(
        "<div class='qw-note'>PostgreSQL serving layer is reachable.</div>",
        unsafe_allow_html=True,
    )
else:
    st.markdown(
        f"<div class='qw-critical'>PostgreSQL is unavailable: {error or 'unknown error'}</div>",
        unsafe_allow_html=True,
    )

events, _ = query_scalar("SELECT COUNT(*) FROM earthquake_events")
last_processed, _ = query_scalar("SELECT MAX(processed_at) FROM earthquake_events")
col1, col2 = st.columns(2)
col1.metric("Stored events", number(events) if events is not None else "N/A")
col2.metric("Last processed", timestamp(last_processed))

st.divider()
st.subheader("Pages")
links = [
    ("pages/1_Global_Overview.py", "Global Overview — live map, KPIs, charts, alerts"),
    ("pages/2_Seismic_Intelligence.py", "Seismic Intelligence — hotspots and anomalies"),
    ("pages/3_Alerts_Center.py", "Alerts Center — rule explanations and filters"),
    ("pages/4_Historical_Analytics.py", "Historical Analytics — daily Gold and history"),
    ("pages/5_Data_Quality.py", "Data Quality & Pipeline Health"),
]
for path, label in links:
    st.page_link(path, label=label)

st.divider()
st.caption(
    "Data source: USGS all_hour GeoJSON feed · All timestamps UTC · "
    "Analytical rules are not official hazard classifications."
)
