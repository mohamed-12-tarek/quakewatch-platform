"""Page 5 — Data Quality & Pipeline Health."""

from __future__ import annotations

import streamlit as st
from components.kpi_cards import render_kpis
from services.database import database_health, query_df, query_scalar
from utils.formatting import freshness_label, number, timestamp
from utils.theme import setup_page

setup_page("Data Quality & Pipeline Health")
st.title("Data Quality & Pipeline Health")
st.caption(
    "Only metrics that are actually persisted are shown. Unavailable metrics are "
    "explicitly marked N/A; no synthetic health values are displayed."
)

healthy, health_error = database_health()
if healthy:
    st.markdown(
        "<div class='qw-note'>PostgreSQL connection is healthy.</div>",
        unsafe_allow_html=True,
    )
else:
    st.markdown(
        f"<div class='qw-critical'>PostgreSQL is unavailable: {health_error or 'unknown error'}</div>",
        unsafe_allow_html=True,
    )

valid_count, valid_error = query_scalar("SELECT COUNT(*) FROM earthquake_events")
dlq_count, dlq_error = query_scalar("SELECT COUNT(*) FROM dlq_events")
last_ingest, ingest_error = query_scalar("SELECT MAX(ingest_time) FROM earthquake_events")
last_processed, processed_error = query_scalar("SELECT MAX(processed_at) FROM earthquake_events")

render_kpis(
    [
        {
            "label": "Valid events stored",
            "value": "N/A" if valid_error else number(valid_count),
            "hint": "earthquake_events",
        },
        {
            "label": "Invalid / DLQ records",
            "value": "N/A" if dlq_error else number(dlq_count),
            "hint": "dlq_events",
        },
        {
            "label": "Last ingestion",
            "value": "N/A" if ingest_error else timestamp(last_ingest),
            "hint": "source ingest_time",
        },
        {
            "label": "Last processed",
            "value": "N/A" if processed_error else timestamp(last_processed),
            "hint": "PostgreSQL write",
        },
    ]
)

label, css_class = freshness_label(last_processed)
st.markdown(
    f"<div class='{css_class}'>Freshness: <b>{label}</b> · "
    "The DEPI freshness requirement fails the Airflow DAG when the newest event is older than 10 minutes.</div>",
    unsafe_allow_html=True,
)

st.subheader("DLQ records by reason")
dlq_df, dlq_reason_error = query_df(
    "SELECT error_reason, COUNT(*) AS count, MAX(recorded_at) AS last_seen "
    "FROM dlq_events GROUP BY error_reason ORDER BY count DESC"
)
if dlq_reason_error:
    st.info(
        "DLQ reason breakdown is unavailable. The dlq_events table may not be "
        "initialized yet, or no invalid records have been persisted."
    )
elif dlq_df.empty:
    st.info("No invalid records have been persisted. This is a valid empty state.")
else:
    st.dataframe(
        dlq_df,
        use_container_width=True,
        hide_index=True,
        column_config={
            "error_reason": st.column_config.TextColumn("Error reason", width="large"),
            "count": st.column_config.NumberColumn("Records", format="%d"),
            "last_seen": st.column_config.DatetimeColumn(
                "Last seen (UTC)", format="YYYY-MM-DD HH:mm:ss"
            ),
        },
    )

st.subheader("Collected pipeline metrics")
metrics_df, metrics_error = query_df(
    "SELECT component, metric_name, metric_value, recorded_at, details "
    "FROM pipeline_metrics ORDER BY recorded_at DESC LIMIT 50"
)
if metrics_error:
    st.info("No collected pipeline metrics are available (N/A).")
elif metrics_df.empty:
    st.info(
        "No periodic pipeline metrics have been persisted yet. Spark input rate, "
        "Kafka lag, and throughput are intentionally shown as N/A rather than fabricated."
    )
else:
    st.dataframe(metrics_df, use_container_width=True, hide_index=True)

with st.expander("What is intentionally N/A"):
    st.markdown(
        """
- **Spark input rate / processed rows per second** — available in the Spark UI while
  the streaming job runs, but not persisted to PostgreSQL by this project.
- **Kafka consumer lag** — available from Kafka tooling, not persisted here.
- **NiFi queue counts** — visible on the NiFi canvas, not persisted here.

Showing an unavailable metric as `N/A` is deliberate: QuakeWatch does not invent
system-health values.
"""
    )
