"""Alert and event tables."""

from __future__ import annotations

import pandas as pd
import streamlit as st


def render_alert_table(df: pd.DataFrame, *, height: int = 320) -> None:
    if df.empty:
        st.info("No alerts match the current filters.")
        return
    display = df.copy()
    for column in ("detected_at", "created_at"):
        if column in display.columns:
            display[column] = pd.to_datetime(display[column], errors="coerce", utc=True)
    st.dataframe(
        display,
        use_container_width=True,
        hide_index=True,
        height=height,
        column_config={
            "alert_type": st.column_config.TextColumn("Type"),
            "severity": st.column_config.TextColumn("Severity"),
            "description": st.column_config.TextColumn("Rule / description", width="large"),
            "magnitude": st.column_config.NumberColumn("Magnitude", format="%.1f"),
            "anomaly_score": st.column_config.NumberColumn("z-score", format="%.2f"),
            "detected_at": st.column_config.DatetimeColumn("Detected (UTC)", format="YYYY-MM-DD HH:mm:ss"),
            "event_id": st.column_config.TextColumn("Event ID"),
            "grid_cell": st.column_config.TextColumn("Grid cell"),
        },
    )


def render_event_table(df: pd.DataFrame, *, height: int = 320) -> None:
    if df.empty:
        st.info("No events match the current filters.")
        return
    display = df.copy()
    if "event_time" in display.columns:
        display["event_time"] = pd.to_datetime(display["event_time"], errors="coerce", utc=True)
    st.dataframe(
        display,
        use_container_width=True,
        hide_index=True,
        height=height,
        column_config={
            "event_id": st.column_config.TextColumn("Event ID"),
            "magnitude": st.column_config.NumberColumn("Magnitude", format="%.1f"),
            "place": st.column_config.TextColumn("Place", width="large"),
            "depth_km": st.column_config.NumberColumn("Depth (km)", format="%.1f"),
            "event_time": st.column_config.DatetimeColumn("Event time (UTC)", format="YYYY-MM-DD HH:mm:ss"),
            "event_type": st.column_config.TextColumn("Type"),
            "status": st.column_config.TextColumn("Status"),
        },
    )
