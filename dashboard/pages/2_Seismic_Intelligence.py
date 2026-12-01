"""Page 2 — Seismic Intelligence."""

from __future__ import annotations

import os

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from components.charts import (
    render_anomaly_timeline,
    render_depth_scatter,
    render_magnitude_distribution,
    render_regional_ranking,
)
from services.database import query_df
from utils.filters import render_filters
from utils.theme import BACKGROUND, MUTED, SURFACE, setup_page

setup_page("Seismic Intelligence")
st.title("Seismic Intelligence")
st.caption(
    "Geographic hotspot analytics and regional activity anomalies computed from "
    "QuakeWatch's own stored data."
)

filters = render_filters(default_range="Last 24 hours")
hours = filters["hours"]
min_magnitude = filters["min_magnitude"]
hotspot_min_events = int(os.getenv("HOTSPOT_MIN_EVENTS", "8"))
anomaly_threshold = float(os.getenv("ANOMALY_Z_THRESHOLD", "3.0"))


def _grid_to_coordinates(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df
    parts = df["grid_cell"].astype(str).str.split("_", expand=True)
    data = df.copy()
    data["latitude"] = pd.to_numeric(parts[0], errors="coerce")
    data["longitude"] = pd.to_numeric(parts[1], errors="coerce")
    return data.dropna(subset=["latitude", "longitude"])


magnitude_df, magnitude_error = query_df(
    "SELECT width_bucket(magnitude, 0.0, 8.0, 16) AS bucket, COUNT(*) AS count "
    "FROM earthquake_events "
    "WHERE event_time >= NOW() - (%s::int * INTERVAL '1 hour') AND magnitude >= %s "
    "GROUP BY 1 ORDER BY 1",
    (hours, min_magnitude),
)
depth_df, depth_error = query_df(
    "SELECT magnitude, depth_km, place, event_time "
    "FROM earthquake_events "
    "WHERE event_time >= NOW() - (%s::int * INTERVAL '1 hour') "
    "AND magnitude >= %s AND depth_km IS NOT NULL "
    "ORDER BY event_time DESC LIMIT 2000",
    (hours, min_magnitude),
)

left, right = st.columns(2)
with left:
    if magnitude_error:
        st.error(f"Magnitude query failed: {magnitude_error}")
    else:
        render_magnitude_distribution(magnitude_df)
with right:
    if depth_error:
        st.error(f"Depth query failed: {depth_error}")
    else:
        render_depth_scatter(depth_df)

ranking_df, ranking_error = query_df(
    "SELECT grid_cell, SUM(event_count) AS events, "
    "AVG(avg_magnitude) AS avg_magnitude, MAX(max_magnitude) AS max_magnitude "
    "FROM earthquake_aggregates "
    "WHERE window_start >= NOW() - (%s::int * INTERVAL '1 hour') "
    "GROUP BY grid_cell ORDER BY events DESC LIMIT 15",
    (hours,),
)

st.subheader("Regional activity ranking")
if ranking_error:
    st.error(f"Regional ranking query failed: {ranking_error}")
else:
    render_regional_ranking(ranking_df)

st.subheader("Hotspot map")
hotspot_df, hotspot_error = query_df(
    "SELECT grid_cell, SUM(event_count) AS events, "
    "AVG(avg_magnitude) AS avg_magnitude, MAX(max_magnitude) AS max_magnitude "
    "FROM earthquake_aggregates "
    "WHERE window_start >= NOW() - (%s::int * INTERVAL '1 hour') "
    "GROUP BY grid_cell HAVING SUM(event_count) >= %s "
    "ORDER BY events DESC LIMIT 200",
    (hours, hotspot_min_events),
)
if hotspot_error:
    st.error(f"Hotspot query failed: {hotspot_error}")
else:
    hotspot_map = _grid_to_coordinates(hotspot_df)
    if hotspot_map.empty:
        st.info(
            "No grid cell has reached the configured hotspot threshold yet. "
            f"Current threshold: {hotspot_min_events} events in the selected range."
        )
    else:
        figure = go.Figure(
            go.Scattergeo(
                lon=hotspot_map["longitude"],
                lat=hotspot_map["latitude"],
                text=hotspot_map.apply(
                    lambda row: (
                        f"Cell {row['grid_cell']}<br>{int(row['events'])} events<br>"
                        f"max M{row['max_magnitude']:.1f}"
                    ),
                    axis=1,
                ),
                mode="markers",
                marker=dict(
                    size=8 + hotspot_map["events"].clip(upper=100) * 1.2,
                    color=hotspot_map["avg_magnitude"],
                    colorscale="Turbo",
                    cmin=0,
                    cmax=8,
                    colorbar=dict(title="Avg M", thickness=12, len=0.6),
                    line=dict(width=0.5, color="rgba(229,231,235,0.6)"),
                    opacity=0.85,
                ),
                hovertemplate="%{text}<extra></extra>",
            )
        )
        figure.update_geos(
            projection_type="natural earth",
            showcountries=True,
            countrycolor="rgba(148,163,184,0.25)",
            showland=True,
            landcolor=SURFACE,
            showocean=True,
            oceancolor=BACKGROUND,
            bgcolor=BACKGROUND,
        )
        figure.update_layout(
            template="plotly_dark",
            paper_bgcolor=BACKGROUND,
            plot_bgcolor=BACKGROUND,
            margin=dict(l=0, r=0, t=10, b=0),
            height=480,
            font=dict(color=MUTED),
        )
        st.plotly_chart(figure, use_container_width=True)

st.subheader("Anomaly timeline")
anomaly_df, anomaly_error = query_df(
    "SELECT window_start, AVG(anomaly_score) AS anomaly_score "
    "FROM regional_statistics "
    "WHERE window_start >= NOW() - (%s::int * INTERVAL '1 hour') "
    "AND anomaly_score IS NOT NULL "
    "GROUP BY 1 ORDER BY 1",
    (hours,),
)
if anomaly_error:
    st.error(f"Anomaly query failed: {anomaly_error}")
else:
    render_anomaly_timeline(anomaly_df, threshold=anomaly_threshold)

with st.expander("How the grid and anomaly score work"):
    st.markdown(
        f"""
- **Grid:** `round(latitude, 1)_round(longitude, 1)`. A 1° cell is roughly
  111 km tall and about 96 km wide at 30° latitude. It is a simple spatial
  grouping, not equal-area geometry or a geological fault-zone model.
- **Hotspot:** a cell whose observed event count in the selected range reaches
  the configured threshold (`{hotspot_min_events}` events). This is an
  analytical rule, not an official hazard classification.
- **Anomaly:** `z = (current_count - baseline_mean) / baseline_stddev` for
  comparable windows. A z-score is only reported when the baseline has enough
  samples and non-zero variance. Otherwise the dashboard shows
  "baseline warming up".
- **Not a prediction:** an activity spike is not evidence that an earthquake
  will occur. QuakeWatch is an observational analytics platform.
"""
    )
