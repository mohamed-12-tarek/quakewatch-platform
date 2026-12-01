"""Interactive world map of recent earthquakes."""

from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from utils.theme import BACKGROUND, MUTED, SURFACE


def render_earthquake_map(df: pd.DataFrame, *, height: int = 520) -> None:
    if df.empty:
        st.info("No events match the current filters yet.")
        return

    data = df.copy()
    data["magnitude"] = pd.to_numeric(data["magnitude"], errors="coerce").fillna(0.0)
    data["marker_size"] = 5 + data["magnitude"].clip(lower=0, upper=8) * 2.4
    data["label"] = data.apply(
        lambda row: (
            f"<b>M{row['magnitude']:.1f}</b> · {row.get('place') or 'Unknown location'}<br>"
            f"{row.get('event_time')}<br>depth: {row.get('depth_km')} km"
        ),
        axis=1,
    )

    figure = go.Figure(
        go.Scattergeo(
            lon=data["longitude"],
            lat=data["latitude"],
            text=data["label"],
            mode="markers",
            marker=dict(
                size=data["marker_size"],
                color=data["magnitude"],
                colorscale="Turbo",
                cmin=0,
                cmax=8,
                line=dict(width=0.5, color="rgba(229,231,235,0.55)"),
                colorbar=dict(title="Magnitude", thickness=12, len=0.6),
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
        showlakes=False,
        bgcolor=BACKGROUND,
    )
    figure.update_layout(
        template="plotly_dark",
        paper_bgcolor=BACKGROUND,
        plot_bgcolor=BACKGROUND,
        margin=dict(l=0, r=0, t=10, b=0),
        height=height,
        font=dict(color=MUTED),
    )
    st.plotly_chart(figure, use_container_width=True)
