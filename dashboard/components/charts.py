"""Plotly chart components for the dark dashboard."""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from utils.theme import BACKGROUND, CRITICAL, MUTED, PRIMARY, WARNING


def _style(figure: go.Figure, *, height: int = 320) -> go.Figure:
    figure.update_layout(
        template="plotly_dark",
        paper_bgcolor=BACKGROUND,
        plot_bgcolor=BACKGROUND,
        font=dict(color=MUTED),
        margin=dict(l=10, r=10, t=30, b=10),
        height=height,
        legend=dict(bgcolor="rgba(0,0,0,0)"),
    )
    figure.update_xaxes(gridcolor="rgba(148,163,184,0.12)")
    figure.update_yaxes(gridcolor="rgba(148,163,184,0.12)")
    return figure


def render_event_timeline(df: pd.DataFrame, *, title: str = "Events over time") -> None:
    if df.empty:
        st.info("No event timeline data yet.")
        return
    figure = go.Figure(
        go.Bar(
            x=df["bucket"],
            y=df["events"],
            marker_color=PRIMARY,
            hovertemplate="%{x}<br>%{y} events<extra></extra>",
        )
    )
    figure.update_layout(title=title, xaxis_title="UTC", yaxis_title="Events")
    st.plotly_chart(_style(figure), use_container_width=True)


def _magnitude_bucket_label(bucket: int) -> str:
    if bucket <= 0:
        return "<0.0"
    if bucket >= 17:
        return ">=8.0"
    low = (bucket - 1) * 0.5
    return f"{low:.1f}–{low + 0.5:.1f}"


def render_magnitude_distribution(df: pd.DataFrame) -> None:
    if df.empty:
        st.info("No magnitude data yet.")
        return
    data = df.copy()
    data["label"] = data["bucket"].astype(int).map(_magnitude_bucket_label)
    figure = go.Figure(
        go.Bar(
            x=data["label"],
            y=data["count"],
            marker_color=WARNING,
            hovertemplate="M %{x}<br>%{y} events<extra></extra>",
        )
    )
    figure.update_layout(
        title="Magnitude distribution",
        xaxis_title="Magnitude bucket",
        yaxis_title="Events",
    )
    st.plotly_chart(_style(figure), use_container_width=True)


def render_depth_scatter(df: pd.DataFrame) -> None:
    if df.empty:
        st.info("No depth data yet.")
        return
    figure = px.scatter(
        df,
        x="magnitude",
        y="depth_km",
        color="magnitude",
        color_continuous_scale="Turbo",
        hover_data=["place", "event_time"],
        labels={"magnitude": "Magnitude", "depth_km": "Depth (km)"},
        title="Depth vs magnitude",
    )
    figure.update_yaxes(autorange="reversed")
    st.plotly_chart(_style(figure, height=360), use_container_width=True)


def render_regional_ranking(df: pd.DataFrame) -> None:
    if df.empty:
        st.info("No regional aggregates yet. They appear after the first 5-minute window closes.")
        return
    data = df.sort_values("events", ascending=True)
    figure = go.Figure(
        go.Bar(
            x=data["events"],
            y=data["grid_cell"],
            orientation="h",
            marker_color=PRIMARY,
            hovertemplate="Cell %{y}<br>%{x} events<extra></extra>",
        )
    )
    figure.update_layout(
        title="Most active grid cells",
        xaxis_title="Events",
        yaxis_title="Grid cell (lat_lon)",
    )
    st.plotly_chart(_style(figure, height=420), use_container_width=True)


def render_anomaly_timeline(df: pd.DataFrame, threshold: float = 3.0) -> None:
    if df.empty:
        st.info(
            "No anomaly history yet. Regional baselines warm up as windows accumulate; "
            "QuakeWatch does not label a cell anomalous without a usable baseline."
        )
        return
    figure = go.Figure(
        go.Scatter(
            x=df["window_start"],
            y=df["anomaly_score"],
            mode="lines+markers",
            line=dict(color=WARNING, width=2),
            marker=dict(size=6),
            hovertemplate="%{x}<br>z-score %{y:.2f}<extra></extra>",
        )
    )
    figure.add_hline(
        y=threshold,
        line_dash="dash",
        line_color=CRITICAL,
        annotation_text=f"threshold z={threshold:.1f}",
        annotation_position="top left",
    )
    figure.update_layout(
        title="Regional anomaly timeline",
        xaxis_title="UTC",
        yaxis_title="Mean z-score",
    )
    st.plotly_chart(_style(figure), use_container_width=True)


def render_daily_events(df: pd.DataFrame) -> None:
    if df.empty:
        st.info("No daily history yet.")
        return
    figure = go.Figure(
        go.Bar(
            x=df["event_date"],
            y=df["events"],
            marker_color=PRIMARY,
            hovertemplate="%{x}<br>%{y} events<extra></extra>",
        )
    )
    figure.update_layout(title="Daily events", xaxis_title="UTC date", yaxis_title="Events")
    st.plotly_chart(_style(figure), use_container_width=True)


def render_daily_magnitude(df: pd.DataFrame) -> None:
    if df.empty:
        st.info("No daily magnitude history yet.")
        return
    figure = go.Figure()
    if "avg_magnitude" in df.columns:
        figure.add_trace(
            go.Scatter(
                x=df["event_date"],
                y=df["avg_magnitude"],
                mode="lines+markers",
                name="Average magnitude",
                line=dict(color=PRIMARY),
            )
        )
    if "max_magnitude" in df.columns:
        figure.add_trace(
            go.Scatter(
                x=df["event_date"],
                y=df["max_magnitude"],
                mode="lines+markers",
                name="Maximum magnitude",
                line=dict(color=WARNING),
            )
        )
    figure.update_layout(
        title="Daily magnitude",
        xaxis_title="UTC date",
        yaxis_title="Magnitude",
    )
    st.plotly_chart(_style(figure), use_container_width=True)
