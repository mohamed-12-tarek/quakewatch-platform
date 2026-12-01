"""Sidebar filters shared by dashboard pages."""

from __future__ import annotations

import streamlit as st

TIME_RANGES = {
    "Last 1 hour": 1,
    "Last 6 hours": 6,
    "Last 24 hours": 24,
    "Last 7 days": 168,
    "Last 30 days": 720,
}


def render_filters(*, default_range: str = "Last 24 hours") -> dict:
    with st.sidebar:
        st.divider()
        st.subheader("Filters")
        label = st.selectbox(
            "Time range",
            list(TIME_RANGES),
            index=list(TIME_RANGES).index(default_range),
            key="filter_time_range",
        )
        min_magnitude = st.slider(
            "Minimum magnitude",
            min_value=0.0,
            max_value=8.0,
            value=0.0,
            step=0.1,
            key="filter_min_magnitude",
        )
        st.caption("All times are UTC. Filters apply to the current page.")
    return {
        "label": label,
        "hours": TIME_RANGES[label],
        "min_magnitude": min_magnitude,
    }


def bucket_unit(hours: int) -> str:
    if hours <= 6:
        return "minute"
    if hours <= 168:
        return "hour"
    return "day"
