"""Page 1 — Global Overview (Live)."""

from __future__ import annotations

import streamlit as st
from components.alert_table import render_alert_table, render_event_table
from components.charts import render_event_timeline, render_magnitude_distribution
from components.earthquake_map import render_earthquake_map
from components.kpi_cards import render_kpis
from services.database import REFRESH_SECONDS, query_df, query_scalar
from utils.filters import bucket_unit, render_filters
from utils.formatting import freshness_label, magnitude, number, timestamp
from utils.theme import setup_page

setup_page("Global Overview")
st.title("Global Overview")
st.caption(
    "Live USGS events served from PostgreSQL. Auto-refresh every "
    f"{REFRESH_SECONDS}s. All timestamps are UTC."
)

filters = render_filters(default_range="Last 24 hours")
hours = filters["hours"]
min_magnitude = filters["min_magnitude"]
unit = bucket_unit(hours)


@st.fragment(run_every=REFRESH_SECONDS)
def live_overview() -> None:
    count_1h, error = query_scalar(
        "SELECT COUNT(*) FROM earthquake_events "
        "WHERE event_time >= NOW() - INTERVAL '1 hour' AND magnitude >= %s",
        (min_magnitude,),
    )
    strongest, error_strongest = query_scalar(
        "SELECT MAX(magnitude) FROM earthquake_events "
        "WHERE event_time >= NOW() - (%s::int * INTERVAL '1 hour') AND magnitude >= %s",
        (hours, min_magnitude),
    )
    hotspots, error_hotspots = query_scalar(
        "SELECT COUNT(*) FROM regional_statistics "
        "WHERE is_hotspot AND window_start >= NOW() - (%s::int * INTERVAL '1 hour')",
        (hours,),
    )
    alerts_count, error_alerts = query_scalar(
        "SELECT COUNT(*) FROM earthquake_alerts "
        "WHERE detected_at >= NOW() - (%s::int * INTERVAL '1 hour') "
        "AND (magnitude IS NULL OR magnitude >= %s)",
        (hours, min_magnitude),
    )
    last_processed, error_last = query_scalar(
        "SELECT MAX(processed_at) FROM earthquake_events"
    )

    errors = [e for e in (error, error_strongest, error_hotspots, error_alerts, error_last) if e]
    if errors:
        st.error(f"PostgreSQL query failed: {errors[0]}")
        return

    render_kpis(
        [
            {"label": "Events · last hour", "value": number(count_1h), "hint": "UTC rolling hour"},
            {
                "label": "Strongest magnitude",
                "value": magnitude(strongest) if strongest is not None else "N/A",
                "hint": filters["label"],
            },
            {"label": "Active hotspots", "value": number(hotspots), "hint": filters["label"]},
            {"label": "Alerts", "value": number(alerts_count), "hint": filters["label"]},
        ]
    )

    label, css_class = freshness_label(last_processed)
    st.markdown(
        f"<div class='{css_class}'>Last successful write: <b>{timestamp(last_processed)}</b> · {label}</div>",
        unsafe_allow_html=True,
    )

    map_df, map_error = query_df(
        "SELECT event_id, magnitude, place, latitude, longitude, depth_km, event_time "
        "FROM earthquake_events "
        "WHERE event_time >= NOW() - (%s::int * INTERVAL '1 hour') AND magnitude >= %s "
        "ORDER BY event_time DESC LIMIT 500",
        (hours, min_magnitude),
    )
    if map_error:
        st.error(f"Map query failed: {map_error}")
    else:
        st.subheader("Recent events")
        render_earthquake_map(map_df)

    left, right = st.columns(2)
    timeline_df, timeline_error = query_df(
        "SELECT date_trunc(%s, event_time) AS bucket, COUNT(*) AS events "
        "FROM earthquake_events "
        "WHERE event_time >= NOW() - (%s::int * INTERVAL '1 hour') AND magnitude >= %s "
        "GROUP BY 1 ORDER BY 1",
        (unit, hours, min_magnitude),
    )
    magnitude_df, magnitude_error = query_df(
        "SELECT width_bucket(magnitude, 0.0, 8.0, 16) AS bucket, COUNT(*) AS count "
        "FROM earthquake_events "
        "WHERE event_time >= NOW() - (%s::int * INTERVAL '1 hour') AND magnitude >= %s "
        "GROUP BY 1 ORDER BY 1",
        (hours, min_magnitude),
    )
    with left:
        if timeline_error:
            st.error(f"Timeline query failed: {timeline_error}")
        else:
            render_event_timeline(timeline_df)
    with right:
        if magnitude_error:
            st.error(f"Magnitude query failed: {magnitude_error}")
        else:
            render_magnitude_distribution(magnitude_df)

    st.subheader("Latest alerts")
    alerts_df, alerts_error = query_df(
        "SELECT alert_type, severity, description, magnitude, anomaly_score, detected_at, "
        "event_id, grid_cell "
        "FROM earthquake_alerts "
        "WHERE detected_at >= NOW() - (%s::int * INTERVAL '1 hour') "
        "AND (magnitude IS NULL OR magnitude >= %s) "
        "ORDER BY detected_at DESC LIMIT 20",
        (hours, min_magnitude),
    )
    if alerts_error:
        st.error(f"Alerts query failed: {alerts_error}")
    else:
        render_alert_table(alerts_df)

    st.subheader("Latest events")
    events_df, events_error = query_df(
        "SELECT event_id, magnitude, place, depth_km, event_time, event_type, status "
        "FROM earthquake_events "
        "WHERE event_time >= NOW() - (%s::int * INTERVAL '1 hour') AND magnitude >= %s "
        "ORDER BY event_time DESC LIMIT 25",
        (hours, min_magnitude),
    )
    if events_error:
        st.error(f"Events query failed: {events_error}")
    else:
        render_event_table(events_df)


live_overview()
