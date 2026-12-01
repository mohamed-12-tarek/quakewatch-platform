"""Shared dark theme and page setup."""

from __future__ import annotations

import streamlit as st

BACKGROUND = "#0B1120"
SURFACE = "#111C30"
PRIMARY = "#22D3EE"
WARNING = "#F59E0B"
CRITICAL = "#EF4444"
TEXT = "#E5E7EB"
MUTED = "#94A3B8"

CSS = f"""
<style>
    .stApp {{
        background: {BACKGROUND};
        color: {TEXT};
    }}
    section[data-testid="stSidebar"] {{
        background: {SURFACE};
        border-right: 1px solid rgba(148, 163, 184, 0.15);
    }}
    h1, h2, h3, h4 {{
        color: {TEXT};
        letter-spacing: -0.01em;
    }}
    .qw-kpi {{
        background: {SURFACE};
        border: 1px solid rgba(148, 163, 184, 0.18);
        border-radius: 14px;
        padding: 18px 20px;
        min-height: 108px;
    }}
    .qw-kpi-label {{
        color: {MUTED};
        font-size: 0.78rem;
        text-transform: uppercase;
        letter-spacing: 0.08em;
        margin-bottom: 8px;
    }}
    .qw-kpi-value {{
        color: {PRIMARY};
        font-size: 1.9rem;
        font-weight: 700;
        line-height: 1.1;
    }}
    .qw-kpi-hint {{
        color: {MUTED};
        font-size: 0.78rem;
        margin-top: 6px;
    }}
    .qw-note {{
        background: rgba(34, 211, 238, 0.06);
        border-left: 3px solid {PRIMARY};
        padding: 10px 14px;
        border-radius: 6px;
        color: {MUTED};
        font-size: 0.9rem;
    }}
    .qw-warning {{
        background: rgba(245, 158, 11, 0.08);
        border-left: 3px solid {WARNING};
        padding: 10px 14px;
        border-radius: 6px;
        color: {TEXT};
        font-size: 0.9rem;
    }}
    .qw-critical {{
        background: rgba(239, 68, 68, 0.08);
        border-left: 3px solid {CRITICAL};
        padding: 10px 14px;
        border-radius: 6px;
        color: {TEXT};
        font-size: 0.9rem;
    }}
    .qw-muted {{ color: {MUTED}; }}
    div[data-testid="stDataFrame"] {{
        border: 1px solid rgba(148, 163, 184, 0.18);
        border-radius: 10px;
    }}
</style>
"""


def setup_page(title: str) -> None:
    st.set_page_config(
        page_title=f"{title} · QuakeWatch",
        page_icon="🌍",
        layout="wide",
        initial_sidebar_state="expanded",
    )
    st.markdown(CSS, unsafe_allow_html=True)
    st.sidebar.markdown(
        f"<div style='color:{MUTED};font-size:0.78rem;letter-spacing:0.08em;"
        "text-transform:uppercase'>QuakeWatch</div>",
        unsafe_allow_html=True,
    )
    st.sidebar.caption("Real-time global earthquake intelligence")
