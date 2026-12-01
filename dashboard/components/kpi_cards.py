"""KPI card renderer."""

from __future__ import annotations

from collections.abc import Iterable

import streamlit as st


def render_kpis(items: Iterable[dict]) -> None:
    items = list(items)
    if not items:
        return
    columns = st.columns(len(items))
    for column, item in zip(columns, items, strict=True):
        with column:
            st.markdown(
                (
                    "<div class='qw-kpi'>"
                    f"<div class='qw-kpi-label'>{item['label']}</div>"
                    f"<div class='qw-kpi-value'>{item['value']}</div>"
                    f"<div class='qw-kpi-hint'>{item.get('hint', '')}</div>"
                    "</div>"
                ),
                unsafe_allow_html=True,
            )
