"""Run every Streamlit page headlessly against PostgreSQL (empty, seeded, outage)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest  # noqa: E402

pytestmark = pytest.mark.integration
DASHBOARD = Path(__file__).resolve().parents[2] / "dashboard"
PAGES = ["app.py", *sorted(f"pages/{p.name}" for p in (DASHBOARD / "pages").glob("*.py"))]


@pytest.fixture(autouse=True)
def _dashboard_imports(monkeypatch):
    import streamlit as st

    monkeypatch.syspath_prepend(str(DASHBOARD))
    for name in [m for m in sys.modules if m.split(".")[0] in {"services", "components", "utils"}]:
        del sys.modules[name]
    st.cache_data.clear()
    yield
    st.cache_data.clear()


def run(page):
    at = AppTest.from_file(str(DASHBOARD / page), default_timeout=60)
    return at.run()


def seed(pg):
    pg("""INSERT INTO earthquake_events (event_id,magnitude,place,longitude,latitude,depth_km,event_time,event_type,status,source,ingest_time)
          SELECT 'ev'||i, 1.0 + i*0.5, 'place '||i, 10+i, 20+i, 5+i, NOW() - i*INTERVAL '3 minute', 'earthquake','reviewed','USGS', NOW()
          FROM generate_series(1,9) i""")
    pg("""INSERT INTO earthquake_alerts (alert_id,event_id,grid_cell,alert_type,severity,description,magnitude,detected_at)
          VALUES ('a1','ev9','14.0_29.0','STRONG_EARTHQUAKE','WARNING','Magnitude 5.5 ...',5.5,NOW()),
                 ('a2',NULL,'14.0_29.0','REGIONAL_ACTIVITY_SPIKE','CRITICAL','spike',NULL,NOW())""")
    pg("""INSERT INTO earthquake_aggregates (window_start,window_end,grid_cell,event_count,avg_magnitude,max_magnitude,avg_depth)
          SELECT d, d+INTERVAL '5 minute', '14.0_29.0', 3, 2.0, 4.0, 10 FROM generate_series(NOW()-INTERVAL '30 minute', NOW(), INTERVAL '5 minute') d""")
    pg("""INSERT INTO regional_statistics (window_start,grid_cell,event_count,avg_magnitude,max_magnitude,anomaly_score,baseline_samples,is_hotspot)
          VALUES (NOW()-INTERVAL '10 minute','14.0_29.0',12,3.0,4.0,4.2,9,TRUE),
                 (NOW()-INTERVAL '20 minute','14.0_29.0',3,3.0,4.0,NULL,2,FALSE)""")
    pg("""INSERT INTO daily_gold (event_date,grid_cell,total_events,avg_magnitude,max_magnitude,min_magnitude,total_alerts)
          SELECT CURRENT_DATE - i, '14.0_29.0', 10+i, 2.5, 5.0, 1.0, 1 FROM generate_series(1,5) i""")
    pg("""INSERT INTO dlq_events (dlq_id,event_id,error_reason,source,ingest_time,payload)
          VALUES ('d1',NULL,'invalid_json','USGS',NOW(),'{bad'), ('d2','x','latitude_out_of_range','USGS',NOW(),'{}')""")
    pg("""INSERT INTO pipeline_metrics (component,metric_name,metric_value) VALUES ('airflow','freshness_seconds',42)""")


@pytest.mark.parametrize("page", PAGES)
def test_page_renders_with_empty_database(pg, page):
    at = run(page)
    assert not at.exception, [e.value for e in at.exception]


@pytest.mark.parametrize("page", PAGES)
def test_page_renders_with_data(pg, page):
    seed(pg)
    at = run(page)
    assert not at.exception, [e.value for e in at.exception]
    assert not at.error, [e.value for e in at.error]


def test_overview_shows_real_kpis_from_the_database(pg):
    seed(pg)
    at = run("pages/1_Global_Overview.py")
    text = " ".join(m.value for m in at.markdown)
    for label in ("Events · last hour", "Strongest magnitude", "Active hotspots", "Alerts"):
        assert label in text
    assert "5.5" in text or "5.0" in text  # strongest seeded magnitude is 5.5


def test_pages_degrade_gracefully_when_postgresql_is_down(pg, monkeypatch):
    monkeypatch.setenv("POSTGRES_PORT", "1")  # nothing listens here
    for page in PAGES:
        at = run(page)
        assert not at.exception, (page, [e.value for e in at.exception])


def test_sql_grid_cell_matches_the_spark_grid_cell(spark, pg):
    from spark.transformations.geospatial import grid_cell_column

    coords = [(-33.87, -70.66), (29.93, 32.51), (0.04, -0.04), (51.0, 179.96)]
    df = spark.createDataFrame(coords, "latitude double, longitude double")
    spark_cells = sorted(r.c for r in df.select(grid_cell_column(1).alias("c")).collect())
    sql_cells = sorted(
        pg("SELECT round(%s::numeric, 1)::text || '_' || round(%s::numeric, 1)::text", c)[0][0]
        for c in coords
    )
    assert sql_cells == spark_cells


def test_dashboard_never_imports_kafka_or_spark():
    import ast

    banned = {"pyspark", "kafka", "confluent_kafka", "pyarrow"}
    for path in DASHBOARD.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            names = (
                [a.name for a in node.names] if isinstance(node, ast.Import)
                else [node.module or ""] if isinstance(node, ast.ImportFrom) else []
            )  # fmt: skip
            assert not any(n.split(".")[0] in banned for n in names), (path, names)
