"""Regression guards for integration-boundary mistakes that unit tests on single
functions cannot see: foreachBatch handler signatures and Compose/env consistency.
"""

from __future__ import annotations

import ast
import base64
import functools
import inspect
import re
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = yaml.safe_load((ROOT / "docker-compose.yaml").read_text(encoding="utf-8"))
ENV_EXAMPLE = (ROOT / ".env.example").read_text(encoding="utf-8")


def _env_example_value(name: str) -> str:
    match = re.search(rf"^{name}=(.*)$", ENV_EXAMPLE, flags=re.MULTILINE)
    assert match, f"{name} missing from .env.example"
    return match.group(1).strip()


def _compose_default(value: str) -> str:
    """Return X from '${VAR:-X}'."""
    match = re.fullmatch(r"\$\{[A-Z0-9_]+:-(.*)\}", value)
    assert match, f"not a ${{VAR:-default}} expression: {value!r}"
    return match.group(1)


# --------------------------------------------------------------------------
# foreachBatch handlers
# --------------------------------------------------------------------------
def test_every_foreach_batch_handler_accepts_batch_df_and_batch_id():
    """Spark always calls handler(batch_df, batch_id). A handler that cannot bind
    those two positionals crashes the whole app via awaitAnyTermination()."""
    pytest.importorskip("pyspark")
    pytest.importorskip("psycopg2")
    from spark.jobs import streaming_job

    source = Path(streaming_job.__file__).read_text(encoding="utf-8")
    tree = ast.parse(source)

    handlers: list[ast.expr] = []
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Call)
            and getattr(node.func, "id", None) == "start_foreach_batch_query"
        ):
            handlers.extend(kw.value for kw in node.keywords if kw.arg == "handler")

    assert len(handlers) >= 5, "expected all foreachBatch queries to be discovered"

    namespace = {**vars(streaming_job), "settings": MagicMock(), "partial": functools.partial}
    for expr in handlers:
        handler = eval(  # noqa: S307 - evaluates our own handler expressions
            compile(ast.Expression(expr), "<handler>", "eval"), namespace
        )
        label = ast.unparse(expr)
        try:
            inspect.signature(handler).bind(object(), 0)
        except TypeError as exc:  # pragma: no cover - assertion path
            pytest.fail(f"handler {label} cannot be called as (batch_df, batch_id): {exc}")


# --------------------------------------------------------------------------
# Kafka / Compose consistency
# --------------------------------------------------------------------------
@pytest.mark.parametrize(
    "cluster_id",
    [
        pytest.param(
            _compose_default(COMPOSE["services"]["kafka"]["environment"]["CLUSTER_ID"]),
            id="compose-default",
        ),
        pytest.param(_env_example_value("KAFKA_CLUSTER_ID"), id=".env.example"),
    ],
)
def test_kafka_cluster_id_is_a_valid_base64_uuid(cluster_id):
    """KRaft requires a url-safe base64 UUID: exactly 16 decoded bytes."""
    raw = base64.urlsafe_b64decode(cluster_id + "=" * (-len(cluster_id) % 4))
    assert len(raw) == 16, f"{cluster_id!r} decodes to {len(raw)} bytes, Kafka needs 16"


def test_kafka_host_port_matches_advertised_external_listener():
    kafka = COMPOSE["services"]["kafka"]
    advertised = kafka["environment"]["KAFKA_ADVERTISED_LISTENERS"]
    external_port = re.search(r"EXTERNAL://[^:]+:(\d+)", advertised).group(1)

    (mapping,) = kafka["ports"]
    host_default = re.search(r"\$\{KAFKA_HOST_PORT:-(\d+)\}", mapping).group(1)
    container_port = mapping.rsplit(":", 1)[1]

    assert container_port == external_port
    assert host_default == external_port, "host clients are redirected to the advertised port"
    assert _env_example_value("KAFKA_HOST_PORT") == external_port


def test_topics_are_created_explicitly_and_auto_create_is_off():
    env = COMPOSE["services"]["kafka"]["environment"]
    assert str(env["KAFKA_AUTO_CREATE_TOPICS_ENABLE"]).lower() == "false"
    assert "kafka-init" in COMPOSE["services"]
    topics = (ROOT / "config/kafka/topics.env").read_text(encoding="utf-8")
    for name, partitions in (("quake.raw", 3), ("quake.dlq", 1), ("quake.alerts", 3)):
        assert re.search(rf"^{re.escape(name)}\|{partitions}\|", topics, flags=re.MULTILINE)


# --------------------------------------------------------------------------
# Volumes and permissions
# --------------------------------------------------------------------------
def test_named_volumes_are_declared_and_used():
    declared = set(COMPOSE["volumes"])
    used = set()
    for service in COMPOSE["services"].values():
        for mount in service.get("volumes", []):
            source = mount.split(":", 1)[0]
            if not source.startswith((".", "/")):
                used.add(source)
    assert used <= declared, f"mounted but not declared: {used - declared}"
    assert declared <= used, f"declared but never mounted: {declared - used}"


def test_spark_image_precreates_volume_mount_points_for_the_non_root_user():
    """Docker initialises an empty named volume from the image directory. Without
    these dirs the volume is root-owned and the `spark` user cannot write to it."""
    dockerfile = (ROOT / "spark/Dockerfile").read_text(encoding="utf-8")
    assert "USER spark" in dockerfile
    assert re.search(r"mkdir -p[^\n]*?/checkpoints[^\n]*?/data_lake", dockerfile)
    assert re.search(r"chown -R spark:spark[^\n]*?/checkpoints[^\n]*?/data_lake", dockerfile)
    assert re.search(r"^\s*TZ=UTC", dockerfile, flags=re.MULTILINE), "workers must run in UTC"


# --------------------------------------------------------------------------
# Secrets / required variables
# --------------------------------------------------------------------------
def test_every_required_compose_variable_is_documented_in_env_example():
    compose_text = (ROOT / "docker-compose.yaml").read_text(encoding="utf-8")
    required = set(re.findall(r"\$\{([A-Z0-9_]+):\?", compose_text))
    assert required, "expected at least POSTGRES_PASSWORD to be required"
    for name in required:
        assert re.search(rf"^{name}=", ENV_EXAMPLE, flags=re.MULTILINE), name


def test_env_example_contains_only_placeholders_for_secrets():
    for name in ("POSTGRES_PASSWORD", "NIFI_SINGLE_USER_PASSWORD", "AIRFLOW_ADMIN_PASSWORD"):
        assert _env_example_value(name).startswith("change_me"), name
