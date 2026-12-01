"""Per-query checkpoint path helpers. Never share a checkpoint between queries."""

from __future__ import annotations


def checkpoint_path(root: str, query_name: str) -> str:
    return f"{root.rstrip('/')}/{query_name}"
