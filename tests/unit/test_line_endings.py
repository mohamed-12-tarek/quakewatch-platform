"""Scripts mounted or copied into Linux containers must not contain CRLF.

On Windows `core.autocrlf=true` rewrites checked-out files to CRLF; a CRLF shell
script then fails inside the container (kafka-init exits 2, entrypoint cannot start).
`.gitattributes` forces LF; this test catches a working tree that still has CRLF.
"""

from __future__ import annotations

from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
FILES = sorted(
    p for p in ROOT.rglob("*")
    if p.is_file() and ".git" not in p.parts and (p.suffix == ".sh" or p.name == "Dockerfile" or p.suffix == ".conf")
)  # fmt: skip


def test_gitattributes_forces_lf_for_container_files():
    text = (ROOT / ".gitattributes").read_text(encoding="utf-8")
    for pattern in ("*.sh", "Dockerfile", "*.conf"):
        assert any(line.startswith(pattern) and "eol=lf" in line for line in text.splitlines()), pattern


@pytest.mark.parametrize("path", FILES, ids=lambda p: str(p.relative_to(ROOT)))
def test_no_crlf_in_container_files(path):
    assert b"\r\n" not in path.read_bytes(), (
        f"{path.relative_to(ROOT)} has CRLF line endings. Fix: "
        "git add --renormalize . (or convert it to LF) and rebuild the image."
    )
