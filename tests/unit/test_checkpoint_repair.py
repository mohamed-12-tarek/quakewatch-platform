"""spark/repair_checkpoints.sh must heal truncated checkpoints and touch nothing else."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "spark/repair_checkpoints.sh"
pytestmark = pytest.mark.skipif(shutil.which("sh") is None, reason="needs a POSIX sh")


def make(root: Path, rel: str, content: str = "") -> Path:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)
    return path


def run(root: Path) -> str:
    result = subprocess.run(["sh", str(SCRIPT), str(root)], capture_output=True, text=True, check=True)
    return result.stdout


def test_removes_only_empty_offset_and_commit_files_and_their_crc(tmp_path):
    make(tmp_path, "alerts/offsets/42", "v1\n{}\n")
    broken_offset = make(tmp_path, "alerts/offsets/43")  # the real-world failure
    broken_crc = make(tmp_path, "alerts/offsets/.43.crc", "crc")
    make(tmp_path, "alerts/commits/42", "v1\n{}\n")
    broken_commit = make(tmp_path, "silver/commits/7")
    # must survive: empty files that are NOT offset/commit metadata, and non-empty ones
    state = make(tmp_path, "serving/state/0/1/1.delta")
    meta = make(tmp_path, "alerts/metadata", '{"id":"x"}')
    keep_crc = make(tmp_path, "alerts/offsets/.42.crc", "crc")

    out = run(tmp_path)

    assert not broken_offset.exists() and not broken_crc.exists() and not broken_commit.exists()
    assert (tmp_path / "alerts/offsets/42").exists() and (tmp_path / "alerts/commits/42").exists()
    assert state.exists() and meta.exists() and keep_crc.exists()
    assert "removed 2 empty file(s)" in out


def test_is_idempotent_and_safe_when_nothing_is_wrong_or_root_is_missing(tmp_path):
    make(tmp_path, "q/offsets/1", "v1\n{}\n")
    assert "removed 0 empty file(s)" in run(tmp_path)
    assert "removed 0 empty file(s)" in run(tmp_path)
    assert "nothing to do" in run(tmp_path / "does-not-exist")


def test_entrypoint_runs_the_repair_before_spark_and_never_blocks_startup():
    entry = (SCRIPT.parent / "entrypoint.sh").read_text(encoding="utf-8")
    assert "repair_checkpoints.sh || true" in entry
    assert entry.index("repair_checkpoints.sh") < entry.index("exec /opt/spark/bin/spark-submit")
