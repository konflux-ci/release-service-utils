"""Tests for `subprocess_cmd`."""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path
from unittest import mock

import pytest
from release_service_utils.helpers import subprocess_cmd


def test_run_cmd_captures_stdout() -> None:
    """``run_cmd`` returns captured stdout from a successful subprocess."""
    out = subprocess_cmd.run_cmd(["echo", "hi"], check=True).stdout.strip()
    assert out == "hi"


def test_run_cmd_check_false(tmp_path) -> None:
    """``run_cmd`` with ``check=False`` returns a non-zero exit code without raising."""
    r = subprocess_cmd.run_cmd(["false"], cwd=tmp_path, check=False)
    assert r.returncode != 0


def test_run_cmd_stderr_path_logs_failed_command(tmp_path) -> None:
    """Failed commands append a failure line to *stderr_path*."""
    log = tmp_path / "log.txt"
    with pytest.raises(subprocess.CalledProcessError):
        subprocess_cmd.run_cmd(["false"], stderr_path=log, check=True)
    text = log.read_text(encoding="utf-8")
    assert "command exited with failure" in text
    assert "false" in text


def test_run_cmd_failure_marker_follows_child_stderr(tmp_path: Path) -> None:
    """Child stderr is flushed to the log before the failure marker."""
    log = tmp_path / "log.txt"
    with pytest.raises(subprocess.CalledProcessError):
        subprocess_cmd.run_cmd(
            ["sh", "-c", "echo child-err >&2; exit 1"],
            stderr_path=log,
            check=True,
        )
    text = log.read_text(encoding="utf-8")
    err_at = text.find("child-err")
    marker_at = text.find("command exited with failure")
    assert err_at != -1
    assert marker_at != -1
    assert err_at < marker_at


def test_run_cmd_stderr_path_on_success(tmp_path) -> None:
    """Successful commands leave *stderr_path* empty."""
    log = tmp_path / "log.txt"
    subprocess_cmd.run_cmd(["echo", "ok"], stderr_path=log, check=True)
    assert log.read_text(encoding="utf-8") == ""


def test_run_cmd_tees_stderr_to_path_and_console(
    tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    """Child stderr is appended to *stderr_path* and copied to the process stderr.

    Matches bash ``2> >(tee -a file >&2)`` so Tekton step logs stay live.
    """
    log = tmp_path / "log.txt"
    subprocess_cmd.run_cmd(
        ["sh", "-c", "echo live-err >&2"],
        stderr_path=log,
        check=True,
    )
    assert "live-err" in log.read_text(encoding="utf-8")
    captured = capfd.readouterr()
    assert "live-err" in captured.err


def test_run_cmd_sets_pythonunbuffered() -> None:
    """Child processes inherit PYTHONUNBUFFERED so Python wrappers flush logs."""
    result = subprocess_cmd.run_cmd(
        ["python3", "-c", "import os; print(os.environ.get('PYTHONUNBUFFERED', ''))"],
        check=True,
    )
    assert result.stdout.strip() == "1"


def test_run_cmd_captures_stderr_when_no_path_given() -> None:
    """Stderr is captured in the return value when no stderr_path is provided."""
    r = subprocess_cmd.run_cmd(["sh", "-c", "echo error-msg >&2"], check=True)
    assert "error-msg" in r.stderr


def test_run_cmd_stream_stdout_does_not_capture(capfd: pytest.CaptureFixture[str]) -> None:
    """``stream_stdout=True`` inherits the parent's stdout instead of piping it."""
    r = subprocess_cmd.run_cmd(["echo", "live-progress"], check=True, stream_stdout=True)
    assert r.stdout is None
    assert "live-progress" in capfd.readouterr().out


def test_run_cmd_stream_stderr_does_not_capture(capfd: pytest.CaptureFixture[str]) -> None:
    """``stream_stderr=True`` inherits stderr and leaves stdout capture available."""
    result = subprocess_cmd.run_cmd(
        ["sh", "-c", "echo output; echo live-warning >&2"], stream_stderr=True
    )
    assert result.stdout.strip() == "output"
    assert result.stderr is None
    assert "live-warning" in capfd.readouterr().err


def test_run_cmd_stream_stdout_default_still_captures() -> None:
    """The default (``stream_stdout=False``) keeps piping stdout for callers that parse it."""
    r = subprocess_cmd.run_cmd(["echo", "hi"], check=True)
    assert r.stdout.strip() == "hi"


def test_run_cmd_text_success() -> None:
    """``run_cmd_text`` returns stdout from a successful subprocess."""
    with mock.patch("subprocess.run") as run:
        run.return_value = mock.Mock(returncode=0, stdout="ok", stderr="")
        assert subprocess_cmd.run_cmd_text(["echo", "ok"]) == "ok"


def test_run_cmd_text_failure() -> None:
    """``run_cmd_text`` raises ``CalledProcessError`` on non-zero exit."""
    with mock.patch("subprocess.run") as run:
        run.return_value = mock.Mock(returncode=1, stdout="", stderr="bad")
        with pytest.raises(subprocess.CalledProcessError):
            subprocess_cmd.run_cmd_text(["false"])


def test_run_yq_json_empty_output(tmp_path: Path) -> None:
    """Blank ``yq`` output is treated as an empty list."""
    path = tmp_path / "advisory.yaml"
    path.write_text("x: 1\n", encoding="utf-8")
    assert (
        subprocess_cmd.run_yq_json(
            path, ".spec.content.images // []", run_cmd=lambda *_a, **_k: ""
        )
        == []
    )


def test_run_yq_json_uses_runner(tmp_path: Path) -> None:
    """Injected ``run_cmd`` is used instead of subprocess."""
    path = tmp_path / "advisory.yaml"
    path.write_text("x: 1\n", encoding="utf-8")

    def _runner(args: list[str], *, cwd: Path | None = None) -> str:
        assert args[0] == "yq"
        return json.dumps([{"containerImage": "a"}])

    assert subprocess_cmd.run_yq_json(path, ".spec.content.images // []", run_cmd=_runner) == [
        {"containerImage": "a"}
    ]


def test_run_yq_json_reads_yaml_with_yq(tmp_path: Path) -> None:
    """``run_yq_json`` runs ``yq -o=json`` against advisory YAML and parses JSON."""
    if shutil.which("yq") is None:
        pytest.skip("yq is not installed")

    path = tmp_path / "advisory.yaml"
    path.write_text(
        """\
spec:
  type: RHBA
  content:
    images:
      - containerImage: registry.example.com/app@sha256:abc
        tags: ["v1"]
        repository: registry.example.com/app
metadata:
  name: "2025:1"
""",
        encoding="utf-8",
    )

    assert subprocess_cmd.run_yq_json(path, ".spec.content.images // []") == [
        {
            "containerImage": "registry.example.com/app@sha256:abc",
            "tags": ["v1"],
            "repository": "registry.example.com/app",
        }
    ]
    assert subprocess_cmd.run_yq_json(path, ".spec.type") == "RHBA"
    assert subprocess_cmd.run_yq_json(path, ".metadata.name") == "2025:1"
