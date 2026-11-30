"""Test the collect_retry_safety task."""

from __future__ import annotations

import importlib
import json
import runpy
from pathlib import Path
from unittest import mock

import pytest

from release_service_utils.helpers import retry_safety
from release_service_utils.tasks.managed.collect_retry_safety import (
    collect_retry_safety,
    main,
)

TASK = "release_service_utils.tasks.managed.collect_retry_safety.collect_retry_safety"


def _result_json(*, is_safe_to_retry: bool) -> str:
    """Build one retry-safety result string."""
    return json.dumps(
        retry_safety.RetrySafetyReport(
            is_safe_to_retry=is_safe_to_retry,
            summary="safe" if is_safe_to_retry else "unsafe",
        ).to_dict(),
    )


def test_parse_retry_safety_results_empty_array() -> None:
    """Return no reports when the input array is empty."""
    assert collect_retry_safety.parse_retry_safety_results([]) == []


def test_parse_retry_safety_results_skips_blank_entries() -> None:
    """Skip empty retry-safety result strings."""
    reports = collect_retry_safety.parse_retry_safety_results(
        ["", "   ", _result_json(is_safe_to_retry=False)],
    )

    assert len(reports) == 1
    assert reports[0].is_safe_to_retry is False


def test_parse_retry_safety_results_rejects_non_object_report() -> None:
    """Reject a retry-safety result string that does not decode to an object."""
    with pytest.raises(
        ValueError,
        match=r"retrySafetyResults\[0\] must decode to a JSON object",
    ):
        collect_retry_safety.parse_retry_safety_results([json.dumps([True])])


def test_parse_retry_safety_results_propagates_invalid_report() -> None:
    """Reject a retry-safety report whose schema is invalid."""
    invalid_report = json.dumps({"summary": "missing required safety flag"})

    with pytest.raises(KeyError, match="is_safe_to_retry"):
        collect_retry_safety.parse_retry_safety_results([invalid_report])


def test_collect_safe_to_retry_all_safe() -> None:
    """Return true when every report is safe to retry."""
    reports = [
        retry_safety.RetrySafetyReport(summary="one"),
        retry_safety.RetrySafetyReport(summary="two"),
    ]

    assert collect_retry_safety.collect_safe_to_retry(reports) is True


def test_collect_safe_to_retry_any_unsafe() -> None:
    """Return false when any report is unsafe to retry."""
    reports = [
        retry_safety.RetrySafetyReport(summary="safe"),
        retry_safety.RetrySafetyReport(is_safe_to_retry=False, summary="unsafe"),
    ]

    assert collect_retry_safety.collect_safe_to_retry(reports) is False


def test_run_writes_true_for_no_reports(tmp_path: Path) -> None:
    """Write `true` when no retry-safety reports are present."""
    result_path = tmp_path / "safe-to-retry"

    assert collect_retry_safety.run(raw_results=[], result_path=result_path) is True
    assert result_path.read_text(encoding="utf-8") == "true"


def test_run_writes_false_when_any_report_is_unsafe(tmp_path: Path) -> None:
    """Write `false` when any retry-safety report is unsafe."""
    result_path = tmp_path / "safe-to-retry"
    raw_results = [
        _result_json(is_safe_to_retry=True),
        _result_json(is_safe_to_retry=False),
    ]

    assert collect_retry_safety.run(raw_results=raw_results, result_path=result_path) is False
    assert result_path.read_text(encoding="utf-8") == "false"


def test_main_reads_environment(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Read the result path and pass CLI args to run."""
    result_path = tmp_path / "safe-to-retry"
    monkeypatch.setenv("RESULT_SAFE_TO_RETRY", str(result_path))
    monkeypatch.setattr("sys.argv", ["collect_retry_safety", "one", "two"])

    with mock.patch(f"{TASK}.run") as mock_run:
        assert collect_retry_safety.main() == 0

    mock_run.assert_called_once_with(raw_results=["one", "two"], result_path=result_path)


@pytest.mark.parametrize("filename", ["collect_retry_safety.py", "__main__.py"])
def test_entry_point(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    filename: str,
) -> None:
    """Execute the script and package entry points with Tekton-style inputs."""
    result_path = tmp_path / "safe-to-retry"
    monkeypatch.setenv("RESULT_SAFE_TO_RETRY", str(result_path))
    monkeypatch.setattr(
        "sys.argv",
        ["collect_retry_safety", _result_json(is_safe_to_retry=True)],
    )
    script = Path(collect_retry_safety.__file__).with_name(filename)

    with pytest.raises(SystemExit) as exc_info:
        runpy.run_path(str(script), run_name="__main__")

    assert exc_info.value.code == 0
    assert result_path.read_text(encoding="utf-8") == "true"


def test_import_entry_point() -> None:
    """Import the package entry point without starting the workflow."""
    entry_point = importlib.import_module(
        "release_service_utils.tasks.managed.collect_retry_safety.__main__"
    )

    assert entry_point.main is main
