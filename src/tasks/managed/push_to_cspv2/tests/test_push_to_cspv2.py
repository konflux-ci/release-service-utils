"""Test the managed CSPv2 InternalRequest task."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

import pytest

from release_service_utils.helpers import internal_request
from release_service_utils.tasks.managed.push_to_cspv2 import push_to_cspv2 as task

TASK = "release_service_utils.tasks.managed.push_to_cspv2.push_to_cspv2"


def _set_task_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> dict[str, Path]:
    """Set the task's Tekton input and result environment variables."""
    paths = {
        "push_result": tmp_path / "push-result",
        "expected": tmp_path / "expected-checksum",
        "actual": tmp_path / "actual-checksum",
    }
    monkeypatch.setenv("RESULT_PUSH_RESULT", str(paths["push_result"]))
    monkeypatch.setenv("RESULT_EXPECTED_CHECKSUM", str(paths["expected"]))
    monkeypatch.setenv("RESULT_ACTUAL_CHECKSUM", str(paths["actual"]))
    monkeypatch.setenv("PARAM_PIPELINERUN_UID", "pipeline-run-uid")
    monkeypatch.setenv("PARAM_TASKRUN_UID", "task-run-uid")
    monkeypatch.setenv("PARAM_TASK_GIT_URL", "https://example.invalid/catalog.git")
    monkeypatch.setenv("PARAM_TASK_GIT_REVISION", "test-revision")
    monkeypatch.setenv("PARAM_REQUEST_TIMEOUT", "600")
    return paths


def test_main_creates_internal_request_and_writes_its_results(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Wait for the InternalRequest and write all three returned result values."""
    paths = _set_task_env(monkeypatch, tmp_path)
    results = {
        "result": "Success",
        "expectedChecksum": "test-expected-checksum",
        "actualChecksum": "test-actual-checksum",
    }

    with (
        patch(f"{TASK}.internal_request.create", return_value="cspv2-ir") as create,
        patch(f"{TASK}.internal_request.fetch_results", return_value=results) as fetch,
    ):
        assert task.main() == 0

    create.assert_called_once_with(
        "push-to-cspv2",
        params={
            "taskGitUrl": "https://example.invalid/catalog.git",
            "taskGitRevision": "test-revision",
        },
        labels={
            internal_request.TASK_GROUP_LABEL: "task-run-uid",
            internal_request.PIPELINERUN_UID_LABEL: "pipeline-run-uid",
        },
        sync=True,
        timeout=600,
        pipeline_timeout="0h30m0s",
        task_timeout="0h20m0s",
        finally_timeout="0h10m0s",
    )
    fetch.assert_called_once_with("cspv2-ir")
    assert paths["push_result"].read_text(encoding="utf-8") == "Success"
    assert paths["expected"].read_text(encoding="utf-8") == "test-expected-checksum"
    assert paths["actual"].read_text(encoding="utf-8") == "test-actual-checksum"


def test_main_writes_null_for_missing_internal_request_results(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Match jq -r by writing null for absent InternalRequest result fields."""
    paths = _set_task_env(monkeypatch, tmp_path)

    with (
        patch(f"{TASK}.internal_request.create", return_value="cspv2-ir"),
        patch(f"{TASK}.internal_request.fetch_results", return_value={}),
    ):
        assert task.main() == 0

    assert paths["push_result"].read_text(encoding="utf-8") == "null"
    assert paths["expected"].read_text(encoding="utf-8") == "null"
    assert paths["actual"].read_text(encoding="utf-8") == "null"


def test_main_propagates_internal_request_failure(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Let managed-task InternalRequest failures produce a non-zero task exit."""
    paths = _set_task_env(monkeypatch, tmp_path)

    with patch(
        f"{TASK}.internal_request.create",
        side_effect=RuntimeError("InternalRequest failed"),
    ):
        with pytest.raises(RuntimeError, match="InternalRequest failed"):
            task.main()

    assert not paths["push_result"].exists()
    assert not paths["expected"].exists()
    assert not paths["actual"].exists()


def test_result_text_stringifies_values() -> None:
    """Write numeric and string results as their jq -r text representation."""
    assert task._result_text({"result": "Success"}, "result") == "Success"
    assert task._result_text({"count": 2}, "count") == "2"
    assert task._result_text({}, "missing") == "null"
