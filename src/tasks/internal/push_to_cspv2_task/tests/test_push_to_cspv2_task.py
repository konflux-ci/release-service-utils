"""Test the internal CSPv2 artifact-fetch task."""

from __future__ import annotations

import hashlib
import json
import runpy
from pathlib import Path
from unittest.mock import patch

import pytest
from release_service_utils.tasks.internal.push_to_cspv2_task import (
    push_to_cspv2_task as task,
)

TASK = "release_service_utils.tasks.internal.push_to_cspv2_task.push_to_cspv2_task"


def test_fetch_and_checksum_fetches_first_linux_amd64_layer(tmp_path: Path) -> None:
    """Fetch the manifest's first blob and compare its SHA256 with the digest."""
    artifact_ref = "quay.io/test/cspv2-artifact:success"
    payload = b"fixture artifact layer"
    checksum = hashlib.sha256(payload).hexdigest()
    auth_path = tmp_path / "auth.json"
    auth_path.write_text("{}", encoding="utf-8")

    with (
        patch(f"{TASK}.oci_auth.auth_file") as mock_auth_file,
        patch(f"{TASK}.oras_utils.oras_manifest_fetch") as mock_manifest_fetch,
        patch(f"{TASK}.oras_utils.oras_blob_fetch") as mock_blob_fetch,
    ):
        mock_auth_file.return_value.__enter__.return_value = auth_path
        mock_manifest_fetch.return_value = json.dumps(
            {"layers": [{"digest": f"sha256:{checksum}"}, {"digest": "ignored"}]}
        )

        def write_blob(pullspec: str, output_path: Path, *, auth_file: Path) -> None:
            output_path.write_bytes(payload)

        mock_blob_fetch.side_effect = write_blob

        expected, actual = task.fetch_and_checksum(artifact_ref, tmp_path)

    assert expected == checksum
    assert actual == checksum
    mock_auth_file.assert_called_once_with(artifact_ref)
    mock_manifest_fetch.assert_called_once_with(
        artifact_ref,
        auth_path,
        platform="linux/amd64",
    )
    mock_blob_fetch.assert_called_once_with(
        f"{artifact_ref}@sha256:{checksum}",
        tmp_path / "layer.tar.gz",
        auth_file=auth_path,
    )


def _set_result_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> dict[str, Path]:
    """Set Tekton result paths and return them by result name."""
    paths = {
        "result": tmp_path / "result",
        "expected": tmp_path / "expected-checksum",
        "actual": tmp_path / "actual-checksum",
    }
    monkeypatch.setenv("RESULT_RESULT", str(paths["result"]))
    monkeypatch.setenv("RESULT_EXPECTED_CHECKSUM", str(paths["expected"]))
    monkeypatch.setenv("RESULT_ACTUAL_CHECKSUM", str(paths["actual"]))
    monkeypatch.setenv("PARAM_ARTIFACT_REF", "quay.io/test/cspv2-artifact:success")
    return paths


def test_main_writes_success_and_checksums(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Write Success when the fetched blob matches its declared checksum."""
    paths = _set_result_env(monkeypatch, tmp_path)
    checksum = "a" * 64

    with patch(f"{TASK}.fetch_and_checksum", return_value=(checksum, checksum)) as fetch:
        assert task.main() == 0

    fetch.assert_called_once()
    assert paths["result"].read_text(encoding="utf-8") == "Success"
    assert paths["expected"].read_text(encoding="utf-8") == checksum
    assert paths["actual"].read_text(encoding="utf-8") == checksum


def test_main_writes_failed_on_checksum_mismatch(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Write both checksums and Failed when they do not match."""
    paths = _set_result_env(monkeypatch, tmp_path)
    expected = "a" * 64
    actual = "b" * 64

    with patch(f"{TASK}.fetch_and_checksum", return_value=(expected, actual)):
        assert task.main() == 0

    assert paths["result"].read_text(encoding="utf-8") == "Failed"
    assert paths["expected"].read_text(encoding="utf-8") == expected
    assert paths["actual"].read_text(encoding="utf-8") == actual


def test_main_writes_failed_when_fetch_raises(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Convert fetch errors to a Failed result while returning exit code zero."""
    paths = _set_result_env(monkeypatch, tmp_path)

    with patch(f"{TASK}.fetch_and_checksum", side_effect=RuntimeError("oras failed")):
        assert task.main() == 0

    assert paths["result"].read_text(encoding="utf-8") == "Failed"


def test_main_writes_failed_when_artifact_ref_is_missing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Report a missing artifact reference as a logical task failure."""
    paths = _set_result_env(monkeypatch, tmp_path)
    monkeypatch.delenv("PARAM_ARTIFACT_REF")

    with patch(f"{TASK}.fetch_and_checksum") as fetch:
        assert task.main() == 0

    fetch.assert_not_called()
    assert paths["result"].read_text(encoding="utf-8") == "Failed"


def test_entrypoint_exits_with_main_return_code() -> None:
    """Exit with the status returned by the task's main function."""
    with (
        patch(f"{TASK}.main", return_value=7) as mock_main,
        pytest.raises(SystemExit) as exc_info,
    ):
        runpy.run_module(
            "release_service_utils.tasks.internal.push_to_cspv2_task",
            run_name="__main__",
        )

    assert exc_info.value.code == 7
    mock_main.assert_called_once_with()
