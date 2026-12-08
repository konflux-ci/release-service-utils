"""Exercise the evidence and concurrency guards around advisory recovery."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from unittest import mock

import pytest
from gitlab.exceptions import GitlabError

from release_service_utils.tasks.internal.create_advisory import advisory_recovery


@pytest.mark.parametrize("case", ["expired", "competing_push", "lost_response", "push_failed"])
def test_recovery_claim_with_existing_or_racing_branch(tmp_path: Path, case: str) -> None:
    """Use a revision lease for takeover, acquisition, and cleanup."""
    mr = mock.Mock(iid=1, sha="source")
    failure = subprocess.CalledProcessError(1, "git push")
    previous_claim = "expired" if case == "expired" else None
    current_claim = {"competing_push": "other", "lost_response": "ours"}.get(case)

    with (
        mock.patch.object(
            advisory_recovery.git,
            "remote_branch_sha",
            side_effect=[previous_claim, current_claim],
        ),
        mock.patch.object(advisory_recovery.git, "commit_timestamp", return_value=0),
        mock.patch.object(advisory_recovery.git, "create_empty_commit", return_value="ours"),
        mock.patch.object(
            advisory_recovery.git,
            "push_branch_with_lease",
            side_effect=None if case == "expired" else failure,
        ) as push,
        mock.patch.object(advisory_recovery.git, "delete_branch_with_lease") as delete,
    ):
        stderr_path = tmp_path / "stderr"
        claim = advisory_recovery._claim_recovery(tmp_path, mr, stderr_path=stderr_path)
        if case == "push_failed":
            with pytest.raises(subprocess.CalledProcessError), claim:
                pytest.fail("a failed claim must not allow recovery")
        else:
            with claim as claimed:
                assert claimed is (case != "competing_push")

        push.assert_called_once_with(
            tmp_path,
            "konflux-advisory-recovery-1-source",
            expected_sha=previous_claim or "",
            revision="ours",
            stderr_path=stderr_path,
        )
        if case in ("expired", "lost_response"):
            delete.assert_called_once_with(
                tmp_path,
                "konflux-advisory-recovery-1-source",
                expected_sha="ours",
                stderr_path=stderr_path,
            )
        else:
            delete.assert_not_called()


@pytest.mark.parametrize(
    "case", ["different_pipeline", "missing", "malformed", "wrong_path", "wrong_id"]
)
def test_train_evidence_requires_a_matching_pipeline_artifact(case: str) -> None:
    """Refuse renumbering when the failed job cannot prove this exact collision."""
    mr = mock.Mock(iid=1, sha="source")
    mr.pipelines.list.return_value = [
        mock.Mock(id=7, ref="refs/merge-requests/1/train", status="failed")
    ]
    client = mock.Mock()
    project = client.projects.get.return_value
    job = mock.Mock(id=10)
    job.name = "validate-advisory-live-ids"
    project.pipelines.get.return_value.jobs.list.return_value = [job]
    artifact = project.jobs.get.return_value.artifact
    path = "data/tenant-a/2026/0042.yaml"
    report = {
        "version": 1,
        "source_sha": "source",
        "merge_request_iid": 1,
        "pipeline_id": 7,
        "collisions": [
            {
                "advisory_id": "2026:0042",
                "path": "different" if case == "wrong_path" else path,
                "conflicting_paths": ["data/tenant-b/2026/0043.yaml"],
            }
        ],
    }
    artifact.return_value = b"{" if case == "malformed" else json.dumps(report).encode()
    if case == "missing":
        artifact.side_effect = GitlabError("artifact unavailable", response_code=404)

    assert (
        advisory_recovery._train_collision_paths(
            client,
            "example/advisories",
            mr,
            "8" if case == "different_pipeline" else "7",
            advisory_recovery._AdvisoryFile(Path(path)),
            lambda: 10.0,
        )
        == []
    )
