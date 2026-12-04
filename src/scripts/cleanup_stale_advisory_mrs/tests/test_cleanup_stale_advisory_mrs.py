"""Tests for cleanup_stale_advisory_mrs."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from gitlab.exceptions import GitlabError

from release_service_utils.scripts.cleanup_stale_advisory_mrs.cleanup_stale_advisory_mrs import (  # noqa: E501
    BRANCH_PREFIX,
    CleanupConfig,
    CleanupStats,
    NEVER_DELETE_BRANCHES,
    TITLE_PREFIX,
    _commit_field,
    _delete_branch,
    close_comment_body,
    cleanup_repository,
    is_bot_advisory_branch,
    is_older_than,
    main,
    parse_args,
    parse_gitlab_datetime,
    run,
)

SCRIPT = "release_service_utils.scripts.cleanup_stale_advisory_mrs.cleanup_stale_advisory_mrs"
# Cutoff is "now - 48h" with now = 2026-11-12T12:00:00Z.
STALE_BEFORE = datetime(2026, 11, 10, 12, tzinfo=timezone.utc)
OLD = "2026-11-09T00:00:00Z"
FRESH = "2026-11-11T18:00:00Z"
MAIN_SHA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
ORPHAN_SHA = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
OLD_MAIN_SHA = "cccccccccccccccccccccccccccccccccccccccc"


@pytest.fixture(autouse=True)
def _no_live_open_mr(monkeypatch: pytest.MonkeyPatch) -> None:
    """Default: live branch lookup finds no open MR so deletes proceed."""
    monkeypatch.setattr(
        f"{SCRIPT}.gitlab.find_open_merge_request_by_source_branch",
        lambda *_args, **_kwargs: None,
    )


def _config(**overrides: object) -> CleanupConfig:
    """Return a CleanupConfig pinned to STALE_BEFORE."""
    values: dict[str, object] = {
        "stale_before": STALE_BEFORE,
        "stale_hours": 48.0,
        "dry_run": False,
        "comment": True,
        "max_close": 0,
    }
    values.update(overrides)
    return CleanupConfig(**values)  # type: ignore[arg-type]


def _mr(
    *,
    iid: int = 1,
    source_branch: str = f"{BRANCH_PREFIX}tenant-deadbeef0001",
    title: str = f"{TITLE_PREFIX} pkg (pr-1)",
    created_at: str = OLD,
    updated_at: str | None = None,
    source_project_id: int = 1,
    target_project_id: int = 1,
) -> MagicMock:
    """Return a merge-request mock with advisory defaults."""
    merge_request = MagicMock()
    merge_request.iid = iid
    merge_request.source_branch = source_branch
    merge_request.title = title
    merge_request.created_at = created_at
    merge_request.updated_at = updated_at if updated_at is not None else created_at
    merge_request.web_url = f"https://gitlab.example.com/g/r/-/merge_requests/{iid}"
    merge_request.source_project_id = source_project_id
    merge_request.target_project_id = target_project_id
    return merge_request


def _branch(
    *,
    name: str,
    committed_date: str = OLD,
    protected: bool = False,
    commit_id: str | None = None,
) -> MagicMock:
    """Return a branch mock."""
    branch = MagicMock()
    branch.name = name
    branch.protected = protected
    commit: dict[str, str] = {"committed_date": committed_date}
    if commit_id is not None:
        commit["id"] = commit_id
    branch.commit = commit
    return branch


def _project(*, default_sha: str = MAIN_SHA) -> MagicMock:
    """Return a GitLab project mock whose default branch tip is *default_sha*."""
    project = MagicMock()
    project.default_branch = "main"
    project.branches.get.return_value = _branch(name="main", commit_id=default_sha)
    project.repository_merge_base.return_value = {"id": default_sha}
    return project


def _secret(tmp_path: Path, name: str = "secret") -> Path:
    """Write a create-advisory secret mount under *tmp_path*."""
    secret = tmp_path / name
    secret.mkdir()
    (secret / "gitlab_host").write_text("gitlab.example.com", encoding="utf-8")
    (secret / "gitlab_access_token").write_text("tok", encoding="utf-8")
    (secret / "git_author_name").write_text("Bot", encoding="utf-8")
    (secret / "git_author_email").write_text("bot@example.com", encoding="utf-8")
    (secret / "git_repo").write_text("https://gitlab.example.com/g/r.git", encoding="utf-8")
    return secret


def test_parse_gitlab_datetime_accepts_z_and_offset() -> None:
    """Parse GitLab Zulu and offset timestamps as UTC."""
    zulu = parse_gitlab_datetime("2026-11-09T00:00:00.000Z")
    offset = parse_gitlab_datetime("2026-11-08T16:00:00-08:00")
    assert zulu.tzinfo is not None
    assert zulu == datetime(2026, 11, 9, tzinfo=timezone.utc)
    assert offset == datetime(2026, 11, 9, tzinfo=timezone.utc)


def test_is_older_than_uses_cutoff() -> None:
    """A timestamp before the cutoff is stale; one after is not."""
    assert is_older_than(OLD, STALE_BEFORE) is True
    assert is_older_than(FRESH, STALE_BEFORE) is False


def test_parse_args_requires_secret_mount() -> None:
    """Argparse exits when --secret-mount is missing."""
    with pytest.raises(SystemExit):
        parse_args([])


def test_parse_args_rejects_non_positive_hours() -> None:
    """--stale-after-hours must be greater than zero."""
    with pytest.raises(SystemExit):
        parse_args(["--secret-mount", "/mnt/secret", "--stale-after-hours", "0"])


def test_parse_args_defaults(tmp_path: Path) -> None:
    """Dry-run is off and comment is on unless flags say otherwise."""
    secret = _secret(tmp_path)
    args = parse_args(["--secret-mount", str(secret)])
    assert args.dry_run is False
    assert args.comment is True
    assert args.stale_after_hours == 48.0
    assert args.max_close == 0


def test_close_comment_body_explains_stale_close() -> None:
    """The close note names the stale window and the branch delete."""
    body = close_comment_body(48)
    assert "48 hours" in body
    assert "source branch will be deleted" in body
    assert "RELEASE-2924" not in body


def test_is_bot_advisory_branch_requires_digest() -> None:
    """Prefix alone is not enough; create-advisory names end in 12 hex chars."""
    prefix = BRANCH_PREFIX
    assert is_bot_advisory_branch(f"{prefix}tenant-deadbeef0001", prefix)
    assert is_bot_advisory_branch(f"{prefix}my-origin-aaaaaaaaaaaa", prefix)
    assert not is_bot_advisory_branch(f"{prefix}releng-fix", prefix)
    assert not is_bot_advisory_branch(f"{prefix}tenant-deadbeef", prefix)
    assert not is_bot_advisory_branch(f"{prefix}tenant-DEADBEEF0001", prefix)
    assert not is_bot_advisory_branch("releng-rollback", prefix)
    assert not is_bot_advisory_branch("", prefix)


def test_skips_human_releng_mr() -> None:
    """MRs whose branch is not a create-advisory name are left alone."""
    human = _mr(source_branch="releng-rollback", title="rollback advisory")
    bot = _mr()
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=MagicMock()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[human, bot]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[]),
        patch(f"{SCRIPT}.gitlab.add_merge_request_note") as comment,
        patch(f"{SCRIPT}.gitlab.close_merge_request") as close,
        patch(f"{SCRIPT}.gitlab.delete_remote_branch") as delete,
    ):
        stats = cleanup_repository(
            MagicMock(), "https://gitlab.example.com/g/r.git", _config()
        )
    assert stats.scanned_mrs == 1
    assert stats.closed_mrs == 1
    close.assert_called_once_with(bot)
    comment.assert_called_once()
    delete.assert_called_once()


def test_skips_mr_with_prefix_but_no_digest() -> None:
    """A konflux-advisory- branch without the 12-hex suffix is not a bot MR."""
    mr = _mr(source_branch=f"{BRANCH_PREFIX}releng-fix")
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=MagicMock()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[mr]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[]),
        patch(f"{SCRIPT}.gitlab.close_merge_request") as close,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.scanned_mrs == 0
    assert stats.closed_mrs == 0
    close.assert_not_called()


def test_skips_title_mismatch() -> None:
    """Branch prefix alone is not enough; title must match too."""
    mr = _mr(title="WIP: human RelEng fix")
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=MagicMock()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[mr]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[]),
        patch(f"{SCRIPT}.gitlab.close_merge_request") as close,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.closed_mrs == 0
    close.assert_not_called()


def test_skips_fork_mr() -> None:
    """Fork MRs are not closed and do not delete a same-named target branch."""
    fork = _mr(source_project_id=99, target_project_id=1)
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=MagicMock()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[fork]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[]),
        patch(f"{SCRIPT}.gitlab.close_merge_request") as close,
        patch(f"{SCRIPT}.gitlab.delete_remote_branch") as delete,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.closed_mrs == 0
    close.assert_not_called()
    delete.assert_not_called()


def test_fork_mr_does_not_block_leftover_delete() -> None:
    """A fork MR's source_branch name does not retain that branch on the target."""
    fork = _mr(source_project_id=99, target_project_id=1)
    leftover = _branch(name=fork.source_branch, commit_id=ORPHAN_SHA)
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=_project()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[fork]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[leftover]),
        patch(f"{SCRIPT}.gitlab.close_merge_request") as close,
        patch(f"{SCRIPT}.gitlab.delete_remote_branch") as delete,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.closed_mrs == 0
    assert stats.deleted_branches == 1
    close.assert_not_called()
    delete.assert_called_once()
    assert delete.call_args.args[2] == leftover.name


def test_skips_fresh_mr() -> None:
    """Recently created bot MRs stay open."""
    mr = _mr(created_at=FRESH)
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=MagicMock()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[mr]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[]),
        patch(f"{SCRIPT}.gitlab.close_merge_request") as close,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.skipped_mrs == 1
    assert stats.closed_mrs == 0
    close.assert_not_called()


def test_closes_old_mr_even_if_recently_updated() -> None:
    """created_at decides age; a fresh updated_at does not keep the MR open."""
    mr = _mr(created_at=OLD, updated_at=FRESH)
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=MagicMock()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[mr]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[]),
        patch(f"{SCRIPT}.gitlab.add_merge_request_note"),
        patch(f"{SCRIPT}.gitlab.close_merge_request") as close,
        patch(f"{SCRIPT}.gitlab.delete_remote_branch"),
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.closed_mrs == 1
    close.assert_called_once_with(mr)


def test_dry_run_does_not_mutate() -> None:
    """Dry-run logs matching MRs and branches without API writes."""
    mr = _mr()
    orphan = _branch(name=f"{BRANCH_PREFIX}orphan-deadbeef0001", commit_id=ORPHAN_SHA)
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=_project()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[mr]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[orphan]),
        patch(f"{SCRIPT}.gitlab.add_merge_request_note") as comment,
        patch(f"{SCRIPT}.gitlab.close_merge_request") as close,
        patch(f"{SCRIPT}.gitlab.delete_remote_branch") as delete,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config(dry_run=True))
    assert stats.closed_mrs == 1
    assert stats.deleted_branches == 2
    comment.assert_not_called()
    close.assert_not_called()
    delete.assert_not_called()


def test_closes_and_deletes_stale_mr() -> None:
    """Close the MR, then comment, then delete the source branch."""
    mr = _mr()
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=MagicMock()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[mr]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[]),
        patch(f"{SCRIPT}.gitlab.add_merge_request_note") as comment,
        patch(f"{SCRIPT}.gitlab.close_merge_request") as close,
        patch(f"{SCRIPT}.gitlab.delete_remote_branch") as delete,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.closed_mrs == 1
    assert stats.deleted_branches == 1
    assert stats.errors == 0
    comment.assert_called_once()
    close.assert_called_once_with(mr)
    delete.assert_called_once()
    assert delete.call_args.args[2] == mr.source_branch


def test_close_failure_skips_branch_delete() -> None:
    """A failed close does not delete the source branch and does not abort."""
    stale = _mr(iid=1)
    later = _mr(iid=2, source_branch=f"{BRANCH_PREFIX}other-aaaaaaaaaaaa")
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=MagicMock()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[stale, later]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[]),
        patch(f"{SCRIPT}.gitlab.add_merge_request_note") as comment,
        patch(
            f"{SCRIPT}.gitlab.close_merge_request",
            side_effect=[GitlabError("boom", response_code=500), None],
        ),
        patch(f"{SCRIPT}.gitlab.delete_remote_branch") as delete,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.closed_mrs == 1
    assert stats.errors == 1
    comment.assert_called_once_with(later, close_comment_body(48.0))
    delete.assert_called_once()
    assert delete.call_args.args[2] == later.source_branch


def test_branch_403_counts_mr_closed_and_continues() -> None:
    """A protected-branch 403 is logged; the MR still counts as closed."""
    mr = _mr()
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=MagicMock()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[mr]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[]),
        patch(f"{SCRIPT}.gitlab.add_merge_request_note"),
        patch(f"{SCRIPT}.gitlab.close_merge_request"),
        patch(
            f"{SCRIPT}.gitlab.delete_remote_branch",
            side_effect=GitlabError("protected", response_code=403),
        ),
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.closed_mrs == 1
    assert stats.deleted_branches == 0
    assert stats.errors == 1


def test_branch_404_is_success() -> None:
    """Already-deleted branches do not count as errors."""
    mr = _mr()
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=MagicMock()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[mr]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[]),
        patch(f"{SCRIPT}.gitlab.add_merge_request_note"),
        patch(f"{SCRIPT}.gitlab.close_merge_request"),
        patch(
            f"{SCRIPT}.gitlab.delete_remote_branch",
            side_effect=GitlabError("not found", response_code=404),
        ),
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.closed_mrs == 1
    assert stats.deleted_branches == 1
    assert stats.errors == 0


def test_already_closed_mr_404_is_success() -> None:
    """A 404 on close is treated as already closed."""
    mr = _mr()
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=MagicMock()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[mr]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[]),
        patch(f"{SCRIPT}.gitlab.add_merge_request_note"),
        patch(
            f"{SCRIPT}.gitlab.close_merge_request",
            side_effect=GitlabError("not found", response_code=404),
        ),
        patch(f"{SCRIPT}.gitlab.delete_remote_branch") as delete,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.closed_mrs == 1
    delete.assert_called_once()


def test_deletes_orphaned_stale_branch() -> None:
    """Branches with no open MR and an old tip commit are deleted."""
    orphan = _branch(name=f"{BRANCH_PREFIX}orphan-deadbeef0001", commit_id=ORPHAN_SHA)
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=_project()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[orphan]),
        patch(f"{SCRIPT}.gitlab.delete_remote_branch") as delete,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.deleted_branches == 1
    delete.assert_called_once()
    assert delete.call_args.args[2] == orphan.name


def test_skips_leftover_branch_matching_default_tip() -> None:
    """A claim-only branch still pointing at main is not swept as an orphan.

    create-advisory pushes the branch at origin/main before it has advisory
    commits, so the tip date is main's and can be older than 48h.
    """
    claim = _branch(
        name=f"{BRANCH_PREFIX}claim-deadbeef0001",
        commit_id=MAIN_SHA,
        committed_date=OLD,
    )
    project = _project()
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=project),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[claim]),
        patch(f"{SCRIPT}.gitlab.delete_remote_branch") as delete,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.deleted_branches == 0
    assert stats.skipped_branches == 1
    delete.assert_not_called()
    project.branches.get.assert_called_once_with("main")
    project.repository_merge_base.assert_not_called()


def test_skips_leftover_branch_whose_tip_is_ancestor_of_main() -> None:
    """A claim at an older main SHA is still claim-only after main moves.

    create-advisory treats a tip that is an ancestor of origin/main as
    claim-only. The leftover sweep must do the same so an in-flight claim
    is not deleted when another advisory merges during the claim window.
    """
    claim = _branch(
        name=f"{BRANCH_PREFIX}claim-deadbeef0001",
        commit_id=OLD_MAIN_SHA,
        committed_date=OLD,
    )
    project = _project()
    project.repository_merge_base.return_value = {"id": OLD_MAIN_SHA}
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=project),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[claim]),
        patch(f"{SCRIPT}.gitlab.delete_remote_branch") as delete,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.deleted_branches == 0
    assert stats.skipped_branches == 1
    delete.assert_not_called()
    project.repository_merge_base.assert_called_once_with(["main", OLD_MAIN_SHA])


def test_skips_leftover_when_merge_base_fails() -> None:
    """Do not delete leftovers when GitLab cannot tell if the tip is on main."""
    orphan = _branch(name=f"{BRANCH_PREFIX}orphan-deadbeef0001", commit_id=ORPHAN_SHA)
    project = _project()
    project.repository_merge_base.side_effect = GitlabError("boom", response_code=500)
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=project),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[orphan]),
        patch(f"{SCRIPT}.gitlab.delete_remote_branch") as delete,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.deleted_branches == 0
    delete.assert_not_called()


def test_skips_leftover_sweep_when_default_branch_missing() -> None:
    """Do not delete leftovers when the default branch tip cannot be compared."""
    orphan = _branch(name=f"{BRANCH_PREFIX}orphan-deadbeef0001", commit_id=ORPHAN_SHA)
    project = MagicMock()
    project.default_branch = "main"
    project.branches.get.side_effect = GitlabError("not found", response_code=404)
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=project),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[orphan]),
        patch(f"{SCRIPT}.gitlab.delete_remote_branch") as delete,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.deleted_branches == 0
    delete.assert_not_called()


def test_skips_orphan_with_open_mr() -> None:
    """An advisory branch still attached to an open MR is not swept."""
    mr = _mr(created_at=FRESH)
    branch = _branch(name=mr.source_branch)
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=MagicMock()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[mr]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[branch]),
        patch(f"{SCRIPT}.gitlab.delete_remote_branch") as delete,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.deleted_branches == 0
    delete.assert_not_called()


def test_skips_leftover_branch_without_digest() -> None:
    """Leftover branches with the prefix but no 12-hex suffix are not deleted."""
    lookalike = _branch(name=f"{BRANCH_PREFIX}releng-fix", commit_id=ORPHAN_SHA)
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=_project()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[lookalike]),
        patch(f"{SCRIPT}.gitlab.delete_remote_branch") as delete,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.deleted_branches == 0
    delete.assert_not_called()


def test_skips_protected_and_main_branches() -> None:
    """Protected konflux-advisory branches and main are never deleted."""
    protected = _branch(name=f"{BRANCH_PREFIX}protected-deadbeef0001", protected=True)
    main_branch = _branch(name="main")
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=MagicMock()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[protected, main_branch]),
        patch(f"{SCRIPT}.gitlab.delete_remote_branch") as delete,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.deleted_branches == 0
    delete.assert_not_called()


def test_max_close_caps_mr_closes() -> None:
    """--max-close stops after that many successful closes."""
    first = _mr(iid=1, source_branch=f"{BRANCH_PREFIX}one-aaaaaaaaaaaa")
    second = _mr(iid=2, source_branch=f"{BRANCH_PREFIX}two-bbbbbbbbbbbb")
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=MagicMock()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[first, second]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[]),
        patch(f"{SCRIPT}.gitlab.add_merge_request_note"),
        patch(f"{SCRIPT}.gitlab.close_merge_request") as close,
        patch(f"{SCRIPT}.gitlab.delete_remote_branch"),
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config(max_close=1))
    assert stats.closed_mrs == 1
    assert stats.skipped_mrs == 1
    close.assert_called_once_with(first)


def test_run_continues_after_one_mount_fails(tmp_path: Path) -> None:
    """A failure loading one secret does not skip the remaining mounts."""
    good = _secret(tmp_path, "good")
    bad = tmp_path / "bad"
    bad.mkdir()
    with (
        patch(f"{SCRIPT}.gitlab.client_from_credentials", return_value=MagicMock()),
        patch(
            f"{SCRIPT}.cleanup_repository", return_value=CleanupStats(closed_mrs=2)
        ) as cleanup,
    ):
        stats = run([bad, good], _config())
    assert stats.closed_mrs == 2
    assert stats.errors == 1
    cleanup.assert_called_once()


def test_main_dry_run_and_error_status(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """main() wires flags into run() and exits 0 even when items failed."""
    secret = _secret(tmp_path)
    monkeypatch.delenv("CA_CERT_PATH", raising=False)
    with (
        patch(f"{SCRIPT}.authentication.setup_ca_cert") as setup_ca,
        patch(f"{SCRIPT}.run", return_value=CleanupStats()) as mock_run,
    ):
        assert main(["--secret-mount", str(secret), "--dry-run", "--no-comment"]) == 0
    setup_ca.assert_called_once()
    assert mock_run.call_args.args[1].dry_run is True
    assert mock_run.call_args.args[1].comment is False
    with patch(f"{SCRIPT}.run", return_value=CleanupStats(errors=3)):
        assert main(["--secret-mount", str(secret)]) == 0


def test_package_and_module_entrypoints_import() -> None:
    """The package and ``python -m`` entry import the same ``main``."""
    import release_service_utils.scripts.cleanup_stale_advisory_mrs as pkg
    import release_service_utils.scripts.cleanup_stale_advisory_mrs.__main__ as entry

    assert pkg.main is entry.main


def test_parse_gitlab_datetime_naive_is_utc() -> None:
    """Timestamps without a timezone are treated as UTC."""
    parsed = parse_gitlab_datetime("2026-11-09T00:00:00")
    assert parsed == datetime(2026, 11, 9, tzinfo=timezone.utc)


def test_parse_args_rejects_negative_max_close() -> None:
    """--max-close must be zero or greater."""
    with pytest.raises(SystemExit):
        parse_args(["--secret-mount", "/mnt/secret", "--max-close", "-1"])


def test_parse_args_rejects_empty_branch_prefix() -> None:
    """--branch-prefix must not be empty."""
    with pytest.raises(SystemExit):
        parse_args(["--secret-mount", "/mnt/secret", "--branch-prefix", ""])


def test_parse_args_rejects_empty_title_prefix() -> None:
    """--title-prefix must not be empty."""
    with pytest.raises(SystemExit):
        parse_args(["--secret-mount", "/mnt/secret", "--title-prefix", ""])


def test_commit_field_none_and_empty() -> None:
    """Missing commits and empty fields yield None."""
    assert _commit_field(None, "id") is None
    assert _commit_field({}, "id") is None
    commit = MagicMock()
    commit.id = ""
    commit.authored_date = FRESH
    assert _commit_field(commit, "id", "authored_date") == FRESH


def test_delete_branch_refuses_protected_names() -> None:
    """main/master and empty names are never deleted."""
    client = MagicMock()
    assert (
        _delete_branch(
            client, "g/r", "main", dry_run=False, never_delete=NEVER_DELETE_BRANCHES
        )
        is False
    )
    assert (
        _delete_branch(client, "g/r", "", dry_run=False, never_delete=NEVER_DELETE_BRANCHES)
        is False
    )


def test_delete_branch_generic_error_is_failure() -> None:
    """Non-GitLab exceptions while deleting a branch count as failure."""
    with patch(f"{SCRIPT}.gitlab.delete_remote_branch", side_effect=RuntimeError("boom")):
        assert (
            _delete_branch(
                MagicMock(),
                "g/r",
                "konflux-advisory-x-deadbeef0001",
                dry_run=False,
                never_delete=NEVER_DELETE_BRANCHES,
            )
            is False
        )


def test_comment_failure_still_closes() -> None:
    """A failed comment after close does not fail the run."""
    mr = _mr()
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=MagicMock()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[mr]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[]),
        patch(
            f"{SCRIPT}.gitlab.add_merge_request_note",
            side_effect=RuntimeError("note failed"),
        ),
        patch(f"{SCRIPT}.gitlab.close_merge_request") as close,
        patch(f"{SCRIPT}.gitlab.delete_remote_branch"),
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.closed_mrs == 1
    close.assert_called_once_with(mr)


def test_close_generic_error_skips_branch_delete() -> None:
    """A non-GitLab close error does not delete the source branch."""
    mr = _mr()
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=MagicMock()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[mr]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[]),
        patch(f"{SCRIPT}.gitlab.add_merge_request_note") as comment,
        patch(f"{SCRIPT}.gitlab.close_merge_request", side_effect=RuntimeError("boom")),
        patch(f"{SCRIPT}.gitlab.delete_remote_branch") as delete,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.closed_mrs == 0
    assert stats.errors == 1
    comment.assert_not_called()
    delete.assert_not_called()


def test_get_project_failure_is_counted() -> None:
    """A project lookup failure increments errors and does not raise."""
    with patch(f"{SCRIPT}.gitlab.get_project", side_effect=RuntimeError("boom")):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.errors == 1
    assert stats.closed_mrs == 0


def test_list_merge_requests_failure_is_counted() -> None:
    """A merge-request list failure increments errors and does not raise."""
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=MagicMock()),
        patch(
            f"{SCRIPT}.gitlab.iter_open_merge_requests",
            side_effect=RuntimeError("boom"),
        ),
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.errors == 1


def test_skips_unparseable_created_at() -> None:
    """MRs with a bad created_at are skipped rather than closed."""
    mr = _mr(created_at="not-a-date")
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=MagicMock()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[mr]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[]),
        patch(f"{SCRIPT}.gitlab.close_merge_request") as close,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.skipped_mrs == 1
    assert stats.closed_mrs == 0
    close.assert_not_called()


def test_list_branches_failure_is_counted() -> None:
    """A branch list failure increments errors after MRs were processed."""
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=MagicMock()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[]),
        patch(f"{SCRIPT}.gitlab.iter_branches", side_effect=RuntimeError("boom")),
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.errors == 1


def test_skips_leftover_in_never_delete() -> None:
    """Leftover branches listed in never_delete are not deleted."""
    name = f"{BRANCH_PREFIX}keep-deadbeef0001"
    leftover = _branch(name=name, commit_id=ORPHAN_SHA)
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=_project()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[leftover]),
        patch(f"{SCRIPT}.gitlab.delete_remote_branch") as delete,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config(never_delete=frozenset({name})))
    assert stats.skipped_branches == 1
    delete.assert_not_called()


def test_skips_leftover_without_commit_sha() -> None:
    """Leftover branches with no tip SHA are not deleted."""
    leftover = _branch(name=f"{BRANCH_PREFIX}orphan-deadbeef0001")
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=_project()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[leftover]),
        patch(f"{SCRIPT}.gitlab.delete_remote_branch") as delete,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.deleted_branches == 0
    delete.assert_not_called()


def test_skips_leftover_without_commit_date() -> None:
    """Leftover branches with a SHA but no commit date are not deleted."""
    leftover = MagicMock()
    leftover.name = f"{BRANCH_PREFIX}orphan-deadbeef0001"
    leftover.protected = False
    leftover.commit = {"id": ORPHAN_SHA}
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=_project()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[leftover]),
        patch(f"{SCRIPT}.gitlab.delete_remote_branch") as delete,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.deleted_branches == 0
    delete.assert_not_called()


def test_skips_leftover_with_unparseable_commit_date() -> None:
    """Leftover branches with a bad tip date are not deleted."""
    leftover = _branch(
        name=f"{BRANCH_PREFIX}orphan-deadbeef0001",
        commit_id=ORPHAN_SHA,
        committed_date="not-a-date",
    )
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=_project()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[leftover]),
        patch(f"{SCRIPT}.gitlab.delete_remote_branch") as delete,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.deleted_branches == 0
    delete.assert_not_called()


def test_skips_fresh_leftover_branch() -> None:
    """Recently updated leftover branches are not deleted."""
    leftover = _branch(
        name=f"{BRANCH_PREFIX}orphan-deadbeef0001",
        commit_id=ORPHAN_SHA,
        committed_date=FRESH,
    )
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=_project()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[leftover]),
        patch(f"{SCRIPT}.gitlab.delete_remote_branch") as delete,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.skipped_branches == 1
    delete.assert_not_called()


def test_leftover_delete_failure_is_counted() -> None:
    """A failed leftover-branch delete increments errors and continues."""
    leftover = _branch(name=f"{BRANCH_PREFIX}orphan-deadbeef0001", commit_id=ORPHAN_SHA)
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=_project()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[leftover]),
        patch(
            f"{SCRIPT}.gitlab.delete_remote_branch",
            side_effect=GitlabError("protected", response_code=403),
        ),
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.deleted_branches == 0
    assert stats.errors == 1


def test_leftover_skips_when_open_mr_appears_after_listing() -> None:
    """A leftover branch is kept when create-advisory opens an MR during the run."""
    leftover = _branch(name=f"{BRANCH_PREFIX}orphan-deadbeef0001", commit_id=ORPHAN_SHA)
    opened = _mr(iid=9, source_branch=leftover.name)
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=_project()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[leftover]),
        patch(
            f"{SCRIPT}.gitlab.find_open_merge_request_by_source_branch",
            return_value=opened,
        ),
        patch(f"{SCRIPT}.gitlab.delete_remote_branch") as delete,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.deleted_branches == 0
    assert stats.skipped_branches == 1
    assert stats.errors == 0
    delete.assert_not_called()


def test_leftover_skips_when_open_mr_lookup_fails() -> None:
    """A leftover branch is kept when the live MR lookup fails."""
    leftover = _branch(name=f"{BRANCH_PREFIX}orphan-deadbeef0001", commit_id=ORPHAN_SHA)
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=_project()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[leftover]),
        patch(
            f"{SCRIPT}.gitlab.find_open_merge_request_by_source_branch",
            side_effect=GitlabError("boom", response_code=500),
        ),
        patch(f"{SCRIPT}.gitlab.delete_remote_branch") as delete,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.deleted_branches == 0
    assert stats.errors == 1
    delete.assert_not_called()


def test_close_skips_branch_delete_when_another_open_mr_uses_it() -> None:
    """Closing one stale MR does not delete a branch another open MR still uses."""
    stale = _mr(iid=1)
    later = _mr(iid=2, source_branch=stale.source_branch)
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=MagicMock()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[stale]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[]),
        patch(f"{SCRIPT}.gitlab.add_merge_request_note"),
        patch(f"{SCRIPT}.gitlab.close_merge_request"),
        patch(
            f"{SCRIPT}.gitlab.find_open_merge_request_by_source_branch",
            return_value=later,
        ),
        patch(f"{SCRIPT}.gitlab.delete_remote_branch") as delete,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.closed_mrs == 1
    assert stats.deleted_branches == 0
    assert stats.skipped_branches == 1
    assert stats.errors == 0
    delete.assert_not_called()


def test_close_deletes_branch_when_only_remaining_mr_is_a_fork() -> None:
    """A fork MR with the same source_branch name does not retain the target branch."""
    stale = _mr(iid=1)
    fork = _mr(iid=2, source_branch=stale.source_branch, source_project_id=99)
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=MagicMock()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[stale]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[]),
        patch(f"{SCRIPT}.gitlab.add_merge_request_note"),
        patch(f"{SCRIPT}.gitlab.close_merge_request"),
        patch(
            f"{SCRIPT}.gitlab.find_open_merge_request_by_source_branch",
            return_value=fork,
        ),
        patch(f"{SCRIPT}.gitlab.delete_remote_branch") as delete,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.closed_mrs == 1
    assert stats.deleted_branches == 1
    delete.assert_called_once()
    assert delete.call_args.args[2] == stale.source_branch


def test_close_skips_branch_delete_when_open_mr_lookup_fails() -> None:
    """A failed live MR lookup after close does not delete the source branch."""
    mr = _mr()
    with (
        patch(f"{SCRIPT}.gitlab.get_project", return_value=MagicMock()),
        patch(f"{SCRIPT}.gitlab.iter_open_merge_requests", return_value=[mr]),
        patch(f"{SCRIPT}.gitlab.iter_branches", return_value=[]),
        patch(f"{SCRIPT}.gitlab.add_merge_request_note"),
        patch(f"{SCRIPT}.gitlab.close_merge_request"),
        patch(
            f"{SCRIPT}.gitlab.find_open_merge_request_by_source_branch",
            side_effect=RuntimeError("boom"),
        ),
        patch(f"{SCRIPT}.gitlab.delete_remote_branch") as delete,
    ):
        stats = cleanup_repository(MagicMock(), "g/r", _config())
    assert stats.closed_mrs == 1
    assert stats.deleted_branches == 0
    assert stats.errors == 1
    delete.assert_not_called()
