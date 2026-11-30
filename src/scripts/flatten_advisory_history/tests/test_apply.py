"""Apply-procedure tests: backup, push, cherry-pick, close-mrs, list-leftovers."""

from __future__ import annotations

import argparse
import shlex
import subprocess
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from gitlab.exceptions import GitlabError

from release_service_utils.scripts.flatten_advisory_history.flatten_advisory_history import (
    CLOSE_COMMENT,
    TOKEN_ENV,
    _amend_non_add_paper_trail,
    _cherry_pick,
    _leftover_branch_name,
    _leftover_tag_name,
    _push_main,
    cmd_close_mrs,
    cmd_list_leftovers,
    ensure_merge_request_sha,
    leftover_delete_command,
    main,
    require_published_preview,
)
from release_service_utils.scripts.flatten_advisory_history.gitops import (
    REF_CUTOVER_MAIN,
    REF_EXPECTED_MAIN,
    REF_FIRST_SQUASHED_ADD,
    REF_PREVIEW,
    REF_SNAPSHOT,
    CommitInfo,
    DirtyWorktreeError,
    FlattenError,
    LeaseFailureError,
    MissingRefError,
    OctopusMergeError,
    ProtectionError,
    TreeMismatchError,
    force_lease_push_ci_skip,
    rev_parse,
    run_git,
)
from release_service_utils.scripts.flatten_advisory_history.rewrite import PaperTrailConfig

from .conftest import GitHarness, linear_history, rewrite_cli

PKG = "release_service_utils.scripts.flatten_advisory_history"
STAMP = "2026-11-20T140530Z"
STAMP_RETRY = "2026-11-20T140531Z"


def _readme() -> str:
    """Return the flatten README text."""
    path = Path(__file__).resolve().parents[1] / "README.md"
    return path.read_text(encoding="utf-8")


def _args(repo: Path) -> argparse.Namespace:
    """Return CLI args for internal cherry-pick / push-main helpers."""
    return argparse.Namespace(repo=repo, skip_mr_lookup=True)


def _publish_preview(harness: GitHarness, origin: Path) -> tuple[str, str]:
    """Rewrite, force-push preview to origin/main, and record cutover refs."""
    harness.add_origin(origin)
    assert rewrite_cli(harness.path) == 0
    snapshot = rev_parse(harness.path, REF_SNAPSHOT)
    preview = rev_parse(harness.path, REF_PREVIEW)
    harness.git("push", "--force", "origin", f"{REF_PREVIEW}:refs/heads/main")
    harness.git("fetch", "origin")
    run_git(harness.path, ["update-ref", REF_CUTOVER_MAIN, snapshot])
    run_git(harness.path, ["update-ref", REF_EXPECTED_MAIN, preview])
    return snapshot, preview


def _mr(
    *,
    iid: int,
    sha: str,
    source_branch: str,
    target_branch: str = "main",
    source_project_id: int = 7,
) -> MagicMock:
    """Return a GitLab merge-request mock."""
    merge_request = MagicMock()
    merge_request.target_branch = target_branch
    merge_request.sha = sha
    merge_request.iid = iid
    merge_request.source_branch = source_branch
    merge_request.source_project_id = source_project_id
    merge_request.notes.create = MagicMock()
    return merge_request


def _run_close_mrs(
    harness: GitHarness,
    merge_requests: list[object],
    *,
    project_id: int = 7,
    delete_side_effect: object | None = None,
) -> tuple[int, MagicMock, MagicMock, MagicMock]:
    """Run close-mrs with GitLab API mocks. Return rc, close, delete, client."""
    args = MagicMock()
    args.repo = harness.path
    args.command = "close-mrs"
    args.source_ref = "origin/main"
    creds = MagicMock()
    creds.git_repo = "git@gitlab.example.com:releng/advisories.git"
    creds.gitlab_host = "gitlab.example.com"
    creds.access_token = "tok"
    client = MagicMock()
    project = MagicMock()
    project.id = project_id
    close = MagicMock()
    delete = MagicMock()
    if delete_side_effect is not None:
        delete.side_effect = delete_side_effect
    with (
        patch(f"{PKG}.flatten_advisory_history.gitlab_auth_from_args", return_value=creds),
        patch(f"{PKG}.flatten_advisory_history.gitlab.client", return_value=client),
        patch(f"{PKG}.flatten_advisory_history.gitlab.get_project", return_value=project),
        patch(
            f"{PKG}.flatten_advisory_history.gitlab.iter_open_merge_requests",
            return_value=merge_requests,
        ),
        patch(f"{PKG}.flatten_advisory_history.gitlab.close_merge_request", close),
        patch(f"{PKG}.flatten_advisory_history.gitlab.delete_remote_branch", delete),
    ):
        rc = cmd_close_mrs(args)
    return rc, close, delete, client


def test_backup_create_only_and_not_head(harness: GitHarness, tmp_path: Path) -> None:
    """Backup argv is snapshot:refs/heads/<archive>, not HEAD, not push_new_branch."""
    linear_history(harness)
    bare = tmp_path / "origin.git"
    harness.add_origin(bare)
    calls: list[list[str]] = []
    real = run_git
    archive = f"archive/pre-flatten-{STAMP}"

    def spy(repo: Path, args: list[str] | tuple[str, ...], **kwargs: object) -> object:
        calls.append(list(args))
        return real(repo, args, **kwargs)

    with (
        patch(f"{PKG}.gitops.run_git", side_effect=spy),
        patch("release_service_utils.helpers.vcs.git.push_new_branch") as push_new,
        patch(f"{PKG}.flatten_advisory_history.utc_now_stamp", return_value=STAMP),
    ):
        rc = main(["--repo", str(harness.path), "backup"])
    assert rc == 0
    push_new.assert_not_called()
    push_calls = [c for c in calls if c[:1] == ["push"]]
    assert push_calls
    argv = push_calls[0]
    assert f"{REF_SNAPSHOT}:refs/heads/{archive}" in argv
    assert not any(a.startswith("HEAD:") for a in argv)
    assert f"--force-with-lease=refs/heads/{archive}:" in argv
    assert "-o" in argv and "ci.skip" in argv
    with patch(f"{PKG}.flatten_advisory_history.utc_now_stamp", return_value=STAMP):
        rc = main(["--repo", str(harness.path), "backup"])
    assert rc != 0
    with patch(f"{PKG}.flatten_advisory_history.utc_now_stamp", return_value=STAMP_RETRY):
        rc = main(["--repo", str(harness.path), "backup"])
    assert rc == 0
    assert rev_parse(harness.path, REF_EXPECTED_MAIN) == rev_parse(harness.path, REF_SNAPSHOT)


def test_push_topic_create_only_preview_refspec(harness: GitHarness, tmp_path: Path) -> None:
    """Push-topic argv is refs/flatten/preview:refs/heads/<topic>, not HEAD."""
    linear_history(harness)
    bare = tmp_path / "origin.git"
    harness.add_origin(bare)
    assert rewrite_cli(harness.path) == 0
    calls: list[list[str]] = []
    real = run_git
    topic = f"flatten/{STAMP}"

    def spy(repo: Path, args: list[str] | tuple[str, ...], **kwargs: object) -> object:
        calls.append(list(args))
        return real(repo, args, **kwargs)

    with (
        patch(f"{PKG}.gitops.run_git", side_effect=spy),
        patch("release_service_utils.helpers.vcs.git.push_new_branch") as push_new,
        patch(f"{PKG}.flatten_advisory_history.utc_now_stamp", return_value=STAMP),
    ):
        rc = main(["--repo", str(harness.path), "push-topic"])
    assert rc == 0
    push_new.assert_not_called()
    argv = [c for c in calls if c[:1] == ["push"]][0]
    assert f"{REF_PREVIEW}:refs/heads/{topic}" in argv
    assert "preview:main" not in " ".join(argv)
    assert not any(a.startswith("HEAD:") for a in argv)
    assert "-o" in argv and "ci.skip" in argv
    with patch(f"{PKG}.flatten_advisory_history.utc_now_stamp", return_value=STAMP):
        rc = main(["--repo", str(harness.path), "push-topic"])
    assert rc != 0
    with patch(f"{PKG}.flatten_advisory_history.utc_now_stamp", return_value=STAMP_RETRY):
        rc = main(["--repo", str(harness.path), "push-topic"])
    assert rc == 0


def test_push_main_argv_has_ci_skip_and_full_refspec(
    harness: GitHarness, tmp_path: Path
) -> None:
    """Push-main includes -o ci.skip, force-with-lease, and preview:refs/heads/main."""
    linear_history(harness)
    bare = tmp_path / "origin.git"
    harness.add_origin(bare)
    assert rewrite_cli(harness.path) == 0
    expected = rev_parse(harness.path, REF_SNAPSHOT)
    calls: list[list[str]] = []
    real = run_git

    def spy(repo: Path, args: list[str] | tuple[str, ...], **kwargs: object) -> object:
        calls.append(list(args))
        return real(repo, args, **kwargs)

    with patch(f"{PKG}.gitops.run_git", side_effect=spy):
        rc = _push_main(_args(harness.path))
    assert rc == 0
    argv = [c for c in calls if c[:1] == ["push"]][0]
    joined = " ".join(argv)
    assert "-o" in argv and "ci.skip" in argv
    assert f"--force-with-lease=refs/heads/main:{expected}" in argv
    assert f"{REF_PREVIEW}:refs/heads/main" in argv
    assert "preview:main" not in joined
    assert "[ci skip]" not in joined
    assert rev_parse(harness.path, REF_EXPECTED_MAIN) == rev_parse(harness.path, REF_PREVIEW)


def test_push_main_lease_failure_says_rerun_apply_main(
    harness: GitHarness, tmp_path: Path
) -> None:
    """Lease failure tells the caller to re-run apply-main."""
    linear_history(harness)
    bare = tmp_path / "origin.git"
    harness.add_origin(bare)
    assert rewrite_cli(harness.path) == 0
    harness.add_advisory("race", "1000000999")
    harness.git("push", "origin", "main")
    expected_before = rev_parse(harness.path, REF_EXPECTED_MAIN)
    with pytest.raises(LeaseFailureError, match="apply-main"):
        _push_main(_args(harness.path))
    assert rev_parse(harness.path, REF_EXPECTED_MAIN) == expected_before
    missing = run_git(
        harness.path,
        ["show-ref", "--verify", "--quiet", REF_CUTOVER_MAIN],
        check=False,
    )
    assert missing.returncode != 0


def _push_called_process_error(stderr: str) -> subprocess.CalledProcessError:
    """Return a git-push CalledProcessError with *stderr*."""
    return subprocess.CalledProcessError(
        1,
        ["git", "push"],
        output="",
        stderr=stderr,
    )


def test_force_lease_push_generic_failure_is_not_lease(harness: GitHarness) -> None:
    """Auth/network 'failed to push some refs' is not a lease failure."""
    err = _push_called_process_error(
        "fatal: Authentication failed\nerror: failed to push some refs to origin\n"
    )
    with patch(
        f"{PKG}.gitops.run_git",
        side_effect=err,
    ):
        with pytest.raises(FlattenError) as caught:
            force_lease_push_ci_skip(
                harness.path,
                source=REF_PREVIEW,
                dest_branch="main",
                expected="abc",
            )
    assert not isinstance(caught.value, LeaseFailureError)
    assert "wait-train" not in str(caught.value)


def test_force_lease_push_stale_info_is_lease_failure(harness: GitHarness) -> None:
    """Only stale-info is classified as a lease failure."""
    err = _push_called_process_error(
        "! [rejected] main -> main (stale info)\nerror: failed to push some refs to origin\n"
    )
    with patch(f"{PKG}.gitops.run_git", side_effect=err):
        with pytest.raises(LeaseFailureError, match="apply-main"):
            force_lease_push_ci_skip(
                harness.path,
                source=REF_PREVIEW,
                dest_branch="main",
                expected="abc",
            )


def test_force_lease_push_protected_branch_is_protection_error(harness: GitHarness) -> None:
    """A protected-branch rejection is not a lease-failure recovery path."""
    err = _push_called_process_error(
        "remote: GitLab: You are not allowed to force push code to a protected branch\n"
        "error: failed to push some refs to origin\n"
    )
    with patch(f"{PKG}.gitops.run_git", side_effect=err):
        with pytest.raises(ProtectionError, match="Allowed to force push"):
            force_lease_push_ci_skip(
                harness.path,
                source=REF_PREVIEW,
                dest_branch="main",
                expected="abc",
            )


def test_push_main_without_expected_main_fails(harness: GitHarness) -> None:
    """Push-main without expected-main fails; backup/rewrite create it."""
    linear_history(harness)
    with pytest.raises(MissingRefError):
        _push_main(_args(harness.path))
    assert rewrite_cli(harness.path) == 0
    assert rev_parse(harness.path, REF_EXPECTED_MAIN) == rev_parse(harness.path, REF_SNAPSHOT)


def test_push_main_success_points_expected_main_at_preview(
    harness: GitHarness, tmp_path: Path
) -> None:
    """A successful push-main sets expected-main to preview, not the lease SHA.

    The lease SHA is kept on cutover-main for undo. A later apply-main in this
    clone is refused so post-cutover commits keep their published SHAs.
    """
    linear_history(harness)
    bare = tmp_path / "origin.git"
    harness.add_origin(bare)
    assert rewrite_cli(harness.path) == 0
    snapshot = rev_parse(harness.path, REF_SNAPSHOT)
    preview = rev_parse(harness.path, REF_PREVIEW)
    assert rev_parse(harness.path, REF_EXPECTED_MAIN) == snapshot
    rc = _push_main(_args(harness.path))
    assert rc == 0
    assert rev_parse(harness.path, REF_EXPECTED_MAIN) == preview
    assert rev_parse(harness.path, REF_CUTOVER_MAIN) == snapshot


def test_cherry_pick_refuses_after_successful_cutover(
    harness: GitHarness, tmp_path: Path
) -> None:
    """apply-main must not rewrite commits that landed on the published main."""
    linear_history(harness)
    bare = tmp_path / "origin.git"
    harness.add_origin(bare)
    assert rewrite_cli(harness.path) == 0
    assert _push_main(_args(harness.path)) == 0
    harness.git("checkout", "main")
    harness.git("reset", "--hard", "origin/main")
    harness.add_advisory("after-push", "1000000999")
    harness.git("push", "origin", "main")
    with pytest.raises(FlattenError, match="already published a cutover"):
        _cherry_pick(_args(harness.path))
    assert main(["--repo", str(harness.path), "apply-main", "--skip-mr-lookup"]) == 1


def test_rewrite_refuses_after_successful_cutover(harness: GitHarness, tmp_path: Path) -> None:
    """A clone that already cut over cannot start another rewrite."""
    linear_history(harness)
    bare = tmp_path / "origin.git"
    harness.add_origin(bare)
    assert rewrite_cli(harness.path) == 0
    assert _push_main(_args(harness.path)) == 0
    assert main(["--repo", str(harness.path), "rewrite", "--skip-mr-lookup"]) == 1


def test_cherry_pick_refuses_when_origin_main_equals_preview(
    harness: GitHarness, tmp_path: Path
) -> None:
    """Cherry-pick refuses when origin/main is already the unpublished preview."""
    linear_history(harness)
    harness.add_origin(tmp_path / "origin.git")
    assert rewrite_cli(harness.path) == 0
    harness.git("push", "--force", "origin", f"{REF_PREVIEW}:refs/heads/main")
    harness.git("fetch", "origin")
    with pytest.raises(FlattenError, match="already equals preview"):
        _cherry_pick(_args(harness.path))


def test_cherry_pick_refuses_replaced_origin_main(harness: GitHarness, tmp_path: Path) -> None:
    """Cherry-pick aborts when origin/main is no longer a first-parent descendant."""
    linear_history(harness)
    bare = tmp_path / "origin.git"
    harness.add_origin(bare)
    assert rewrite_cli(harness.path) == 0
    harness.git("checkout", "--orphan", "unrelated")
    harness.git("rm", "-rf", ".", check=False)
    harness.commit_files("unrelated root", {"OTHER.md": "other\n"}, "1000000999")
    harness.git("push", "--force", "origin", "HEAD:refs/heads/main")
    harness.git("checkout", "--detach", REF_PREVIEW)
    harness.git("reset", "--hard")
    with pytest.raises(FlattenError, match="first-parent"):
        _cherry_pick(_args(harness.path))


def test_cherry_pick_keeps_originally_empty_commit(
    harness: GitHarness, tmp_path: Path
) -> None:
    """An empty commit that lands after the snapshot is preserved."""
    linear_history(harness)
    bare = tmp_path / "origin.git"
    harness.add_origin(bare)
    assert rewrite_cli(harness.path) == 0
    harness.git(
        "commit",
        "--allow-empty",
        "-m",
        "chore: empty note",
        env={
            "GIT_AUTHOR_DATE": "1000000999",
            "GIT_COMMITTER_DATE": "1000000999",
        },
    )
    harness.git("push", "origin", "main")
    assert _cherry_pick(_args(harness.path)) == 0
    preview = rev_parse(harness.path, REF_PREVIEW)
    msg = run_git(harness.path, ["log", "-1", "--format=%s", preview]).stdout
    assert "empty note" in msg


def test_cherry_pick_replays_post_snapshot_add(harness: GitHarness, tmp_path: Path) -> None:
    """A post-snapshot add lands as a normal add, not folded into the checkpoint."""
    linear_history(harness)
    bare = tmp_path / "origin.git"
    harness.add_origin(bare)
    assert rewrite_cli(harness.path) == 0
    preview_before = rev_parse(harness.path, REF_PREVIEW)
    harness.add_advisory("race", "1000000999")
    harness.git("push", "origin", "main")
    rc = _cherry_pick(_args(harness.path))
    assert rc == 0
    preview = rev_parse(harness.path, REF_PREVIEW)
    origin_main = rev_parse(harness.path, "origin/main")
    assert run_git(harness.path, ["diff", "origin/main", preview]).stdout.strip() == ""
    assert rev_parse(harness.path, REF_EXPECTED_MAIN) == origin_main
    assert preview != preview_before
    msg = run_git(harness.path, ["log", "-1", "--format=%s", preview]).stdout
    assert "new advisory for race" in msg
    assert "flatten checkpoint" not in msg


def test_cherry_pick_first_parent_merge_once(harness: GitHarness, tmp_path: Path) -> None:
    """Stage-shaped window: konflux-advisory merge is picked once with -m 1."""
    harness.initial_commit()
    harness.add_advisory("base", "1000000100")
    bare = tmp_path / "origin.git"
    harness.add_origin(bare)
    assert rewrite_cli(harness.path) == 0
    inner, merge = harness.merge_add(
        "race",
        inner_date="1000000200",
        merge_date="1000000250",
        digest="abcdabcdabcd",
    )
    harness.docs_merge("1000000300")
    harness.git("push", "origin", "main")
    calls: list[list[str]] = []
    real = run_git

    def spy(repo: Path, args: list[str] | tuple[str, ...], **kwargs: object) -> object:
        calls.append(list(args))
        return real(repo, args, **kwargs)

    with patch(f"{PKG}.gitops.run_git", side_effect=spy):
        rc = _cherry_pick(_args(harness.path))
    assert rc == 0
    cherry = [c for c in calls if c[:1] == ["cherry-pick"]]
    assert cherry
    assert not any(len(c) >= 2 and ".." in c[-1] for c in cherry)
    merge_picks = [c for c in cherry if "-m" in c]
    assert merge_picks
    for argv in merge_picks:
        assert argv[argv.index("-m") + 1] == "1"
    assert any(argv[-1] == merge for argv in merge_picks)
    assert any("--committer-date-is-author-date" in c for c in cherry)
    picked_shas = [c[-1] for c in cherry]
    assert merge in picked_shas
    assert inner not in picked_shas
    preview = rev_parse(harness.path, REF_PREVIEW)
    assert run_git(harness.path, ["diff", "origin/main", preview]).stdout.strip() == ""
    docs_tip = run_git(harness.path, ["log", "-1", "--format=%P", preview]).stdout.split()
    assert len(docs_tip) == 1


def test_cherry_pick_rerun_picks_only_new_commits(harness: GitHarness, tmp_path: Path) -> None:
    """A second cherry-pick after origin/main moved only applies the new window."""
    linear_history(harness)
    bare = tmp_path / "origin.git"
    harness.add_origin(bare)
    assert rewrite_cli(harness.path) == 0
    harness.add_advisory("race-1", "1000000999")
    harness.git("push", "origin", "main")
    rc = _cherry_pick(_args(harness.path))
    assert rc == 0
    preview_after_first = rev_parse(harness.path, REF_PREVIEW)
    harness.git("checkout", "main")
    harness.add_advisory("race-2", "1000001000")
    harness.git("push", "origin", "main")
    rc = _cherry_pick(_args(harness.path))
    assert rc == 0
    preview = rev_parse(harness.path, REF_PREVIEW)
    origin_main = rev_parse(harness.path, "origin/main")
    assert preview != preview_after_first
    assert run_git(harness.path, ["diff", "origin/main", preview]).stdout.strip() == ""
    assert rev_parse(harness.path, REF_EXPECTED_MAIN) == origin_main
    log = run_git(harness.path, ["log", "--oneline", "-2", preview]).stdout
    assert "new advisory for race-2" in log
    assert "new advisory for race-1" in log


def test_cherry_pick_rerun_without_new_commits_is_noop(
    harness: GitHarness, tmp_path: Path
) -> None:
    """Re-running cherry-pick when origin/main did not move leaves preview unchanged."""
    linear_history(harness)
    bare = tmp_path / "origin.git"
    harness.add_origin(bare)
    assert rewrite_cli(harness.path) == 0
    harness.add_advisory("race", "1000000999")
    harness.git("push", "origin", "main")
    rc = _cherry_pick(_args(harness.path))
    assert rc == 0
    preview = rev_parse(harness.path, REF_PREVIEW)
    expected = rev_parse(harness.path, REF_EXPECTED_MAIN)
    rc = _cherry_pick(_args(harness.path))
    assert rc == 0
    assert rev_parse(harness.path, REF_PREVIEW) == preview
    assert rev_parse(harness.path, REF_EXPECTED_MAIN) == expected


def test_cherry_pick_refuses_dirty_worktree(harness: GitHarness, tmp_path: Path) -> None:
    """A dirty worktree refuses cherry-pick."""
    linear_history(harness)
    bare = tmp_path / "origin.git"
    harness.add_origin(bare)
    assert rewrite_cli(harness.path) == 0
    (harness.path / "dirty.txt").write_text("nope\n", encoding="utf-8")
    with pytest.raises(DirtyWorktreeError):
        _cherry_pick(_args(harness.path))


def test_apply_main_chains_cherry_push(harness: GitHarness) -> None:
    """apply-main is cherry-pick then push-main, with no retry."""
    order: list[str] = []

    def cherry(_args: object) -> int:
        order.append("cherry")
        return 0

    def push(_args: object) -> int:
        order.append("push")
        return 0

    with (
        patch(f"{PKG}.flatten_advisory_history._cherry_pick", side_effect=cherry),
        patch(f"{PKG}.flatten_advisory_history._push_main", side_effect=push),
    ):
        rc = main(["--repo", str(harness.path), "apply-main", "--skip-mr-lookup"])
    assert rc == 0
    assert order == ["cherry", "push"]


def test_cherry_pick_non_add_gets_original_commit(harness: GitHarness, tmp_path: Path) -> None:
    """Post-snapshot HUM/docs non-add gets Original-Commit; bot add does not."""
    linear_history(harness)
    bare = tmp_path / "origin.git"
    harness.add_origin(bare)
    assert rewrite_cli(harness.path) == 0
    harness.add_advisory("race-add", "1000000900")
    hum_sha = harness.update_file(
        "data/advisories/race-add.yaml",
        "updated\n",
        "1000000910",
        "HUM-9 race",
    )
    harness.git("push", "origin", "main")
    rc = _cherry_pick(_args(harness.path))
    assert rc == 0
    preview = rev_parse(harness.path, REF_PREVIEW)
    hum_msg = run_git(harness.path, ["log", "-1", "--format=%B", preview]).stdout
    assert f"Original-Commit: {hum_sha}" in hum_msg
    add_msg = run_git(harness.path, ["log", "-1", "--format=%B", f"{preview}^"]).stdout
    assert "Original-Commit" not in add_msg
    assert "new advisory for race-add" in add_msg


def test_close_mrs_ancestry_and_deletes_same_project_branches(
    harness: GitHarness, tmp_path: Path
) -> None:
    """Keep descendant MRs; close stale same-project MRs and delete their branches."""
    linear_history(harness)
    snapshot, preview = _publish_preview(harness, tmp_path / "origin.git")
    harness.git("checkout", "main")
    harness.git("reset", "--hard", "origin/main")
    child = harness.add_advisory("fresh", "1000000600")
    harness.git("push", "origin", "main")
    keep = _mr(iid=1, sha=child, source_branch="HUM-keep")
    close_bot = _mr(
        iid=2,
        sha=snapshot,
        source_branch="konflux-advisory-tenant-deadbeef0001",
    )
    close_hum = _mr(iid=3, sha=snapshot, source_branch="HUM-1")
    rc, close, delete, client = _run_close_mrs(harness, [keep, close_bot, close_hum])
    assert rc == 0
    closed_iids = [c.args[0].iid for c in close.call_args_list]
    assert closed_iids == [2, 3]
    deleted_branches = [c.args[2] for c in delete.call_args_list]
    assert deleted_branches == [
        "konflux-advisory-tenant-deadbeef0001",
        "HUM-1",
    ]
    assert [c.args[1] for c in delete.call_args_list] == [
        "releng/advisories",
        "releng/advisories",
    ]
    keep.notes.create.assert_not_called()
    close_bot.notes.create.assert_called()
    assert CLOSE_COMMENT in close_bot.notes.create.call_args.args[0]["body"]
    assert preview == rev_parse(harness.path, REF_PREVIEW)


def test_list_leftovers_uses_first_squashed_add(
    harness: GitHarness, caplog: pytest.LogCaptureFixture, tmp_path: Path
) -> None:
    """Leftover dry-run uses first-squashed-add, not snapshot/HEAD; tags included."""
    linear_history(harness)
    bare = tmp_path / "origin.git"
    harness.add_origin(bare)
    assert rewrite_cli(harness.path) == 0
    with patch(f"{PKG}.flatten_advisory_history.utc_now_stamp", return_value=STAMP):
        assert main(["--repo", str(harness.path), "push-topic"]) == 0
    args = MagicMock()
    args.repo = harness.path
    caplog.set_level("INFO")
    rc = cmd_list_leftovers(args)
    assert rc == 0
    text = caplog.text
    first = rev_parse(harness.path, REF_FIRST_SQUASHED_ADD)
    snapshot = rev_parse(harness.path, REF_SNAPSHOT)
    assert first != snapshot
    sha_line = next(
        line for line in text.splitlines() if "leftover SHA (first-squashed-add)" in line
    )
    assert first in sha_line
    assert snapshot not in sha_line
    assert "first-squashed-add" in text
    assert f"flatten/{STAMP}" in text
    assert "leftover branches (delete these on origin" in text
    assert "local refs/flatten" in text
    assert "copy-paste delete:" in text
    assert f"refs/heads/flatten/{STAMP}" in text
    assert " -- " in text or " --" in text
    run_git(harness.path, ["update-ref", "-d", REF_FIRST_SQUASHED_ADD], check=False)
    caplog.clear()
    rc = cmd_list_leftovers(args)
    assert rc == 0
    assert "no squashed add this run" in caplog.text
    assert "flatten/* only" in caplog.text
    assert f"flatten/{STAMP}" in caplog.text


def test_list_leftovers_skips_deleted_and_sees_unfetched(
    harness: GitHarness, caplog: pytest.LogCaptureFixture, tmp_path: Path
) -> None:
    """Prune closed-MR leftovers; list origin heads the clone has not fetched."""
    linear_history(harness)
    bare = tmp_path / "origin.git"
    harness.add_origin(bare)
    assert rewrite_cli(harness.path) == 0
    first = rev_parse(harness.path, REF_FIRST_SQUASHED_ADD)
    harness.git("push", "origin", f"{first}:refs/heads/stale-gone")
    harness.git("fetch", "origin")
    harness.git("push", "origin", ":refs/heads/stale-gone")
    harness.git("push", "origin", f"{first}:refs/heads/unfetched-leftover")
    args = MagicMock()
    args.repo = harness.path
    caplog.set_level("INFO")
    rc = cmd_list_leftovers(args)
    assert rc == 0
    text = caplog.text
    assert "stale-gone" not in text
    assert "unfetched-leftover" in text
    assert "fetched and pruned origin" in text


def test_status_detects_mode_from_origin_main_not_snapshot(
    harness: GitHarness, caplog: pytest.LogCaptureFixture, tmp_path: Path
) -> None:
    """After apply-main, status uses origin/main (incremental), not the snapshot."""
    linear_history(harness)
    harness.add_origin(tmp_path / "origin.git")
    assert rewrite_cli(harness.path) == 0
    caplog.set_level("INFO")
    assert main(["--repo", str(harness.path), "status"]) == 0
    assert "detected mode: first" in caplog.text
    assert "git diff snapshot preview empty: True" in caplog.text
    preview = rev_parse(harness.path, REF_PREVIEW)
    harness.git("push", "--force", "origin", f"{preview}:refs/heads/main")
    harness.git("fetch", "origin")
    caplog.clear()
    assert main(["--repo", str(harness.path), "status"]) == 0
    assert "detected mode: incremental" in caplog.text
    assert "from origin/main" in caplog.text
    assert "git diff origin/main preview empty: True" in caplog.text
    assert "preview ancestor of origin/main: True" in caplog.text


def test_readme_points_at_sops_and_lists_commands() -> None:
    """README names the flatten SOP and CLI subcommands."""
    text = _readme()
    assert "advisories-repo-flatten-history" in text
    assert "apply-main" in text
    assert "rewrite" in text
    assert "run-all" not in text
    assert "--i-understand-this-rewrites-main" not in text
    assert "--require-mr" not in text
    assert "--mode incremental" not in text


def test_rewrite_unresolvable_source_ref(
    harness: GitHarness, caplog: pytest.LogCaptureFixture
) -> None:
    """Rewrite without a snapshot fails when --source-ref cannot be resolved."""
    harness.initial_commit()
    caplog.set_level("ERROR")
    rc = main(
        [
            "--repo",
            str(harness.path),
            "--source-ref",
            "origin/missing",
            "rewrite",
            "--skip-mr-lookup",
        ]
    )
    assert rc == 1
    assert "cannot resolve" in caplog.text
    assert "origin/missing" in caplog.text


def test_status_notes_snapshot_preview_diff_after_cherry_pick(
    harness: GitHarness, caplog: pytest.LogCaptureFixture, tmp_path: Path
) -> None:
    """After cherry-pick, snapshot vs preview can differ."""
    linear_history(harness)
    harness.add_origin(tmp_path / "origin.git")
    assert rewrite_cli(harness.path) == 0
    harness.add_advisory("race", "1000000999")
    harness.git("push", "origin", "main")
    assert _cherry_pick(_args(harness.path)) == 0
    caplog.set_level("INFO")
    assert main(["--repo", str(harness.path), "status"]) == 0
    assert "snapshot vs preview can differ" in caplog.text


def test_cherry_pick_requires_snapshot(harness: GitHarness) -> None:
    """Cherry-pick refuses to start without the snapshot ref."""
    linear_history(harness)
    with pytest.raises(MissingRefError, match="snapshot"):
        _cherry_pick(_args(harness.path))


def test_cherry_pick_initializes_expected_main_from_snapshot(
    harness: GitHarness, tmp_path: Path
) -> None:
    """Missing expected-main falls back to snapshot so later origin commits are picked."""
    linear_history(harness)
    harness.add_origin(tmp_path / "origin.git")
    assert rewrite_cli(harness.path) == 0
    snapshot = rev_parse(harness.path, REF_SNAPSHOT)
    preview_before = rev_parse(harness.path, REF_PREVIEW)
    harness.git("update-ref", "-d", REF_EXPECTED_MAIN)
    harness.add_advisory("race", "1000000999")
    harness.git("push", "origin", "main")
    origin_main = rev_parse(harness.path, "origin/main")
    assert origin_main != snapshot
    assert _cherry_pick(_args(harness.path)) == 0
    preview = rev_parse(harness.path, REF_PREVIEW)
    assert preview != preview_before
    msg = run_git(harness.path, ["log", "-1", "--format=%s", preview]).stdout
    assert "new advisory for race" in msg
    assert rev_parse(harness.path, REF_EXPECTED_MAIN) == origin_main


def test_cherry_pick_octopus_aborts(harness: GitHarness, tmp_path: Path) -> None:
    """An octopus merge in the cherry-pick window aborts."""
    harness.initial_commit()
    harness.add_origin(tmp_path / "origin.git")
    assert rewrite_cli(harness.path) == 0
    root = harness.sha()
    harness.git("checkout", "-b", "b1")
    b1 = harness.commit_files("b1", {"one.md": "1\n"}, "1000000100")
    harness.git("checkout", "main")
    harness.git("checkout", "-b", "b2")
    b2 = harness.commit_files("b2", {"two.md": "2\n"}, "1000000200")
    harness.git("checkout", "main")
    tree = harness.git("rev-parse", f"{root}^{{tree}}").stdout.strip()
    octopus = harness.git(
        "commit-tree",
        tree,
        "-p",
        root,
        "-p",
        b1,
        "-p",
        b2,
        input_text="octopus merge\n",
    ).stdout.strip()
    harness.git("reset", "--hard", octopus)
    harness.git("push", "--force", "origin", "main")
    with pytest.raises(OctopusMergeError):
        _cherry_pick(_args(harness.path))


def test_cherry_pick_tree_mismatch_aborts(harness: GitHarness, tmp_path: Path) -> None:
    """A non-empty origin/main vs HEAD diff leaves preview at the pre-pick SHA."""
    linear_history(harness)
    harness.add_origin(tmp_path / "origin.git")
    assert rewrite_cli(harness.path) == 0
    preview_before = rev_parse(harness.path, REF_PREVIEW)
    harness.add_advisory("race", "1000000999")
    harness.git("push", "origin", "main")
    with patch(
        f"{PKG}.flatten_advisory_history.gitops.git_diff",
        return_value="tree mismatch\n",
    ):
        with pytest.raises(TreeMismatchError, match="git diff origin/main HEAD is not empty"):
            _cherry_pick(_args(harness.path))
    assert rev_parse(harness.path, REF_PREVIEW) == preview_before


def test_push_main_requires_expected_main_when_preview_exists(
    harness: GitHarness,
) -> None:
    """Push-main with preview but no expected-main fails."""
    linear_history(harness)
    assert rewrite_cli(harness.path) == 0
    harness.git("update-ref", "-d", REF_EXPECTED_MAIN)
    with pytest.raises(MissingRefError, match="expected-main"):
        _push_main(_args(harness.path))


def test_amend_non_add_requires_token_for_lookup(harness: GitHarness) -> None:
    """Cherry-pick MR lookup without host/token/project_id is an error."""
    harness.initial_commit()
    commit = CommitInfo(
        sha=harness.sha(),
        parents=(),
        author_name="Test User",
        author_email="test@example.com",
        author_date=1000000000,
        tree="t" * 40,
        subject="HUM-1",
        body="",
    )
    trail = PaperTrailConfig(skip_lookup=False)
    with pytest.raises(FlattenError, match=TOKEN_ENV):
        _amend_non_add_paper_trail(harness.path, commit, trail)


def test_amend_non_add_looks_up_mr_and_warns_on_miss(
    harness: GitHarness, caplog: pytest.LogCaptureFixture
) -> None:
    """Missing GitLab MR still writes Original-Commit on a cherry-picked non-add."""
    harness.initial_commit()
    sha = harness.sha()
    commit = CommitInfo(
        sha=sha,
        parents=(),
        author_name="Test User",
        author_email="test@example.com",
        author_date=1000000000,
        tree=harness.git("rev-parse", f"{sha}^{{tree}}").stdout.strip(),
        subject="HUM-1",
        body="",
    )
    trail = PaperTrailConfig(
        skip_lookup=False,
        host="gitlab.example.com",
        token="tok",
        project_id=1,
        project_path="releng/advisories",
    )
    caplog.set_level("WARNING")
    with patch(
        f"{PKG}.gitlabops.list_commit_merge_requests",
        return_value=[],
    ):
        _amend_non_add_paper_trail(harness.path, commit, trail)
    msg = run_git(harness.path, ["log", "-1", "--format=%B", "HEAD"]).stdout
    assert f"Original-Commit: {sha}" in msg
    assert "no GitLab merge request" in caplog.text


def test_cherry_pick_uses_paper_trail_when_authed(harness: GitHarness, tmp_path: Path) -> None:
    """With GITLAB_TOKEN, cherry-pick looks up MRs for non-add commits."""
    linear_history(harness)
    harness.add_origin(tmp_path / "origin.git")
    assert rewrite_cli(harness.path) == 0
    hum_sha = harness.update_file(
        "data/advisories/pkg-a.yaml",
        "race update\n",
        "1000000999",
        "HUM-9 race",
    )
    harness.git("push", "origin", "main")
    auth = MagicMock()
    trail = PaperTrailConfig(
        skip_lookup=False,
        host="gitlab.example.com",
        token="tok",
        project_id=1,
        project_path="releng/advisories",
    )
    with (
        patch(
            f"{PKG}.flatten_advisory_history.gitlab_auth_from_args",
            return_value=auth,
        ),
        patch(
            f"{PKG}.flatten_advisory_history.paper_trail_from_args",
            return_value=trail,
        ),
        patch(
            f"{PKG}.gitlabops.list_commit_merge_requests",
            return_value=[{"iid": 9, "target_branch": "main"}],
        ),
    ):
        rc = _cherry_pick(argparse.Namespace(repo=harness.path, skip_mr_lookup=False))
    assert rc == 0
    preview = rev_parse(harness.path, REF_PREVIEW)
    msg = run_git(harness.path, ["log", "-1", "--format=%B", preview]).stdout
    assert "See merge request releng/advisories!9" in msg
    assert f"Original-Commit: {hum_sha}" in msg


def test_close_mrs_skips_other_targets_and_handles_failures(
    harness: GitHarness, tmp_path: Path
) -> None:
    """Skip non-main MRs; comment/delete failures keep the source branch listed."""
    linear_history(harness)
    snapshot, _preview = _publish_preview(harness, tmp_path / "origin.git")
    other = _mr(iid=1, sha=snapshot, source_branch="feature", target_branch="develop")
    comment_fail = _mr(iid=2, sha=snapshot, source_branch="HUM-comment")
    comment_fail.notes.create.side_effect = RuntimeError("note failed")
    delete_fail = _mr(iid=3, sha=snapshot, source_branch="HUM-delete")
    no_branch = _mr(iid=4, sha=snapshot, source_branch="")

    def _delete(_client: object, _path: str, branch: str) -> None:
        if branch == "HUM-delete":
            raise GitlabError("cannot delete")

    rc, close, delete, client = _run_close_mrs(
        harness,
        [other, comment_fail, delete_fail, no_branch],
        delete_side_effect=_delete,
    )
    assert rc == 0
    closed_iids = [c.args[0].iid for c in close.call_args_list]
    assert closed_iids == [2, 3, 4]
    other.notes.create.assert_not_called()
    delete.assert_any_call(client, "releng/advisories", "HUM-comment")
    delete.assert_any_call(client, "releng/advisories", "HUM-delete")
    assert "" not in [c.args[2] for c in delete.call_args_list]


def test_close_mrs_refuses_before_cutover(harness: GitHarness, tmp_path: Path) -> None:
    """close-mrs must not run against a local unpublished preview."""
    linear_history(harness)
    harness.add_origin(tmp_path / "origin.git")
    assert rewrite_cli(harness.path) == 0
    with pytest.raises(FlattenError, match="requires a successful apply-main"):
        require_published_preview(harness.path)


def test_close_mrs_fetch_failure(harness: GitHarness) -> None:
    """close-mrs fails when origin cannot be fetched."""
    linear_history(harness)
    err = subprocess.CalledProcessError(1, ["git", "fetch"], stderr="no origin\n")
    with patch(f"{PKG}.flatten_advisory_history.gitops.fetch_prune", side_effect=err):
        with pytest.raises(FlattenError, match="could not fetch origin"):
            require_published_preview(harness.path)


def test_close_mrs_requires_preview(harness: GitHarness, tmp_path: Path) -> None:
    """close-mrs without a preview ref fails after a successful fetch."""
    linear_history(harness)
    harness.add_origin(tmp_path / "origin.git")
    with pytest.raises(MissingRefError, match="preview"):
        require_published_preview(harness.path)


def test_close_mrs_cannot_resolve_origin_main(harness: GitHarness, tmp_path: Path) -> None:
    """close-mrs fails when origin/main is missing after fetch."""
    linear_history(harness)
    harness.add_origin(tmp_path / "origin.git")
    assert rewrite_cli(harness.path) == 0
    run_git(
        harness.path, ["update-ref", REF_CUTOVER_MAIN, rev_parse(harness.path, REF_SNAPSHOT)]
    )
    err = subprocess.CalledProcessError(1, ["git", "rev-parse"], stderr="unknown")
    real = rev_parse

    def fake(repo: Path, ref: str) -> str:
        if ref == "origin/main":
            raise err
        return real(repo, ref)

    with patch(f"{PKG}.flatten_advisory_history.gitops.rev_parse", side_effect=fake):
        with pytest.raises(FlattenError, match="cannot resolve"):
            require_published_preview(harness.path)


def test_close_mrs_refuses_superseded_preview(harness: GitHarness, tmp_path: Path) -> None:
    """close-mrs refuses when preview is not on origin/main."""
    linear_history(harness)
    harness.add_origin(tmp_path / "origin.git")
    assert rewrite_cli(harness.path) == 0
    snapshot = rev_parse(harness.path, REF_SNAPSHOT)
    run_git(harness.path, ["update-ref", REF_CUTOVER_MAIN, snapshot])
    with pytest.raises(FlattenError, match="not an ancestor"):
        require_published_preview(harness.path)


def test_close_mrs_skips_unknown_source_sha(
    harness: GitHarness, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """An MR head missing from the clone stays open; its branch is not deleted."""
    linear_history(harness)
    _publish_preview(harness, tmp_path / "origin.git")
    unknown = _mr(iid=8, sha="deadbeef" * 5, source_branch="konflux-advisory-new")
    caplog.set_level("INFO")
    rc, close, delete, _client = _run_close_mrs(harness, [unknown])
    assert rc == 0
    close.assert_not_called()
    delete.assert_not_called()
    assert "source SHA" in caplog.text
    assert "not in this clone" in caplog.text


def test_close_mrs_keeps_fork_target_branch(harness: GitHarness, tmp_path: Path) -> None:
    """A stale fork MR is closed without deleting a same-named target branch."""
    linear_history(harness)
    snapshot, _preview = _publish_preview(harness, tmp_path / "origin.git")
    fork = _mr(iid=9, sha=snapshot, source_branch="HUM-1", source_project_id=99)
    rc, close, delete, _client = _run_close_mrs(harness, [fork])
    assert rc == 0
    assert [c.args[0].iid for c in close.call_args_list] == [9]
    delete.assert_not_called()


def test_close_mrs_lists_mrs_before_closing(harness: GitHarness, tmp_path: Path) -> None:
    """Offset pagination must finish listing before any close call."""
    linear_history(harness)
    snapshot, _preview = _publish_preview(harness, tmp_path / "origin.git")
    first = _mr(iid=2, sha=snapshot, source_branch="HUM-first")
    second = _mr(iid=3, sha=snapshot, source_branch="HUM-second")
    state = {"iter_done": False}

    def fake_iter(_project: object) -> object:
        yield first
        yield second
        state["iter_done"] = True

    def fake_close(_merge_request: object) -> None:
        assert state["iter_done"], "closed before listing finished"

    args = MagicMock()
    args.repo = harness.path
    args.command = "close-mrs"
    creds = MagicMock()
    creds.git_repo = "git@gitlab.example.com:releng/advisories.git"
    client = MagicMock()
    project = MagicMock()
    project.id = 7
    with (
        patch(f"{PKG}.flatten_advisory_history.gitlab_auth_from_args", return_value=creds),
        patch(f"{PKG}.flatten_advisory_history.gitlab.client", return_value=client),
        patch(f"{PKG}.flatten_advisory_history.gitlab.get_project", return_value=project),
        patch(
            f"{PKG}.flatten_advisory_history.gitlab.iter_open_merge_requests",
            side_effect=fake_iter,
        ),
        patch(
            f"{PKG}.flatten_advisory_history.gitlab.close_merge_request",
            side_effect=fake_close,
        ) as close,
        patch(f"{PKG}.flatten_advisory_history.gitlab.delete_remote_branch"),
    ):
        rc = cmd_close_mrs(args)
    assert rc == 0
    assert close.call_count == 2


def test_ensure_merge_request_sha_missing_stays_false(
    harness: GitHarness, tmp_path: Path
) -> None:
    """A SHA that cannot be fetched is not treated as present."""
    linear_history(harness)
    harness.add_origin(tmp_path / "origin.git")
    assert ensure_merge_request_sha(harness.path, "deadbeef" * 5, iid=4) is False


def test_ensure_merge_request_sha_missing_source(harness: GitHarness) -> None:
    """A missing or empty source SHA is not treated as present."""
    linear_history(harness)
    assert ensure_merge_request_sha(harness.path, None, iid=4) is False
    assert ensure_merge_request_sha(harness.path, "", iid=4) is False


def test_ensure_merge_request_sha_fetches_direct_object(harness: GitHarness) -> None:
    """A SHA that appears after fetching origin is treated as present."""
    linear_history(harness)
    sha = harness.sha()
    with (
        patch(
            f"{PKG}.flatten_advisory_history.gitops.sha_exists",
            side_effect=[False, True],
        ),
        patch(
            f"{PKG}.flatten_advisory_history.gitops.try_fetch_ref",
            return_value=True,
        ) as fetch,
    ):
        assert ensure_merge_request_sha(harness.path, sha, iid=4) is True
    fetch.assert_called_once_with(harness.path, "origin", sha)


def test_ensure_merge_request_sha_unknown_iid_stays_false(harness: GitHarness) -> None:
    """Without a real iid, a missing SHA is not fetched via merge-requests/head."""
    linear_history(harness)
    sha = "deadbeef" * 5
    with (
        patch(f"{PKG}.flatten_advisory_history.gitops.sha_exists", return_value=False),
        patch(
            f"{PKG}.flatten_advisory_history.gitops.try_fetch_ref",
            return_value=False,
        ) as fetch,
    ):
        assert ensure_merge_request_sha(harness.path, sha, iid="?") is False
        assert ensure_merge_request_sha(harness.path, sha, iid=None) is False
    assert all(call.args[2] == sha for call in fetch.call_args_list)


def test_ensure_merge_request_sha_accepts_matching_mr_head(harness: GitHarness) -> None:
    """GitLab MR head fetch counts when FETCH_HEAD matches the API SHA."""
    linear_history(harness)
    sha = harness.sha()
    with (
        patch(
            f"{PKG}.flatten_advisory_history.gitops.sha_exists",
            side_effect=[False, False, True],
        ),
        patch(
            f"{PKG}.flatten_advisory_history.gitops.try_fetch_ref",
            side_effect=[False, True],
        ),
        patch(f"{PKG}.flatten_advisory_history.gitops.rev_parse", return_value=sha),
    ):
        assert ensure_merge_request_sha(harness.path, sha, iid=4) is True


def test_ensure_merge_request_sha_rejects_mismatched_mr_head(
    harness: GitHarness,
) -> None:
    """A fetched MR head that does not match the API SHA leaves the MR untouched."""
    linear_history(harness)
    sha = harness.sha()
    with (
        patch(f"{PKG}.flatten_advisory_history.gitops.sha_exists", return_value=False),
        patch(
            f"{PKG}.flatten_advisory_history.gitops.try_fetch_ref",
            side_effect=[False, True],
        ),
        patch(f"{PKG}.flatten_advisory_history.gitops.rev_parse", return_value="abc" * 14),
    ):
        assert ensure_merge_request_sha(harness.path, sha, iid=4) is False


def test_ensure_merge_request_sha_fetch_head_unreadable(harness: GitHarness) -> None:
    """A successful MR-head fetch without FETCH_HEAD leaves the SHA missing."""
    linear_history(harness)
    sha = harness.sha()
    err = subprocess.CalledProcessError(1, ["git", "rev-parse"], stderr="bad")
    with (
        patch(f"{PKG}.flatten_advisory_history.gitops.sha_exists", return_value=False),
        patch(
            f"{PKG}.flatten_advisory_history.gitops.try_fetch_ref",
            side_effect=[False, True],
        ),
        patch(f"{PKG}.flatten_advisory_history.gitops.rev_parse", side_effect=err),
    ):
        assert ensure_merge_request_sha(harness.path, sha, iid=4) is False


def test_leftover_delete_command_quotes_spaces_and_qualifies_refs() -> None:
    """The copy-paste delete line quotes paths and uses refs/heads and refs/tags."""
    cmd = leftover_delete_command(
        Path("/tmp/scratch clone"),
        ["flatten/topic"],
        ["old-add"],
    )
    assert shlex.split(cmd) == [
        "git",
        "-C",
        "/tmp/scratch clone",
        "push",
        "origin",
        "--delete",
        "--",
        "refs/heads/flatten/topic",
        "refs/tags/old-add",
    ]


def test_leftover_name_helpers_skip_archive_and_peel_tags() -> None:
    """Archive branches stay; annotated tag peeled suffixes are stripped."""
    assert _leftover_branch_name("origin/main") is None
    assert _leftover_branch_name("origin/archive/pre-flatten-2026-11-20T140530Z") is None
    assert _leftover_branch_name("origin/flatten/topic") == "flatten/topic"
    assert _leftover_tag_name("refs/tags/v1^{}") == "v1"
    assert _leftover_tag_name("refs/tags/v1") == "v1"


def test_list_leftovers_keeps_archive_and_lists_tags(
    harness: GitHarness, caplog: pytest.LogCaptureFixture, tmp_path: Path
) -> None:
    """Archive branches are kept; tags that contain first-squashed-add are listed."""
    linear_history(harness)
    bare = tmp_path / "origin.git"
    harness.add_origin(bare)
    assert rewrite_cli(harness.path) == 0
    first = rev_parse(harness.path, REF_FIRST_SQUASHED_ADD)
    harness.git("push", "origin", f"{first}:refs/heads/archive/pre-flatten-{STAMP}")
    harness.git("tag", "-a", "old-add", "-m", "annotated leftover", first)
    harness.git("push", "origin", "old-add")
    args = MagicMock()
    args.repo = harness.path
    caplog.set_level("INFO")
    rc = cmd_list_leftovers(args)
    assert rc == 0
    text = caplog.text
    assert f"archive/pre-flatten-{STAMP}" not in text.split("leftover branches")[-1]
    assert "old-add" in text
