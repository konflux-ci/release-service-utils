"""Unit tests for flatten git CLI wrappers."""

from __future__ import annotations

import subprocess
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from release_service_utils.scripts.flatten_advisory_history.gitops import (
    CherryPickError,
    FlattenError,
    amend_commit_message,
    author_dates_batch,
    cherry_pick_commit,
    commit_tree,
    create_only_push,
    is_ancestor,
    is_first_parent_ancestor,
    ls_remote_heads,
    ls_remote_tags,
    remote_branches_containing,
    rev_list_count,
    run_git,
    try_fetch_ref,
)

from .conftest import GitHarness

PKG = "release_service_utils.scripts.flatten_advisory_history.gitops"


def test_commit_tree_appends_newline(harness: GitHarness) -> None:
    """commit-tree messages without a trailing newline get one."""
    harness.initial_commit()
    tree = harness.git("rev-parse", "HEAD^{tree}").stdout.strip()
    sha = commit_tree(
        harness.path,
        tree,
        parents=[],
        author_name="Test User",
        author_email="test@example.com",
        author_date=1000000000,
        message="no newline",
    )
    msg = harness.git("log", "-1", "--format=%B", sha).stdout
    assert msg.endswith("\n")
    assert msg.startswith("no newline")


def test_create_only_push_wraps_git_failure(harness: GitHarness) -> None:
    """A rejected create-only push becomes FlattenError."""
    err = subprocess.CalledProcessError(
        1,
        ["git", "push"],
        output="",
        stderr="remote rejected\n",
    )
    with (
        patch(f"{PKG}.vcs_git.remote_branch_exists", return_value=False),
        patch(f"{PKG}.run_git", side_effect=err),
    ):
        with pytest.raises(FlattenError, match="create-only push"):
            create_only_push(harness.path, source="refs/flatten/preview", branch="flatten/x")


def test_cherry_pick_commit_failure(harness: GitHarness) -> None:
    """A non-zero cherry-pick is a CherryPickError."""
    harness.initial_commit()
    sha = harness.sha()

    def fake(
        repo: Path,
        args: list[str] | tuple[str, ...],
        **kwargs: object,
    ) -> subprocess.CompletedProcess[str]:
        argv = [str(a) for a in args]
        if argv[:1] == ["log"]:
            return run_git(repo, args, **kwargs)  # type: ignore[misc]
        return subprocess.CompletedProcess(argv, 1, stdout="out", stderr="conflict")

    with patch(f"{PKG}.run_git", side_effect=fake):
        with pytest.raises(CherryPickError, match="conflict"):
            cherry_pick_commit(harness.path, sha)


def test_cherry_pick_retries_without_committer_date_flag(harness: GitHarness) -> None:
    """Git usage error 129 drops --committer-date-is-author-date and retries."""
    harness.initial_commit()
    sha = harness.sha()
    seen_without_flag = False

    def fake(
        repo: Path,
        args: list[str] | tuple[str, ...],
        **kwargs: object,
    ) -> subprocess.CompletedProcess[str]:
        nonlocal seen_without_flag
        argv = [str(a) for a in args]
        if argv[:1] == ["log"]:
            return run_git(repo, args, **kwargs)  # type: ignore[misc]
        if "--committer-date-is-author-date" in argv:
            return subprocess.CompletedProcess(argv, 129, stdout="", stderr="unknown option")
        seen_without_flag = True
        return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")

    with patch(f"{PKG}.run_git", side_effect=fake):
        cherry_pick_commit(harness.path, sha)
    assert seen_without_flag is True


def test_amend_commit_message_appends_newline(harness: GitHarness) -> None:
    """Amend adds a trailing newline when the replacement message lacks one."""
    harness.initial_commit()
    amend_commit_message(
        harness.path,
        "subject only",
        author_name="Test User",
        author_email="test@example.com",
        author_date=1000000000,
    )
    msg = harness.git("log", "-1", "--format=%B", "HEAD").stdout
    assert msg.endswith("\n")
    assert msg.startswith("subject only")


def test_remote_branches_containing_git_failure(harness: GitHarness) -> None:
    """A failed ``git branch -r --contains`` returns no names."""
    fake = MagicMock()
    fake.returncode = 1
    fake.stdout = ""
    with patch(f"{PKG}.run_git", return_value=fake):
        assert remote_branches_containing(harness.path, "deadbeef") == []


def test_ls_remote_heads_parses_space_and_skips_blank(harness: GitHarness) -> None:
    """ls-remote heads accept tab or space separators and skip blank lines."""
    fake = MagicMock()
    fake.returncode = 0
    fake.stdout = "\nabc123 refs/heads/spacey\ndef456\trefs/heads/tabby\n"
    with patch(f"{PKG}.run_git", return_value=fake):
        names = ls_remote_heads(harness.path)
    assert names == ["spacey", "tabby"]


def test_ls_remote_tags_parses_space_and_skips_blank(harness: GitHarness) -> None:
    """ls-remote tags accept tab or space separators and skip blank lines."""
    fake = MagicMock()
    fake.returncode = 0
    fake.stdout = "\nsha1 refs/tags/v1\nsha2\trefs/tags/v2^{}\n"
    with patch(f"{PKG}.run_git", return_value=fake):
        tags = ls_remote_tags(harness.path)
    assert tags == [("sha1", "refs/tags/v1"), ("sha2", "refs/tags/v2^{}")]


def test_try_fetch_ref_reports_success_and_failure(
    harness: GitHarness, tmp_path: Path
) -> None:
    """try_fetch_ref is True for an origin head and False for a missing ref."""
    harness.initial_commit()
    harness.add_origin(tmp_path / "origin.git")
    assert try_fetch_ref(harness.path, "origin", "refs/heads/main") is True
    assert try_fetch_ref(harness.path, "origin", "refs/heads/missing") is False


def test_author_dates_batch_ignores_message_author_line(harness: GitHarness) -> None:
    """Author timestamps come from the commit header, not the message body."""
    harness.initial_commit()
    sha = harness.commit_files(
        "HUM-1\n\nauthor Fake <fake@example.com> 9999999999 +0000\n",
        {"data/advisories/x.yaml": "x\n"},
        "1000000100",
    )
    dates = author_dates_batch(harness.path, [sha])
    assert dates[sha] == 1000000100


def test_is_first_parent_ancestor_skips_second_parent(harness: GitHarness) -> None:
    """A second-parent ancestor is not on the first-parent chain."""
    root = harness.initial_commit()
    harness.add_advisory("main-add", "1000000100")
    harness.git("checkout", "-b", "side", root)
    side = harness.add_advisory("side-add", "1000000200")
    harness.git("checkout", "main")
    harness.git("merge", "--no-ff", "-m", "Merge branch 'side'", "side")
    assert is_ancestor(harness.path, side, "HEAD") is True
    assert is_first_parent_ancestor(harness.path, side, "HEAD") is False
    assert is_first_parent_ancestor(harness.path, root, "HEAD") is True
    assert is_first_parent_ancestor(harness.path, "HEAD", "HEAD") is True


def test_is_first_parent_ancestor_rejects_replaced_main_merge(
    harness: GitHarness,
) -> None:
    """A boundary that is only parent2 of the tip is not a first-parent ancestor.

    Count equality on ``A..T`` can still hold for this graph, so membership must
    come from ``rev-list --first-parent T``, not a depth comparison.
    """
    root = harness.initial_commit()
    harness.git("checkout", "-b", "x")
    x_sha = harness.add_advisory("x-add", "1000000100")
    harness.git("checkout", "-b", "a", root)
    harness.git("merge", "--no-ff", "-m", "Merge X into A", "x")
    a_sha = harness.sha()
    harness.git("checkout", "-b", "t", x_sha)
    harness.git("merge", "--no-ff", "-m", "Merge A into X", "a")
    t_sha = harness.sha()
    assert is_ancestor(harness.path, a_sha, t_sha) is True
    between = rev_list_count(harness.path, f"{a_sha}..{t_sha}", first_parent=True)
    tip_count = rev_list_count(harness.path, t_sha, first_parent=True)
    ancestor_count = rev_list_count(harness.path, a_sha, first_parent=True)
    assert between == tip_count - ancestor_count
    assert is_first_parent_ancestor(harness.path, a_sha, t_sha) is False
    assert is_first_parent_ancestor(harness.path, x_sha, t_sha) is True
    assert is_first_parent_ancestor(harness.path, root, t_sha) is True
