"""Tests for `vcs.git`."""

from __future__ import annotations

import subprocess
from pathlib import Path
from unittest import mock

import pytest

from . import git


@pytest.mark.parametrize(
    ("stderr", "is_transient"),
    [
        ("RPC failed; HTTP 502 curl 22", True),
        ("The requested URL returned error: 502", True),
        ("The requested URL returned error: 429", True),
        ("The requested URL returned error: 403", False),
        ("Updates were rejected because the remote contains work", False),
    ],
)
def test_is_transient_git_error(stderr: str, is_transient: bool) -> None:
    """Retry both Git HTTP diagnostic forms for transient statuses only."""
    error = subprocess.CalledProcessError(1, ["git", "push"], stderr=stderr)
    assert git.is_transient_git_error(error) is is_transient


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("https://gitlab.com/org/repo.git", "repo"),
        ("https://gitlab.com/org/repo/", "repo"),
        ("https://gitlab.com/org/repo.git/", "repo"),
        ("https://gitlab.com/org/repo", "repo"),
    ],
)
def test_repository_workdir_name(url: str, expected: str) -> None:
    """Derive the clone directory name from a repository URL."""
    assert git.repository_workdir_name(url) == expected


def test_append_cmd_stderr_skips_when_path_none() -> None:
    """Do nothing when no stderr log path is configured."""
    git._append_cmd_stderr(None, "err")


def test_append_cmd_stderr_redacts_oauth2_url(tmp_path: Path) -> None:
    """Mask oauth2 tokens embedded in clone URLs written to the stderr log."""
    log = tmp_path / "log.txt"
    git._append_cmd_stderr(
        log,
        "fatal: https://oauth2:secret@gitlab.com/g/r.git",
    )
    text = log.read_text(encoding="utf-8")
    assert "secret" not in text
    assert "oauth2:[REDACTED]@" in text


def test_run_git_cmd_redacts_clone_failure_log(tmp_path: Path) -> None:
    """Failed clone must not write credential-bearing URLs to the stderr log."""
    log = tmp_path / "log.txt"
    clone_url = "https://oauth2:secret@gitlab.com/g/r.git"

    def _fake_run(
        argv: list[str],
        **_kwargs: object,
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(
            argv,
            1,
            stdout="",
            stderr=f"fatal: unable to access {clone_url}/",
        )

    with mock.patch(
        "release_service_utils.helpers.vcs.git.subprocess.run", side_effect=_fake_run
    ):
        with pytest.raises(subprocess.CalledProcessError):
            git._run_git_cmd(
                ["git", "clone", clone_url, str(tmp_path / "repo")],
                cwd=tmp_path,
                stderr_path=log,
            )
    text = log.read_text(encoding="utf-8")
    assert "secret" not in text
    assert "oauth2:[REDACTED]@" in text
    assert "command exited with failure" in text


@pytest.mark.parametrize("log_blocked", [False, True])
def test_timed_out_git_command_logs_redacted_partial_stderr(
    tmp_path: Path, log_blocked: bool
) -> None:
    """Preserve partial Git diagnostics without leaking credentials."""
    log = tmp_path if log_blocked else tmp_path / "stderr"
    timeout = subprocess.TimeoutExpired(
        ["git", "push"], 30, stderr=b"fatal: https://oauth2:secret@gitlab.com/g/r.git\xff"
    )
    with (
        mock.patch.object(git.subprocess, "run", side_effect=timeout),
        pytest.raises(subprocess.TimeoutExpired) as caught,
    ):
        git._run_git_cmd(["git", "push"], stderr_path=log, timeout=30)
    assert caught.value is timeout
    if log_blocked:
        return
    contents = log.read_text(encoding="utf-8")
    assert "fatal: https://oauth2:[REDACTED]@" in contents
    assert "timed out" in contents
    assert "secret" not in contents


def test_run_git_cmd_success(tmp_path: Path) -> None:
    """Return the subprocess result when the git command succeeds."""

    def _fake_run(
        argv: list[str],
        **_kwargs: object,
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(
            argv,
            0,
            stdout="ok\n",
            stderr="",
        )

    with mock.patch(
        "release_service_utils.helpers.vcs.git.subprocess.run", side_effect=_fake_run
    ):
        result = git._run_git_cmd(["git", "status"], cwd=tmp_path)
    assert result.returncode == 0
    assert result.stdout == "ok\n"


def test_configure_git_global_user() -> None:
    """Set global `user.name` and `user.email` via the git CLI."""
    with mock.patch.object(git, "_run_git_cmd") as run_cmd:
        git.configure_git_global_user("Name", "e@x.com")
    assert run_cmd.call_count == 2


def test_clone_full(tmp_path: Path) -> None:
    """Clone a repository into a named directory under *parent_dir*."""
    with mock.patch.object(git, "_run_git_cmd") as run_cmd:
        out = git.clone(
            tmp_path,
            "https://github.com/o/r.git",
            directory_name="cloned",
        )
    run_cmd.assert_called_once()
    assert run_cmd.call_args.args[0][:2] == ["git", "clone"]
    assert out == tmp_path / "cloned"


def test_clone_creates_parent_dir(tmp_path: Path) -> None:
    """Create *parent_dir* when it is missing before running `git clone`."""
    parent_dir = tmp_path / "nested" / "work"
    with mock.patch.object(git, "_run_git_cmd") as run_cmd:
        out = git.clone(parent_dir, "https://github.com/o/r.git", directory_name="cloned")
    assert parent_dir.is_dir()
    run_cmd.assert_called_once()
    assert out == parent_dir / "cloned"


def test_clone_rejects_existing_destination(tmp_path: Path) -> None:
    """Raise when the clone target directory already exists."""
    (tmp_path / "cloned").mkdir()
    with pytest.raises(FileExistsError, match="clone destination already exists"):
        git.clone(tmp_path, "https://github.com/o/r.git", directory_name="cloned")


def test_clone_shallow_sparse(tmp_path: Path) -> None:
    """Shallow sparse clone checks out the requested revision."""
    repo_dir = tmp_path / "proj"
    with mock.patch.object(git, "_run_git_cmd") as run_cmd:
        out = git.clone(
            tmp_path,
            "https://x/proj.git",
            directory_name="proj",
            revision="main",
            sparse_dirs=["schema"],
            shallow=True,
        )
    assert out == repo_dir
    assert run_cmd.call_count == 3
    clone_cmd = run_cmd.call_args_list[0].args[0]
    assert "--filter=blob:none" not in clone_cmd
    assert "--depth" in clone_cmd
    assert clone_cmd[clone_cmd.index("--branch") + 1] == "main"
    assert run_cmd.call_args_list[2].args[0] == ["git", "checkout", "main"]


def test_clone_shallow_without_revision_uses_remote_head(tmp_path: Path) -> None:
    """Omit ``--branch`` so git checks out the remote default HEAD."""
    with mock.patch.object(git, "_run_git_cmd") as run_cmd:
        git.clone(
            tmp_path,
            "https://x/p.git",
            directory_name="p",
            shallow=True,
            sparse_dirs=["a"],
        )
    clone_cmd = run_cmd.call_args_list[0].args[0]
    assert "--branch" not in clone_cmd
    assert "--filter=blob:none" not in clone_cmd
    assert run_cmd.call_args_list[2].args[0] == ["git", "checkout"]


def test_clone_shallow_requires_sparse_dirs(tmp_path: Path) -> None:
    """Shallow clones require sparse checkout paths."""
    with pytest.raises(ValueError, match="sparse_dirs"):
        git.clone(tmp_path, "https://x/p.git", shallow=True)


def test_clone_appends_stderr(tmp_path: Path) -> None:
    """Write clone failures to the optional stderr log file."""
    log = tmp_path / "log.txt"
    with mock.patch.object(
        git,
        "_run_git_cmd",
        side_effect=subprocess.CalledProcessError(1, "git clone"),
    ):
        with pytest.raises(subprocess.CalledProcessError):
            git.clone(tmp_path, "https://x/p.git", stderr_path=log)


def test_fetch(tmp_path: Path) -> None:
    """Fetch one or more refs from a remote."""
    with mock.patch.object(git, "_run_git_cmd") as run_cmd:
        git.fetch(tmp_path, "origin", "main", "my-app", timeout=30)
    assert run_cmd.call_args_list == [
        mock.call(
            ["git", "fetch", "origin", "main"],
            cwd=tmp_path,
            stderr_path=None,
            timeout=30,
        ),
        mock.call(
            ["git", "fetch", "origin", "my-app"],
            cwd=tmp_path,
            stderr_path=None,
            timeout=30,
        ),
    ]


def test_remote_branch_exists_true(tmp_path: Path) -> None:
    """A populated ls-remote listing means the remote branch exists."""
    with mock.patch.object(
        git,
        "_run_git_cmd",
        return_value=mock.MagicMock(stdout="abc123\trefs/heads/feat\n"),
    ) as run_cmd:
        assert git.remote_branch_exists(tmp_path, "feat") is True
    run_cmd.assert_called_once_with(
        ["git", "ls-remote", "--heads", "origin", "refs/heads/feat"],
        cwd=tmp_path,
        stderr_path=None,
        timeout=None,
    )


def test_remote_branch_exists_false(tmp_path: Path) -> None:
    """An empty ls-remote listing means the remote branch is missing."""
    with mock.patch.object(
        git,
        "_run_git_cmd",
        return_value=mock.MagicMock(stdout=""),
    ):
        assert git.remote_branch_exists(tmp_path, "feat") is False


def test_remote_branch_exists_ignores_slash_qualified_leaf_match(
    tmp_path: Path,
) -> None:
    """Do not treat other/<branch> as existence of <branch>."""
    with mock.patch.object(
        git,
        "_run_git_cmd",
        return_value=mock.MagicMock(stdout="abc123\trefs/heads/other/feat\n"),
    ) as run_cmd:
        assert git.remote_branch_exists(tmp_path, "feat") is False
    run_cmd.assert_called_once_with(
        ["git", "ls-remote", "--heads", "origin", "refs/heads/feat"],
        cwd=tmp_path,
        stderr_path=None,
        timeout=None,
    )


@pytest.mark.parametrize(
    ("output", "expected_sha"),
    [
        ("", None),
        ("abc123\trefs/heads/other/feat\n", None),
        ("abc123\trefs/heads/feat\n", "abc123"),
    ],
)
def test_remote_branch_sha_only_reads_exact_ref(
    tmp_path: Path, output: str, expected_sha: str | None
) -> None:
    """Read the exact advertised SHA in one command without fetching objects."""
    with mock.patch.object(
        git, "_run_git_cmd", return_value=mock.Mock(stdout=output)
    ) as run_cmd:
        assert git.remote_branch_sha(tmp_path, "feat", timeout=30) == expected_sha

    run_cmd.assert_called_once_with(
        ["git", "ls-remote", "--heads", "origin", "refs/heads/feat"],
        cwd=tmp_path,
        stderr_path=None,
        timeout=30,
    )


def test_checkout_existing_branch(tmp_path: Path) -> None:
    """Check out a branch that already exists locally."""
    with (
        mock.patch.object(git, "_local_branch_exists", return_value=True),
        mock.patch.object(git, "_run_git_cmd") as run_cmd,
    ):
        git.checkout(tmp_path, "my-app")
    run_cmd.assert_called_once_with(
        ["git", "checkout", "my-app"],
        cwd=tmp_path,
        stderr_path=None,
    )


def test_checkout_creates_when_missing(tmp_path: Path) -> None:
    """Create and check out a branch when it is not present locally."""
    with (
        mock.patch.object(git, "_local_branch_exists", return_value=False),
        mock.patch.object(git, "_run_git_cmd") as run_cmd,
    ):
        git.checkout(tmp_path, "my-app", start_point="origin/main")
    run_cmd.assert_called_once_with(
        ["git", "checkout", "-b", "my-app", "origin/main"],
        cwd=tmp_path,
        stderr_path=None,
    )


def test_checkout_reset_requires_start_point(tmp_path: Path) -> None:
    """Reset checkout requires a start ref."""
    with pytest.raises(ValueError, match="start_point"):
        git.checkout(tmp_path, "my-app", reset=True)


def test_checkout_reset(tmp_path: Path) -> None:
    """Reset checkout recreates the branch from a start ref."""
    with mock.patch.object(git, "_run_git_cmd") as run_cmd:
        git.checkout(tmp_path, "my-app", reset=True, start_point="origin/main")
    run_cmd.assert_called_once_with(
        ["git", "checkout", "-B", "my-app", "origin/main"],
        cwd=tmp_path,
        stderr_path=None,
    )


def test_sync_to_origin_main(tmp_path: Path) -> None:
    """Fetch and hard-reset to the remote default branch."""
    with (
        mock.patch.object(git, "fetch") as fetch,
        mock.patch.object(git, "_run_git_cmd") as run_cmd,
    ):
        git.sync_to_origin_main(tmp_path)
    fetch.assert_called_once_with(tmp_path, "origin", "main", stderr_path=None)
    assert run_cmd.call_args_list[0].args[0] == ["git", "checkout", "main"]
    assert run_cmd.call_args_list[1].args[0] == ["git", "reset", "--hard", "origin/main"]


@pytest.mark.parametrize("status_code", [429, 504])
def test_sync_to_origin_main_retries_transient_fetch(tmp_path: Path, status_code: int) -> None:
    """Retry a temporary GitLab HTTP failure before resetting to main."""
    failure = subprocess.CalledProcessError(
        128,
        ["git", "fetch", "origin", "main"],
        stderr=f"error: RPC failed; HTTP {status_code} curl 22",
    )
    with (
        mock.patch.object(git, "fetch", side_effect=[failure, None]) as fetch,
        mock.patch.object(git.time, "sleep") as sleep,
        mock.patch.object(git, "_run_git_cmd") as run_cmd,
    ):
        git.sync_to_origin_main(tmp_path)

    assert fetch.call_count == 2
    sleep.assert_called_once_with(2)
    assert run_cmd.call_args_list[0].args[0] == ["git", "checkout", "main"]
    assert run_cmd.call_args_list[1].args[0] == ["git", "reset", "--hard", "origin/main"]


def test_sync_to_origin_main_does_not_retry_permanent_fetch_failure(
    tmp_path: Path,
) -> None:
    """Preserve non-transient fetch errors and leave the worktree untouched."""
    failure = subprocess.CalledProcessError(
        128,
        ["git", "fetch", "origin", "main"],
        stderr="error: HTTP 403 Forbidden",
    )
    with (
        mock.patch.object(git, "fetch", side_effect=failure) as fetch,
        mock.patch.object(git.time, "sleep") as sleep,
        mock.patch.object(git, "_run_git_cmd") as run_cmd,
        pytest.raises(subprocess.CalledProcessError) as caught,
    ):
        git.sync_to_origin_main(tmp_path)

    assert caught.value is failure
    fetch.assert_called_once()
    sleep.assert_not_called()
    run_cmd.assert_not_called()


def test_sync_to_origin_main_stops_after_transient_fetch_retries(tmp_path: Path) -> None:
    """Stop after three failed fetches without resetting to stale main."""
    failure = subprocess.CalledProcessError(
        128,
        ["git", "fetch", "origin", "main"],
        stderr="error: RPC failed; HTTP 504 curl 22",
    )
    with (
        mock.patch.object(git, "fetch", side_effect=failure) as fetch,
        mock.patch.object(git.time, "sleep") as sleep,
        mock.patch.object(git, "_run_git_cmd") as run_cmd,
        pytest.raises(subprocess.CalledProcessError) as caught,
    ):
        git.sync_to_origin_main(tmp_path)

    assert caught.value is failure
    assert fetch.call_count == 3
    assert sleep.call_args_list == [mock.call(2), mock.call(4)]
    run_cmd.assert_not_called()


def test_push_new_branch_uses_create_only_lease(tmp_path: Path) -> None:
    """Create-only pushes use force-with-lease against an empty remote ref."""
    result = mock.Mock(stdout="*\tHEAD:refs/heads/feat\t[new branch]\n")
    with mock.patch.object(git, "_run_git_cmd", return_value=result) as run_cmd:
        git.push_new_branch(tmp_path, "feat", stderr_path=None)
    run_cmd.assert_called_once()
    argv = run_cmd.call_args.args[0]
    assert argv[:4] == ["git", "push", "--porcelain", "--force-with-lease=refs/heads/feat:"]
    assert argv[-1] == "HEAD:refs/heads/feat"


def test_push_new_branch_rejects_up_to_date_branch(tmp_path: Path) -> None:
    """Reject a no-op push when the remote branch already points at HEAD."""
    with (
        mock.patch.object(
            git,
            "_run_git_cmd",
            return_value=mock.Mock(stdout="=\tHEAD:refs/heads/feat\t[up to date]\n"),
        ),
        pytest.raises(subprocess.CalledProcessError) as caught,
    ):
        git.push_new_branch(tmp_path, "feat")
    assert caught.value.stderr == "Git did not report creating refs/heads/feat"


def test_rev_parse_returns_stdout(tmp_path: Path) -> None:
    """Return the stripped stdout from git rev-parse."""
    with mock.patch.object(git, "_run_git_cmd") as run_cmd:
        run_cmd.return_value = mock.Mock(stdout="abc123\n")
        out = git.rev_parse(tmp_path, "HEAD", stderr_path=None)
    assert out == "abc123"
    run_cmd.assert_called_once_with(
        ["git", "rev-parse", "HEAD"],
        cwd=tmp_path,
        stderr_path=None,
    )


def test_is_ancestor_true(tmp_path: Path) -> None:
    """Return True when merge-base --is-ancestor exits 0."""
    with mock.patch.object(git, "_run_git_cmd") as run_cmd:
        run_cmd.return_value = mock.Mock(returncode=0, stdout="", stderr="")
        assert git.is_ancestor(tmp_path, "abc", "origin/main") is True
    run_cmd.assert_called_once_with(
        ["git", "merge-base", "--is-ancestor", "abc", "origin/main"],
        cwd=tmp_path,
        stderr_path=None,
        check=False,
    )


def test_is_ancestor_false(tmp_path: Path) -> None:
    """Return False when merge-base --is-ancestor exits 1."""
    with mock.patch.object(git, "_run_git_cmd") as run_cmd:
        run_cmd.return_value = mock.Mock(returncode=1, stdout="", stderr="")
        assert git.is_ancestor(tmp_path, "abc", "origin/main") is False


def test_is_ancestor_unexpected_exit_raises(tmp_path: Path) -> None:
    """Raise when merge-base --is-ancestor fails unexpectedly."""
    err_log = tmp_path / "err.log"
    with mock.patch.object(git, "_run_git_cmd") as run_cmd:
        run_cmd.return_value = mock.Mock(
            returncode=128,
            stdout="",
            stderr="fatal: Not a valid object name",
        )
        with pytest.raises(subprocess.CalledProcessError):
            git.is_ancestor(
                tmp_path,
                "abc",
                "origin/main",
                stderr_path=err_log,
            )
    assert "Not a valid object name" in err_log.read_text(encoding="utf-8")


def test_push_force_branch(tmp_path: Path) -> None:
    """Force-push a named branch via the git CLI."""
    with mock.patch.object(git, "_run_git_cmd") as run_cmd:
        git.push(tmp_path, branch="my-branch", force=True)
    run_cmd.assert_called_once_with(
        ["git", "push", "origin", "--force", "my-branch"],
        cwd=tmp_path,
        stderr_path=None,
        timeout=None,
    )


def test_push_set_upstream(tmp_path: Path) -> None:
    """``set_upstream=True`` adds `-u` ahead of the remote name."""
    with mock.patch.object(git, "_run_git_cmd") as run_cmd:
        git.push(tmp_path, branch="release", set_upstream=True)
    run_cmd.assert_called_once_with(
        ["git", "push", "-u", "origin", "release"],
        cwd=tmp_path,
        stderr_path=None,
        timeout=None,
    )


def test_push_retries_success_first_try(tmp_path: Path) -> None:
    """Return immediately when the first push succeeds."""
    with mock.patch.object(git, "_run_git_cmd") as run_cmd:
        git.push(
            tmp_path,
            branch="main",
            retries=2,
            rebase_branch="main",
            stderr_path=None,
        )
    run_cmd.assert_called_once()


def test_push_retries_raises_after_limit(tmp_path: Path) -> None:
    """Raise `CalledProcessError` after pull/retry cycles are exhausted."""
    err_log = tmp_path / "err.log"

    def _cmd_side_effect(cmd: list[str], **_kwargs: object) -> mock.MagicMock:
        if "pull" in cmd:
            return mock.MagicMock()
        raise subprocess.CalledProcessError(1, "git push")

    with mock.patch.object(git, "_run_git_cmd", side_effect=_cmd_side_effect):
        with pytest.raises(subprocess.CalledProcessError):
            git.push(
                tmp_path,
                branch="main",
                retries=1,
                rebase_branch="main",
                stderr_path=err_log,
            )


def test_push_pull_failure_raises(tmp_path: Path) -> None:
    """Re-raise when CLI `pull --rebase` fails after a rejected push."""
    log = tmp_path / "log.txt"
    push_error = subprocess.CalledProcessError(1, "git push")
    pull_error = subprocess.CalledProcessError(1, "git pull")

    def _cmd_side_effect(cmd: list[str], **_kwargs: object) -> mock.MagicMock:
        if "pull" in cmd:
            raise pull_error
        raise push_error

    with mock.patch.object(git, "_run_git_cmd", side_effect=_cmd_side_effect):
        with pytest.raises(subprocess.CalledProcessError):
            git.push(
                tmp_path,
                branch="main",
                retries=3,
                rebase_branch="main",
                stderr_path=log,
            )


def test_push_retries_requires_rebase_branch(tmp_path: Path) -> None:
    """Raise when retries are requested without a rebase branch."""
    with pytest.raises(ValueError, match="rebase_branch"):
        git.push(tmp_path, retries=1)


def test_origin_main_has_path_matching_found(tmp_path: Path) -> None:
    """Return True when a listing line matches *pattern*."""
    listing = tmp_path / "tree.txt"

    def _write_listing(*_args: object, **kwargs: object) -> mock.MagicMock:
        stdout = kwargs.get("stdout")
        assert stdout is not None
        stdout.write("data/advisories/t/2025/0042/advisory.yaml\n")
        return mock.MagicMock()

    with mock.patch.object(git, "_run_git_cmd", side_effect=_write_listing) as run_cmd:
        assert git.origin_main_has_path_matching(
            tmp_path,
            r"data/advisories/.*/2025/0042/",
            listing,
        )
    run_cmd.assert_called_once()


def test_origin_main_has_path_matching_not_found(tmp_path: Path) -> None:
    """Return False when no listing line matches *pattern*."""
    listing = tmp_path / "tree.txt"

    def _write_listing(*_args: object, **kwargs: object) -> mock.MagicMock:
        stdout = kwargs.get("stdout")
        assert stdout is not None
        stdout.write("data/advisories/t/2025/0001/advisory.yaml\n")
        return mock.MagicMock()

    with mock.patch.object(git, "_run_git_cmd", side_effect=_write_listing):
        assert not git.origin_main_has_path_matching(
            tmp_path,
            r"data/advisories/.*/2025/9999/",
            listing,
        )


def test_index_add_commit(tmp_path: Path) -> None:
    """Stage paths and commit via the git CLI."""
    with mock.patch.object(git, "_run_git_cmd") as run_cmd:
        git.index_add_commit(tmp_path, ["a.yaml"], "msg", stderr_path=None)
    assert run_cmd.call_count == 2
    assert run_cmd.call_args_list[1].args[0] == ["git", "commit", "-m", "msg"]


def test_index_add_commit_stage_only(tmp_path: Path) -> None:
    """When ``commit=False``, paths are staged but not committed."""
    with mock.patch.object(git, "_run_git_cmd") as run_cmd:
        git.index_add_commit(tmp_path, ["a.yaml"], "", commit=False)
    run_cmd.assert_called_once_with(
        ["git", "add", "a.yaml"],
        cwd=tmp_path,
        stderr_path=None,
    )


def test_working_tree_diff_cached(tmp_path: Path) -> None:
    """Return cached diff output from the git CLI."""
    with mock.patch.object(
        git,
        "_run_git_cmd",
        return_value=mock.MagicMock(stdout="diff\n"),
    ):
        assert git.working_tree_diff(tmp_path, cached=True) == "diff\n"


def test_working_tree_diff_cached_with_other_ref(tmp_path: Path) -> None:
    """Compare cached diff against another ref when requested."""
    with mock.patch.object(
        git,
        "_run_git_cmd",
        return_value=mock.MagicMock(stdout="diff\n"),
    ) as run_cmd:
        assert git.working_tree_diff(tmp_path, cached=True, other_ref="mr_1") == "diff\n"
    assert run_cmd.call_args.args[0] == ["git", "diff", "--cached", "mr_1"]


def test_rebase_onto_remote_adds_missing_remote(tmp_path: Path) -> None:
    """Add remote when missing, fetch, and rebase."""
    calls: list[list[str]] = []

    def _cmd_side_effect(cmd: list[str], **_kwargs: object) -> mock.MagicMock:
        calls.append(cmd)
        if cmd[:2] == ["git", "remote"] and len(cmd) == 2:
            return mock.MagicMock(stdout="origin\n")
        return mock.MagicMock(stdout="")

    with mock.patch.object(git, "_run_git_cmd", side_effect=_cmd_side_effect):
        git.rebase_onto_remote(
            tmp_path,
            remote_name="glab-base",
            remote_repository="https://gitlab.com/g/up.git",
            revision="main",
        )
    assert ["git", "remote", "add", "glab-base", "https://gitlab.com/g/up.git"] in calls
    assert ["git", "fetch", "glab-base", "main"] in calls
    assert ["git", "rebase", "glab-base/main"] in calls


def test_rebase_onto_remote_skips_existing_remote(tmp_path: Path) -> None:
    """Skip ``git remote add`` when the remote already exists."""
    calls: list[list[str]] = []

    def _cmd_side_effect(cmd: list[str], **_kwargs: object) -> mock.MagicMock:
        calls.append(cmd)
        if cmd[:2] == ["git", "remote"] and len(cmd) == 2:
            return mock.MagicMock(stdout="glab-base\n")
        return mock.MagicMock(stdout="")

    with mock.patch.object(git, "_run_git_cmd", side_effect=_cmd_side_effect):
        git.rebase_onto_remote(
            tmp_path,
            remote_name="glab-base",
            remote_repository="https://gitlab.com/g/up.git",
            revision="main",
        )
    assert not any(cmd[:3] == ["git", "remote", "add"] for cmd in calls)


def test_commit_and_push(tmp_path: Path) -> None:
    """Stage, commit, and push via the git CLI."""
    with mock.patch.object(git, "index_add_commit") as add:
        with mock.patch.object(git, "push") as push:
            git.commit_and_push(
                tmp_path,
                ["a.yaml"],
                "msg",
                "main",
                retries=2,
                stderr_path=None,
            )
    add.assert_called_once()
    push.assert_called_once_with(
        tmp_path,
        "main",
        remote="origin",
        retries=2,
        rebase_branch="main",
        stderr_path=None,
    )


def test_working_tree_diff(tmp_path: Path) -> None:
    """Return `git diff` output for the working tree."""
    with mock.patch.object(git, "_run_git_cmd") as run_cmd:
        run_cmd.return_value = mock.MagicMock(stdout="-    newTag: old\n")
        assert git.working_tree_diff(tmp_path) == "-    newTag: old\n"


def test_changed_paths_from_status(tmp_path: Path) -> None:
    """Parse porcelain status lines into repo-relative paths."""
    with mock.patch.object(git, "_run_git_cmd") as run_cmd:
        run_cmd.return_value = mock.MagicMock(
            stdout=" M path/a.yaml\n?? path/b.yaml\n",
        )
        out = git.changed_paths_from_status(tmp_path)
    assert out == ["path/a.yaml", "path/b.yaml"]


def test_changed_paths_from_status_skips_short_lines(tmp_path: Path) -> None:
    """Ignore malformed porcelain lines shorter than four characters."""
    with mock.patch.object(git, "_run_git_cmd") as run_cmd:
        run_cmd.return_value = mock.MagicMock(stdout="??\n M ok.yaml\n")
        out = git.changed_paths_from_status(tmp_path)
    assert out == ["ok.yaml"]


def test_set_remote_url(tmp_path: Path) -> None:
    """Update the URL for a named remote."""
    with mock.patch.object(git, "_run_git_cmd") as run_cmd:
        git.set_remote_url(tmp_path, "origin", "https://example/repo.git")
    run_cmd.assert_called_once_with(
        ["git", "remote", "set-url", "origin", "https://example/repo.git"],
        cwd=tmp_path,
        stderr_path=None,
    )


def test_diff_files(tmp_path: Path) -> None:
    """Return lists of file paths changed between two commits."""
    mock_result = mock.MagicMock()
    mock_result.stdout = "file1.txt\nfile2.txt\n\n"

    with mock.patch.object(git, "_run_git_cmd", return_value=mock_result) as run_cmd:
        result = git.diff_files(tmp_path, "sha1", "sha2", "AM", stderr_path=None)

    assert result == ["file1.txt", "file2.txt"]
    run_cmd.assert_called_once_with(
        ["git", "diff", "--name-only", "--diff-filter=AM", "sha1", "sha2"],
        cwd=tmp_path,
        stderr_path=None,
    )


def test_show_file(tmp_path: Path) -> None:
    """Return file content at revision:path via git show."""
    mock_result = mock.MagicMock()
    mock_result.stdout = "hello world\n"

    with mock.patch.object(git, "_run_git_cmd", return_value=mock_result) as run_cmd:
        result = git.show_file(tmp_path, "revision123", "some/path.txt", stderr_path=None)

    assert result == "hello world\n"
    run_cmd.assert_called_once_with(
        ["git", "show", "revision123:some/path.txt"],
        cwd=tmp_path,
        stderr_path=None,
    )


def test_file_change_log(tmp_path: Path) -> None:
    """Return formatted git log excluding git metadata lines."""
    git_log_output = (
        "commit-hash date author <email>\n"
        "diff --git a/some/path.txt b/some/path.txt\n"
        "index 123..456 100644\n"
        "--- a/some/path.txt\n"
        "+++ b/some/path.txt\n"
        "+added line\n"
        "-removed line\n"
    )
    mock_result = mock.MagicMock()
    mock_result.stdout = git_log_output

    with mock.patch.object(git, "_run_git_cmd", return_value=mock_result) as run_cmd:
        result = git.file_change_log(
            tmp_path,
            "some/path.txt",
            "from_sha",
            "to_sha",
            stderr_path=None,
        )

    expected = "commit-hash date author <email>\n" "+added line\n" "-removed line"
    assert result == expected
    run_cmd.assert_called_once_with(
        [
            "git",
            "log",
            "-p",
            "--no-merges",
            "--format=%h %ad %an <%ae>",
            "--date=iso",
            "--no-show-signature",
            "from_sha..to_sha",
            "--",
            "some/path.txt",
        ],
        cwd=tmp_path,
        stderr_path=None,
    )


def test_last_commit_date(tmp_path: Path) -> None:
    """Return formatted date of the last commit that modified a path."""
    mock_result = mock.MagicMock()
    mock_result.stdout = " 2026-09-03T12:00:00Z \n"

    with mock.patch.object(git, "_run_git_cmd", return_value=mock_result) as run_cmd:
        result = git.last_commit_date(
            tmp_path,
            "some/path.txt",
            "revision123",
            "%Y-%m-%dT%H:%M:%SZ",
            stderr_path=None,
        )

    assert result == "2026-09-03T12:00:00Z"
    run_cmd.assert_called_once_with(
        [
            "git",
            "log",
            "-1",
            "--date=format:%Y-%m-%dT%H:%M:%SZ",
            "--pretty=format:%ad",
            "revision123",
            "--",
            "some/path.txt",
        ],
        cwd=tmp_path,
        stderr_path=None,
    )


@pytest.mark.parametrize("legacy", [True, False])
def test_tree_has_directory_outside_sparse_checkout(tmp_path: Path, legacy: bool) -> None:
    """Detect the repository layout even when sparse checkout hides all advisories."""

    def run(*args: str) -> None:
        subprocess.run(["git", *args], cwd=tmp_path, check=True, capture_output=True)

    run("init")
    relative = (
        "data/advisories/other/2025/0042/advisory.yaml"
        if legacy
        else "data/other/2025/0042.yaml"
    )
    advisory = tmp_path / relative
    advisory.parent.mkdir(parents=True)
    advisory.write_text("spec: {}\n")
    run("add", ".")
    run("-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-m", "test")
    run("update-ref", "refs/remotes/origin/main", "HEAD")
    run("sparse-checkout", "set", "data/advisories/new", "data/new")
    assert not advisory.exists()
    assert git.tree_has_directory(tmp_path, "data/advisories") is legacy


@pytest.mark.parametrize(
    ("raw_diff", "expected_path"),
    [
        ("", None),
        (":000000 100644 0000000 aaaaaaa A\0advisory.yaml\0", "advisory.yaml"),
        (":000000 120000 0000000 aaaaaaa A\0link\0", None),
        (":100644 100644 aaaaaaa bbbbbbb M\0config.yaml\0", None),
        (
            ":000000 100644 0000000 aaaaaaa A\0advisory.yaml\0"
            ":100644 000000 bbbbbbb 0000000 D\0config.yaml\0",
            None,
        ),
    ],
)
def test_single_added_regular_file(
    tmp_path: Path, raw_diff: str, expected_path: str | None
) -> None:
    """Check every diff entry and reject symlinks, edits, or additional paths."""
    with mock.patch.object(
        git, "_run_git_cmd", return_value=mock.Mock(returncode=0, stdout=raw_diff)
    ) as run_cmd:
        if raw_diff and expected_path is None:
            with pytest.raises(ValueError, match="one new regular file"):
                git.single_added_regular_file(tmp_path, "base", "head")
        else:
            assert git.single_added_regular_file(tmp_path, "base", "head") == expected_path
    assert run_cmd.call_args.args[0][-2:] == ["base...head", "--"]


def test_single_added_regular_file_fetches_hidden_merge_base(tmp_path: Path) -> None:
    """Recover the merge base when a depth-one clone cannot see it."""
    with mock.patch.object(
        git,
        "_run_git_cmd",
        side_effect=[
            mock.Mock(returncode=1),
            mock.Mock(stdout="true\n"),
            mock.Mock(),
            mock.Mock(stdout=":000000 100644 0000000 aaaaaaa A\0advisory.yaml\0"),
        ],
    ) as run_cmd:
        assert (
            git.single_added_regular_file(tmp_path, "origin/main", "head", fetch_timeout=30)
            == "advisory.yaml"
        )
    assert run_cmd.call_args_list[2].args[0] == ["git", "fetch", "--unshallow", "origin"]
    assert run_cmd.call_args_list[2].kwargs["timeout"] == 30


@pytest.mark.parametrize(
    ("ref", "status", "is_definitive"),
    [
        ("claim", "[remote rejected]", True),
        ("claim", "[rejected]", True),
        ("claim", "[remote failure]", False),
        ("other", "[remote rejected]", False),
    ],
)
def test_definitive_push_rejection_is_ref_specific(
    ref: str, status: str, is_definitive: bool
) -> None:
    """Require an explicit rejection for the requested branch."""
    error = subprocess.CalledProcessError(
        1, ["git", "push"], output=f"!\tHEAD:refs/heads/{ref}\t{status} (hook declined)"
    )
    assert git.is_definitive_push_rejection(error, "claim") is is_definitive


def test_delete_branch_with_lease_pins_claim_sha(tmp_path: Path) -> None:
    """Ask Git to compare the claim SHA atomically when deleting the ref."""
    with mock.patch.object(git, "_run_git_cmd") as run:
        git.delete_branch_with_lease(tmp_path, "claim", "claim-sha", timeout=30)
    run.assert_called_once_with(
        [
            "git",
            "push",
            "--force-with-lease=refs/heads/claim:claim-sha",
            "origin",
            ":refs/heads/claim",
        ],
        cwd=tmp_path,
        stderr_path=None,
        timeout=30,
    )
