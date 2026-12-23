"""Unit tests for URL parsing, paper trail, classification, and close rules."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from release_service_utils.scripts.flatten_advisory_history.flatten_advisory_history import (
    INTENDED_ORDER,
    TOKEN_ENV,
    build_parser,
    default_backup_branch,
    default_topic_branch,
    gitlab_auth_from_args,
    gitlab_client_from_args,
    main,
    paper_trail_from_args,
    resolve_snapshot_sha,
    should_close_merge_request,
)
from release_service_utils.scripts.flatten_advisory_history.gitlabops import (
    ORIGINAL_COMMIT_PREFIX,
    SEE_MERGE_REQUEST_PREFIX,
    build_paper_trail_message,
    clone_url_without_userinfo,
    host_from_clone_url,
    project_path_from_clone_url,
)
from release_service_utils.scripts.flatten_advisory_history.gitops import (
    CherryPickError,
    CommitInfo,
    FlattenError,
    LeaseFailureError,
    MissingRefError,
    OctopusMergeError,
    ProtectionError,
    TreeMismatchError,
    UnexpectedAddError,
    parse_first_parent_log,
)
from release_service_utils.scripts.flatten_advisory_history.rewrite import (
    is_add_only_diff,
    is_squashable_add,
    looks_like_add,
)

from .conftest import GitHarness, linear_history


def _commit(
    *,
    sha: str = "aa" * 20,
    parents: tuple[str, ...] = ("bb" * 20,),
    subject: str = "[Konflux Release] new advisory for pkg",
    name_status: tuple[tuple[str, str], ...] = (("A", "data/advisories/pkg.yaml"),),
) -> CommitInfo:
    """Return a CommitInfo with advisory-add defaults."""
    return CommitInfo(
        sha=sha,
        parents=parents,
        author_name="Bot",
        author_email="bot@example.com",
        author_date=1000000000,
        tree="cc" * 20,
        subject=subject,
        body="",
        name_status=name_status,
    )


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("https://gitlab.cee.redhat.com/releng/advisories.git", "releng/advisories"),
        (
            "https://oauth2:sometoken@gitlab.cee.redhat.com/releng/advisories.git",
            "releng/advisories",
        ),
        ("git@gitlab.cee.redhat.com:releng/advisories.git", "releng/advisories"),
        (
            "ssh://git@gitlab.cee.redhat.com/releng/advisories.git",
            "releng/advisories",
        ),
        (
            "https://gitlab.cee.redhat.com/rhtap-release/advisories.git",
            "rhtap-release/advisories",
        ),
        (
            "https://gitlab.cee.redhat.com/releng/advisories.git/",
            "releng/advisories",
        ),
    ],
)
def test_project_path_from_clone_url(url: str, expected: str) -> None:
    """Parse HTTPS, SSH, and credentialed clone URLs into group/project."""
    assert project_path_from_clone_url(url) == expected


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("https://gitlab.cee.redhat.com/releng/advisories.git", "gitlab.cee.redhat.com"),
        (
            "https://oauth2:sometoken@gitlab.cee.redhat.com/releng/advisories.git",
            "gitlab.cee.redhat.com",
        ),
        ("git@gitlab.cee.redhat.com:releng/advisories.git", "gitlab.cee.redhat.com"),
        (
            "ssh://git@gitlab.cee.redhat.com/releng/advisories.git",
            "gitlab.cee.redhat.com",
        ),
    ],
)
def test_host_from_clone_url(url: str, expected: str) -> None:
    """Parse the GitLab hostname and never keep userinfo."""
    assert host_from_clone_url(url) == expected
    assert "sometoken" not in host_from_clone_url(url)


def test_clone_url_without_userinfo_strips_token() -> None:
    """HTTPS userinfo must not remain on the stored clone URL."""
    url = "https://oauth2:sometoken@gitlab.cee.redhat.com/releng/advisories.git"
    cleaned = clone_url_without_userinfo(url)
    assert cleaned == "https://gitlab.cee.redhat.com/releng/advisories.git"
    assert "sometoken" not in cleaned


def test_gitlab_auth_from_origin_and_token(
    harness: GitHarness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """GITLAB_TOKEN plus origin URL supply host, token, and clone URL."""
    harness.initial_commit()
    harness.git(
        "remote",
        "add",
        "origin",
        "https://oauth2:sometoken@gitlab.cee.redhat.com/releng/advisories.git",
    )
    monkeypatch.setenv(TOKEN_ENV, "glpat-real")
    auth = gitlab_auth_from_args(argparse.Namespace(repo=harness.path))
    assert auth is not None
    assert auth.gitlab_host == "gitlab.cee.redhat.com"
    assert auth.access_token == "glpat-real"
    assert auth.git_repo == "https://gitlab.cee.redhat.com/releng/advisories.git"
    assert "sometoken" not in auth.git_repo


def test_gitlab_auth_missing_token_returns_none(
    harness: GitHarness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No GITLAB_TOKEN means no API auth (skip-mr-lookup / list-leftovers)."""
    monkeypatch.delenv(TOKEN_ENV, raising=False)
    assert gitlab_auth_from_args(argparse.Namespace(repo=harness.path)) is None


def test_gitlab_auth_token_without_origin_raises(
    harness: GitHarness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """GITLAB_TOKEN with no origin remote is an error."""
    harness.initial_commit()
    monkeypatch.setenv(TOKEN_ENV, "glpat-real")
    with pytest.raises(FlattenError, match="no origin remote"):
        gitlab_auth_from_args(argparse.Namespace(repo=harness.path))


def test_project_path_strips_token_and_does_not_use_raw_url() -> None:
    """A credentialed URL must not leak the token into the trailer path."""
    url = "https://oauth2:sometoken@gitlab.cee.redhat.com/releng/advisories.git"
    path = project_path_from_clone_url(url)
    assert path == "releng/advisories"
    assert "sometoken" not in path
    assert "https://" not in path
    message = build_paper_trail_message(
        "HUM-1",
        "",
        old_sha="deadbeef",
        project_path=path,
        iid=8148,
    )
    assert "sometoken" not in message
    assert "See merge request releng/advisories!8148" in message
    assert "See merge request https://" not in message


def test_paper_trail_keeps_existing_see_merge_request() -> None:
    """Do not duplicate See merge request; still add Original-Commit."""
    message = build_paper_trail_message(
        "docs: ci",
        "See merge request group/project!9",
        old_sha="abc123",
        project_path="group/project",
        iid=9,
    )
    assert message.count(SEE_MERGE_REQUEST_PREFIX) == 1
    assert f"{ORIGINAL_COMMIT_PREFIX}abc123" in message


def test_paper_trail_missing_mr_writes_original_commit_only() -> None:
    """Empty GitLab result still writes Original-Commit."""
    message = build_paper_trail_message(
        "HUM-1",
        "body",
        old_sha="abc123",
        project_path="releng/advisories",
        iid=None,
    )
    assert SEE_MERGE_REQUEST_PREFIX not in message
    assert f"{ORIGINAL_COMMIT_PREFIX}abc123" in message


def test_squashable_ff_add() -> None:
    """A single-parent add-only create-advisory commit is squashable."""
    assert is_squashable_add(_commit()) is True


def test_squashable_merge_add() -> None:
    """A konflux-advisory merge whose first-parent diff is all A is squashable."""
    commit = _commit(
        parents=("bb" * 20, "dd" * 20),
        subject="Merge branch 'konflux-advisory-tenant-deadbeef0001' into 'main'",
    )
    assert looks_like_add(commit) is True
    assert is_squashable_add(commit) is True


def test_add_subject_with_modification_aborts() -> None:
    """Prefix match plus a file modification is unexpected."""
    commit = _commit(name_status=(("M", "data/advisories/pkg.yaml"),))
    with pytest.raises(UnexpectedAddError):
        is_squashable_add(commit)


def test_merge_add_not_add_only_aborts() -> None:
    """A konflux-advisory merge whose diff is not add-only aborts."""
    commit = _commit(
        parents=("bb" * 20, "dd" * 20),
        subject="Merge branch 'konflux-advisory-tenant-deadbeef0001' into 'main'",
        name_status=(("M", "data/advisories/pkg.yaml"),),
    )
    with pytest.raises(UnexpectedAddError):
        is_squashable_add(commit)


def test_octopus_aborts() -> None:
    """More than two parents abort."""
    commit = _commit(parents=("a" * 40, "b" * 40, "c" * 40), subject="Merge three")
    with pytest.raises(OctopusMergeError):
        is_squashable_add(commit)


def test_parse_first_parent_log_roundtrip() -> None:
    """Parse the flatten log format into CommitInfo."""
    text = (
        "\x1e"
        + "\x1f".join(
            [
                "aa" * 20,
                "bb" * 20,
                "Bot",
                "bot@example.com",
                "1000000000",
                "cc" * 20,
                "[Konflux Release] new advisory for pkg",
            ]
        )
        + "\x00\x00A\tdata/advisories/pkg.yaml\n"
    )
    commits = parse_first_parent_log(text)
    assert len(commits) == 1
    assert commits[0].subject.startswith("[Konflux Release]")
    assert commits[0].name_status == (("A", "data/advisories/pkg.yaml"),)


def test_should_close_keeps_descendant(harness: GitHarness) -> None:
    """A source SHA that is a descendant of new main is kept."""
    linear_history(harness)
    new_main = harness.sha()
    child = harness.add_advisory("later", "1000000600")
    assert (
        should_close_merge_request(
            source_sha=child,
            repo=harness.path,
            new_main=new_main,
        )
        is False
    )


def test_should_close_unknown_sha(harness: GitHarness) -> None:
    """The helper treats a missing SHA as close; close-mrs skips those first."""
    linear_history(harness)
    assert (
        should_close_merge_request(
            source_sha="deadbeef" * 5,
            repo=harness.path,
            new_main=harness.sha(),
        )
        is True
    )


def test_should_close_ancestry_failure(harness: GitHarness) -> None:
    """A source that is not a descendant is closed."""
    root = harness.initial_commit()
    harness.add_advisory("pkg", "1000000100")
    new_main = harness.sha()
    harness.git("checkout", "-b", "old", root)
    old = harness.add_advisory("old", "1000000999")
    harness.git("checkout", "main")
    assert (
        should_close_merge_request(
            source_sha=old,
            repo=harness.path,
            new_main=new_main,
        )
        is True
    )


def test_default_archive_and_topic_names_include_utc_seconds() -> None:
    """Create-only defaults include UTC time so same-day retries do not collide."""
    frozen = datetime(2026, 11, 20, 14, 5, 30, tzinfo=timezone.utc)
    datetime_mod = (
        "release_service_utils.scripts.flatten_advisory_history."
        "flatten_advisory_history.datetime"
    )
    with patch(datetime_mod) as mock_dt:
        mock_dt.now.return_value = frozen
        assert default_backup_branch() == "archive/pre-flatten-2026-11-20T140530Z"
        assert default_topic_branch() == "flatten/2026-11-20T140530Z"


def test_help_lists_intended_order_and_human_ping(capsys: pytest.CaptureFixture[str]) -> None:
    """No subcommand prints help including apply-main and the post-push ping."""
    assert main([]) == 0
    out = capsys.readouterr().out
    assert "apply-main" in out
    assert "ping" in out.lower() and "downstream" in out.lower()
    assert "ci.skip" in out
    assert "GITLAB_TOKEN" in out
    assert "run-all" not in out
    assert "push-topic" in out
    assert "close-mrs" in out
    assert "do not run on incremental" in out
    assert "unprotect main if needed" not in out
    assert "# HUMAN: unprotect main" not in out
    assert "Allowed to force push" in out
    assert INTENDED_ORDER.splitlines()[0] in out
    assert "Intended command order" in out


def test_help_does_not_treat_ci_skip_message_as_mechanism(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Skip-ci is -o ci.skip, not a [ci skip] checkpoint message."""
    build_parser().print_help()
    out = capsys.readouterr().out
    assert "ci.skip" in out
    assert "[ci skip]" not in out
    assert "checkpoint message" not in out


def test_mode_incremental_is_rejected(tmp_path: Path) -> None:
    """--mode incremental is not a valid choice."""
    repo = tmp_path / "repo"
    repo.mkdir()
    with pytest.raises(SystemExit):
        main(["--repo", str(repo), "--mode", "incremental", "status"])


def test_list_commit_mrs_not_imported_from_vcs_gitlab() -> None:
    """Paper-trail lookup lives in this package, not vcs.gitlab."""
    import release_service_utils.helpers.vcs.gitlab as vcs_gitlab
    from release_service_utils.scripts.flatten_advisory_history import gitlabops as glops

    assert not hasattr(vcs_gitlab, "list_commit_merge_requests")
    assert not hasattr(vcs_gitlab, "iter_merged_merge_requests")
    assert hasattr(glops, "list_commit_merge_requests")


def test_module_entry_point_imports_main() -> None:
    """The package ``__main__`` module exposes the flatten entry point."""
    from release_service_utils.scripts.flatten_advisory_history import (
        __main__ as entry,
    )
    from release_service_utils.scripts.flatten_advisory_history import (
        flatten_advisory_history as cli,
    )

    assert entry.main is cli.main


def test_clone_url_without_userinfo_keeps_ssh() -> None:
    """SSH clone URLs have no userinfo to strip."""
    url = "git@gitlab.cee.redhat.com:releng/advisories.git"
    assert clone_url_without_userinfo(url) == url


def test_empty_clone_url_raises() -> None:
    """An empty clone URL is rejected before host/path parsing."""
    with pytest.raises(ValueError, match="empty"):
        project_path_from_clone_url("  ")
    with pytest.raises(ValueError, match="empty"):
        host_from_clone_url("  ")


def test_https_url_without_path_has_no_project() -> None:
    """A host-only HTTPS URL cannot yield a project path."""
    with pytest.raises(ValueError, match="project path"):
        project_path_from_clone_url("https://gitlab.example.com")
    assert host_from_clone_url("https://gitlab.example.com") == "gitlab.example.com"


def test_path_only_url_has_no_host() -> None:
    """A bare group/project string is not a GitLab clone URL."""
    with pytest.raises(ValueError, match="host"):
        host_from_clone_url("releng/advisories")


def test_gitlab_auth_rejects_non_gitlab_origin(
    harness: GitHarness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An origin URL without a host is not usable as GitLab auth."""
    harness.initial_commit()
    harness.git("remote", "add", "origin", "releng/advisories")
    monkeypatch.setenv(TOKEN_ENV, "glpat-real")
    with pytest.raises(FlattenError, match="not a GitLab clone URL"):
        gitlab_auth_from_args(argparse.Namespace(repo=harness.path))


def test_gitlab_client_requires_token(
    harness: GitHarness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """close-mrs and similar commands require GITLAB_TOKEN."""
    monkeypatch.delenv(TOKEN_ENV, raising=False)
    with pytest.raises(FlattenError, match="GITLAB_TOKEN"):
        gitlab_client_from_args(argparse.Namespace(repo=harness.path, command="close-mrs"))


def test_paper_trail_requires_token_or_skip(
    harness: GitHarness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Rewrite without --skip-mr-lookup needs GITLAB_TOKEN."""
    monkeypatch.delenv(TOKEN_ENV, raising=False)
    with pytest.raises(FlattenError, match="skip-mr-lookup"):
        paper_trail_from_args(argparse.Namespace(repo=harness.path, skip_mr_lookup=False))


def test_paper_trail_from_args_loads_project(
    harness: GitHarness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Rewrite MR lookup builds PaperTrailConfig from origin and GITLAB_TOKEN."""
    harness.initial_commit()
    harness.git(
        "remote",
        "add",
        "origin",
        "https://gitlab.example.com/releng/advisories.git",
    )
    monkeypatch.setenv(TOKEN_ENV, "tok")
    project = MagicMock()
    project.id = 42
    client = MagicMock()
    with (
        patch(
            "release_service_utils.scripts.flatten_advisory_history."
            "flatten_advisory_history.gitlab.client",
            return_value=client,
        ),
        patch(
            "release_service_utils.scripts.flatten_advisory_history."
            "flatten_advisory_history.gitlab.get_project",
            return_value=project,
        ),
    ):
        trail = paper_trail_from_args(
            argparse.Namespace(repo=harness.path, skip_mr_lookup=False)
        )
    assert trail.skip_lookup is False
    assert trail.host == "gitlab.example.com"
    assert trail.token == "tok"
    assert trail.project_id == 42
    assert trail.project_path == "releng/advisories"


def test_resolve_snapshot_sha_missing_without_create(harness: GitHarness) -> None:
    """Reading the snapshot without creating it fails when the ref is absent."""
    harness.initial_commit()
    with pytest.raises(MissingRefError, match="snapshot"):
        resolve_snapshot_sha(harness.path, "HEAD", create=False)


def test_resolve_snapshot_sha_unresolvable_source(harness: GitHarness) -> None:
    """Creating the snapshot requires a resolvable --source-ref."""
    harness.initial_commit()
    with pytest.raises(FlattenError, match="cannot resolve"):
        resolve_snapshot_sha(harness.path, "origin/missing", create=True)


def test_main_requires_repo() -> None:
    """A subcommand without --repo is a parser error."""
    with pytest.raises(SystemExit):
        main(["status"])


@pytest.mark.parametrize(
    "exc",
    [
        LeaseFailureError("origin/main moved"),
        ProtectionError("protected branch"),
        CherryPickError("cherry-pick conflict"),
        TreeMismatchError("git diff origin/main HEAD is not empty"),
    ],
)
def test_main_maps_classified_errors_to_exit_1(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, exc: Exception
) -> None:
    """Lease, protection, cherry-pick, and tree-mismatch errors exit 1 after logging."""
    repo = tmp_path / "repo"
    repo.mkdir()
    caplog.set_level("ERROR")
    with patch(
        "release_service_utils.scripts.flatten_advisory_history."
        "flatten_advisory_history.cmd_status",
        side_effect=exc,
    ):
        assert main(["--repo", str(repo), "status"]) == 1
    assert str(exc) in caplog.text


def test_empty_name_status_is_not_add_only() -> None:
    """An add-shaped subject with no name-status is not squashable."""
    commit = _commit(name_status=())
    assert is_add_only_diff(commit) is False
    with pytest.raises(UnexpectedAddError):
        is_squashable_add(commit)


def test_commit_info_message_includes_body() -> None:
    """CommitInfo.message joins subject and body, or subject alone."""
    with_body = CommitInfo(
        sha="aa" * 20,
        parents=("bb" * 20,),
        author_name="Bot",
        author_email="bot@example.com",
        author_date=1,
        tree="cc" * 20,
        subject="HUM-1",
        body="details",
    )
    assert with_body.message == "HUM-1\n\ndetails\n"
    without_body = _commit(subject="HUM-1")
    assert without_body.message == "HUM-1\n"


def test_parse_first_parent_log_skips_malformed_records() -> None:
    """Skip short headers, empty SHAs, and name-status lines without a tab."""
    header = "\x1f".join(
        [
            "aa" * 20,
            "bb" * 20,
            "Bot",
            "bot@example.com",
            "1000000000",
            "cc" * 20,
            "HUM-1",
        ]
    )
    text = (
        "\x1e"
        + header
        + "\x00body only"
        + "\x1eshort\x00\x00"
        + "\x1e"
        + "\x1f".join(["", "p", "n", "e", "1", "t", "s"])
        + "\x00\x00"
        + "\x1e"
        + header
        + "\x00\x00notab\nA\tfile.yaml\n"
    )
    commits = parse_first_parent_log(text)
    assert len(commits) == 2
    assert commits[0].body == "body only"
    assert commits[0].name_status == ()
    assert commits[1].name_status == (("A", "file.yaml"),)
