"""Tests for `vcs.gitlab`."""

from __future__ import annotations

import os
import time
from pathlib import Path
from unittest import mock

import pytest

from . import git
from gitlab.exceptions import GitlabConnectionError, GitlabError

from . import gitlab


def _stub_merge_request_reload(
    merge_request: mock.Mock,
    *,
    get_side_effect: object | None = None,
) -> None:
    """Wire ``manager.get`` + ``_update_attrs`` like a real python-gitlab MR."""
    merge_request.get_id.return_value = 1

    def _fresh_from_current() -> mock.Mock:
        fresh = mock.Mock()
        attrs = {
            "state": merge_request.state,
            "merge_status": getattr(merge_request, "merge_status", None),
            "detailed_merge_status": getattr(merge_request, "detailed_merge_status", None),
            "merge_commit_sha": getattr(merge_request, "merge_commit_sha", None),
            "sha": getattr(merge_request, "sha", None),
            "target_branch": getattr(merge_request, "target_branch", None),
            "web_url": merge_request.web_url,
        }
        # Prefer plain dicts so refresh uses ``_attrs`` like python-gitlab.
        fresh._attrs = attrs
        fresh.attributes = attrs
        return fresh

    if get_side_effect is None:
        merge_request.manager.get.side_effect = lambda *_args, **_kwargs: _fresh_from_current()
    else:
        merge_request.manager.get.side_effect = get_side_effect

    def _update_attrs(attrs: dict) -> None:
        for key, value in attrs.items():
            setattr(merge_request, key, value)

    merge_request._update_attrs.side_effect = _update_attrs


def test_read_credentials_from_mount(tmp_path: Path) -> None:
    """Load GitLab host, token, author, and repo URL from a secret mount."""
    secret = tmp_path / "secret"
    secret.mkdir()
    (secret / "gitlab_host").write_text("gitlab.example.com", encoding="utf-8")
    (secret / "gitlab_access_token").write_text("tok", encoding="utf-8")
    (secret / "git_author_name").write_text("Author", encoding="utf-8")
    (secret / "git_author_email").write_text("a@example.com", encoding="utf-8")
    (secret / "git_repo").write_text("https://gitlab.example.com/g/r.git", encoding="utf-8")
    creds = gitlab.read_credentials_from_mount(secret)
    assert creds.gitlab_host == "gitlab.example.com"
    assert creds.access_token == "tok"
    assert creds.git_repo.endswith("r.git")


def test_export_env_for_image_helpers(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Export GitLab credentials to env vars for image helper scripts."""
    secret = tmp_path / "secret"
    secret.mkdir()
    (secret / "gitlab_host").write_text("h", encoding="utf-8")
    (secret / "gitlab_access_token").write_text("t", encoding="utf-8")
    (secret / "git_author_name").write_text("n", encoding="utf-8")
    (secret / "git_author_email").write_text("e", encoding="utf-8")
    (secret / "git_repo").write_text("https://gitlab.example.com/g/r.git", encoding="utf-8")
    creds = gitlab.read_credentials_from_mount(secret)
    gitlab.export_env_for_image_helpers(creds)
    assert os.environ["GITLAB_HOST"] == "h"
    assert os.environ["ACCESS_TOKEN"] == "t"
    for var in ("GITLAB_HOST", "ACCESS_TOKEN", "GIT_AUTHOR_NAME", "GIT_AUTHOR_EMAIL"):
        monkeypatch.delenv(var, raising=False)


def test_raw_file_url() -> None:
    """Build a GitLab raw file URL for a path on the default branch."""
    url = gitlab.raw_file_url(
        "https://gitlab.example.com/g/r.git",
        "path/to/file.yaml",
    )
    assert url == "https://gitlab.example.com/g/r/-/raw/main/path/to/file.yaml"


def test_configure_git_oauth2_auth_sets_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Configure OAuth2 token and GIT_ASKPASS for non-interactive git."""
    monkeypatch.delenv("GIT_ASKPASS", raising=False)
    gitlab.configure_git_oauth2_auth("my-token")
    assert os.environ["GITLAB_OAUTH2_TOKEN"] == "my-token"
    assert os.environ["GIT_TERMINAL_PROMPT"] == "0"
    assert Path(os.environ["GIT_ASKPASS"]).is_file()


def test_clone_project_sparse_delegates_to_git(tmp_path: Path) -> None:
    """Sparse-clone via `git.clone` using an OAuth2-authenticated URL."""
    repo_root = tmp_path / "repo"
    with mock.patch.object(git, "clone", return_value=repo_root) as m:
        out = gitlab.clone_project_sparse(
            "https://gitlab.example.com/g/r.git",
            "main",
            ["schema"],
            parent_dir=tmp_path,
            stderr_path=None,
        )
    assert out is repo_root
    m.assert_called_once()
    assert m.call_args.args[1] == "https://gitlab.example.com/g/r.git"
    assert m.call_args.kwargs["revision"] == "main"
    assert m.call_args.kwargs["shallow"] is True
    assert "oauth2:" not in m.call_args.args[1]


def test_clone_project_sparse_without_revision_uses_remote_head(
    tmp_path: Path,
) -> None:
    """``revision=None`` clones the remote default HEAD."""
    repo_root = tmp_path / "repo"
    with mock.patch.object(git, "clone", return_value=repo_root) as m:
        gitlab.clone_project_sparse(
            "https://gitlab.example.com/g/r.git",
            None,
            ["schema"],
            parent_dir=tmp_path,
            stderr_path=None,
        )
    assert m.call_args.kwargs["revision"] is None


@pytest.mark.parametrize(
    ("repository", "expected"),
    [
        ("https://gitlab.com/org/up.git", "org/up"),
        ("org/up", "org/up"),
    ],
)
def test_gitlab_project_path(repository: str, expected: str) -> None:
    """Normalize repository URLs to ``group/project`` paths."""
    assert gitlab.gitlab_project_path(repository) == expected


def _mock_gitlab_client(
    *,
    create_mr: object | None = None,
    list_pages: list[list[object]] | None = None,
    list_return: list[object] | None = None,
) -> mock.Mock:
    mock_mr = mock.Mock()
    mock_mr.web_url = "https://gitlab.example.com/g/r/-/merge_requests/7"
    mock_mr.iid = 7
    mock_mrs = mock.Mock()
    if list_pages is not None:

        def _list(**kwargs: object) -> list[object]:
            page = int(kwargs["page"])
            return list_pages[page - 1] if page <= len(list_pages) else []

        mock_mrs.list.side_effect = _list
    elif list_return is not None:
        mock_mrs.list.return_value = list_return
    else:
        mock_mrs.list.return_value = []
    mock_mrs.create.return_value = create_mr if create_mr is not None else mock_mr
    mock_project = mock.Mock()
    mock_project.mergerequests = mock_mrs
    mock_gl = mock.Mock()
    mock_gl.projects.get.return_value = mock_project
    return mock_gl


def test_client_builds_python_gitlab_client() -> None:
    """Build a python-gitlab client from host and token."""
    mock_gl = mock.Mock()
    with mock.patch.object(gitlab, "Gitlab", return_value=mock_gl) as mk:
        out = gitlab.client("gitlab.example.com", "tok")
    assert out is mock_gl
    mk.assert_called_once_with(
        "https://gitlab.example.com",
        private_token="tok",
        timeout=gitlab._DEFAULT_GITLAB_REQUEST_TIMEOUT_SECONDS,
    )


@pytest.mark.parametrize(
    ("gitlab_host", "expected"),
    [
        ("gitlab.cee.redhat.com", "https://gitlab.cee.redhat.com"),
        ("gitlab.example.com", "https://gitlab.example.com"),
        ("https://gitlab.example.com", "https://gitlab.example.com"),
        ("http://gitlab.example.com", "http://gitlab.example.com"),
        ("  gitlab.cee.redhat.com  ", "https://gitlab.cee.redhat.com"),
        ("https://gitlab.example.com/", "https://gitlab.example.com/"),
    ],
)
def test_normalize_gitlab_url(gitlab_host: str, expected: str) -> None:
    """Hostname-form secrets get an https scheme; complete URLs are preserved."""
    assert gitlab.normalize_gitlab_url(gitlab_host) == expected


def test_normalize_gitlab_url_rejects_empty() -> None:
    """Empty gitlab_host cannot be turned into a python-gitlab URL."""
    with pytest.raises(ValueError, match="gitlab_host is required"):
        gitlab.normalize_gitlab_url("   ")


def test_is_insufficient_scope_error() -> None:
    """Detect GitLab PAT scope failures."""
    assert gitlab.is_insufficient_scope_error(
        GitlabError("insufficient_scope", response_code=403),
    )
    assert not gitlab.is_insufficient_scope_error(
        GitlabError("forbidden", response_code=403),
    )


def test_is_not_found_error() -> None:
    """Detect GitLab 404 responses."""
    assert gitlab.is_not_found_error(GitlabError("not found", response_code=404))
    assert not gitlab.is_not_found_error(GitlabError("forbidden", response_code=403))
    assert not gitlab.is_not_found_error(RuntimeError("missing"))


def test_client_from_credentials(tmp_path: Path) -> None:
    """Build a client from credentials loaded from a secret mount."""
    secret = tmp_path / "secret"
    secret.mkdir()
    (secret / "gitlab_host").write_text("gitlab.example.com", encoding="utf-8")
    (secret / "gitlab_access_token").write_text("tok", encoding="utf-8")
    (secret / "git_author_name").write_text("Author", encoding="utf-8")
    (secret / "git_author_email").write_text("a@example.com", encoding="utf-8")
    (secret / "git_repo").write_text("https://gitlab.example.com/g/r.git", encoding="utf-8")
    creds = gitlab.read_credentials_from_mount(secret)
    mock_gl = mock.Mock()
    with mock.patch.object(gitlab, "client", return_value=mock_gl) as mk:
        out = gitlab.client_from_credentials(creds)
    assert out is mock_gl
    mk.assert_called_once_with("gitlab.example.com", "tok")


def test_get_project_uses_normalized_path() -> None:
    """Look up the project using the normalized group/project path."""
    client = _mock_gitlab_client()
    gitlab.get_project(client, "https://gitlab.example.com/g/r.git")
    client.projects.get.assert_called_once_with("g/r")


def test_create_merge_request_returns_mr() -> None:
    """Create an MR and return the python-gitlab object."""
    client = _mock_gitlab_client()
    merge_request = gitlab.create_merge_request(
        client,
        "https://gitlab.example.com/g/r.git",
        source_branch="feat",
        target_branch="main",
        title="t",
        description="d",
    )
    assert merge_request.web_url.endswith("/merge_requests/7")
    client.projects.get.return_value.mergerequests.create.assert_called_once_with(
        {
            "source_branch": "feat",
            "target_branch": "main",
            "title": "t",
            "description": "d",
        }
    )


def test_create_merge_request_remove_source_branch() -> None:
    """Pass remove_source_branch when requested."""
    client = _mock_gitlab_client()
    gitlab.create_merge_request(
        client,
        "g/r",
        source_branch="feat",
        target_branch="main",
        title="t",
        description="d",
        remove_source_branch=True,
    )
    payload = client.projects.get.return_value.mergerequests.create.call_args.args[0]
    assert payload["remove_source_branch"] is True


def test_create_merge_request_raises_when_web_url_missing() -> None:
    """Empty web_url is treated as a failed create."""
    bare_mr = mock.Mock()
    bare_mr.web_url = ""
    client = _mock_gitlab_client(create_mr=bare_mr)
    with pytest.raises(ValueError, match="web_url was empty"):
        gitlab.create_merge_request(
            client,
            "g/r",
            source_branch="feat",
            target_branch="main",
            title="t",
            description="d",
        )


def test_iter_open_merge_requests_paginates() -> None:
    """Yield each page of open merge requests."""
    first = mock.Mock()
    first.iid = 1
    second = mock.Mock()
    second.iid = 2
    client = _mock_gitlab_client(list_pages=[[first], [second], []])
    project = client.projects.get("g/r")
    items = list(gitlab.iter_open_merge_requests(project, search="Konflux"))
    assert [item.iid for item in items] == [1, 2]
    project.mergerequests.list.assert_any_call(
        state="opened",
        search="Konflux",
        per_page=100,
        page=1,
    )


def test_commit_is_ancestor_of_matches_merge_base() -> None:
    """A merge-base equal to the commit means the commit is on the ref."""
    project = mock.Mock()
    project.repository_merge_base.return_value = {"id": "abc123"}
    assert gitlab.commit_is_ancestor_of(project, "ABC123", "main") is True
    project.repository_merge_base.assert_called_once_with(["main", "ABC123"])


def test_commit_is_ancestor_of_false_when_histories_diverged() -> None:
    """A different merge-base means the commit is not on the ref."""
    project = mock.Mock()
    project.repository_merge_base.return_value = {"id": "mainsha"}
    assert gitlab.commit_is_ancestor_of(project, "branchsha", "main") is False


def test_commit_is_ancestor_of_false_on_404() -> None:
    """GitLab 404 (no common ancestor) is not on the ref."""
    project = mock.Mock()
    project.repository_merge_base.side_effect = GitlabError("not found", response_code=404)
    assert gitlab.commit_is_ancestor_of(project, "deadbeef", "main") is False


def test_commit_is_ancestor_of_reraises_server_error() -> None:
    """Non-404 GitLab errors propagate so callers can fail closed."""
    project = mock.Mock()
    project.repository_merge_base.side_effect = GitlabError("boom", response_code=500)
    with pytest.raises(GitlabError):
        gitlab.commit_is_ancestor_of(project, "deadbeef", "main")


def test_commit_is_ancestor_of_rejects_empty_inputs() -> None:
    """Empty SHA or ref is not an ancestor relationship."""
    project = mock.Mock()
    assert gitlab.commit_is_ancestor_of(project, "", "main") is False
    assert gitlab.commit_is_ancestor_of(project, "abc", "") is False
    project.repository_merge_base.assert_not_called()


def test_commit_is_ancestor_of_reads_object_merge_base() -> None:
    """A merge-base object with an id is treated like the dict form."""
    project = mock.Mock()
    merge_base = mock.Mock()
    merge_base.id = "abc123"
    project.repository_merge_base.return_value = merge_base
    assert gitlab.commit_is_ancestor_of(project, "abc123", "main") is True


def test_commit_is_ancestor_of_false_when_merge_base_has_no_id() -> None:
    """A merge-base without an id is not an ancestor match."""
    project = mock.Mock()
    project.repository_merge_base.return_value = {}
    assert gitlab.commit_is_ancestor_of(project, "abc123", "main") is False


def test_iter_branches_paginates() -> None:
    """Yield each page of repository branches."""
    first = mock.Mock()
    first.name = "konflux-advisory-a"
    second = mock.Mock()
    second.name = "konflux-advisory-b"
    project = mock.Mock()

    def _list(**kwargs: object) -> list[object]:
        page = int(kwargs["page"])  # type: ignore[arg-type]
        pages: list[list[object]] = [[first], [second], []]
        return pages[page - 1] if page <= len(pages) else []

    project.branches.list.side_effect = _list
    items = list(gitlab.iter_branches(project, search="konflux-advisory-"))
    assert [item.name for item in items] == ["konflux-advisory-a", "konflux-advisory-b"]
    project.branches.list.assert_any_call(
        search="konflux-advisory-",
        per_page=100,
        page=1,
    )


def test_find_open_merge_request_by_source_branch() -> None:
    """Return the first open MR for the source branch."""
    found = mock.Mock()
    found.iid = 9
    client = _mock_gitlab_client(list_return=[found])
    out = gitlab.find_open_merge_request_by_source_branch(client, "g/r", "feat")
    assert out is found
    client.projects.get.return_value.mergerequests.list.assert_called_once_with(
        state="opened",
        source_branch="feat",
        per_page=1,
    )


def test_find_open_merge_request_by_source_branch_missing() -> None:
    """Return None when no open MR uses the source branch."""
    client = _mock_gitlab_client(list_return=[])
    assert gitlab.find_open_merge_request_by_source_branch(client, "g/r", "feat") is None


def test_merge_request_is_merged_allows_fast_forward() -> None:
    """Recognize a merged MR when no separate merge commit exists."""
    merge_request = mock.Mock()
    merge_request.state = "merged"
    merge_request.merge_commit_sha = None
    assert gitlab.merge_request_is_merged(merge_request)
    merge_request.merge_commit_sha = "abc123"
    assert gitlab.merge_request_is_merged(merge_request)
    merge_request.state = "opened"
    assert not gitlab.merge_request_is_merged(merge_request)


def test_push_merge_request_logs_merged_fast_forward(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Show the merge-poll result in task logs without a merge commit SHA."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/1"
    merge_request.state = "merged"
    merge_request.merge_commit_sha = None
    _stub_merge_request_reload(merge_request)

    out = gitlab.push_merge_request_to_main(
        _mock_gitlab_client(),
        "g/r",
        merge_request,
        "feat",
        timeout_seconds=10,
        use_merge_train=True,
    )

    assert out is merge_request
    merge_request.merge.assert_not_called()
    assert "merge request https://gitlab.example.com/g/r/-/merge_requests/1 is merged" in (
        caplog.text
    )


@pytest.mark.parametrize("response_code", [None, 409, 400])
def test_add_merge_request_to_train(response_code: int | None) -> None:
    """Queue the train, treating already-queued and checked MRs correctly."""
    client = _mock_gitlab_client()
    client.projects.get.return_value.id = 42
    client.projects.get.return_value.merge_trains_enabled = True
    merge_request = mock.Mock(
        iid=7, web_url="https://gitlab.example.com/g/r/-/merge_requests/7"
    )
    if response_code is not None:
        responses: list[object] = [GitlabError("rejected", response_code=response_code)]
        if response_code == 400:
            responses.append({})
        client.http_post.side_effect = responses

    created = gitlab.add_merge_request_to_train(
        client,
        "g/r",
        merge_request,
        request_timeout=10,
    )
    assert created is (response_code != 409)

    client.projects.get.assert_called_once_with("g/r", timeout=10, max_retries=0)
    path = "/projects/42/merge_trains/merge_requests/7"
    calls = [mock.call(path, post_data={"auto_merge": True}, timeout=10, max_retries=0)]
    if response_code == 400:
        calls.append(
            mock.call(path, post_data={"auto_merge": False}, timeout=10, max_retries=0)
        )
    assert client.http_post.call_args_list == calls


def test_add_merge_request_to_train_handles_immediate_add_conflict() -> None:
    """A fallback 409 does not establish which run requested the train entry."""
    client = _mock_gitlab_client()
    merge_request = mock.Mock(
        iid=7, web_url="https://gitlab.example.com/g/r/-/merge_requests/7"
    )
    client.http_post.side_effect = [
        GitlabError("checks passed", response_code=400),
        GitlabError("Merge request is already set to Auto-Merge", response_code=409),
    ]

    assert not gitlab.add_merge_request_to_train(
        client, "g/r", merge_request, request_timeout=10, expected_sha="abc123"
    )
    assert client.http_post.call_count == 2


def test_add_merge_request_to_train_pins_sha_on_fallback() -> None:
    """Send the validated SHA on both requests and propagate a SHA conflict."""
    client = _mock_gitlab_client()
    merge_request = mock.Mock(iid=7)
    client.http_post.side_effect = [
        GitlabError("checks passed", response_code=400),
        GitlabError("SHA does not match HEAD", response_code=409),
    ]

    with pytest.raises(GitlabError, match="SHA does not match HEAD"):
        gitlab.add_merge_request_to_train(
            client, "g/r", merge_request, request_timeout=10, expected_sha="abc123"
        )
    assert [call.kwargs["post_data"] for call in client.http_post.call_args_list] == [
        {"auto_merge": True, "sha": "abc123"},
        {"auto_merge": False, "sha": "abc123"},
    ]


def test_add_merge_request_to_train_when_disabled() -> None:
    """Do not call the train API when the project has disabled merge trains."""
    client = _mock_gitlab_client()
    client.projects.get.return_value.merge_trains_enabled = False
    merge_request = mock.Mock(iid=7)

    assert (
        gitlab.add_merge_request_to_train(client, "g/r", merge_request, request_timeout=10)
        is None
    )
    client.http_post.assert_not_called()


@pytest.mark.parametrize("missing", [False, True])
def test_get_merge_request_train_entry(missing: bool) -> None:
    """Read the train entry and distinguish a missing entry from other errors."""
    client = _mock_gitlab_client()
    client.projects.get.return_value.id = 42
    merge_request = mock.Mock(
        iid=7, web_url="https://gitlab.example.com/g/r/-/merge_requests/7"
    )
    entry = {"status": "fresh", "pipeline": {"web_url": "https://example.com/p/1"}}
    if missing:
        client.http_get.side_effect = GitlabError("missing", response_code=404)
    else:
        client.http_get.return_value = entry

    assert gitlab.get_merge_request_train_entry(
        client, "g/r", merge_request, request_timeout=10
    ) == (None if missing else entry)
    client.http_get.assert_called_once_with(
        "/projects/42/merge_trains/merge_requests/7", timeout=10, max_retries=0
    )


def test_add_merge_request_to_train_rejects_other_errors() -> None:
    """Preserve a GitLab error that cannot be fixed by an immediate train add."""
    client = _mock_gitlab_client()
    merge_request = mock.Mock(
        iid=7, web_url="https://gitlab.example.com/g/r/-/merge_requests/7"
    )
    client.http_post.side_effect = GitlabError("forbidden", response_code=403)

    with pytest.raises(GitlabError, match="forbidden"):
        gitlab.add_merge_request_to_train(client, "g/r", merge_request, request_timeout=10)
    client.http_post.assert_called_once()


@pytest.mark.parametrize(
    ("response", "expected"),
    [({"status": "success"}, True), ({"status": "error"}, False)],
)
def test_cancel_merge_request_auto_merge(response: dict[str, str], expected: bool) -> None:
    """Cancel a train entry and distinguish a request with no pending merge."""
    client = _mock_gitlab_client()
    client.projects.get.return_value.id = 42
    client.http_post.return_value = response
    merge_request = mock.Mock(
        iid=7, web_url="https://gitlab.example.com/g/r/-/merge_requests/7"
    )

    assert (
        gitlab.cancel_merge_request_auto_merge(
            client, "g/r", merge_request, request_timeout=10
        )
        is expected
    )
    client.projects.get.assert_called_once_with("g/r", timeout=10, max_retries=0)
    client.http_post.assert_called_once_with(
        "/projects/42/merge_requests/7/cancel_merge_when_pipeline_succeeds",
        timeout=10,
        max_retries=0,
    )


def test_cancel_merge_request_auto_merge_rejects_unknown_response() -> None:
    """Treat an unrecognized response as an uncertain cancellation outcome."""
    client = _mock_gitlab_client()
    client.http_post.return_value = {"status": "pending"}
    merge_request = mock.Mock(
        iid=7, web_url="https://gitlab.example.com/g/r/-/merge_requests/7"
    )

    with pytest.raises(RuntimeError, match="unexpected auto-merge cancellation response"):
        gitlab.cancel_merge_request_auto_merge(
            client, "g/r", merge_request, request_timeout=10
        )


def test_accept_merge_request() -> None:
    """Accept the MR immediately and drop the source branch."""
    merge_request = mock.Mock()
    out = gitlab.accept_merge_request(merge_request, request_timeout=12.5)
    assert out is merge_request
    merge_request.merge.assert_called_once_with(
        should_remove_source_branch=True,
        timeout=12.5,
        max_retries=0,
    )


@pytest.mark.parametrize(
    ("response_code", "expected"),
    [
        (405, True),
        (400, False),
        (500, False),
    ],
)
def test_is_merge_not_ready_error(response_code: int, expected: bool) -> None:
    """HTTP 405 means the MR is not ready to accept yet."""
    exc = GitlabError("not allowed", response_code=response_code)
    assert gitlab.is_merge_not_ready_error(exc) is expected


@pytest.mark.parametrize(
    ("pipeline", "expected"),
    [
        (None, False),
        ({"status": "success"}, False),
        ({"status": "running"}, False),
        ({"status": "failed"}, True),
        ({"status": "canceled"}, True),
        (mock.Mock(status="cancelled"), True),
    ],
)
def test_merge_request_pipeline_failed(pipeline: object, expected: bool) -> None:
    """Detect failed or canceled head pipelines."""
    merge_request = mock.Mock()
    merge_request.head_pipeline = pipeline
    assert gitlab.merge_request_pipeline_failed(merge_request) is expected


def test_wait_until_merged_success() -> None:
    """Return the MR once a reload reports state merged."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/1"
    merge_request.state = "opened"
    merge_request.merge_commit_sha = None

    def _get(*_args: object, **_kwargs: object) -> mock.Mock:
        merge_request.state = "merged"
        merge_request.merge_commit_sha = "abc123"
        fresh = mock.Mock()
        attrs = {
            "state": "merged",
            "merge_commit_sha": "abc123",
            "web_url": merge_request.web_url,
        }
        fresh._attrs = attrs
        fresh.attributes = attrs
        return fresh

    _stub_merge_request_reload(merge_request, get_side_effect=_get)
    out = gitlab.wait_until_merged(merge_request, timeout_seconds=10)
    assert out is merge_request
    merge_request.manager.get.assert_called_once()


def test_wait_until_merged_closed_raises() -> None:
    """Closed merge requests fail instead of waiting."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/1"
    merge_request.state = "closed"
    _stub_merge_request_reload(merge_request)
    with pytest.raises(RuntimeError, match="is closed"):
        gitlab.wait_until_merged(merge_request, timeout_seconds=10)


def test_wait_until_merged_timeout_caps_poll_sleep(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Poll sleeps are capped so the timeout is not exceeded."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/1"
    merge_request.state = "opened"
    merge_request.merge_status = "checking"
    _stub_merge_request_reload(merge_request)
    clock = {"t": 0.0}
    slept: list[float] = []

    def _now() -> float:
        return clock["t"]

    def _sleep(seconds: float) -> None:
        slept.append(seconds)
        clock["t"] += seconds

    monkeypatch.setattr(gitlab.time, "monotonic", _now)
    monkeypatch.setattr(gitlab.time, "sleep", _sleep)

    with pytest.raises(TimeoutError, match="timed out waiting"):
        gitlab.wait_until_merged(
            merge_request,
            timeout_seconds=2,
            poll_interval_seconds=10,
        )

    assert clock["t"] == 2.0
    assert slept == [2.0]


def test_wait_until_merged_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    """Raise TimeoutError when the deadline is reached while still open."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/1"
    merge_request.state = "opened"
    merge_request.merge_status = "checking"
    _stub_merge_request_reload(merge_request)
    clock = {"t": 0.0}

    def _now() -> float:
        return clock["t"]

    def _sleep(seconds: float) -> None:
        clock["t"] += seconds

    monkeypatch.setattr(gitlab.time, "monotonic", _now)
    monkeypatch.setattr(gitlab.time, "sleep", _sleep)

    with pytest.raises(TimeoutError, match="timed out waiting"):
        gitlab.wait_until_merged(
            merge_request,
            timeout_seconds=0.5,
            poll_interval_seconds=1,
        )


@pytest.mark.parametrize(
    ("timeout_seconds", "poll_interval_seconds"),
    [
        (0, 10),
        (-1, 10),
        (float("nan"), 10),
        (float("inf"), 10),
        (10, 0),
        (10, -1),
        (10, float("nan")),
        (10, float("inf")),
    ],
)
def test_wait_until_merged_rejects_invalid_timing(
    timeout_seconds: float,
    poll_interval_seconds: float,
) -> None:
    """Non-finite or non-positive timing values are rejected before polling."""
    with pytest.raises(ValueError, match="must be a finite number greater than zero"):
        gitlab.wait_until_merged(
            mock.Mock(),
            timeout_seconds=timeout_seconds,
            poll_interval_seconds=poll_interval_seconds,
        )


def test_poll_remaining_seconds_uses_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Return the remaining poll time, or zero once the deadline has passed."""
    monkeypatch.setattr(gitlab.time, "monotonic", lambda: 2.0)
    assert gitlab._poll_remaining_seconds(10.0) == 8.0
    assert gitlab._poll_remaining_seconds(1.0) == 0.0


def test_wait_until_merged_passes_request_timeout_to_refresh() -> None:
    """Pass a capped per-request timeout through to merge-request reload."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/1"
    merge_request.state = "merged"
    merge_request.merge_commit_sha = "abc123"
    _stub_merge_request_reload(merge_request)
    gitlab.wait_until_merged(
        merge_request,
        timeout_seconds=10,
        poll_interval_seconds=1,
    )
    timeout = merge_request.manager.get.call_args.kwargs["timeout"]
    assert 0 < timeout <= 10
    assert timeout <= gitlab._DEFAULT_GITLAB_REQUEST_TIMEOUT_SECONDS
    assert merge_request.manager.get.call_args.kwargs["max_retries"] == 0


def test_gitlab_request_timeout_caps_at_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Do not let one API call use more than the normal GitLab timeout."""
    monkeypatch.setattr(gitlab.time, "monotonic", lambda: 0.0)
    assert gitlab._gitlab_request_timeout_seconds(10_000.0) == (
        gitlab._DEFAULT_GITLAB_REQUEST_TIMEOUT_SECONDS
    )
    assert gitlab._gitlab_request_timeout_seconds(30.0) == 30.0
    assert gitlab._gitlab_request_timeout_seconds(0.0) == 0.0


def test_wait_until_merged_rejects_success_after_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Treat a reload that completes after the deadline as a timeout."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/1"
    merge_request.state = "merged"
    merge_request.merge_commit_sha = "abc123"
    clock = {"t": 0.0}

    def _get(*_args: object, **_kwargs: object) -> mock.Mock:
        clock["t"] = 11.0
        fresh = mock.Mock()
        attrs = {
            "state": "merged",
            "merge_commit_sha": "abc123",
            "web_url": merge_request.web_url,
        }
        fresh._attrs = attrs
        fresh.attributes = attrs
        return fresh

    _stub_merge_request_reload(merge_request, get_side_effect=_get)
    monkeypatch.setattr(gitlab.time, "monotonic", lambda: clock["t"])

    with pytest.raises(TimeoutError, match="timed out waiting"):
        gitlab.wait_until_merged(
            merge_request,
            timeout_seconds=10,
            poll_interval_seconds=1,
        )


@pytest.mark.parametrize("response_code", [429, 503])
def test_wait_until_merged_retries_transient_refresh_error(
    monkeypatch: pytest.MonkeyPatch,
    response_code: int,
) -> None:
    """Retry rate limits and transient failures within the caller's budget."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/1"
    merge_request.state = "merged"
    merge_request.merge_commit_sha = "abc123"
    merged = mock.Mock()
    attrs = {
        "state": "merged",
        "merge_commit_sha": "abc123",
        "web_url": merge_request.web_url,
    }
    merged._attrs = attrs
    merged.attributes = attrs
    _stub_merge_request_reload(
        merge_request,
        get_side_effect=[
            GitlabError("transient failure", response_code=response_code),
            merged,
        ],
    )
    clock = {"t": 0.0}

    def _now() -> float:
        return clock["t"]

    def _sleep(seconds: float) -> None:
        clock["t"] += seconds

    monkeypatch.setattr(gitlab.time, "monotonic", _now)
    monkeypatch.setattr(gitlab.time, "sleep", _sleep)
    out = gitlab.wait_until_merged(
        merge_request,
        timeout_seconds=10,
        poll_interval_seconds=1,
    )
    assert out is merge_request
    assert merge_request.manager.get.call_count == 2


@pytest.mark.parametrize(
    ("merge_status", "detailed", "expected"),
    [
        ("cannot_be_merged", "", False),
        ("", "conflict", True),
        ("", "conflict_severity_blocked", True),
        ("can_be_merged", "", False),
        ("", "mergeable", False),
        ("cannot_be_merged", "ci_must_pass", False),
        ("cannot_be_merged", "ci_still_running", False),
    ],
)
def test_merge_request_has_conflict(
    merge_status: str,
    detailed: str,
    expected: bool,
) -> None:
    """Detect merge conflicts from GitLab merge status fields."""
    merge_request = mock.Mock()
    merge_request.merge_status = merge_status
    merge_request.detailed_merge_status = detailed
    assert gitlab.merge_request_has_conflict(merge_request) is expected


@pytest.mark.parametrize(
    ("merge_status", "detailed", "expected"),
    [
        ("can_be_merged", "", True),
        ("", "mergeable", True),
        ("cannot_be_merged", "", False),
        ("", "conflict", False),
    ],
)
def test_merge_request_is_mergeable(
    merge_status: str,
    detailed: str,
    expected: bool,
) -> None:
    """Detect mergeable MRs from GitLab merge status fields."""
    merge_request = mock.Mock()
    merge_request.merge_status = merge_status
    merge_request.detailed_merge_status = detailed
    assert gitlab.merge_request_is_mergeable(merge_request) is expected


def test_get_or_create_merge_request_retries_after_create_race() -> None:
    """Return a concurrently created MR when create fails."""
    existing = mock.Mock()
    client = _mock_gitlab_client()
    with (
        mock.patch.object(
            gitlab,
            "find_open_merge_request_by_source_branch",
            side_effect=[None, existing],
        ),
        mock.patch.object(
            gitlab,
            "create_merge_request",
            side_effect=GitlabError("already exists"),
        ),
    ):
        out = gitlab.get_or_create_merge_request(
            client,
            "g/r",
            source_branch="feat",
            target_branch="main",
            title="t",
            description="d",
        )
    assert out is existing


def test_get_or_create_merge_request_returns_existing() -> None:
    """Reuse an open MR for the source branch when one exists."""
    existing = mock.Mock()
    client = _mock_gitlab_client(list_return=[existing])
    with mock.patch.object(
        gitlab,
        "find_open_merge_request_by_source_branch",
        return_value=existing,
    ) as find_mr:
        out = gitlab.get_or_create_merge_request(
            client,
            "g/r",
            source_branch="feat",
            target_branch="main",
            title="t",
            description="d",
        )
    assert out is existing
    find_mr.assert_called_once()
    client.projects.get.return_value.mergerequests.create.assert_not_called()


def test_wait_for_open_merge_request_passes_request_timeout_to_lookup() -> None:
    """Pass the polling deadline through to merge-request lookup."""
    found = mock.Mock()
    found.iid = 3
    client = _mock_gitlab_client(list_return=[found])
    with mock.patch.object(
        gitlab,
        "find_open_merge_request_by_source_branch",
        return_value=found,
    ) as find_mr:
        out = gitlab.wait_for_open_merge_request_by_source_branch(
            client,
            "g/r",
            "feat",
            timeout_seconds=10,
            poll_interval_seconds=1,
        )
    assert out is found
    deadline = find_mr.call_args.kwargs["deadline"]
    assert deadline > time.monotonic()


def test_wait_for_open_merge_request_rejects_success_after_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Treat a lookup that completes after the deadline as a timeout."""
    found = mock.Mock()
    found.iid = 3
    client = _mock_gitlab_client()
    clock = {"t": 0.0}

    def _find_mr(*_args: object, **_kwargs: object) -> mock.Mock:
        clock["t"] = 11.0
        return found

    monkeypatch.setattr(gitlab.time, "monotonic", lambda: clock["t"])
    with mock.patch.object(
        gitlab,
        "find_open_merge_request_by_source_branch",
        side_effect=_find_mr,
    ):
        with pytest.raises(TimeoutError, match="timed out waiting"):
            gitlab.wait_for_open_merge_request_by_source_branch(
                client,
                "g/r",
                "feat",
                timeout_seconds=10,
                poll_interval_seconds=1,
            )


def test_wait_for_open_merge_request_propagates_auth_errors() -> None:
    """Do not retry authorization failures while polling for an open MR."""
    client = _mock_gitlab_client()
    with (
        mock.patch.object(
            gitlab,
            "find_open_merge_request_by_source_branch",
            side_effect=GitlabError("forbidden", response_code=403),
        ),
        pytest.raises(GitlabError),
    ):
        gitlab.wait_for_open_merge_request_by_source_branch(
            client,
            "g/r",
            "feat",
            timeout_seconds=10,
            poll_interval_seconds=1,
        )


def test_wait_for_open_merge_request_retries_transient_lookup_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Retry transient GitLab lookup failures while polling for an open MR."""
    found = mock.Mock()
    found.iid = 3
    client = _mock_gitlab_client()
    clock = {"t": 0.0}

    def _now() -> float:
        return clock["t"]

    def _sleep(seconds: float) -> None:
        clock["t"] += seconds

    monkeypatch.setattr(gitlab.time, "monotonic", _now)
    monkeypatch.setattr(gitlab.time, "sleep", _sleep)
    with mock.patch.object(
        gitlab,
        "find_open_merge_request_by_source_branch",
        side_effect=[
            GitlabError("service unavailable", response_code=503),
            found,
        ],
    ):
        out = gitlab.wait_for_open_merge_request_by_source_branch(
            client,
            "g/r",
            "feat",
            timeout_seconds=10,
            poll_interval_seconds=1,
        )
    assert out is found


def test_wait_for_open_merge_request_by_source_branch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Return once an open merge request appears for the source branch."""
    found = mock.Mock()
    found.iid = 3
    client = _mock_gitlab_client()
    clock = {"t": 0.0}

    def _now() -> float:
        return clock["t"]

    def _sleep(seconds: float) -> None:
        clock["t"] += seconds

    monkeypatch.setattr(gitlab.time, "monotonic", _now)
    monkeypatch.setattr(gitlab.time, "sleep", _sleep)
    with mock.patch.object(
        gitlab,
        "find_open_merge_request_by_source_branch",
        side_effect=[None, found],
    ):
        out = gitlab.wait_for_open_merge_request_by_source_branch(
            client,
            "g/r",
            "feat",
            timeout_seconds=10,
            poll_interval_seconds=1,
        )
    assert out is found


def test_push_merge_request_to_main_merges_when_ready(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Accept immediately when the MR is mergeable (including no-CI repos)."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/1"
    merge_request.state = "opened"
    merge_request.merge_status = "can_be_merged"
    merge_request.detailed_merge_status = "mergeable"
    merge_request.merge_commit_sha = None
    merge_request.head_pipeline = None
    clock = {"t": 0.0}

    def _get(*_args: object, **_kwargs: object) -> mock.Mock:
        if merge_request.merge.called:
            merge_request.state = "merged"
            merge_request.merge_commit_sha = "abc123"
        fresh = mock.Mock()
        attrs = {
            "state": merge_request.state,
            "merge_status": merge_request.merge_status,
            "detailed_merge_status": merge_request.detailed_merge_status,
            "merge_commit_sha": merge_request.merge_commit_sha,
            "sha": "validated-sha",
            "target_branch": "main",
            "head_pipeline": merge_request.head_pipeline,
            "web_url": merge_request.web_url,
        }
        fresh._attrs = attrs
        fresh.attributes = attrs
        return fresh

    _stub_merge_request_reload(merge_request, get_side_effect=_get)
    monkeypatch.setattr(gitlab.time, "monotonic", lambda: clock["t"])
    client = _mock_gitlab_client()
    out = gitlab.push_merge_request_to_main(
        client,
        "g/r",
        merge_request,
        "feat",
        timeout_seconds=10,
        use_merge_train=False,
        expected_sha="validated-sha",
    )
    assert out is merge_request
    merge_request.merge.assert_called_once_with(
        should_remove_source_branch=True,
        timeout=10.0,
        max_retries=0,
        sha="validated-sha",
    )


@pytest.mark.parametrize(
    ("change_after_accept", "field", "message"),
    [(True, "sha", "changed revision"), (False, "target_branch", "changed target branch")],
)
def test_push_merge_request_to_main_rejects_changed_mr(
    change_after_accept: bool, field: str, message: str
) -> None:
    """Reject a changed revision or target branch during merge polling."""
    merge_request = mock.Mock(
        web_url="https://gitlab.example.com/g/r/-/merge_requests/1",
        state="opened",
        sha="validated-sha",
        target_branch="main",
        merge_status="can_be_merged",
        detailed_merge_status="mergeable",
        head_pipeline=None,
    )
    _stub_merge_request_reload(merge_request)

    def _merge(**_kwargs: object) -> None:
        merge_request.state = "merged"
        setattr(merge_request, field, "changed")

    merge_request.merge.side_effect = _merge
    if not change_after_accept:
        setattr(merge_request, field, "changed")
    with pytest.raises(RuntimeError, match=message):
        gitlab.push_merge_request_to_main(
            _mock_gitlab_client(),
            "g/r",
            merge_request,
            "feat",
            timeout_seconds=10,
            use_merge_train=False,
            expected_sha="validated-sha",
        )

    assert merge_request.merge.called is change_after_accept


def test_push_merge_request_to_main_queues_train_and_recognizes_fast_forward(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Queue before CI passes and finish when GitLab reports a fast-forward merge."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/7"
    merge_request.iid = 7
    merge_request.state = "opened"
    merge_request.sha = "validated-sha"
    merge_request.target_branch = "main"
    merge_request.merge_status = "cannot_be_merged"
    merge_request.detailed_merge_status = "ci_must_pass"
    merge_request.merge_commit_sha = None
    merge_request.head_pipeline = None
    _stub_merge_request_reload(merge_request)
    client = _mock_gitlab_client()
    client.projects.get.return_value.merge_trains_enabled = True
    client.http_get.return_value = {"status": "fresh", "pipeline": None}
    attempt = gitlab.MergeTrainAttempt()

    def _merge_after_train_queue(_seconds: float) -> None:
        assert client.http_post.call_count == 1
        merge_request.state = "merged"

    monkeypatch.setattr(gitlab.time, "sleep", _merge_after_train_queue)
    out = gitlab.push_merge_request_to_main(
        client,
        "g/r",
        merge_request,
        "feat",
        timeout_seconds=10,
        poll_interval_seconds=1,
        use_merge_train=True,
        train_attempt=attempt,
        expected_sha="validated-sha",
    )

    assert out is merge_request
    assert merge_request.merge_commit_sha is None
    merge_request.merge.assert_not_called()
    client.http_post.assert_called_once()
    assert client.http_post.call_args.kwargs["post_data"] == {
        "auto_merge": True,
        "sha": "validated-sha",
    }
    assert attempt.queued_by_this_run


def test_push_merge_request_to_main_merges_directly_when_trains_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Wait for green CI and accept directly if the project has no train."""
    merge_request = mock.Mock(
        iid=7,
        web_url="https://gitlab.example.com/g/r/-/merge_requests/7",
        state="opened",
        merge_status="checking",
        detailed_merge_status="ci_still_running",
        head_pipeline={"status": "running"},
        merge_commit_sha=None,
    )
    _stub_merge_request_reload(merge_request)
    merge_request.merge.side_effect = lambda **_kwargs: setattr(
        merge_request, "state", "merged"
    )

    def _finish_ci(_seconds: float) -> None:
        merge_request.merge_status = "can_be_merged"
        merge_request.detailed_merge_status = "mergeable"
        merge_request.head_pipeline = {"status": "success"}

    monkeypatch.setattr(gitlab.time, "sleep", _finish_ci)
    client = _mock_gitlab_client()
    client.projects.get.return_value.merge_trains_enabled = False
    attempt = gitlab.MergeTrainAttempt()

    result = gitlab.push_merge_request_to_main(
        client,
        "g/r",
        merge_request,
        "feat",
        timeout_seconds=10,
        poll_interval_seconds=1,
        use_merge_train=True,
        train_attempt=attempt,
    )

    assert result is merge_request
    merge_request.merge.assert_called_once()
    client.http_post.assert_not_called()
    client.http_get.assert_not_called()
    assert not attempt.queued_by_this_run
    assert not attempt.may_merge_without_this_run


def test_push_merge_request_to_main_detects_dropped_train(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fail after two re-enqueues when train entries repeatedly disappear."""
    merge_request = mock.Mock(
        iid=7,
        web_url="https://gitlab.example.com/g/r/-/merge_requests/7",
        state="opened",
        merge_status="cannot_be_merged",
        detailed_merge_status="ci_must_pass",
        head_pipeline={"status": "success"},
        merge_when_pipeline_succeeds=True,
    )
    _stub_merge_request_reload(merge_request)
    monkeypatch.setattr(gitlab.time, "sleep", lambda _seconds: None)
    client = _mock_gitlab_client()
    client.http_get.side_effect = [
        {"status": "fresh", "pipeline": {"web_url": "https://example.com/p/17"}},
        GitlabError("dropped", response_code=404),
    ] * 3
    with pytest.raises(RuntimeError, match="no longer on the merge train.*p/17"):
        gitlab.push_merge_request_to_main(
            client,
            "g/r",
            merge_request,
            "feat",
            timeout_seconds=10,
            poll_interval_seconds=1,
            use_merge_train=True,
        )
    assert client.http_post.call_count == 3
    assert client.http_get.call_count == 6


def test_push_merge_request_waits_for_scheduled_train(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Do not treat a scheduled auto-merge's initial 404 as a dropped entry."""
    merge_request = mock.Mock(
        iid=7,
        web_url="https://gitlab.example.com/g/r/-/merge_requests/7",
        state="opened",
        merge_status="cannot_be_merged",
        detailed_merge_status="ci_must_pass",
        head_pipeline={"status": "running"},
        merge_when_pipeline_succeeds=True,
    )
    _stub_merge_request_reload(merge_request)
    sleeps = 0

    def _advance(_seconds: float) -> None:
        nonlocal sleeps
        sleeps += 1
        if sleeps == 2:
            merge_request.state = "merged"

    monkeypatch.setattr(gitlab.time, "sleep", _advance)
    client = _mock_gitlab_client()
    client.http_get.side_effect = [
        GitlabError("not yet materialized", response_code=404),
        {"status": "fresh", "pipeline": None},
    ]
    result = gitlab.push_merge_request_to_main(
        client,
        "g/r",
        merge_request,
        "feat",
        timeout_seconds=10,
        poll_interval_seconds=1,
        use_merge_train=True,
    )
    assert result is merge_request
    assert client.http_get.call_count == 2


def test_push_merge_request_fails_if_train_never_arms(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bound retries when successful queue requests never create entries."""
    merge_request = mock.Mock(
        iid=7,
        web_url="https://gitlab.example.com/g/r/-/merge_requests/7",
        state="opened",
        merge_status="cannot_be_merged",
        detailed_merge_status="ci_must_pass",
        head_pipeline={"status": "success"},
        merge_when_pipeline_succeeds=False,
    )
    _stub_merge_request_reload(merge_request)
    monkeypatch.setattr(gitlab, "_MERGE_TRAIN_ENTRY_GRACE_SECONDS", 0)
    monkeypatch.setattr(gitlab.time, "sleep", lambda _seconds: None)
    client = _mock_gitlab_client()
    client.http_get.side_effect = GitlabError("missing", response_code=404)

    with pytest.raises(RuntimeError, match="no longer on the merge train"):
        gitlab.push_merge_request_to_main(
            client,
            "g/r",
            merge_request,
            "feat",
            timeout_seconds=10,
            use_merge_train=True,
        )
    assert client.http_post.call_count == 3


def test_push_merge_request_reused_mr_observes_existing_train(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A retry can observe an existing train without claiming cancellation rights."""
    merge_request = mock.Mock(
        iid=7,
        web_url="https://gitlab.example.com/g/r/-/merge_requests/7",
        state="opened",
        merge_status="cannot_be_merged",
        detailed_merge_status="ci_must_pass",
        head_pipeline={"status": "running"},
    )
    _stub_merge_request_reload(merge_request)
    monkeypatch.setattr(
        gitlab.time, "sleep", lambda _seconds: setattr(merge_request, "state", "merged")
    )
    client = _mock_gitlab_client()
    client.http_post.side_effect = GitlabError("already queued", response_code=409)
    client.http_get.return_value = {"status": "fresh", "pipeline": None}
    attempt = gitlab.MergeTrainAttempt()

    assert (
        gitlab.push_merge_request_to_main(
            client,
            "g/r",
            merge_request,
            "feat",
            timeout_seconds=10,
            poll_interval_seconds=1,
            use_merge_train=True,
            cleanup_on_conflict=False,
            train_attempt=attempt,
        )
        is merge_request
    )
    client.http_post.assert_called_once()
    assert not attempt.queued_by_this_run
    assert attempt.may_merge_without_this_run


def test_push_merge_request_reused_mr_queues_if_unqueued(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A retry can resume an open MR after its earlier train request was canceled."""
    merge_request = mock.Mock(
        iid=7,
        web_url="https://gitlab.example.com/g/r/-/merge_requests/7",
        state="opened",
        merge_status="cannot_be_merged",
        detailed_merge_status="ci_must_pass",
        head_pipeline={"status": "running"},
    )
    _stub_merge_request_reload(merge_request)
    monkeypatch.setattr(
        gitlab.time, "sleep", lambda _seconds: setattr(merge_request, "state", "merged")
    )
    client = _mock_gitlab_client()
    client.http_get.return_value = {"status": "fresh", "pipeline": None}
    attempt = gitlab.MergeTrainAttempt()

    assert (
        gitlab.push_merge_request_to_main(
            client,
            "g/r",
            merge_request,
            "feat",
            timeout_seconds=10,
            poll_interval_seconds=1,
            use_merge_train=True,
            cleanup_on_conflict=False,
            train_attempt=attempt,
        )
        is merge_request
    )
    client.http_post.assert_called_once()
    assert attempt.queued_by_this_run


def test_push_merge_request_already_queued_is_not_owned(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An already queued MR belongs to another task for cleanup purposes."""
    merge_request = mock.Mock(
        iid=7,
        web_url="https://gitlab.example.com/g/r/-/merge_requests/7",
        state="opened",
        merge_status="cannot_be_merged",
        detailed_merge_status="ci_must_pass",
        head_pipeline={"status": "running"},
    )
    _stub_merge_request_reload(merge_request)
    monkeypatch.setattr(
        gitlab.time, "sleep", lambda _seconds: setattr(merge_request, "state", "merged")
    )
    client = _mock_gitlab_client()
    client.http_post.side_effect = GitlabError("already queued", response_code=409)
    client.http_get.return_value = {"status": "fresh", "pipeline": None}
    attempt = gitlab.MergeTrainAttempt()

    gitlab.push_merge_request_to_main(
        client,
        "g/r",
        merge_request,
        "feat",
        timeout_seconds=10,
        poll_interval_seconds=1,
        use_merge_train=True,
        train_attempt=attempt,
    )
    assert not attempt.queued_by_this_run
    assert attempt.may_merge_without_this_run


def test_push_merge_request_joiner_does_not_delete_conflicted_branch() -> None:
    """A joining task leaves the MR and branch for its owner to clean up."""
    merge_request = mock.Mock(
        iid=7,
        web_url="https://gitlab.example.com/g/r/-/merge_requests/7",
        state="opened",
        merge_status="cannot_be_merged",
        detailed_merge_status="conflict",
        head_pipeline=None,
    )
    _stub_merge_request_reload(merge_request)
    with (
        mock.patch.object(gitlab, "cleanup_merge_request_branch") as cleanup,
        pytest.raises(RuntimeError, match="merge conflict"),
    ):
        gitlab.push_merge_request_to_main(
            _mock_gitlab_client(),
            "g/r",
            merge_request,
            "feat",
            timeout_seconds=10,
            use_merge_train=True,
            cleanup_on_conflict=False,
        )
    cleanup.assert_not_called()


@pytest.mark.parametrize("response_code", [500, 403, 400])
def test_push_merge_request_to_main_handles_train_queue_errors(
    monkeypatch: pytest.MonkeyPatch, response_code: int
) -> None:
    """Retry transient queue failures and propagate permanent queue failures."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/7"
    merge_request.iid = 7
    merge_request.state = "opened"
    merge_request.merge_status = "cannot_be_merged"
    merge_request.detailed_merge_status = "ci_must_pass"
    merge_request.head_pipeline = None
    _stub_merge_request_reload(merge_request)
    error = GitlabError("queue failed", response_code=response_code)
    attempts = [error, True]
    slept = 0

    def _after_poll(_seconds: float) -> None:
        nonlocal slept
        slept += 1
        if slept == 2:
            merge_request.state = "merged"

    monkeypatch.setattr(gitlab.time, "sleep", _after_poll)
    with (
        mock.patch.object(gitlab, "add_merge_request_to_train", side_effect=attempts) as add,
        mock.patch.object(
            gitlab, "get_merge_request_train_entry", return_value={"status": "fresh"}
        ),
    ):
        if response_code in (400, 403):
            with pytest.raises(GitlabError, match="queue failed"):
                gitlab.push_merge_request_to_main(
                    _mock_gitlab_client(),
                    "g/r",
                    merge_request,
                    "feat",
                    timeout_seconds=10,
                    poll_interval_seconds=1,
                    use_merge_train=True,
                )
            add.assert_called_once()
        else:
            result = gitlab.push_merge_request_to_main(
                _mock_gitlab_client(),
                "g/r",
                merge_request,
                "feat",
                timeout_seconds=10,
                poll_interval_seconds=1,
                use_merge_train=True,
            )
            assert result is merge_request
            assert add.call_count == 2
    merge_request.merge.assert_not_called()


def test_push_merge_request_to_main_waits_for_pipeline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Wait while CI runs, then accept once GitLab reports mergeable."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/1"
    merge_request.state = "opened"
    merge_request.merge_status = "checking"
    merge_request.detailed_merge_status = "ci_still_running"
    merge_request.merge_commit_sha = None
    merge_request.head_pipeline = {"status": "running"}
    clock = {"t": 0.0}

    def _get(*_args: object, **_kwargs: object) -> mock.Mock:
        if clock["t"] >= 2.0:
            merge_request.merge_status = "can_be_merged"
            merge_request.detailed_merge_status = "mergeable"
            merge_request.head_pipeline = {"status": "success"}
        if merge_request.merge.called:
            merge_request.state = "merged"
            merge_request.merge_commit_sha = "abc123"
        fresh = mock.Mock()
        attrs = {
            "state": merge_request.state,
            "merge_status": merge_request.merge_status,
            "detailed_merge_status": merge_request.detailed_merge_status,
            "merge_commit_sha": merge_request.merge_commit_sha,
            "head_pipeline": merge_request.head_pipeline,
            "web_url": merge_request.web_url,
        }
        fresh._attrs = attrs
        fresh.attributes = attrs
        return fresh

    def _sleep(seconds: float) -> None:
        clock["t"] += seconds

    _stub_merge_request_reload(merge_request, get_side_effect=_get)
    monkeypatch.setattr(gitlab.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(gitlab.time, "sleep", _sleep)
    client = _mock_gitlab_client()
    out = gitlab.push_merge_request_to_main(
        client,
        "g/r",
        merge_request,
        "feat",
        timeout_seconds=10,
        poll_interval_seconds=1,
        use_merge_train=False,
    )
    assert out is merge_request
    merge_request.merge.assert_called_once_with(
        should_remove_source_branch=True,
        timeout=mock.ANY,
        max_retries=0,
    )


def test_push_merge_request_to_main_accept_uses_capped_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bound accept HTTP timeout by remaining poll budget, capped at default."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/1"
    merge_request.state = "opened"
    merge_request.merge_status = "can_be_merged"
    merge_request.detailed_merge_status = "mergeable"
    merge_request.merge_commit_sha = None
    merge_request.head_pipeline = None
    clock = {"t": 10.0}

    def _get(*_args: object, **_kwargs: object) -> mock.Mock:
        if merge_request.merge.called:
            merge_request.state = "merged"
            merge_request.merge_commit_sha = "abc123"
        fresh = mock.Mock()
        attrs = {
            "state": merge_request.state,
            "merge_status": merge_request.merge_status,
            "detailed_merge_status": merge_request.detailed_merge_status,
            "merge_commit_sha": merge_request.merge_commit_sha,
            "head_pipeline": None,
            "web_url": merge_request.web_url,
        }
        fresh._attrs = attrs
        fresh.attributes = attrs
        return fresh

    _stub_merge_request_reload(merge_request, get_side_effect=_get)
    monkeypatch.setattr(gitlab.time, "monotonic", lambda: clock["t"])
    client = _mock_gitlab_client()
    out = gitlab.push_merge_request_to_main(
        client,
        "g/r",
        merge_request,
        "feat",
        timeout_seconds=100,
        use_merge_train=False,
    )
    assert out is merge_request
    merge_request.merge.assert_called_once_with(
        should_remove_source_branch=True,
        timeout=gitlab._DEFAULT_GITLAB_REQUEST_TIMEOUT_SECONDS,
        max_retries=0,
    )


def test_push_merge_request_to_main_accept_timeout_exhausted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Raise when the poll budget is exhausted before accepting the merge."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/1"
    merge_request.state = "opened"
    merge_request.merge_status = "can_be_merged"
    merge_request.detailed_merge_status = "mergeable"
    merge_request.merge_commit_sha = None
    merge_request.head_pipeline = None
    clock = {"t": 0.0}
    request_timeouts = iter([10.0, 0.0])

    def _get(*_args: object, **_kwargs: object) -> mock.Mock:
        fresh = mock.Mock()
        attrs = {
            "state": merge_request.state,
            "merge_status": merge_request.merge_status,
            "detailed_merge_status": merge_request.detailed_merge_status,
            "merge_commit_sha": merge_request.merge_commit_sha,
            "head_pipeline": None,
            "web_url": merge_request.web_url,
        }
        fresh._attrs = attrs
        fresh.attributes = attrs
        return fresh

    _stub_merge_request_reload(merge_request, get_side_effect=_get)
    monkeypatch.setattr(gitlab.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(
        gitlab,
        "_gitlab_request_timeout_seconds",
        lambda _deadline: next(request_timeouts),
    )
    client = _mock_gitlab_client()
    with pytest.raises(TimeoutError, match="timed out"):
        gitlab.push_merge_request_to_main(
            client,
            "g/r",
            merge_request,
            "feat",
            timeout_seconds=10,
            use_merge_train=False,
        )
    merge_request.merge.assert_not_called()


def test_push_merge_request_to_main_retries_after_405(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Treat HTTP 405 as not-ready and accept once the MR becomes mergeable."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/1"
    merge_request.state = "opened"
    merge_request.merge_status = "can_be_merged"
    merge_request.detailed_merge_status = "mergeable"
    merge_request.merge_commit_sha = None
    merge_request.head_pipeline = {"status": "running"}
    clock = {"t": 0.0}

    def _merge(**_kwargs: object) -> None:
        if clock["t"] < 1.0:
            raise GitlabError("Method Not Allowed", response_code=405)
        merge_request.state = "merged"
        merge_request.merge_commit_sha = "abc123"

    merge_request.merge.side_effect = _merge

    def _get(*_args: object, **_kwargs: object) -> mock.Mock:
        fresh = mock.Mock()
        attrs = {
            "state": merge_request.state,
            "merge_status": merge_request.merge_status,
            "detailed_merge_status": merge_request.detailed_merge_status,
            "merge_commit_sha": merge_request.merge_commit_sha,
            "head_pipeline": merge_request.head_pipeline,
            "web_url": merge_request.web_url,
        }
        fresh._attrs = attrs
        fresh.attributes = attrs
        return fresh

    def _sleep(seconds: float) -> None:
        clock["t"] += seconds
        merge_request.head_pipeline = {"status": "success"}

    _stub_merge_request_reload(merge_request, get_side_effect=_get)
    monkeypatch.setattr(gitlab.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(gitlab.time, "sleep", _sleep)
    out = gitlab.push_merge_request_to_main(
        _mock_gitlab_client(),
        "g/r",
        merge_request,
        "feat",
        timeout_seconds=10,
        poll_interval_seconds=1,
        use_merge_train=False,
    )
    assert out is merge_request
    assert merge_request.merge.call_count == 2


def test_push_merge_request_to_main_pipeline_failed_raises() -> None:
    """Fail fast when the MR head pipeline has failed."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/1"
    merge_request.state = "opened"
    merge_request.merge_status = "cannot_be_merged"
    merge_request.detailed_merge_status = "ci_must_pass"
    merge_request.head_pipeline = {"status": "failed"}
    _stub_merge_request_reload(merge_request)
    with pytest.raises(RuntimeError, match="pipeline 'failed' failed"):
        gitlab.push_merge_request_to_main(
            _mock_gitlab_client(),
            "g/r",
            merge_request,
            "feat",
            timeout_seconds=10,
            use_merge_train=False,
        )
    merge_request.merge.assert_not_called()


def test_push_merge_request_to_main_restarts_failed_pipeline_on_retry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A task retry starts new MR CI and waits for GitLab to show its status."""
    merge_request = mock.Mock(
        iid=7,
        web_url="https://gitlab.example.com/g/r/-/merge_requests/7",
        state="opened",
        merge_status="cannot_be_merged",
        detailed_merge_status="ci_must_pass",
        head_pipeline={"id": 11, "status": "failed"},
    )
    merge_request.pipelines.create.return_value.id = 12
    _stub_merge_request_reload(merge_request)
    sleeps = 0

    def advance(_seconds: float) -> None:
        nonlocal sleeps
        sleeps += 1
        if sleeps == 1:
            merge_request.head_pipeline = {"id": 12, "status": "running"}
        else:
            merge_request.state = "merged"

    monkeypatch.setattr(gitlab.time, "sleep", advance)
    client = _mock_gitlab_client()
    client.http_get.return_value = {"status": "fresh", "pipeline": None}

    out = gitlab.push_merge_request_to_main(
        client,
        "g/r",
        merge_request,
        "feat",
        timeout_seconds=10,
        poll_interval_seconds=1,
        use_merge_train=True,
        retry_failed_pipeline=True,
    )

    assert out is merge_request
    assert sleeps == 2
    merge_request.pipelines.create.assert_called_once()
    assert merge_request.pipelines.create.call_args.args == ({},)
    client.http_post.assert_called_once()


@pytest.mark.parametrize("failed_pipeline_id", [12, 13])
def test_push_merge_request_to_main_stops_after_restarted_pipeline_fails(
    monkeypatch: pytest.MonkeyPatch,
    failed_pipeline_id: int,
) -> None:
    """Stop if this task's or a newer concurrent pipeline fails."""
    merge_request = mock.Mock(
        iid=7,
        web_url="https://gitlab.example.com/g/r/-/merge_requests/7",
        state="opened",
        merge_status="cannot_be_merged",
        detailed_merge_status="ci_must_pass",
        head_pipeline={"id": 11, "status": "failed"},
    )
    merge_request.pipelines.create.return_value.id = 12
    _stub_merge_request_reload(merge_request)
    monkeypatch.setattr(
        gitlab.time,
        "sleep",
        lambda _seconds: setattr(
            merge_request, "head_pipeline", {"id": failed_pipeline_id, "status": "failed"}
        ),
    )
    client = _mock_gitlab_client()

    with pytest.raises(RuntimeError, match="pipeline 'failed' failed"):
        gitlab.push_merge_request_to_main(
            client,
            "g/r",
            merge_request,
            "feat",
            timeout_seconds=10,
            poll_interval_seconds=1,
            use_merge_train=True,
            retry_failed_pipeline=True,
        )

    merge_request.pipelines.create.assert_called_once()
    client.http_post.assert_not_called()


def test_push_merge_request_to_main_failed_ci_keeps_queued_mr(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed pipeline stops the wait without closing a queued advisory MR."""
    merge_request = mock.Mock(
        iid=7,
        web_url="https://gitlab.example.com/g/r/-/merge_requests/7",
        state="opened",
        merge_status="cannot_be_merged",
        detailed_merge_status="ci_must_pass",
        head_pipeline={"status": "running"},
    )
    _stub_merge_request_reload(merge_request)
    monkeypatch.setattr(
        gitlab.time,
        "sleep",
        lambda _seconds: setattr(merge_request, "head_pipeline", {"status": "failed"}),
    )
    client = _mock_gitlab_client()
    client.http_get.return_value = {"status": "fresh", "pipeline": None}
    attempt = gitlab.MergeTrainAttempt()

    with (
        mock.patch.object(gitlab, "cleanup_merge_request_branch") as cleanup,
        pytest.raises(RuntimeError, match="pipeline 'failed' failed"),
    ):
        gitlab.push_merge_request_to_main(
            client,
            "g/r",
            merge_request,
            "feat",
            timeout_seconds=10,
            poll_interval_seconds=1,
            use_merge_train=True,
            train_attempt=attempt,
        )
    assert attempt.queued_by_this_run
    assert merge_request.state == "opened"
    cleanup.assert_not_called()


def test_push_merge_request_to_main_conflict_cleans_up() -> None:
    """Close the MR and delete the branch when a conflict is detected."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/1"
    merge_request.state = "opened"
    merge_request.merge_status = "cannot_be_merged"
    merge_request.detailed_merge_status = "conflict"
    merge_request.head_pipeline = None
    _stub_merge_request_reload(merge_request)
    client = _mock_gitlab_client()
    with mock.patch.object(gitlab, "cleanup_merge_request_branch") as cleanup:
        with pytest.raises(RuntimeError, match="merge conflict"):
            gitlab.push_merge_request_to_main(
                client,
                "g/r",
                merge_request,
                "feat",
                timeout_seconds=10,
                use_merge_train=False,
            )
    cleanup.assert_called_once_with(client, "g/r", merge_request, "feat")


def test_push_merge_request_keeps_branch_when_merge_status_is_ambiguous(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Preserve the branch while GitLab reports only cannot_be_merged."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/1"
    merge_request.state = "opened"
    merge_request.merge_status = "cannot_be_merged"
    merge_request.detailed_merge_status = ""
    merge_request.merge_commit_sha = None
    merge_request.head_pipeline = None
    _stub_merge_request_reload(merge_request)

    def _merged_by_another_actor(_seconds: float) -> None:
        merge_request.state = "merged"
        merge_request.merge_commit_sha = "abc123"

    monkeypatch.setattr(gitlab.time, "sleep", _merged_by_another_actor)
    with mock.patch.object(gitlab, "cleanup_merge_request_branch") as cleanup:
        result = gitlab.push_merge_request_to_main(
            _mock_gitlab_client(),
            "g/r",
            merge_request,
            "feat",
            timeout_seconds=10,
            poll_interval_seconds=1,
            use_merge_train=False,
        )
    assert result is merge_request
    cleanup.assert_not_called()
    merge_request.merge.assert_not_called()


def test_is_transient_gitlab_error_connection_and_unrelated() -> None:
    """Classify connection errors and unrelated exceptions."""
    assert gitlab.is_transient_gitlab_error(GitlabConnectionError("down"))
    assert not gitlab.is_transient_gitlab_error(GitlabError("not found", response_code=404))
    assert not gitlab.is_transient_gitlab_error(ValueError("nope"))


@pytest.mark.parametrize("response_code", sorted(gitlab._TRANSIENT_GITLAB_LOOKUP_CODES))
def test_is_transient_gitlab_error_accepted_status_codes(response_code: int) -> None:
    """Treat every accepted transient response code as retryable."""
    assert gitlab.is_transient_gitlab_error(
        GitlabError("unavailable", response_code=response_code)
    )


def test_is_insufficient_scope_error_rejects_unrelated() -> None:
    """Non-GitLab and non-403 errors are not scope failures."""
    assert not gitlab.is_insufficient_scope_error(ValueError("x"))
    assert not gitlab.is_insufficient_scope_error(
        GitlabError("insufficient_scope", response_code=401)
    )


def test_poll_remaining_seconds_elapsed_without_callback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Return zero when the deadline has passed and no callback is set."""
    monkeypatch.setattr(gitlab.time, "monotonic", lambda: 5.0)
    assert gitlab._poll_remaining_seconds(1.0) == 0.0


def test_sleep_for_poll_interval_skips_when_deadline_elapsed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Do not sleep when the poll deadline is already past."""
    monkeypatch.setattr(gitlab.time, "monotonic", lambda: 10.0)
    slept: list[float] = []
    monkeypatch.setattr(gitlab.time, "sleep", slept.append)
    gitlab._sleep_for_poll_interval(deadline=5.0, poll_interval_seconds=1.0)
    assert slept == []


def test_refresh_merge_request_uses_attributes_without_attrs() -> None:
    """Fall back to ``attributes`` when ``_attrs`` is not a plain dict."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/1"
    merge_request.get_id.return_value = 1
    fresh = mock.Mock(spec=["attributes"])
    fresh.attributes = {"state": "opened", "web_url": merge_request.web_url}
    merge_request.manager.get.return_value = fresh

    def _update_attrs(attrs: dict) -> None:
        for key, value in attrs.items():
            setattr(merge_request, key, value)

    merge_request._update_attrs.side_effect = _update_attrs
    gitlab._refresh_merge_request(merge_request, deadline=time.monotonic() + 10)
    merge_request._update_attrs.assert_called_once_with(
        {"state": "opened", "web_url": merge_request.web_url}
    )


def test_find_open_merge_request_passes_request_timeout() -> None:
    """Forward an explicit request timeout to project and list calls."""
    client = _mock_gitlab_client(list_return=[])
    gitlab.find_open_merge_request_by_source_branch(
        client,
        "g/r",
        "feat",
        request_timeout=7.5,
    )
    client.projects.get.assert_called_once()
    assert client.projects.get.call_args.kwargs["timeout"] == 7.5
    listed = client.projects.get.return_value.mergerequests.list
    listed.assert_called_once()
    assert listed.call_args.kwargs["timeout"] == 7.5


def test_find_open_merge_request_recalculates_deadline_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Recalculate the capped timeout before each GitLab API call."""
    client = _mock_gitlab_client(list_return=[])
    project = client.projects.get.return_value
    clock = {"t": 0.0}
    timeouts: list[float] = []

    def _get(*_args: object, **kwargs: object) -> mock.Mock:
        timeouts.append(float(kwargs["timeout"]))
        clock["t"] = 30.0
        return project

    client.projects.get.side_effect = _get
    monkeypatch.setattr(gitlab.time, "monotonic", lambda: clock["t"])
    gitlab.find_open_merge_request_by_source_branch(
        client,
        "g/r",
        "feat",
        deadline=50.0,
    )
    timeouts.append(float(project.mergerequests.list.call_args.kwargs["timeout"]))
    assert timeouts == [50.0, 20.0]


def test_close_and_delete_remote_branch() -> None:
    """Close an MR and delete its source branch via the project API."""
    merge_request = mock.Mock()
    gitlab.close_merge_request(merge_request)
    assert merge_request.state_event == "close"
    merge_request.save.assert_called_once()

    client = _mock_gitlab_client()
    gitlab.delete_remote_branch(client, "g/r", "feat")
    client.projects.get.return_value.branches.delete.assert_called_once_with("feat")


def test_add_merge_request_note() -> None:
    """Create a note on a merge request."""
    merge_request = mock.Mock()
    gitlab.add_merge_request_note(merge_request, "stale")
    merge_request.notes.create.assert_called_once_with({"body": "stale"})


def test_cleanup_merge_request_branch_logs_failures() -> None:
    """Continue cleanup when close or delete raises."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/1"
    client = _mock_gitlab_client()
    with (
        mock.patch.object(
            gitlab,
            "close_merge_request",
            side_effect=RuntimeError("close failed"),
        ),
        mock.patch.object(
            gitlab,
            "delete_remote_branch",
            side_effect=RuntimeError("delete failed"),
        ),
        mock.patch.object(gitlab.logger, "exception") as log_exc,
    ):
        gitlab.cleanup_merge_request_branch(client, "g/r", merge_request, "feat")
    assert log_exc.call_count == 2


def test_get_or_create_merge_request_reraises_when_race_unresolved() -> None:
    """Propagate create failures when no concurrent MR appears."""
    client = _mock_gitlab_client()
    with (
        mock.patch.object(
            gitlab,
            "find_open_merge_request_by_source_branch",
            return_value=None,
        ),
        mock.patch.object(
            gitlab,
            "create_merge_request",
            side_effect=GitlabError("create failed"),
        ),
        pytest.raises(GitlabError, match="create failed"),
    ):
        gitlab.get_or_create_merge_request(
            client,
            "g/r",
            source_branch="feat",
            target_branch="main",
            title="t",
            description="d",
        )


def test_wait_until_merged_propagates_non_transient_refresh_error() -> None:
    """Surface permanent GitLab errors while reloading a merge request."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/1"
    merge_request.state = "opened"
    _stub_merge_request_reload(
        merge_request,
        get_side_effect=GitlabError("forbidden", response_code=403),
    )
    with pytest.raises(GitlabError, match="forbidden"):
        gitlab.wait_until_merged(merge_request, timeout_seconds=10)


def test_push_merge_request_continues_after_transient_post_accept_refresh(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep waiting when the post-accept refresh hits a transient GitLab error."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/1"
    merge_request.state = "opened"
    merge_request.merge_status = "can_be_merged"
    merge_request.detailed_merge_status = "mergeable"
    merge_request.merge_commit_sha = None
    merge_request.head_pipeline = None
    clock = {"t": 0.0}
    calls = {"n": 0}

    def _get(*_args: object, **_kwargs: object) -> mock.Mock:
        calls["n"] += 1
        if calls["n"] == 2:
            raise GitlabError("unavailable", response_code=503)
        if merge_request.merge.called and clock["t"] >= 1.0:
            merge_request.state = "merged"
            merge_request.merge_commit_sha = "abc123"
        attrs = {
            "state": merge_request.state,
            "merge_status": merge_request.merge_status,
            "detailed_merge_status": merge_request.detailed_merge_status,
            "merge_commit_sha": merge_request.merge_commit_sha,
            "head_pipeline": None,
            "web_url": merge_request.web_url,
        }
        fresh = mock.Mock()
        fresh._attrs = attrs
        fresh.attributes = attrs
        return fresh

    def _sleep(seconds: float) -> None:
        clock["t"] += seconds

    _stub_merge_request_reload(merge_request, get_side_effect=_get)
    monkeypatch.setattr(gitlab.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(gitlab.time, "sleep", _sleep)
    out = gitlab.push_merge_request_to_main(
        _mock_gitlab_client(),
        "g/r",
        merge_request,
        "feat",
        timeout_seconds=10,
        poll_interval_seconds=1,
        use_merge_train=False,
    )
    assert out is merge_request
    merge_request.merge.assert_called_once()


def test_wait_for_open_merge_request_times_out_when_never_created(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Raise TimeoutError once the deadline passes with no open MR."""
    client = _mock_gitlab_client(list_return=[])
    clock = {"t": 0.0}

    def _sleep(seconds: float) -> None:
        clock["t"] += seconds

    monkeypatch.setattr(gitlab.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(gitlab.time, "sleep", _sleep)
    with pytest.raises(TimeoutError, match="timed out waiting for open merge request"):
        gitlab.wait_for_open_merge_request_by_source_branch(
            client,
            "g/r",
            "feat",
            timeout_seconds=2,
            poll_interval_seconds=1,
        )


def test_push_merge_request_propagates_non_transient_post_accept_refresh() -> None:
    """Surface permanent errors from the refresh after accept succeeds."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/1"
    merge_request.state = "opened"
    merge_request.merge_status = "can_be_merged"
    merge_request.detailed_merge_status = "mergeable"
    merge_request.merge_commit_sha = None
    merge_request.head_pipeline = None
    calls = {"n": 0}

    def _get(*_args: object, **_kwargs: object) -> mock.Mock:
        calls["n"] += 1
        if calls["n"] >= 2:
            raise GitlabError("forbidden", response_code=403)
        attrs = {
            "state": merge_request.state,
            "merge_status": merge_request.merge_status,
            "detailed_merge_status": merge_request.detailed_merge_status,
            "merge_commit_sha": None,
            "head_pipeline": None,
            "web_url": merge_request.web_url,
        }
        fresh = mock.Mock()
        fresh._attrs = attrs
        fresh.attributes = attrs
        return fresh

    _stub_merge_request_reload(merge_request, get_side_effect=_get)
    with pytest.raises(GitlabError, match="forbidden"):
        gitlab.push_merge_request_to_main(
            _mock_gitlab_client(),
            "g/r",
            merge_request,
            "feat",
            timeout_seconds=10,
            poll_interval_seconds=1,
            use_merge_train=False,
        )


def test_wait_until_merged_sleeps_between_open_polls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Sleep before rechecking while the MR stays open."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/1"
    merge_request.state = "opened"
    merge_request.merge_status = "checking"
    merge_request.merge_commit_sha = None
    clock = {"t": 0.0}
    slept: list[float] = []

    def _get(*_args: object, **_kwargs: object) -> mock.Mock:
        if clock["t"] >= 1.0:
            merge_request.state = "merged"
            merge_request.merge_commit_sha = "abc123"
        attrs = {
            "state": merge_request.state,
            "merge_status": merge_request.merge_status,
            "merge_commit_sha": merge_request.merge_commit_sha,
            "web_url": merge_request.web_url,
        }
        fresh = mock.Mock()
        fresh._attrs = attrs
        fresh.attributes = attrs
        return fresh

    def _sleep(seconds: float) -> None:
        slept.append(seconds)
        clock["t"] += seconds

    _stub_merge_request_reload(merge_request, get_side_effect=_get)
    monkeypatch.setattr(gitlab.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(gitlab.time, "sleep", _sleep)
    out = gitlab.wait_until_merged(
        merge_request,
        timeout_seconds=10,
        poll_interval_seconds=1,
    )
    assert out is merge_request
    assert slept == [1]


def test_wait_until_merged_uses_bounded_exponential_backoff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Double the poll interval up to the merge-poll cap while waiting."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/1"
    merge_request.state = "opened"
    merge_request.merge_status = "checking"
    merge_request.merge_commit_sha = None
    clock = {"t": 0.0}
    slept: list[float] = []

    def _get(*_args: object, **_kwargs: object) -> mock.Mock:
        # Stay open through the first few backoff steps, then merge.
        if clock["t"] >= 15.0:
            merge_request.state = "merged"
            merge_request.merge_commit_sha = "abc123"
        attrs = {
            "state": merge_request.state,
            "merge_status": merge_request.merge_status,
            "merge_commit_sha": merge_request.merge_commit_sha,
            "web_url": merge_request.web_url,
        }
        fresh = mock.Mock()
        fresh._attrs = attrs
        fresh.attributes = attrs
        return fresh

    def _sleep(seconds: float) -> None:
        slept.append(seconds)
        clock["t"] += seconds

    _stub_merge_request_reload(merge_request, get_side_effect=_get)
    monkeypatch.setattr(gitlab.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(gitlab.time, "sleep", _sleep)
    out = gitlab.wait_until_merged(
        merge_request,
        timeout_seconds=100,
        poll_interval_seconds=1,
    )
    assert out is merge_request
    assert slept == [1.0, 2.0, 4.0, 8.0]


def test_next_merge_poll_interval_caps_at_max() -> None:
    """Backoff doubles until the configured merge-poll ceiling."""
    assert gitlab._next_merge_poll_interval(10.0, base_interval=10.0) == 20.0
    assert gitlab._next_merge_poll_interval(40.0, base_interval=10.0) == 60.0
    assert (
        gitlab._next_merge_poll_interval(60.0, base_interval=10.0)
        == gitlab._MAX_MERGE_POLL_INTERVAL_SECONDS
    )
    # An explicit base above the default cap must not shrink on later polls.
    assert gitlab._next_merge_poll_interval(90.0, base_interval=90.0) == 90.0


def test_push_merge_request_to_main_uses_bounded_exponential_backoff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """push_merge_request_to_main backs off while waiting for CI to finish."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/1"
    merge_request.state = "opened"
    merge_request.merge_status = "checking"
    merge_request.detailed_merge_status = "ci_still_running"
    merge_request.merge_commit_sha = None
    merge_request.head_pipeline = {"status": "running"}
    clock = {"t": 0.0}
    slept: list[float] = []

    def _get(*_args: object, **_kwargs: object) -> mock.Mock:
        if clock["t"] >= 7.0:
            merge_request.merge_status = "can_be_merged"
            merge_request.detailed_merge_status = "mergeable"
            merge_request.head_pipeline = {"status": "success"}
        if merge_request.merge.called:
            merge_request.state = "merged"
            merge_request.merge_commit_sha = "abc123"
        fresh = mock.Mock()
        attrs = {
            "state": merge_request.state,
            "merge_status": merge_request.merge_status,
            "detailed_merge_status": merge_request.detailed_merge_status,
            "merge_commit_sha": merge_request.merge_commit_sha,
            "head_pipeline": merge_request.head_pipeline,
            "web_url": merge_request.web_url,
        }
        fresh._attrs = attrs
        fresh.attributes = attrs
        return fresh

    def _sleep(seconds: float) -> None:
        slept.append(seconds)
        clock["t"] += seconds

    _stub_merge_request_reload(merge_request, get_side_effect=_get)
    monkeypatch.setattr(gitlab.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(gitlab.time, "sleep", _sleep)
    out = gitlab.push_merge_request_to_main(
        _mock_gitlab_client(),
        "g/r",
        merge_request,
        "feat",
        timeout_seconds=100,
        poll_interval_seconds=1,
        use_merge_train=False,
    )
    assert out is merge_request
    assert slept == [1.0, 2.0, 4.0]
    merge_request.merge.assert_called_once()


def test_wait_for_open_merge_request_times_out_after_transient_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Timeout after transient lookup failures exhaust the deadline."""
    client = _mock_gitlab_client()
    clock = {"t": 0.0}

    def _find(*_args: object, **_kwargs: object) -> None:
        raise GitlabError("unavailable", response_code=503)

    def _sleep(seconds: float) -> None:
        clock["t"] += seconds

    monkeypatch.setattr(gitlab.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(gitlab.time, "sleep", _sleep)
    with (
        mock.patch.object(
            gitlab,
            "find_open_merge_request_by_source_branch",
            side_effect=_find,
        ),
        pytest.raises(TimeoutError, match="timed out waiting for open merge request"),
    ):
        gitlab.wait_for_open_merge_request_by_source_branch(
            client,
            "g/r",
            "feat",
            timeout_seconds=2,
            poll_interval_seconds=1,
        )


def test_wait_until_merged_times_out_after_successful_refresh(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Raise TimeoutError when the deadline elapses after an open MR refresh."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/1"
    merge_request.state = "opened"
    merge_request.merge_status = "checking"
    merge_request.merge_commit_sha = None
    clock = {"t": 0.0}

    def _get(*_args: object, **_kwargs: object) -> mock.Mock:
        # Expire the deadline during the refresh so the post-check path runs.
        clock["t"] = 5.0
        attrs = {
            "state": "opened",
            "merge_status": "checking",
            "merge_commit_sha": None,
            "web_url": merge_request.web_url,
        }
        fresh = mock.Mock()
        fresh._attrs = attrs
        fresh.attributes = attrs
        return fresh

    _stub_merge_request_reload(merge_request, get_side_effect=_get)
    monkeypatch.setattr(gitlab.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(gitlab.time, "sleep", lambda _seconds: None)
    with pytest.raises(TimeoutError, match="timed out waiting"):
        gitlab.wait_until_merged(
            merge_request,
            timeout_seconds=2,
            poll_interval_seconds=1,
        )


def test_wait_for_open_merge_request_times_out_after_lookup_exhausts_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Raise TimeoutError when a lookup itself consumes the remaining deadline."""
    client = _mock_gitlab_client()
    clock = {"t": 0.0}

    def _find(*_args: object, **_kwargs: object) -> None:
        clock["t"] = 5.0
        raise GitlabError("unavailable", response_code=503)

    monkeypatch.setattr(gitlab.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(gitlab.time, "sleep", lambda _seconds: None)
    with (
        mock.patch.object(
            gitlab,
            "find_open_merge_request_by_source_branch",
            side_effect=_find,
        ),
        pytest.raises(TimeoutError, match="timed out waiting for open merge request"),
    ):
        gitlab.wait_for_open_merge_request_by_source_branch(
            client,
            "g/r",
            "feat",
            timeout_seconds=2,
            poll_interval_seconds=1,
        )


def test_wait_until_merged_times_out_after_waiting_log(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Raise TimeoutError when the deadline elapses after logging a wait."""
    merge_request = mock.Mock()
    merge_request.web_url = "https://gitlab.example.com/g/r/-/merge_requests/1"
    merge_request.state = "opened"
    merge_request.merge_status = "checking"
    merge_request.merge_commit_sha = None
    clock = {"t": 0.0}
    _stub_merge_request_reload(merge_request)

    def _info(*_args: object, **_kwargs: object) -> None:
        clock["t"] = 5.0

    monkeypatch.setattr(gitlab.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(gitlab.time, "sleep", lambda _seconds: None)
    monkeypatch.setattr(gitlab.logger, "info", _info)
    with pytest.raises(TimeoutError, match="timed out waiting"):
        gitlab.wait_until_merged(
            merge_request,
            timeout_seconds=2,
            poll_interval_seconds=1,
        )


@pytest.mark.parametrize("recover", [True, False])
def test_train_strategy_readiness_retry(
    monkeypatch: pytest.MonkeyPatch, recover: bool
) -> None:
    """Retry both failed enqueue strategies with backoff within one MR budget."""
    mr = mock.Mock(
        iid=7,
        web_url="https://example.com/mr/7",
        state="opened",
        sha="abc",
        merge_status="cannot_be_merged",
        detailed_merge_status="checking",
        head_pipeline=None,
    )
    _stub_merge_request_reload(mr)
    client = _mock_gitlab_client()
    client.projects.get.return_value.merge_trains_enabled = True
    error = GitlabError(
        "400 Bad request - No available merge train strategy", response_code=400
    )
    client.http_post.side_effect = [error] * 4 + [None] if recover else error
    client.http_get.return_value = {"status": "fresh"}
    elapsed = [0.0]
    sleeps = []

    def sleep(seconds: float) -> None:
        sleeps.append(seconds)
        elapsed[0] += seconds
        if recover and client.http_post.call_count == 5:
            mr.state = "merged"

    monkeypatch.setattr(gitlab.time, "monotonic", lambda: elapsed[0])
    monkeypatch.setattr(gitlab.time, "sleep", sleep)
    attempt = gitlab.MergeTrainAttempt()
    kwargs = dict(
        timeout_seconds=10 if recover else 5,
        poll_interval_seconds=1,
        use_merge_train=True,
        train_attempt=attempt,
    )
    if recover:
        assert gitlab.push_merge_request_to_main(client, "g/r", mr, "feat", **kwargs) is mr
        assert client.http_post.call_count == 5
        assert attempt.queued_by_this_run
        assert not attempt.may_merge_without_this_run
    else:
        with pytest.raises(TimeoutError, match="No available merge train strategy"):
            gitlab.push_merge_request_to_main(client, "g/r", mr, "feat", **kwargs)
    assert sleeps == ([1, 2, 4] if recover else [1, 2, 2])
    mr.merge.assert_not_called()


@pytest.mark.parametrize(
    "outcome", ["merged", "changed", "failed", "closed", "draft", "conflict", "timeout"]
)
def test_requeue_dropped_train(monkeypatch: pytest.MonkeyPatch, outcome: str) -> None:
    """Re-enqueue without inspecting SHA or notes, preserving merge checks and deadline."""
    mr = mock.Mock(
        iid=7,
        web_url="https://example.com/mr/7",
        state="opened",
        sha="abc",
        draft=False,
        merge_status="cannot_be_merged",
        detailed_merge_status="ci_must_pass",
        head_pipeline={"status": "success"},
        merge_when_pipeline_succeeds=False,
    )
    _stub_merge_request_reload(mr)
    client = _mock_gitlab_client()
    client.projects.get.return_value.merge_trains_enabled = True
    client.http_get.side_effect = [
        {"status": "fresh"},
        GitlabError("dropped", response_code=404),
        {"status": "fresh"},
    ]
    elapsed = [0.0]

    def sleep(seconds: float) -> None:
        elapsed[0] += seconds
        if client.http_get.call_count == 2:
            if outcome == "changed":
                mr.sha = "different"
            elif outcome == "failed":
                mr.head_pipeline = {"status": "failed"}
            elif outcome == "closed":
                mr.state = "closed"
            elif outcome == "draft":
                mr.draft = True
            elif outcome == "conflict":
                mr.detailed_merge_status = "conflict"
        if client.http_post.call_count == 2:
            mr.state = "merged"

    monkeypatch.setattr(gitlab.time, "sleep", sleep)
    monkeypatch.setattr(gitlab.time, "monotonic", lambda: elapsed[0])
    kwargs = dict(
        timeout_seconds=2 if outcome == "timeout" else 10,
        poll_interval_seconds=1,
        use_merge_train=True,
    )
    if outcome in ("merged", "changed"):
        assert gitlab.push_merge_request_to_main(client, "g/r", mr, "feat", **kwargs) is mr
        assert client.http_post.call_count == 2
    else:
        error = TimeoutError if outcome == "timeout" else RuntimeError
        with pytest.raises(error, match="timed out|failed|closed|draft|conflict"):
            gitlab.push_merge_request_to_main(client, "g/r", mr, "feat", **kwargs)
        assert client.http_post.call_count == 1
    mr.notes.list.assert_not_called()
    mr.merge.assert_not_called()


@pytest.mark.parametrize("pipeline_status", ["running", "success"])
def test_scheduled_train_after_grace(
    monkeypatch: pytest.MonkeyPatch, pipeline_status: str
) -> None:
    """Requeue stale successful schedules, but let genuine long-running CI finish."""
    mr = mock.Mock(
        iid=7,
        web_url="https://example.com/mr/7",
        state="opened",
        draft=False,
        merge_status="cannot_be_merged",
        detailed_merge_status="ci_must_pass",
        head_pipeline={"status": pipeline_status},
        merge_when_pipeline_succeeds=True,
    )
    _stub_merge_request_reload(mr)
    elapsed = [0.0]
    monkeypatch.setattr(gitlab.time, "monotonic", lambda: elapsed[0])
    monkeypatch.setattr(
        gitlab.time, "sleep", lambda seconds: elapsed.__setitem__(0, elapsed[0] + seconds)
    )
    monkeypatch.setattr(gitlab, "_MERGE_TRAIN_ENTRY_GRACE_SECONDS", 2)
    client = _mock_gitlab_client()
    client.http_get.side_effect = GitlabError("missing", response_code=404)
    attempt = gitlab.MergeTrainAttempt()
    error = TimeoutError if pipeline_status == "running" else RuntimeError
    with pytest.raises(error):
        gitlab.push_merge_request_to_main(
            client,
            "g/r",
            mr,
            "feat",
            timeout_seconds=100,
            poll_interval_seconds=1,
            use_merge_train=True,
            train_attempt=attempt,
        )
    assert client.http_post.call_count == (1 if pipeline_status == "running" else 3)
    if pipeline_status == "success":
        assert not attempt.queued_by_this_run
        assert attempt.may_merge_without_this_run


@pytest.mark.parametrize("record_queue_error", [True, False])
def test_refresh_timeout_keeps_queue_error(
    monkeypatch: pytest.MonkeyPatch, record_queue_error: bool
) -> None:
    """Preserve the queue error and cause when a refresh consumes the remaining budget."""
    mr = mock.Mock(
        iid=7,
        web_url="https://example.com/mr/7",
        state="opened",
        draft=False,
        merge_status="cannot_be_merged",
        detailed_merge_status="checking",
        head_pipeline=None,
    )
    _stub_merge_request_reload(mr)
    elapsed = [0.0]
    reload_mr = mr.manager.get.side_effect

    def refresh(*args: object, **kwargs: object) -> mock.Mock:
        if not record_queue_error or mr.manager.get.call_count == 2:
            elapsed[0] = 10
        return reload_mr(*args, **kwargs)

    mr.manager.get.side_effect = refresh
    monkeypatch.setattr(gitlab.time, "monotonic", lambda: elapsed[0])
    monkeypatch.setattr(
        gitlab.time, "sleep", lambda seconds: elapsed.__setitem__(0, elapsed[0] + seconds)
    )
    error = GitlabError("No available merge train strategy", response_code=400)
    with mock.patch.object(gitlab, "add_merge_request_to_train", side_effect=error):
        with pytest.raises(TimeoutError) as caught:
            gitlab.push_merge_request_to_main(
                _mock_gitlab_client(),
                "g/r",
                mr,
                "feat",
                timeout_seconds=10,
                poll_interval_seconds=1,
                use_merge_train=True,
            )
    if record_queue_error:
        assert "No available merge train strategy" in str(caught.value)
        assert caught.value.__cause__ is error
    else:
        assert "timed out waiting" in str(caught.value)


@pytest.mark.parametrize("expire_during", ["enqueue", "drop"])
def test_train_request_exhausts_deadline(
    monkeypatch: pytest.MonkeyPatch, expire_during: str
) -> None:
    """Stop immediately when enqueue or missing-entry lookup uses the remaining budget."""
    mr = mock.Mock(
        iid=7,
        web_url="https://example.com/mr/7",
        state="opened",
        draft=False,
        merge_status="cannot_be_merged",
        detailed_merge_status="ci_must_pass",
        head_pipeline={"status": "success"},
        merge_when_pipeline_succeeds=False,
    )
    _stub_merge_request_reload(mr)
    elapsed = [0.0]
    monkeypatch.setattr(gitlab.time, "monotonic", lambda: elapsed[0])
    sleep = mock.Mock(side_effect=lambda seconds: elapsed.__setitem__(0, elapsed[0] + seconds))
    monkeypatch.setattr(gitlab.time, "sleep", sleep)
    attempt = gitlab.MergeTrainAttempt()

    def enqueue(*args: object, **kwargs: object) -> bool:
        if expire_during == "enqueue":
            elapsed[0] = 10
        return True

    def lookup(*args: object, **kwargs: object) -> dict | None:
        if entry.call_count == 1:
            return {"status": "fresh"}
        elapsed[0] = 10
        return None

    with (
        mock.patch.object(gitlab, "add_merge_request_to_train", side_effect=enqueue) as add,
        mock.patch.object(
            gitlab, "get_merge_request_train_entry", side_effect=lookup
        ) as entry,
        pytest.raises(TimeoutError),
    ):
        gitlab.push_merge_request_to_main(
            _mock_gitlab_client(),
            "g/r",
            mr,
            "feat",
            timeout_seconds=10,
            poll_interval_seconds=1,
            use_merge_train=True,
            train_attempt=attempt,
        )
    add.assert_called_once()
    if expire_during == "drop":
        assert not attempt.queued_by_this_run
        assert attempt.may_merge_without_this_run
        sleep.assert_called_once_with(1)
    else:
        entry.assert_not_called()
        sleep.assert_not_called()


@pytest.mark.parametrize("ready_to_merge", [True, False])
def test_direct_merge_timeout_forgets_previous_queue_error(
    monkeypatch: pytest.MonkeyPatch, ready_to_merge: bool
) -> None:
    """Report direct-merge timeouts without chaining a superseded enqueue failure."""
    mr = mock.Mock(
        iid=7,
        web_url="https://example.com/mr/7",
        state="opened",
        draft=False,
        merge_status="can_be_merged" if ready_to_merge else "checking",
        detailed_merge_status="mergeable" if ready_to_merge else "ci_still_running",
        head_pipeline={"status": "success" if ready_to_merge else "running"},
    )
    _stub_merge_request_reload(mr)
    elapsed = [0.0]
    monkeypatch.setattr(gitlab.time, "monotonic", lambda: elapsed[0])
    monkeypatch.setattr(
        gitlab.time, "sleep", lambda seconds: elapsed.__setitem__(0, elapsed[0] + seconds)
    )
    queue_error = GitlabError("No available merge train strategy", response_code=400)
    with (
        mock.patch.object(
            gitlab, "add_merge_request_to_train", side_effect=[queue_error, None]
        ) as enqueue,
        mock.patch.object(gitlab, "get_merge_request_train_entry") as entry,
        pytest.raises(TimeoutError, match="timed out waiting") as caught,
    ):
        gitlab.push_merge_request_to_main(
            _mock_gitlab_client(),
            "g/r",
            mr,
            "feat",
            timeout_seconds=5,
            poll_interval_seconds=1,
            use_merge_train=True,
        )
    assert enqueue.call_count == 2
    assert mr.merge.call_count == (1 if ready_to_merge else 0)
    entry.assert_not_called()
    assert "enqueue" not in str(caught.value)
    assert "No available merge train strategy" not in str(caught.value)
    assert caught.value.__cause__ is None
