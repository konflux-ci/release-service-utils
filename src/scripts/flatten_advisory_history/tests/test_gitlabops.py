"""Unit tests for flatten GitLab helpers."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest
import requests

from release_service_utils.scripts.flatten_advisory_history.gitlabops import (
    ORIGINAL_COMMIT_PREFIX,
    iid_from_merge_requests,
    list_commit_merge_requests,
    lookup_merge_requests_for_shas,
    message_has_original_commit,
    pick_main_merge_request,
)

PKG = "release_service_utils.scripts.flatten_advisory_history.gitlabops"


def test_list_commit_merge_requests_returns_payload() -> None:
    """A JSON array of merge requests is returned as-is."""
    payload = [{"iid": 8, "target_branch": "main"}]
    body = '[{"iid": 8, "target_branch": "main"}]'
    with patch(f"{PKG}.http_client.get_text", return_value=body):
        assert (
            list_commit_merge_requests(
                host="gitlab.example.com",
                token="tok",
                project_id=1,
                sha="abc",
            )
            == payload
        )


def test_list_commit_merge_requests_404_is_empty() -> None:
    """HTTP 404 means GitLab has no merge request for that SHA."""
    err = requests.HTTPError("404")
    err.response = MagicMock(status_code=404)
    with patch(f"{PKG}.http_client.get_text", side_effect=err):
        assert (
            list_commit_merge_requests(
                host="gitlab.example.com",
                token="tok",
                project_id=1,
                sha="abc",
            )
            == []
        )


def test_list_commit_merge_requests_other_http_error_raises() -> None:
    """Non-404 HTTP errors propagate."""
    err = requests.HTTPError("500")
    err.response = MagicMock(status_code=500)
    with patch(f"{PKG}.http_client.get_text", side_effect=err):
        with pytest.raises(requests.HTTPError):
            list_commit_merge_requests(
                host="gitlab.example.com",
                token="tok",
                project_id=1,
                sha="abc",
            )


def test_list_commit_merge_requests_null_payload_is_empty() -> None:
    """JSON null is treated as no merge requests."""
    with patch(f"{PKG}.http_client.get_text", return_value="null"):
        assert (
            list_commit_merge_requests(
                host="gitlab.example.com",
                token="tok",
                project_id=1,
                sha="abc",
            )
            == []
        )


def test_list_commit_merge_requests_rejects_non_list() -> None:
    """A non-list JSON payload is unexpected."""
    with patch(f"{PKG}.http_client.get_text", return_value='{"iid": 1}'):
        with pytest.raises(TypeError, match="unexpected merge-request payload"):
            list_commit_merge_requests(
                host="gitlab.example.com",
                token="tok",
                project_id=1,
                sha="abc",
            )


def test_lookup_merge_requests_for_shas_empty() -> None:
    """No SHAs means no GitLab calls."""
    assert (
        lookup_merge_requests_for_shas(
            host="h",
            token="t",
            project_id=1,
            shas=[],
        )
        == {}
    )
    assert (
        lookup_merge_requests_for_shas(
            host="h",
            token="t",
            project_id=1,
            shas=["", ""],
        )
        == {}
    )


def test_lookup_merge_requests_for_shas_dedupes() -> None:
    """Duplicate SHAs are looked up once."""
    with patch(f"{PKG}.list_commit_merge_requests", return_value=[{"iid": 1}]) as mock_list:
        out = lookup_merge_requests_for_shas(
            host="h",
            token="t",
            project_id=1,
            shas=["aaa", "aaa", "bbb"],
        )
    assert set(out) == {"aaa", "bbb"}
    assert mock_list.call_count == 2


def test_pick_main_merge_request_falls_back_to_first() -> None:
    """When no MR targets main, the first entry is used."""
    mrs = [
        {"iid": 1, "target_branch": "develop"},
        {"iid": 2, "target_branch": "stage"},
    ]
    assert pick_main_merge_request(mrs) == mrs[0]
    assert pick_main_merge_request([]) is None


def test_iid_from_merge_requests_handles_missing_iid() -> None:
    """A preferred MR without iid yields None."""
    assert iid_from_merge_requests([{"target_branch": "main"}]) is None
    assert iid_from_merge_requests([{"iid": 12, "target_branch": "main"}]) == 12


def test_message_has_original_commit() -> None:
    """Detect an existing Original-Commit trailer."""
    assert message_has_original_commit(f"HUM-1\n{ORIGINAL_COMMIT_PREFIX}abc\n") is True
    assert message_has_original_commit("HUM-1\n") is False
