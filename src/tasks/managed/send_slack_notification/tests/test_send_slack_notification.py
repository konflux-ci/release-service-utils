"""Tests for send_slack_notification."""

from __future__ import annotations

import json
import runpy
from pathlib import Path
from unittest import mock
from unittest.mock import MagicMock

import pytest
import requests
from get_resource import ResourceFetchError
from release_service_utils.helpers import retry_safety
from release_service_utils.tasks.managed.send_slack_notification import (
    ReleaseMetadata,
    build_message,
    build_slack_message,
    build_urls,
    extract_release_metadata,
    send_slack_notification,
)

TASK = "release_service_utils.tasks.managed.send_slack_notification.send_slack_notification"
RESOURCE_GETTER = f"{TASK}.get_resource_dict"

SCRIPT_PATH = Path(send_slack_notification.__file__)

KONFLUX_UI = "https://konflux-ui.example.com/ns"


def _mock_post_response() -> MagicMock:
    """Return a mock Response whose raise_for_status succeeds."""
    response = MagicMock()
    response.raise_for_status.return_value = None
    return response


def _release(
    *,
    attempts: list | None = None,
    managed_processing: str | None = "target-tenant/my-pipeline-run",
    target: str = "target-tenant",
) -> dict:
    """Return a Release API response with its identity and URL metadata.

    The Release CRD stores the managed PipelineRun as a namespaced name and its
    pattern rejects a bare one, so the fixture carries the namespace.
    """
    status: dict = {"target": target}
    if attempts is not None:
        status["managedPipelineAttempts"] = attempts
    if managed_processing is not None:
        status["managedProcessing"] = {"pipelineRun": managed_processing}
    return {
        "metadata": {"namespace": "origin-tenant", "name": "my-release"},
        "status": status,
    }


def test_post_slack_webhook_posts_json_body() -> None:
    """POST the message body with the Slack JSON content type header."""
    with mock.patch(
        f"{TASK}.requests.post",
        return_value=_mock_post_response(),
    ) as post:
        send_slack_notification.post_slack_webhook(
            "https://hooks.example.com/abc",
            '{"text":"hello"}',
        )

    post.assert_called_once_with(
        "https://hooks.example.com/abc",
        headers={"Content-type": "application/json"},
        data=b'{"text":"hello"}',
        timeout=60.0,
    )
    post.return_value.raise_for_status.assert_called_once_with()


def test_run_skips_when_key_name_empty(tmp_path: Path) -> None:
    """Do not call Slack when the secret key name is empty.

    This is the no-Secret configuration: nothing is sent, nothing fails.
    """
    with mock.patch(f"{TASK}.post_slack_webhook") as post:
        send_slack_notification.run("hello", "", tmp_path)

    post.assert_not_called()


def test_run_skips_when_secret_key_missing(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Skip, loudly, when the configured secret key file is not mounted.

    The task runs in finally after a release has already failed, so raising
    would replace the real failure with a notification failure.
    """
    with mock.patch.object(send_slack_notification, "post_slack_webhook") as post:
        send_slack_notification.run("hello", "missing-key", tmp_path)

    post.assert_not_called()
    assert "Secret not defined properly" in caplog.text


def test_run_rejects_path_traversal(tmp_path: Path) -> None:
    """Reject secret key names that traverse outside the secret mount."""
    secret_mount = tmp_path / "secrets"
    secret_mount.mkdir()
    outside = tmp_path / "outside.txt"
    outside.write_text("leaked", encoding="utf-8")

    with pytest.raises(RuntimeError, match="Invalid secret key name"):
        send_slack_notification.run("hello", "../outside.txt", secret_mount)


def test_run_rejects_absolute_key_name(tmp_path: Path) -> None:
    """Reject absolute secret key names."""
    secret_mount = tmp_path / "secrets"
    secret_mount.mkdir()

    with pytest.raises(RuntimeError, match="Invalid secret key name"):
        send_slack_notification.run("hello", "/etc/passwd", secret_mount)


def test_run_posts_the_message_from_the_mounted_secret(tmp_path: Path) -> None:
    """Read the webhook URL from the secret mount and post the message to it."""
    secret_mount = tmp_path / "secrets"
    secret_mount.mkdir()
    (secret_mount / "my-team").write_text("ABCDEF", encoding="utf-8")

    with mock.patch(
        f"{TASK}.requests.post",
        return_value=_mock_post_response(),
    ) as post:
        send_slack_notification.run('{"text":"hello"}', "my-team", secret_mount)

    post.assert_called_once()
    assert post.call_args.args[0] == "ABCDEF"
    assert post.call_args.kwargs["headers"] == {"Content-type": "application/json"}
    assert post.call_args.kwargs["data"] == b'{"text":"hello"}'


@pytest.mark.parametrize("post_fails", [False, True])
def test_run_records_retry_safety_around_the_post(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    post_fails: bool,
) -> None:
    """Mark the send as the unsafe operation, in progress when it raises.

    The retry-safety result is what tells the Release service whether a failed
    task may be retried, so the webhook POST must be recorded around it. The
    webhook URL itself must never appear in the result.
    """
    secret_mount = tmp_path / "secrets"
    secret_mount.mkdir()
    (secret_mount / "my-team").write_text("ABCDEF", encoding="utf-8")
    result_path = tmp_path / "retry-safety"
    monkeypatch.setenv("RESULT_RETRY_SAFETY", str(result_path))

    meta = ReleaseMetadata("origin-tenant", "target-tenant", "my-release", "my-plr")
    message = build_slack_message(meta, "my-app", "http://release", "http://logs", "Succeeded")

    with mock.patch(
        f"{TASK}.post_slack_webhook",
        side_effect=requests.ReadTimeout("response lost") if post_fails else None,
    ) as post:
        if post_fails:
            with pytest.raises(requests.ReadTimeout, match="response lost"):
                send_slack_notification.run(message, "my-team", secret_mount)
        else:
            send_slack_notification.run(message, "my-team", secret_mount)

    post.assert_called_once()
    report = retry_safety.load_result(result_path)
    assert not report.is_safe_to_retry
    assert report.unsafe_operation_in_progress == post_fails
    assert report.unsafe_operations_completed == (0 if post_fails else 1)
    assert "ABCDEF" not in result_path.read_text(encoding="utf-8")


def test_post_slack_webhook_propagates_request_errors() -> None:
    """Let connection errors propagate; main() is what must not fail."""
    with (
        mock.patch(
            f"{TASK}.requests.post",
            side_effect=requests.ConnectionError("timeout"),
        ),
        pytest.raises(requests.ConnectionError),
    ):
        send_slack_notification.post_slack_webhook("https://hooks.example.com", "{}")


def test_post_slack_webhook_raises_on_http_error() -> None:
    """Propagate HTTP errors from raise_for_status on non-2xx responses."""
    response = MagicMock()
    response.raise_for_status.side_effect = requests.HTTPError("400 Bad Request")

    with (
        mock.patch(
            f"{TASK}.requests.post",
            return_value=response,
        ),
        pytest.raises(requests.HTTPError),
    ):
        send_slack_notification.post_slack_webhook("https://hooks.example.com", "{}")


def test_script_entrypoint_exits_zero_when_skipping(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Running the script module exits 0 when there is nothing to send."""
    monkeypatch.setenv("RELEASE", "origin-tenant/my-release")
    monkeypatch.setenv("RELEASE_PLAN", "")
    monkeypatch.setenv("KEYNAME", "")
    monkeypatch.setenv("TASKSSTATUS", "Succeeded")

    with (
        mock.patch(RESOURCE_GETTER, return_value=_release()),
        pytest.raises(SystemExit) as exc_info,
    ):
        runpy.run_path(str(SCRIPT_PATH), run_name="__main__")

    assert exc_info.value.code == 0


def test_extract_release_metadata_full() -> None:
    """Read the namespaces, the Release name and the bare PipelineRun name."""
    assert extract_release_metadata(_release()) == ReleaseMetadata(
        origin_namespace="origin-tenant",
        target_namespace="target-tenant",
        release_name="my-release",
        release_pipeline_name="my-pipeline-run",
    )


def test_extract_release_metadata_prefers_the_latest_attempt() -> None:
    """Prefer managedPipelineAttempts: managedProcessing is deprecated upstream."""
    release = _release(
        attempts=[
            {"pipelineRun": "target-tenant/first-attempt"},
            {"pipelineRun": "target-tenant/latest-attempt"},
        ]
    )

    assert extract_release_metadata(release).release_pipeline_name == "latest-attempt"


def test_extract_release_metadata_tolerates_an_unpublished_status() -> None:
    """Return an empty PipelineRun name while the controller has not patched it."""
    release = _release(managed_processing=None)

    assert extract_release_metadata(release).release_pipeline_name == ""


def test_build_urls() -> None:
    """Build namespace scoped Konflux UI links for the release and its logs."""
    meta = extract_release_metadata(_release())

    assert build_urls(KONFLUX_UI, meta, "my-app") == (
        f"{KONFLUX_UI}/origin-tenant/applications/my-app/releases/my-release",
        f"{KONFLUX_UI}/target-tenant/pipelinerun/my-pipeline-run",
    )


def test_build_urls_without_a_console_root() -> None:
    """Build no links at all when no Konflux UI root is configured.

    A wrong link in a failure alert costs more than no link, so the root is
    empty by default and the cluster that sends supplies it.
    """
    assert build_urls("", extract_release_metadata(_release()), "my-app") == ("", "")


def test_build_urls_without_application_still_links_the_pipeline_run() -> None:
    """Keep the logs link when no application resolves: it is namespace scoped."""
    release_url, plr_url = build_urls(KONFLUX_UI, extract_release_metadata(_release()), "")

    assert release_url == ""
    assert plr_url == f"{KONFLUX_UI}/target-tenant/pipelinerun/my-pipeline-run"


def test_build_urls_omits_the_logs_link_without_a_pipeline_run() -> None:
    """Omit the logs link rather than emit a URL with an empty path segment."""
    meta = extract_release_metadata(_release(managed_processing=None))

    release_url, plr_url = build_urls(KONFLUX_UI, meta, "my-app")

    assert release_url.endswith("/releases/my-release")
    assert plr_url == ""


def test_build_slack_message_contains_release_info() -> None:
    """Name the release and carry both links in the message."""
    meta = ReleaseMetadata("origin-tenant", "target-tenant", "my-release", "my-plr")

    text = json.loads(
        build_slack_message(meta, "my-app", "http://release", "http://logs", "Failed")
    )["text"]

    assert "origin-tenant/my-app/my-release" in text
    assert "<http://release|Release Details>" in text
    assert "<http://logs|Release PipelineRun Logs>" in text


def test_build_slack_message_omits_the_link_that_does_not_resolve() -> None:
    """Still notify with whichever link could be built."""
    meta = ReleaseMetadata("origin-tenant", "target-tenant", "my-release", "")

    text = json.loads(build_slack_message(meta, "", "", "http://logs", "Failed"))["text"]

    assert "origin-tenant/my-release" in text
    assert "Release Details" not in text
    assert "<http://logs|Release PipelineRun Logs>" in text


@pytest.mark.parametrize(
    ("tasks_status", "circle"),
    [
        ("Failed", "red_circle"),
        ("Succeeded", "large_green_circle"),
        ("Completed", "white_circle"),
    ],
)
def test_build_slack_message_colours_the_status(tasks_status: str, circle: str) -> None:
    """Show the aggregate task status with the emoji that matches it."""
    meta = ReleaseMetadata("origin-tenant", "target-tenant", "my-release", "my-plr")

    text = json.loads(build_slack_message(meta, "my-app", "", "", tasks_status))["text"]

    assert f":{circle}:" in text
    assert f"*{tasks_status}*" in text


def test_build_message_reads_the_release_and_the_release_plan() -> None:
    """Read both resources so the message names the application and the logs."""
    release_plan = {"spec": {"application": "my-app"}}

    with mock.patch(RESOURCE_GETTER, side_effect=[_release(), release_plan]) as getter:
        rendered = build_message(
            "origin-tenant/my-release", "origin-tenant/my-plan", KONFLUX_UI, "Failed"
        )

    assert getter.call_args_list == [
        mock.call("release", "origin-tenant", "my-release"),
        mock.call("releaseplan", "origin-tenant", "my-plan"),
    ]
    assert "origin-tenant/my-app/my-release" in rendered
    assert f"{KONFLUX_UI}/target-tenant/pipelinerun/my-pipeline-run" in rendered


def test_build_message_still_notifies_when_the_release_plan_cannot_be_read(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Lose the application scoped link, not the alert, when the ReleasePlan fails."""
    with mock.patch(
        RESOURCE_GETTER,
        side_effect=[_release(), ResourceFetchError("forbidden")],
    ):
        rendered = build_message(
            "origin-tenant/my-release", "origin-tenant/my-plan", KONFLUX_UI, "Failed"
        )

    assert "Release Details" not in rendered
    assert "Release PipelineRun Logs" in rendered
    assert "could not be read" in caplog.text


def test_main_builds_and_sends_the_message(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Build the message from the cluster, so the links come from a finished status."""
    secret_mount = tmp_path / "secrets"
    secret_mount.mkdir()
    (secret_mount / "webhook").write_text("https://hooks.example.com", encoding="utf-8")

    monkeypatch.setenv("RELEASE", "origin-tenant/my-release")
    monkeypatch.setenv("RELEASE_PLAN", "origin-tenant/my-plan")
    monkeypatch.setenv("KONFLUX_UI_URL", KONFLUX_UI)
    monkeypatch.setenv("KEYNAME", "webhook")
    monkeypatch.setenv("TASKSSTATUS", "Failed\n")
    monkeypatch.setenv("SECRET_MOUNT", str(secret_mount))

    with (
        mock.patch(
            RESOURCE_GETTER,
            side_effect=[_release(), {"spec": {"application": "my-app"}}],
        ),
        mock.patch(
            f"{TASK}.requests.post",
            return_value=_mock_post_response(),
        ) as post,
    ):
        assert send_slack_notification.main() == 0

    parsed = json.loads(post.call_args.kwargs["data"].decode())
    text = parsed["text"]
    # TASKSSTATUS is stripped, so the trailing newline does not break the mapping.
    assert ":red_circle:" in text
    assert "*Failed*" in text
    assert "origin-tenant/my-app/my-release" in text


def test_main_never_fails_the_pipeline_run(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Swallow any failure: this runs in finally, after the real failure."""
    monkeypatch.setenv("RELEASE", "origin-tenant/my-release")
    monkeypatch.setenv("KEYNAME", "webhook-url")
    monkeypatch.setenv("TASKSSTATUS", "Failed")

    with mock.patch(f"{TASK}.build_message", side_effect=RuntimeError("boom")):
        assert send_slack_notification.main() == 0

    assert "the release is unaffected" in caplog.text.lower()


def test_main_never_fails_when_the_release_is_unset(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A missing RELEASE skips the notification instead of failing the release."""
    monkeypatch.delenv("RELEASE", raising=False)
    monkeypatch.setenv("KEYNAME", "webhook-url")
    monkeypatch.setenv("TASKSSTATUS", "Failed")

    assert send_slack_notification.main() == 0
    assert "the release is unaffected" in caplog.text.lower()
