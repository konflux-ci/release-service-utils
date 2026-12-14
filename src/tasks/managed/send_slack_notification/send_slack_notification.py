#!/usr/bin/env python3
"""Build and send a Slack notification for a Release via an incoming webhook.

Runs in a pipeline ``finally`` block and reads the Release and the ReleasePlan
itself, so the links it builds come from a finished status. The name of the
Secret holding the webhook URL is the one thing it cannot resolve: a pod mounts
its Secret volume by a name that must exist before the task starts, so that
name arrives as a parameter from the collector task.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, NamedTuple

import requests
from get_resource import get_resource_dict
from release_service_utils.helpers import file, kubectl
from release_service_utils.helpers.logger import logger

DEFAULT_SECRET_MOUNT = "/etc/secrets"

# Slack emoji names for the aggregate status of the pipeline's tasks.
CIRCLES = {"Failed": "red_circle", "Succeeded": "large_green_circle"}
DEFAULT_CIRCLE = "white_circle"


class ReleaseMetadata(NamedTuple):
    """Subset of Release fields needed for the Slack message.

    The namespaces are the real namespaces: the Konflux UI addresses
    everything as ``/ns/<namespace>/...``, unlike the retired Hybrid Access
    Console, which used ``-tenant`` stripped workspace names.
    """

    origin_namespace: str
    target_namespace: str
    release_name: str
    release_pipeline_name: str


def extract_release_metadata(release: dict[str, Any]) -> ReleaseMetadata:
    """Extract the Release fields needed for the Slack message."""
    metadata = release.get("metadata") or {}
    status = release.get("status") or {}

    # The newest managedPipelineAttempts entry, falling back to the deprecated
    # managedProcessing. Either is a namespaced "namespace/name", and only the
    # name belongs in a URL that already carries the namespace.
    attempts = [
        attempt.get("pipelineRun")
        for attempt in status.get("managedPipelineAttempts") or []
        if isinstance(attempt, dict) and attempt.get("pipelineRun")
    ]
    reference = (
        attempts[-1]
        if attempts
        else (status.get("managedProcessing") or {}).get("pipelineRun", "")
    )

    return ReleaseMetadata(
        origin_namespace=metadata.get("namespace", ""),
        target_namespace=status.get("target", ""),
        release_name=metadata.get("name", ""),
        release_pipeline_name=str(reference or "").rpartition("/")[2],
    )


def build_urls(
    konflux_ui_url: str,
    meta: ReleaseMetadata,
    application: str,
) -> tuple[str, str]:
    """Build the release detail and pipeline-run URLs.

    *konflux_ui_url* is the root the console serves namespaces under, so it
    ends in ``/ns``. An empty root disables both links, which is the default:
    a wrong link in a failure alert costs more than no link. Each link is
    omitted when one of its own segments is unknown, because a missing segment
    produces a URL that resolves to the wrong page or to nothing.
    """
    if not konflux_ui_url:
        return "", ""

    release_url = ""
    if application and meta.origin_namespace and meta.release_name:
        release_url = (
            f"{konflux_ui_url}/{meta.origin_namespace}/applications"
            f"/{application}/releases/{meta.release_name}"
        )

    # The managed PipelineRun runs in the target namespace, where it is not an
    # application resource, so it uses the namespace scoped PipelineRun route.
    release_plr_url = ""
    if meta.target_namespace and meta.release_pipeline_name:
        release_plr_url = (
            f"{konflux_ui_url}/{meta.target_namespace}"
            f"/pipelinerun/{meta.release_pipeline_name}"
        )

    return release_url, release_plr_url


def build_slack_message(
    meta: ReleaseMetadata,
    application: str,
    release_url: str,
    release_plr_url: str,
    tasks_status: str,
) -> str:
    """Build a Slack Block Kit JSON message string.

    Segments and links whose inputs are unknown are omitted, so a partially
    published Release status still notifies with whatever can be built.
    """
    release_identifier = "/".join(
        part for part in (meta.origin_namespace, application, meta.release_name) if part
    )
    blocks: list[dict[str, Any]] = [
        {
            "type": "header",
            "text": {
                "type": "plain_text",
                "text": "RHTAP Release Service\n",
                "emoji": True,
            },
        },
        {"type": "divider"},
        {
            "type": "rich_text",
            "elements": [
                {
                    "type": "rich_text_section",
                    "elements": [
                        {
                            "type": "text",
                            "text": "Release ",
                            "style": {"bold": True},
                        },
                        {"type": "text", "text": release_identifier},
                    ],
                }
            ],
        },
        {"type": "divider"},
        {
            "type": "rich_text",
            "elements": [
                {
                    "type": "rich_text_section",
                    "elements": [
                        {
                            "type": "emoji",
                            "name": CIRCLES.get(tasks_status, DEFAULT_CIRCLE),
                        },
                        {"type": "text", "text": " "},
                        {
                            "type": "text",
                            "text": f" {tasks_status} ",
                            "style": {"bold": True},
                        },
                    ],
                }
            ],
        },
    ]

    sections = [
        {"type": "section", "text": {"type": "mrkdwn", "text": f"<{url}|{label}>"}}
        for url, label in (
            (release_url, "Release Details"),
            (release_plr_url, "Release PipelineRun Logs"),
        )
        if url
    ]
    if sections:
        blocks.append({"type": "divider"})
        blocks += sections

    blocks.append({"type": "divider"})
    return json.dumps({"blocks": blocks})


def _fetch(kind: str, reference: str) -> dict[str, Any]:
    """Fetch the ``namespace/name`` resource *reference* of type *kind*."""
    namespace, name = kubectl.split_namespace(reference)
    return get_resource_dict(kind, namespace, name)


def _resolve_application(release_plan_ref: str) -> str:
    """Return the application of the ReleasePlan, or an empty string.

    An unreadable ReleasePlan only costs the message its application scoped
    link, so warn rather than giving up on the notification.
    """
    try:
        spec = _fetch("releaseplan", release_plan_ref).get("spec") or {}
        return str(spec.get("application") or "")
    except Exception:  # noqa: BLE001 - the links are optional, the alert is not
        logger.warning(
            "ReleasePlan %s could not be read. The Slack message will not link to"
            " the release.",
            release_plan_ref,
            exc_info=True,
        )
        return ""


def build_message(
    release_ref: str,
    release_plan_ref: str,
    konflux_ui_url: str,
    tasks_status: str,
) -> str:
    """Build the Slack message for a Release by reading it from the cluster."""
    meta = extract_release_metadata(_fetch("release", release_ref))
    application = _resolve_application(release_plan_ref) if release_plan_ref else ""
    release_url, release_plr_url = build_urls(konflux_ui_url, meta, application)
    return build_slack_message(meta, application, release_url, release_plr_url, tasks_status)


def post_slack_webhook(webhook_url: str, message_body: str) -> None:
    """POST *message_body* to the Slack incoming webhook at *webhook_url*."""
    response = requests.post(
        webhook_url,
        headers={"Content-type": "application/json"},
        data=message_body.encode("utf-8"),
        timeout=60.0,
    )
    response.raise_for_status()


def run(message: str, key_name: str, secret_mount: Path) -> None:
    """Send *message* to Slack when the configured Secret key is present."""
    if not key_name:
        logger.info(
            "No secret key name provided via"
            " 'slack.slack-webhook-notification-secret-keyname' key in Data."
            " No message will be sent to Slack."
        )
        return

    try:
        secret_path = file.resolve_path_under_base(secret_mount, key_name)
    except ValueError as exc:
        raise RuntimeError(f"Invalid secret key name ({key_name}): {exc}") from exc

    if not secret_path.is_file():
        # Logged, not raised: this runs after the release has already failed,
        # and failing here would bury the real failure behind a notification
        # problem. A missing Secret skips the notification instead.
        logger.error(
            "Secret not defined properly. The key to use (%s) is defined in the"
            " Release data but the mounted Secret does not contain it. No message"
            " will be sent to Slack.",
            key_name,
        )
        return

    logger.info("Setting WEBHOOK_URL from secret....")
    webhook_url = secret_path.read_text(encoding="utf-8").strip()

    logger.info("Posting Slack notification via webhook")
    post_slack_webhook(webhook_url, message)


def main() -> int:
    """Read Tekton environment variables and send the Slack notification.

    Never fail: this runs in ``finally`` after a release has already failed, so
    raising here would replace the real failure with a notification failure.
    """
    try:
        message = build_message(
            os.environ["RELEASE"].strip(),
            os.environ.get("RELEASE_PLAN", "").strip(),
            os.environ.get("KONFLUX_UI_URL", "").strip(),
            os.environ.get("TASKSSTATUS", "").strip(),
        )
        run(
            message,
            os.environ.get("KEYNAME", ""),
            file.path_from_env_variable("SECRET_MOUNT", DEFAULT_SECRET_MOUNT),
        )
    except Exception:  # noqa: BLE001 - a notification must not fail a release
        logger.exception("Sending the Slack notification failed. The release is unaffected.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
