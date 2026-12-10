#!/usr/bin/env python3
"""Collect Slack notification parameters directly from Release resources.

The task reads the Release, ReleasePlan, ReleasePlanAdmission and Snapshot from
the cluster so it can run in a pipeline ``finally`` block, with no ordering
dependency on ``collect-data``. The Slack configuration is resolved from the
same live sources, and with the same precedence, that ``collect-data`` uses:
collectors, then Release, then ReleasePlan, then ReleasePlanAdmission. The
application shown in the message comes from the Snapshot being released, the
way ``collect-data`` resolves it, instead of from optional Release labels. The
deprecated ``collect-data`` file contract is still honoured when the resource
references are absent, so this image can be rolled out before the catalog task
that passes the references.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, NamedTuple

from get_resource import get_resource_dict
from release_service_utils.helpers import kubectl, tekton
from release_service_utils.helpers.file import load_json_dict
from release_service_utils.helpers.logger import logger
from release_service_utils.tasks.managed.collect_data import (
    merge_release_data,
    transform_snapshot_spec,
)


class ReleaseMetadata(NamedTuple):
    """Subset of release CR fields needed for the Slack message."""

    origin_workspace: str
    target_workspace: str
    release_name: str
    release_pipeline_name: str


def _get_slack_field(data: dict[str, Any], key: str) -> str | None:
    """Return a string value from data['slack'][key], or None if absent."""
    slack = data.get("slack")
    if isinstance(slack, dict):
        value = slack.get(key)
        if isinstance(value, str):
            return value
    return None


def extract_slack_secret(data: dict[str, Any]) -> str | None:
    """Return the slack-notification-secret value, or None if absent."""
    return _get_slack_field(data, "slack-notification-secret")


def extract_slack_keyname(data: dict[str, Any]) -> str | None:
    """Return the slack-webhook-notification-secret-keyname, or None."""
    return _get_slack_field(data, "slack-webhook-notification-secret-keyname")


def extract_release_metadata(release: dict[str, Any]) -> ReleaseMetadata:
    """Extract release metadata needed for the Slack message."""
    metadata = release.get("metadata")
    if not isinstance(metadata, dict):
        raise ValueError("Release API response is missing object metadata")

    status = release.get("status", {})
    if not isinstance(status, dict):
        raise ValueError("Release API response has malformed status")

    origin_namespace = metadata.get("namespace", "")
    release_name = metadata.get("name", "")
    if not isinstance(origin_namespace, str) or not origin_namespace:
        raise ValueError("Release API response is missing metadata.namespace")
    if not isinstance(release_name, str) or not release_name:
        raise ValueError("Release API response is missing metadata.name")

    target_namespace = status.get("target", "")
    if not isinstance(target_namespace, str):
        raise ValueError("Release API response has malformed status.target")

    managed_processing = status.get("managedProcessing", {})
    if not isinstance(managed_processing, dict):
        raise ValueError("Release API response has malformed status.managedProcessing")
    release_pipeline_name = managed_processing.get("pipelineRun", "")
    if not isinstance(release_pipeline_name, str):
        raise ValueError(
            "Release API response has malformed status.managedProcessing.pipelineRun"
        )

    return ReleaseMetadata(
        origin_workspace=origin_namespace.removesuffix("-tenant"),
        target_workspace=target_namespace.removesuffix("-tenant"),
        release_name=release_name,
        release_pipeline_name=release_pipeline_name,
    )


def resolve_snapshot_ref(release: dict[str, Any], snapshot_ref: str) -> str:
    """Return the ``namespace/name`` reference of the Snapshot being released.

    Prefer the reference the pipeline passes in and fall back to the Snapshot
    the Release itself points at, so the application never depends on the
    optional Release labels. Return an empty string when neither resolves.
    """
    if snapshot_ref:
        return snapshot_ref

    spec = release.get("spec")
    metadata = release.get("metadata")
    name = spec.get("snapshot", "") if isinstance(spec, dict) else ""
    namespace = metadata.get("namespace", "") if isinstance(metadata, dict) else ""
    if not isinstance(name, str) or not name:
        return ""
    if not isinstance(namespace, str) or not namespace:
        return ""
    return f"{namespace}/{name}"


def extract_snapshot_application(snapshot: dict[str, Any]) -> str:
    """Return the application of a Snapshot, or an empty string when it has none.

    Resolve ``spec.componentGroup`` with a fallback to ``spec.application``,
    the same rule ``collect-data`` applies to the Snapshot spec.
    """
    if not isinstance(snapshot, dict):
        raise ValueError("Snapshot API response must be an object")

    spec = snapshot.get("spec", {})
    if not isinstance(spec, dict):
        raise ValueError("Snapshot API response has malformed spec")

    application = transform_snapshot_spec(spec).get("componentGroup")
    return application if isinstance(application, str) else ""


def build_urls(
    hac_url: str,
    meta: ReleaseMetadata,
    application: str,
) -> tuple[str, str]:
    """Build the release detail and pipeline-run URLs.

    Both links are application scoped, so return empty strings when the
    Snapshot does not resolve an application.
    """
    if not application:
        return "", ""

    release_url = (
        f"{hac_url}/{meta.origin_workspace}/applications"
        f"/{application}/releases/{meta.release_name}"
    )
    release_plr_url = (
        f"{hac_url}/{meta.target_workspace}/applications"
        f"/{application}/pipelineruns"
        f"/{meta.release_pipeline_name}"
    )
    return release_url, release_plr_url


def build_slack_message(
    meta: ReleaseMetadata,
    application: str,
    release_url: str,
    release_plr_url: str,
) -> str:
    """Build a Slack Block Kit JSON message string.

    Omit the application segment of the release identifier and the two
    application scoped links when no application could be resolved.
    """
    release_identifier = "/".join(
        part for part in (meta.origin_workspace, application, meta.release_name) if part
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
                        {
                            "type": "text",
                            "text": release_identifier,
                        },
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
                            "name": "@@CIRCLE_TYPE@@",
                        },
                        {"type": "text", "text": " "},
                        {
                            "type": "text",
                            "text": " @@STATUS_TEXT@@ ",
                            "style": {"bold": True},
                        },
                    ],
                }
            ],
        },
    ]

    if release_url and release_plr_url:
        blocks += [
            {"type": "divider"},
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"<{release_url}|Release Details>",
                },
            },
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": (f"<{release_plr_url}|Release PipelineRun Logs>"),
                },
            },
        ]

    blocks.append({"type": "divider"})
    return json.dumps({"blocks": blocks})


def _log_missing_slack_config(secret: str | None, keyname: str | None) -> None:
    """Log which Slack configuration keys are missing."""
    if secret is None:
        logger.info("No secret name provided via 'slack.slack-notification-secret'.")
    if keyname is None:
        logger.info(
            "No secret key name provided via"
            " 'slack.slack-webhook-notification-secret-keyname'."
        )


def _write_empty(
    result_message: Path,
    result_secret: Path,
    result_keyname: Path,
) -> None:
    """Write empty strings to Tekton result files."""
    result_message.write_text("", encoding="utf-8")
    result_secret.write_text("", encoding="utf-8")
    result_keyname.write_text("", encoding="utf-8")


def _fetch_resource(kind: str, label: str, reference: str) -> dict[str, Any]:
    """Fetch a ``namespace/name`` resource and validate its spec.data shape."""
    namespace, name = kubectl.split_namespace(reference)
    resource = get_resource_dict(kind, namespace, name)
    if not isinstance(resource, dict):
        raise ValueError(f"{label} API response must be an object")

    spec = resource.get("spec")
    if not isinstance(spec, dict):
        raise ValueError(f"{label} API response is missing object spec")
    if not isinstance(spec.get("data", {}), dict):
        raise ValueError(f"{label} API response has malformed spec.data")
    return resource


def _resolve_application(release: dict[str, Any], snapshot_ref: str) -> str:
    """Fetch the Snapshot of the release and return its application."""
    reference = resolve_snapshot_ref(release, snapshot_ref)
    if not reference:
        logger.warning(
            "No Snapshot reference is available. The Slack message will not link"
            " to the release."
        )
        return ""

    namespace, name = kubectl.split_namespace(reference)
    application = extract_snapshot_application(get_resource_dict("snapshot", namespace, name))
    if not application:
        logger.warning(
            "Snapshot %s has neither spec.componentGroup nor spec.application."
            " The Slack message will not link to the release.",
            reference,
        )
    return application


def collect_params(
    *,
    release_ref: str,
    release_plan_ref: str,
    release_plan_admission_ref: str,
    snapshot_ref: str,
    hac_url: str,
    result_message: Path,
    result_secret: Path,
    result_keyname: Path,
) -> int:
    """Fetch Release resources and write Slack notification result files.

    The Slack settings are read from the merged data of the collectors, the
    Release, the ReleasePlan and the ReleasePlanAdmission, so a setting that is
    inherited from a lower precedence source is not lost. The application used
    in the message and in its links comes from the Snapshot being released.
    """
    release = _fetch_resource("release", "Release", release_ref)
    release_plan = _fetch_resource("releaseplan", "ReleasePlan", release_plan_ref)
    rpa = _fetch_resource(
        "releaseplanadmission", "ReleasePlanAdmission", release_plan_admission_ref
    )

    data = merge_release_data(release, release_plan, rpa)

    secret = extract_slack_secret(data)
    keyname = extract_slack_keyname(data)
    if secret is None or keyname is None:
        _log_missing_slack_config(secret, keyname)
        _write_empty(result_message, result_secret, result_keyname)
        return 0

    meta = extract_release_metadata(release)
    application = _resolve_application(release, snapshot_ref)
    release_url, release_plr_url = build_urls(hac_url, meta, application)
    message = build_slack_message(meta, application, release_url, release_plr_url)

    result_secret.write_text(secret, encoding="utf-8")
    result_keyname.write_text(keyname, encoding="utf-8")
    result_message.write_text(message, encoding="utf-8")
    return 0


def collect_params_from_files(
    *,
    data_file: Path,
    snapshot_file: Path,
    release_file: Path,
    hac_url: str,
    result_message: Path,
    result_secret: Path,
    result_keyname: Path,
) -> int:
    """Collect Slack notification parameters from collect-data files.

    Deprecated: kept so the image stays compatible with catalog task versions
    that still pass the ``collect-data`` file inputs instead of the Release and
    ReleasePlanAdmission references.
    """
    data = load_json_dict(data_file)

    secret = extract_slack_secret(data)
    keyname = extract_slack_keyname(data)
    if secret is None or keyname is None:
        _log_missing_slack_config(secret, keyname)
        _write_empty(result_message, result_secret, result_keyname)
        return 0

    release = load_json_dict(release_file)
    snapshot = load_json_dict(snapshot_file)

    meta = extract_release_metadata(release)
    application = snapshot.get("componentGroup", "")
    if not isinstance(application, str):
        application = ""
    release_url, release_plr_url = build_urls(hac_url, meta, application)
    message = build_slack_message(meta, application, release_url, release_plr_url)

    result_secret.write_text(secret, encoding="utf-8")
    result_keyname.write_text(keyname, encoding="utf-8")
    result_message.write_text(message, encoding="utf-8")
    return 0


def main() -> int:
    """Read environment, collect Slack notification params, write results."""
    release_ref = os.environ.get("RELEASE", "").strip()
    release_plan_admission_ref = os.environ.get("RELEASE_PLAN_ADMISSION", "").strip()
    # Optional: the Release points at its own Snapshot, so this only overrides
    # which Snapshot the application is read from.
    snapshot_ref = os.environ.get("SNAPSHOT", "").strip()
    hac_url = tekton.require_env("HAC_URL")
    # Not os.environ: when the references contract is in use, a missing
    # ReleasePlan must fail the task rather than silently drop the Slack
    # settings inherited from it.
    release_plan_ref = (
        tekton.require_env("RELEASE_PLAN")
        if release_ref and release_plan_admission_ref
        else ""
    )

    (
        result_message,
        result_secret,
        result_keyname,
    ) = tekton.result_paths_from_env(
        "RESULT_MESSAGE",
        "RESULT_SLACK_NOTIFICATION_SECRET",
        "RESULT_SLACK_NOTIFICATION_SECRET_KEYNAME",
    )

    if release_ref and release_plan_admission_ref:
        return collect_params(
            release_ref=release_ref,
            release_plan_ref=release_plan_ref,
            release_plan_admission_ref=release_plan_admission_ref,
            snapshot_ref=snapshot_ref,
            hac_url=hac_url,
            result_message=result_message,
            result_secret=result_secret,
            result_keyname=result_keyname,
        )

    logger.warning(
        "RELEASE and RELEASE_PLAN_ADMISSION are not both set. Falling back to the"
        " deprecated collect-data file inputs."
    )
    data_dir = Path(tekton.require_env("DATA_DIR"))
    return collect_params_from_files(
        data_file=data_dir / tekton.require_env("DATA_PATH"),
        snapshot_file=data_dir / tekton.require_env("SNAPSHOT_PATH"),
        release_file=data_dir / tekton.require_env("RELEASE_PATH"),
        hac_url=hac_url,
        result_message=result_message,
        result_secret=result_secret,
        result_keyname=result_keyname,
    )


if __name__ == "__main__":
    raise SystemExit(main())
