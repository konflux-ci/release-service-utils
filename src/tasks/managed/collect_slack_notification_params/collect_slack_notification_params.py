#!/usr/bin/env python3
"""Collect the Slack Secret name and key from the release resources.

Reads the Release, ReleasePlan and ReleasePlanAdmission from the cluster, so
the task has no dependency on ``collect-data`` and can run as a root task that
still reports failures in or before it. The message is not built here: the
sender builds it in ``finally``, from a Release status that is complete.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from get_resource import get_resource_dict
from release_service_utils.helpers import kubectl, tekton
from release_service_utils.helpers.logger import logger
from release_service_utils.tasks.managed.collect_data import merge_release_data


def _fetch(kind: str, reference: str) -> dict[str, Any]:
    """Fetch the ``namespace/name`` resource *reference* of type *kind*."""
    namespace, name = kubectl.split_namespace(reference)
    return get_resource_dict(kind, namespace, name)


def _required_env(name: str) -> str:
    """Return a non-empty environment variable, raising ValueError when unset.

    Not ``tekton.require_env``: that raises ``SystemExit``, which would fail the
    task instead of degrading to empty results.
    """
    value = os.environ.get(name, "").strip()
    if not value:
        raise ValueError(f"{name} must be set")
    return value


def collect_params(
    *,
    release_ref: str,
    release_plan_ref: str,
    release_plan_admission_ref: str,
    result_secret: Path,
    result_keyname: Path,
) -> int:
    """Write the Slack Secret name and key results, empty when unconfigured.

    The settings are read from the merged data of the collectors, the Release,
    the ReleasePlan and the ReleasePlanAdmission, with the precedence
    ``collect-data`` uses, so a value set on only one of them still applies.
    """
    data = merge_release_data(
        _fetch("release", release_ref),
        _fetch("releaseplan", release_plan_ref),
        _fetch("releaseplanadmission", release_plan_admission_ref),
    )

    slack = data.get("slack") or {}
    secret = str(slack.get("slack-notification-secret") or "")
    keyname = str(slack.get("slack-webhook-notification-secret-keyname") or "")
    if not secret or not keyname:
        logger.info(
            "Slack notifications are not configured: slack.slack-notification-secret"
            " is %s and slack.slack-webhook-notification-secret-keyname is %s.",
            secret or "unset",
            keyname or "unset",
        )
        secret = keyname = ""

    result_secret.write_text(secret, encoding="utf-8")
    result_keyname.write_text(keyname, encoding="utf-8")
    return 0


def main() -> int:
    """Read the environment, collect the Slack settings, write the results.

    Never fail: this is an ordinary task, so raising here would fail an
    otherwise healthy release for the sake of a notification. Any failure
    leaves the results empty, which skips the sender through its ``when``.
    """
    result_secret, result_keyname = tekton.result_paths_from_env(
        "RESULT_SLACK_NOTIFICATION_SECRET",
        "RESULT_SLACK_NOTIFICATION_SECRET_KEYNAME",
    )
    try:
        return collect_params(
            release_ref=_required_env("RELEASE"),
            release_plan_ref=_required_env("RELEASE_PLAN"),
            release_plan_admission_ref=_required_env("RELEASE_PLAN_ADMISSION"),
            result_secret=result_secret,
            result_keyname=result_keyname,
        )
    except Exception:  # noqa: BLE001 - a notification must not fail a release
        logger.exception(
            "Collecting the Slack notification parameters failed. No notification"
            " will be sent, and the release is unaffected."
        )
        result_secret.write_text("", encoding="utf-8")
        result_keyname.write_text("", encoding="utf-8")
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
