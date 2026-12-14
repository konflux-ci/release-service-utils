"""Tests for collect_slack_notification_params."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import call, patch

import pytest
from get_resource import ResourceFetchError
from release_service_utils.tasks.managed.collect_slack_notification_params import (
    collect_params,
    main,
)

RESOURCE_GETTER = (
    "release_service_utils.tasks.managed.collect_slack_notification_params"
    ".collect_slack_notification_params.get_resource_dict"
)

SECRET_KEY = "slack-notification-secret"
KEYNAME_KEY = "slack-webhook-notification-secret-keyname"

RELEASE_REF = "origin-tenant/my-release"
RELEASE_PLAN_REF = "origin-tenant/my-release-plan"
RPA_REF = "target-tenant/my-release-plan-admission"


def _slack_data(**fields: str) -> dict:
    """Return a spec.data document holding the supplied Slack fields."""
    return {"slack": dict(fields)}


def _sample_slack_data() -> dict:
    """Return Slack configuration with non-sensitive test identifiers."""
    return _slack_data(**{SECRET_KEY: "slack-secret-name", KEYNAME_KEY: "webhook-key-name"})


def _resource(data: dict | None = None, collectors: dict | None = None) -> dict:
    """Return a release resource API response carrying *data* in its spec."""
    resource: dict = {"spec": {"data": data or {}}}
    if collectors is not None:
        resource["status"] = {"collectors": collectors}
    return resource


def _collect(
    tmp_path: Path,
    *,
    release: dict | None = None,
    release_plan: dict | None = None,
    rpa: dict | None = None,
) -> tuple[int, str, str]:
    """Run collect_params against the supplied resources and read the results."""
    secret_path = tmp_path / "secret"
    keyname_path = tmp_path / "keyname"

    with patch(
        RESOURCE_GETTER,
        side_effect=[
            release if release is not None else _resource(),
            release_plan if release_plan is not None else _resource(),
            rpa if rpa is not None else _resource(_sample_slack_data()),
        ],
    ):
        code = collect_params(
            release_ref=RELEASE_REF,
            release_plan_ref=RELEASE_PLAN_REF,
            release_plan_admission_ref=RPA_REF,
            result_secret=secret_path,
            result_keyname=keyname_path,
        )

    return (
        code,
        secret_path.read_text(encoding="utf-8"),
        keyname_path.read_text(encoding="utf-8"),
    )


@pytest.mark.parametrize("data", [{}, {"slack": {}}, {"slack": {SECRET_KEY: ""}}])
def test_collect_params_treats_blank_configuration_as_unconfigured(
    tmp_path: Path,
    data: dict,
) -> None:
    """Write empty results whenever the slack configuration is absent or blank."""
    assert _collect(tmp_path, rpa=_resource(data)) == (0, "", "")


def test_collect_params_fetches_all_three_release_resources(tmp_path: Path) -> None:
    """Read the Release, ReleasePlan and ReleasePlanAdmission from the cluster."""
    with patch(RESOURCE_GETTER, return_value=_resource(_sample_slack_data())) as getter:
        collect_params(
            release_ref=RELEASE_REF,
            release_plan_ref=RELEASE_PLAN_REF,
            release_plan_admission_ref=RPA_REF,
            result_secret=tmp_path / "secret",
            result_keyname=tmp_path / "keyname",
        )

    assert getter.call_args_list == [
        call("release", "origin-tenant", "my-release"),
        call("releaseplan", "origin-tenant", "my-release-plan"),
        call("releaseplanadmission", "target-tenant", "my-release-plan-admission"),
    ]


def test_collect_params_writes_the_admission_settings(tmp_path: Path) -> None:
    """Write the Slack secret name and key from the ReleasePlanAdmission data."""
    code, secret, keyname = _collect(tmp_path)

    assert code == 0
    assert secret == "slack-secret-name"
    assert keyname == "webhook-key-name"


def test_collect_params_inherits_settings_from_lower_precedence_sources(
    tmp_path: Path,
) -> None:
    """Honour a setting that only the Release or the ReleasePlan provides.

    volsync-tenant configures slack-notification-secret on a ReleasePlan, so
    dropping either tier would silently disable their notifications.
    """
    _, secret, keyname = _collect(
        tmp_path,
        release=_resource(_slack_data(**{SECRET_KEY: "from-release"})),
        release_plan=_resource(_slack_data(**{KEYNAME_KEY: "from-release-plan"})),
        rpa=_resource(),
    )

    assert secret == "from-release"
    assert keyname == "from-release-plan"


def test_collect_params_admission_overrides_inherited_values(tmp_path: Path) -> None:
    """Let the ReleasePlanAdmission win over the Release and the ReleasePlan."""
    _, secret, _ = _collect(
        tmp_path,
        release=_resource(_slack_data(**{SECRET_KEY: "from-release"})),
        release_plan=_resource(_slack_data(**{SECRET_KEY: "from-release-plan"})),
        rpa=_resource(_sample_slack_data()),
    )

    assert secret == "slack-secret-name"


def test_collect_params_includes_collector_results(tmp_path: Path) -> None:
    """Merge the Release collector results in, as collect-data does."""
    _, secret, keyname = _collect(
        tmp_path,
        release=_resource(
            collectors={"managed": {"a-collector": _slack_data(**{SECRET_KEY: "from-c"})}}
        ),
        rpa=_resource(_slack_data(**{KEYNAME_KEY: "webhook-key-name"})),
    )

    assert secret == "from-c"
    assert keyname == "webhook-key-name"


@pytest.mark.parametrize(
    "rpa_data",
    [
        {},
        _slack_data(**{SECRET_KEY: "slack-secret-name"}),
        _slack_data(**{KEYNAME_KEY: "k"}),
    ],
)
def test_collect_params_writes_empty_results_when_unconfigured(
    tmp_path: Path,
    rpa_data: dict,
) -> None:
    """Write empty results unless both the secret name and the key are set.

    Empty results skip the sender through its when expression, so a half
    configured release neither notifies nor fails.
    """
    _, secret, keyname = _collect(tmp_path, rpa=_resource(rpa_data))

    assert secret == ""
    assert keyname == ""


def test_collect_params_propagates_api_failures(tmp_path: Path) -> None:
    """Let a cluster read failure reach main(), which degrades it to no result."""
    with (
        patch(RESOURCE_GETTER, side_effect=ResourceFetchError("forbidden")),
        pytest.raises(ResourceFetchError),
    ):
        collect_params(
            release_ref=RELEASE_REF,
            release_plan_ref=RELEASE_PLAN_REF,
            release_plan_admission_ref=RPA_REF,
            result_secret=tmp_path / "secret",
            result_keyname=tmp_path / "keyname",
        )


def test_main_reads_references_and_result_paths(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Pass the resource references and result paths through from the environment."""
    secret_path = tmp_path / "secret"
    keyname_path = tmp_path / "keyname"

    monkeypatch.setenv("RELEASE", RELEASE_REF)
    monkeypatch.setenv("RELEASE_PLAN", RELEASE_PLAN_REF)
    monkeypatch.setenv("RELEASE_PLAN_ADMISSION", RPA_REF)
    monkeypatch.setenv("RESULT_SLACK_NOTIFICATION_SECRET", str(secret_path))
    monkeypatch.setenv("RESULT_SLACK_NOTIFICATION_SECRET_KEYNAME", str(keyname_path))

    with patch(RESOURCE_GETTER, return_value=_resource(_sample_slack_data())):
        assert main() == 0

    assert secret_path.read_text(encoding="utf-8") == "slack-secret-name"
    assert keyname_path.read_text(encoding="utf-8") == "webhook-key-name"


@pytest.mark.parametrize("missing", ["RELEASE", "RELEASE_PLAN", "RELEASE_PLAN_ADMISSION"])
def test_main_never_fails_the_release(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    missing: str,
) -> None:
    """Degrade to empty results instead of failing an otherwise healthy release.

    This is an ordinary task, not a finally one, so a non-zero exit here would
    fail the release for the sake of a notification.
    """
    secret_path = tmp_path / "secret"
    keyname_path = tmp_path / "keyname"

    for name, value in (
        ("RELEASE", RELEASE_REF),
        ("RELEASE_PLAN", RELEASE_PLAN_REF),
        ("RELEASE_PLAN_ADMISSION", RPA_REF),
    ):
        monkeypatch.setenv(name, "" if name == missing else value)
    monkeypatch.setenv("RESULT_SLACK_NOTIFICATION_SECRET", str(secret_path))
    monkeypatch.setenv("RESULT_SLACK_NOTIFICATION_SECRET_KEYNAME", str(keyname_path))

    assert main() == 0
    assert secret_path.read_text(encoding="utf-8") == ""
    assert keyname_path.read_text(encoding="utf-8") == ""
    assert "release is unaffected" in caplog.text


def test_main_degrades_when_the_cluster_cannot_be_read(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Write empty results when a resource cannot be fetched."""
    secret_path = tmp_path / "secret"
    keyname_path = tmp_path / "keyname"

    monkeypatch.setenv("RELEASE", RELEASE_REF)
    monkeypatch.setenv("RELEASE_PLAN", RELEASE_PLAN_REF)
    monkeypatch.setenv("RELEASE_PLAN_ADMISSION", RPA_REF)
    monkeypatch.setenv("RESULT_SLACK_NOTIFICATION_SECRET", str(secret_path))
    monkeypatch.setenv("RESULT_SLACK_NOTIFICATION_SECRET_KEYNAME", str(keyname_path))

    with patch(RESOURCE_GETTER, side_effect=ResourceFetchError("forbidden")):
        assert main() == 0

    assert secret_path.read_text(encoding="utf-8") == ""
    assert keyname_path.read_text(encoding="utf-8") == ""
