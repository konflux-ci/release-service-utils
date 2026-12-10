"""Tests for collect_slack_notification_params."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import call, patch

import pytest

from collect_slack_notification_params.collect_slack_notification_params import (
    _write_empty,
)
from release_service_utils.tasks.managed.collect_slack_notification_params import (
    ReleaseMetadata,
    build_slack_message,
    build_urls,
    collect_params,
    collect_params_from_files,
    extract_release_metadata,
    extract_slack_keyname,
    extract_slack_secret,
    extract_snapshot_application,
    main,
    resolve_snapshot_ref,
)

RESOURCE_GETTER = (
    "release_service_utils.tasks.managed.collect_slack_notification_params"
    ".collect_slack_notification_params.get_resource_dict"
)


SECRET_KEY = "slack-notification-secret"
KEYNAME_KEY = "slack-webhook-notification-secret-keyname"


def _slack_data(**fields: str) -> dict:
    """Return a spec.data document holding the supplied Slack fields."""
    return {"slack": dict(fields)}


def _sample_slack_data() -> dict:
    """Return Slack configuration with non-sensitive test identifiers."""
    return _slack_data(**{SECRET_KEY: "slack-secret-name", KEYNAME_KEY: "webhook-key-name"})


def _sample_rpa(data: dict | None = None) -> dict:
    """Return a ReleasePlanAdmission response containing the supplied data."""
    return {"spec": {"data": _sample_slack_data() if data is None else data}}


def _sample_release_plan(data: dict | None = None) -> dict:
    """Return a ReleasePlan response containing the supplied data."""
    return {"spec": {"data": data or {}}}


def _sample_release(
    data: dict | None = None,
    collectors: dict | None = None,
    snapshot: str | None = "my-snapshot",
    labels: dict | None = None,
) -> dict:
    """Return a Release API response with its identity and URL metadata."""
    status: dict = {
        "target": "target-workspace-tenant",
        "managedProcessing": {"pipelineRun": "my-pipeline-run"},
    }
    if collectors is not None:
        status["collectors"] = collectors
    spec: dict = {"data": data or {}}
    if snapshot is not None:
        spec["snapshot"] = snapshot
    metadata: dict = {
        "namespace": "my-workspace-tenant",
        "name": "my-release",
    }
    if labels is not None:
        metadata["labels"] = labels
    return {"metadata": metadata, "spec": spec, "status": status}


def _sample_snapshot(
    component_group: str | None = "snapshot-app",
    application: str | None = None,
) -> dict:
    """Return a Snapshot API response with the supplied application fields."""
    spec: dict = {}
    if component_group is not None:
        spec["componentGroup"] = component_group
    if application is not None:
        spec["application"] = application
    return {"spec": spec}


def _managed_collector(data: dict) -> dict:
    """Return a Release status.collectors section holding one managed result."""
    return {"managed": {"some-collector": data}}


def _run_collect_params(
    tmp_path: Path,
    *,
    release: dict | None = None,
    release_plan: dict | None = None,
    rpa: dict | None = None,
    snapshot: dict | None = None,
    snapshot_ref: str = "",
) -> tuple[int, tuple[str, str, str]]:
    """Run collect_params against the supplied resources."""
    result_message, result_secret, result_keyname = _result_paths(tmp_path)
    responses = [
        _sample_release() if release is None else release,
        _sample_release_plan() if release_plan is None else release_plan,
        _sample_rpa({}) if rpa is None else rpa,
        _sample_snapshot() if snapshot is None else snapshot,
    ]
    with patch(RESOURCE_GETTER, side_effect=responses):
        rc = collect_params(
            release_ref="release-namespace/release-name",
            release_plan_ref="rp-namespace/rp-name",
            release_plan_admission_ref="rpa-namespace/rpa-name",
            snapshot_ref=snapshot_ref,
            hac_url="https://hac.example",
            result_message=result_message,
            result_secret=result_secret,
            result_keyname=result_keyname,
        )

    return rc, (
        result_message.read_text(),
        result_secret.read_text(),
        result_keyname.read_text(),
    )


def _result_paths(tmp_path: Path) -> tuple[Path, Path, Path]:
    """Return paths for the task's three Tekton results."""
    return tmp_path / "message", tmp_path / "secret-name", tmp_path / "key-name"


def _legacy_files(tmp_path: Path, data: dict | None = None) -> tuple[Path, Path, Path]:
    """Write the deprecated collect-data input files and return their paths."""
    data_file = tmp_path / "data.json"
    snapshot_file = tmp_path / "snapshot.json"
    release_file = tmp_path / "release.json"
    data_file.write_text(
        json.dumps(_sample_slack_data() if data is None else data), encoding="utf-8"
    )
    snapshot_file.write_text(json.dumps({"componentGroup": "snapshot-app"}), encoding="utf-8")
    release_file.write_text(json.dumps(_sample_release()), encoding="utf-8")
    return data_file, snapshot_file, release_file


# -- extract_slack_secret and extract_slack_keyname --


def test_extract_slack_secret_present() -> None:
    """Return the configured Secret name."""
    assert extract_slack_secret(_sample_slack_data()) == "slack-secret-name"


def test_extract_slack_secret_missing() -> None:
    """Return None when the Slack Secret name is not configured."""
    assert extract_slack_secret({"slack": {}}) is None
    assert extract_slack_secret({"other": "data"}) is None
    assert extract_slack_secret({"slack": "invalid"}) is None


def test_extract_slack_keyname_present() -> None:
    """Return the configured key name."""
    assert extract_slack_keyname(_sample_slack_data()) == "webhook-key-name"


def test_extract_slack_keyname_missing() -> None:
    """Return None when the Slack Secret key name is not configured."""
    assert extract_slack_keyname({"slack": {}}) is None


def test_extract_slack_fields_reject_non_string_values() -> None:
    """Ignore malformed non-string configuration rather than stringifying it."""
    data = {
        "slack": {
            "slack-notification-secret": {"unexpected": "object"},
            "slack-webhook-notification-secret-keyname": None,
        }
    }

    assert extract_slack_secret(data) is None
    assert extract_slack_keyname(data) is None


# -- release metadata and message generation --


def test_extract_release_metadata_full() -> None:
    """Extract the Release identity and pipeline without relying on labels."""
    meta = extract_release_metadata(_sample_release())

    assert meta == ReleaseMetadata(
        origin_workspace="my-workspace",
        target_workspace="target-workspace",
        release_name="my-release",
        release_pipeline_name="my-pipeline-run",
    )


def test_extract_release_metadata_rejects_malformed_object() -> None:
    """Reject API responses that do not contain Release metadata."""
    with pytest.raises(ValueError, match="object metadata"):
        extract_release_metadata({})


def test_build_urls() -> None:
    """Build correct Release and PipelineRun URLs."""
    meta = ReleaseMetadata("origin-ws", "target-ws", "rel-1", "plr-1")
    release_url, plr_url = build_urls("https://hac.example", meta, "app")

    assert release_url == "https://hac.example/origin-ws/applications/app/releases/rel-1"
    assert plr_url == "https://hac.example/target-ws/applications/app/pipelineruns/plr-1"


def test_build_urls_without_application() -> None:
    """Build no links at all when the application is unknown."""
    meta = ReleaseMetadata("origin-ws", "target-ws", "rel-1", "plr-1")

    assert build_urls("https://hac.example", meta, "") == ("", "")


@pytest.mark.parametrize(
    ("snapshot", "expected"),
    [
        (_sample_snapshot(), "snapshot-app"),
        (_sample_snapshot(component_group=None, application="legacy-app"), "legacy-app"),
        (_sample_snapshot(component_group="", application="legacy-app"), "legacy-app"),
        (_sample_snapshot(component_group="group", application="legacy-app"), "group"),
        (_sample_snapshot(component_group=None), ""),
    ],
)
def test_extract_snapshot_application(snapshot: dict, expected: str) -> None:
    """Resolve componentGroup with the collect-data application fallback."""
    assert extract_snapshot_application(snapshot) == expected


def test_extract_snapshot_application_rejects_malformed_response() -> None:
    """Reject Snapshot API responses that are not usable objects."""
    with pytest.raises(ValueError, match="Snapshot API response must be an object"):
        extract_snapshot_application([])  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="Snapshot API response has malformed spec"):
        extract_snapshot_application({"spec": []})


@pytest.mark.parametrize(
    ("release", "snapshot_ref", "expected"),
    [
        (_sample_release(), "", "my-workspace-tenant/my-snapshot"),
        (_sample_release(), "other-ns/other-snapshot", "other-ns/other-snapshot"),
        (_sample_release(snapshot=None), "", ""),
        (_sample_release(snapshot=""), "", ""),
        (_sample_release(snapshot=None), "ns/snap", "ns/snap"),
        ({"spec": {"snapshot": "snap"}}, "", ""),
    ],
)
def test_resolve_snapshot_ref(release: dict, snapshot_ref: str, expected: str) -> None:
    """Prefer the supplied reference, then the Snapshot of the Release."""
    assert resolve_snapshot_ref(release, snapshot_ref) == expected


def test_build_slack_message_contains_release_info() -> None:
    """Build valid Slack JSON with release identity and downstream placeholders."""
    meta = ReleaseMetadata("my-ws", "tgt-ws", "rel-42", "plr-7")
    release_url, plr_url = build_urls("https://hac.example", meta, "my-app")
    message = json.loads(build_slack_message(meta, "my-app", release_url, plr_url))

    serialized = json.dumps(message)
    assert "my-ws/my-app/rel-42" in serialized
    assert "@@CIRCLE_TYPE@@" in serialized
    assert "@@STATUS_TEXT@@" in serialized
    assert "https://hac.example/my-ws/applications/my-app/releases/rel-42" in serialized
    assert "https://hac.example/tgt-ws/applications/my-app/pipelineruns/plr-7" in serialized


def test_build_slack_message_without_application() -> None:
    """Drop the application segment and both links when there is no application."""
    meta = ReleaseMetadata("my-ws", "tgt-ws", "rel-42", "plr-7")
    message = json.loads(build_slack_message(meta, "", "", ""))

    serialized = json.dumps(message)
    assert "my-ws/rel-42" in serialized
    assert "applications" not in serialized
    assert "Release Details" not in serialized
    assert "Release PipelineRun Logs" not in serialized
    assert "@@STATUS_TEXT@@" in serialized
    assert message["blocks"][-1] == {"type": "divider"}
    assert [block["type"] for block in message["blocks"]].count("divider") == 3


# -- results and direct API lookup --


def test_write_empty(tmp_path: Path) -> None:
    """Write empty strings to all three task result files."""
    message, secret, keyname = _result_paths(tmp_path)
    _write_empty(message, secret, keyname)

    assert message.read_text() == ""
    assert secret.read_text() == ""
    assert keyname.read_text() == ""


def test_collect_params_fetches_all_release_resources(tmp_path: Path) -> None:
    """Fetch the named resources and write the results consumed by Slack sender."""
    result_message, result_secret, result_keyname = _result_paths(tmp_path)
    responses = [
        _sample_release(),
        _sample_release_plan(),
        _sample_rpa(),
        _sample_snapshot(),
    ]
    with patch(RESOURCE_GETTER, side_effect=responses) as get_resource:
        rc = collect_params(
            release_ref="release-namespace/release-name",
            release_plan_ref="rp-namespace/rp-name",
            release_plan_admission_ref="rpa-namespace/rpa-name",
            snapshot_ref="",
            hac_url="https://hac.example",
            result_message=result_message,
            result_secret=result_secret,
            result_keyname=result_keyname,
        )

    assert rc == 0
    assert get_resource.call_args_list == [
        call("release", "release-namespace", "release-name"),
        call("releaseplan", "rp-namespace", "rp-name"),
        call("releaseplanadmission", "rpa-namespace", "rpa-name"),
        call("snapshot", "my-workspace-tenant", "my-snapshot"),
    ]
    assert result_secret.read_text() == "slack-secret-name"
    assert result_keyname.read_text() == "webhook-key-name"
    parsed_message = json.loads(result_message.read_text())
    assert parsed_message["blocks"]


def test_collect_params_uses_the_snapshot_application_without_release_labels(
    tmp_path: Path,
) -> None:
    """Name the application from the Snapshot when the Release has no labels."""
    rc, (message, _, _) = _run_collect_params(
        tmp_path,
        release=_sample_release(_sample_slack_data()),
        snapshot=_sample_snapshot(),
    )

    assert rc == 0
    assert "my-workspace/snapshot-app/my-release" in message
    assert (
        "https://hac.example/my-workspace/applications/snapshot-app/releases/my-release"
        in message
    )
    assert (
        "https://hac.example/target-workspace/applications/snapshot-app/pipelineruns"
        "/my-pipeline-run" in message
    )


def test_collect_params_prefers_the_snapshot_over_release_labels(tmp_path: Path) -> None:
    """Ignore a Release label that disagrees with the Snapshot application."""
    rc, (message, _, _) = _run_collect_params(
        tmp_path,
        release=_sample_release(
            _sample_slack_data(),
            labels={"appstudio.openshift.io/component-group": "stale-label-app"},
        ),
        snapshot=_sample_snapshot(),
    )

    assert rc == 0
    assert "stale-label-app" not in message
    assert "my-workspace/snapshot-app/my-release" in message


def test_collect_params_uses_the_snapshot_application_fallback(tmp_path: Path) -> None:
    """Fall back to spec.application the way collect-data does."""
    rc, (message, _, _) = _run_collect_params(
        tmp_path,
        release=_sample_release(_sample_slack_data()),
        snapshot=_sample_snapshot(component_group=None, application="legacy-app"),
    )

    assert rc == 0
    assert "my-workspace/legacy-app/my-release" in message
    assert "applications/legacy-app/releases/my-release" in message


def test_collect_params_uses_the_supplied_snapshot_reference(tmp_path: Path) -> None:
    """Fetch the Snapshot the pipeline passes in rather than the Release one."""
    result_message, result_secret, result_keyname = _result_paths(tmp_path)
    responses = [
        _sample_release(),
        _sample_release_plan(),
        _sample_rpa(),
        _sample_snapshot(),
    ]
    with patch(RESOURCE_GETTER, side_effect=responses) as get_resource:
        rc = collect_params(
            release_ref="release-namespace/release-name",
            release_plan_ref="rp-namespace/rp-name",
            release_plan_admission_ref="rpa-namespace/rpa-name",
            snapshot_ref="snapshot-namespace/snapshot-name",
            hac_url="https://hac.example",
            result_message=result_message,
            result_secret=result_secret,
            result_keyname=result_keyname,
        )

    assert rc == 0
    assert get_resource.call_args_list[-1] == call(
        "snapshot", "snapshot-namespace", "snapshot-name"
    )


@pytest.mark.parametrize(
    ("description", "release", "snapshot"),
    [
        (
            "the Snapshot has no application at all",
            _sample_release(_sample_slack_data()),
            _sample_snapshot(component_group=None),
        ),
        (
            "the Release references no Snapshot",
            _sample_release(_sample_slack_data(), snapshot=None),
            None,
        ),
    ],
)
def test_collect_params_omits_links_without_an_application(
    tmp_path: Path,
    description: str,
    release: dict,
    snapshot: dict | None,
) -> None:
    """Still notify, without application scoped links, when no application resolves."""
    rc, (message, secret, keyname) = _run_collect_params(
        tmp_path,
        release=release,
        snapshot=snapshot,
    )

    assert rc == 0, description
    assert secret == "slack-secret-name", description
    assert keyname == "webhook-key-name", description
    assert "my-workspace/my-release" in message, description
    assert "applications" not in message, description
    assert "Release Details" not in message, description


@pytest.mark.parametrize(
    ("description", "sources"),
    [
        (
            "both fields inherited from the collectors",
            {"release": _sample_release(collectors=_managed_collector(_sample_slack_data()))},
        ),
        (
            "both fields inherited from the Release",
            {"release": _sample_release(_sample_slack_data())},
        ),
        (
            "both fields inherited from the ReleasePlan",
            {"release_plan": _sample_release_plan(_sample_slack_data())},
        ),
        (
            "secret from the collectors, key name from the ReleasePlan",
            {
                "release": _sample_release(
                    collectors=_managed_collector(
                        _slack_data(**{SECRET_KEY: "slack-secret-name"})
                    )
                ),
                "release_plan": _sample_release_plan(
                    _slack_data(**{KEYNAME_KEY: "webhook-key-name"})
                ),
            },
        ),
        (
            "secret from the Release, key name from the admission",
            {
                "release": _sample_release(_slack_data(**{SECRET_KEY: "slack-secret-name"})),
                "rpa": _sample_rpa(_slack_data(**{KEYNAME_KEY: "webhook-key-name"})),
            },
        ),
        (
            "secret from the ReleasePlan, key name from the admission",
            {
                "release_plan": _sample_release_plan(
                    _slack_data(**{SECRET_KEY: "slack-secret-name"})
                ),
                "rpa": _sample_rpa(_slack_data(**{KEYNAME_KEY: "webhook-key-name"})),
            },
        ),
        (
            "key name from the Release, secret from the admission",
            {
                "release": _sample_release(_slack_data(**{KEYNAME_KEY: "webhook-key-name"})),
                "rpa": _sample_rpa(_slack_data(**{SECRET_KEY: "slack-secret-name"})),
            },
        ),
    ],
)
def test_collect_params_resolves_inherited_slack_configuration(
    tmp_path: Path,
    description: str,
    sources: dict[str, dict],
) -> None:
    """Inherit Slack settings that are not repeated on the ReleasePlanAdmission."""
    rc, (message, secret, keyname) = _run_collect_params(tmp_path, **sources)

    assert rc == 0, description
    assert secret == "slack-secret-name", description
    assert keyname == "webhook-key-name", description
    assert json.loads(message)["blocks"], description


def test_collect_params_admission_overrides_inherited_values(tmp_path: Path) -> None:
    """Let the ReleasePlanAdmission win over lower precedence sources."""
    rc, (_, secret, keyname) = _run_collect_params(
        tmp_path,
        release=_sample_release(
            _slack_data(**{SECRET_KEY: "release-secret", KEYNAME_KEY: "release-key"}),
            collectors=_managed_collector(_slack_data(**{SECRET_KEY: "collector-secret"})),
        ),
        release_plan=_sample_release_plan(_slack_data(**{SECRET_KEY: "release-plan-secret"})),
        rpa=_sample_rpa(_slack_data(**{SECRET_KEY: "slack-secret-name"})),
    )

    assert rc == 0
    assert secret == "slack-secret-name"
    assert keyname == "release-key"


def test_collect_params_unconfigured_release_writes_empty_results(
    tmp_path: Path,
) -> None:
    """Treat a release with no Slack configuration at all as a successful no-op."""
    rc, (message, secret, keyname) = _run_collect_params(tmp_path)

    assert rc == 0
    assert message == ""
    assert secret == ""
    assert keyname == ""


def test_collect_params_missing_keyname_writes_empty_results(tmp_path: Path) -> None:
    """Do not emit partial results when no source provides the key name."""
    rc, (message, secret, keyname) = _run_collect_params(
        tmp_path,
        release=_sample_release(_slack_data(**{SECRET_KEY: "slack-secret-name"})),
    )

    assert rc == 0
    assert message == ""
    assert secret == ""
    assert keyname == ""


@pytest.mark.parametrize(
    ("responses", "error_match"),
    [
        ([RuntimeError("API unavailable")], "API unavailable"),
        ([[]], "Release API response must be an object"),
        ([{"spec": {"data": []}}], "Release API response has malformed spec.data"),
        ([_sample_release(), []], "ReleasePlan API response must be an object"),
        (
            [_sample_release(), _sample_release_plan(), {"spec": {"data": []}}],
            "ReleasePlanAdmission API response has malformed spec.data",
        ),
        (
            [{"spec": {}, "metadata": []}, _sample_release_plan(), _sample_rpa()],
            "object metadata",
        ),
        (
            [_sample_release(), _sample_release_plan(), _sample_rpa(), []],
            "Snapshot API response must be an object",
        ),
        (
            [
                _sample_release(),
                _sample_release_plan(),
                _sample_rpa(),
                RuntimeError("Snapshot not found"),
            ],
            "Snapshot not found",
        ),
    ],
)
def test_collect_params_propagates_api_failures_and_rejects_malformed_responses(
    tmp_path: Path,
    responses: list[object],
    error_match: str,
) -> None:
    """Fail clearly when API lookups fail or return malformed resources."""
    result_message, result_secret, result_keyname = _result_paths(tmp_path)
    with patch(RESOURCE_GETTER, side_effect=responses):
        with pytest.raises((RuntimeError, ValueError), match=error_match):
            collect_params(
                release_ref="release-namespace/release-name",
                release_plan_ref="rp-namespace/rp-name",
                release_plan_admission_ref="rpa-namespace/rpa-name",
                snapshot_ref="",
                hac_url="https://hac.example",
                result_message=result_message,
                result_secret=result_secret,
                result_keyname=result_keyname,
            )


def test_main_uses_references_and_result_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Run without collect-data paths and populate Tekton results."""
    result_message, result_secret, result_keyname = _result_paths(tmp_path)
    monkeypatch.setenv("RELEASE", "release-namespace/release-name")
    monkeypatch.setenv("RELEASE_PLAN", "rp-namespace/rp-name")
    monkeypatch.setenv("RELEASE_PLAN_ADMISSION", "rpa-namespace/rpa-name")
    monkeypatch.setenv("SNAPSHOT", "snapshot-namespace/snapshot-name")
    monkeypatch.setenv("HAC_URL", "https://hac.example")
    monkeypatch.setenv("RESULT_MESSAGE", str(result_message))
    monkeypatch.setenv("RESULT_SLACK_NOTIFICATION_SECRET", str(result_secret))
    monkeypatch.setenv("RESULT_SLACK_NOTIFICATION_SECRET_KEYNAME", str(result_keyname))

    responses = [
        _sample_release(),
        _sample_release_plan(_sample_slack_data()),
        _sample_rpa({}),
        _sample_snapshot(),
    ]
    with patch(RESOURCE_GETTER, side_effect=responses) as get_resource:
        assert main() == 0

    assert get_resource.call_args_list[-1] == call(
        "snapshot", "snapshot-namespace", "snapshot-name"
    )
    assert "snapshot-app" in result_message.read_text()
    assert result_secret.read_text() == "slack-secret-name"
    assert result_keyname.read_text() == "webhook-key-name"


def test_main_requires_release_plan_with_the_references_contract(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fail instead of dropping Slack settings inherited from the ReleasePlan."""
    result_message, result_secret, result_keyname = _result_paths(tmp_path)
    monkeypatch.setenv("RELEASE", "release-namespace/release-name")
    monkeypatch.setenv("RELEASE_PLAN_ADMISSION", "rpa-namespace/rpa-name")
    monkeypatch.delenv("RELEASE_PLAN", raising=False)
    monkeypatch.delenv("SNAPSHOT", raising=False)
    monkeypatch.setenv("HAC_URL", "https://hac.example")
    monkeypatch.setenv("RESULT_MESSAGE", str(result_message))
    monkeypatch.setenv("RESULT_SLACK_NOTIFICATION_SECRET", str(result_secret))
    monkeypatch.setenv("RESULT_SLACK_NOTIFICATION_SECRET_KEYNAME", str(result_keyname))

    with pytest.raises(SystemExit):
        main()


# -- deprecated collect-data file contract --


def test_collect_params_from_files_uses_snapshot_component_group(tmp_path: Path) -> None:
    """Build the message from the collect-data files without API lookups."""
    result_message, result_secret, result_keyname = _result_paths(tmp_path)
    data_file, snapshot_file, release_file = _legacy_files(tmp_path)

    rc = collect_params_from_files(
        data_file=data_file,
        snapshot_file=snapshot_file,
        release_file=release_file,
        hac_url="https://hac.example",
        result_message=result_message,
        result_secret=result_secret,
        result_keyname=result_keyname,
    )

    assert rc == 0
    assert result_secret.read_text() == "slack-secret-name"
    assert result_keyname.read_text() == "webhook-key-name"
    assert "my-workspace/snapshot-app/my-release" in result_message.read_text()


def test_collect_params_from_files_missing_slack_configuration(tmp_path: Path) -> None:
    """Treat absent Slack configuration in the data file as a successful no-op."""
    result_message, result_secret, result_keyname = _result_paths(tmp_path)
    data_file, snapshot_file, release_file = _legacy_files(tmp_path, {})

    rc = collect_params_from_files(
        data_file=data_file,
        snapshot_file=snapshot_file,
        release_file=release_file,
        hac_url="https://hac.example",
        result_message=result_message,
        result_secret=result_secret,
        result_keyname=result_keyname,
    )

    assert rc == 0
    assert result_message.read_text() == ""
    assert result_secret.read_text() == ""
    assert result_keyname.read_text() == ""


def test_main_falls_back_to_collect_data_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Use the deprecated file inputs when the resource references are absent."""
    result_message, result_secret, result_keyname = _result_paths(tmp_path)
    _legacy_files(tmp_path)
    monkeypatch.delenv("RELEASE", raising=False)
    monkeypatch.delenv("RELEASE_PLAN", raising=False)
    monkeypatch.delenv("RELEASE_PLAN_ADMISSION", raising=False)
    monkeypatch.delenv("SNAPSHOT", raising=False)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("DATA_PATH", "data.json")
    monkeypatch.setenv("SNAPSHOT_PATH", "snapshot.json")
    monkeypatch.setenv("RELEASE_PATH", "release.json")
    monkeypatch.setenv("HAC_URL", "https://hac.example")
    monkeypatch.setenv("RESULT_MESSAGE", str(result_message))
    monkeypatch.setenv("RESULT_SLACK_NOTIFICATION_SECRET", str(result_secret))
    monkeypatch.setenv("RESULT_SLACK_NOTIFICATION_SECRET_KEYNAME", str(result_keyname))

    with patch(RESOURCE_GETTER) as get_resource:
        assert main() == 0

    get_resource.assert_not_called()
    assert result_secret.read_text() == "slack-secret-name"
    assert "snapshot-app" in result_message.read_text()


def test_main_requires_inputs_for_either_contract(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fail when neither the resource references nor the file inputs are set."""
    result_message, result_secret, result_keyname = _result_paths(tmp_path)
    monkeypatch.delenv("RELEASE", raising=False)
    monkeypatch.delenv("RELEASE_PLAN", raising=False)
    monkeypatch.delenv("RELEASE_PLAN_ADMISSION", raising=False)
    monkeypatch.delenv("DATA_PATH", raising=False)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("HAC_URL", "https://hac.example")
    monkeypatch.setenv("RESULT_MESSAGE", str(result_message))
    monkeypatch.setenv("RESULT_SLACK_NOTIFICATION_SECRET", str(result_secret))
    monkeypatch.setenv("RESULT_SLACK_NOTIFICATION_SECRET_KEYNAME", str(result_keyname))

    with pytest.raises(SystemExit):
        main()
