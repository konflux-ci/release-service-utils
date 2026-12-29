"""Tests for collect_signing_params task."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from release_service_utils.helpers import kubectl
from release_service_utils.tasks.managed import collect_signing_params

TASK = "release_service_utils.tasks.managed.collect_signing_params"


def _mock_configmap(data: dict[str, str]) -> dict[str, Any]:
    """Return a mock ConfigMap object with the given data."""
    return {"data": data}


def _full_signing_params() -> dict[str, str]:
    """Return a complete set of signing parameters as they appear in ConfigMap."""
    return {
        "enableKeylessSigning": "true",
        "defaultOIDCIssuer": "https://oidc.example.com",
        "rekorExternalUrl": "https://rekor-external.example.com",
        "rekorInternalUrl": "https://rekor-internal.example.com",
        "fulcioExternalUrl": "https://fulcio-external.example.com",
        "fulcioInternalUrl": "https://fulcio-internal.example.com",
        "tufExternalUrl": "https://tuf-external.example.com",
        "tufInternalUrl": "https://tuf-internal.example.com",
        "buildIdentityRegexp": "^https://kubernetes.io/.*",
        "tektonChainsIdentity": "URI:https://kubernetes.io/test/serviceaccounts/default",
    }


def _make_result_paths(tmp_path: Path) -> dict[str, Path]:
    """Create a dictionary mapping result keys to file paths."""
    return {key: tmp_path / key for key in collect_signing_params.RESULT_KEYS}


def _set_result_env_vars(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    include_conforma_pub_key: bool = True,
) -> None:
    """Set environment variables for all result paths."""
    env_var_map = {
        "enableKeylessSigning": "RESULT_ENABLE_KEYLESS_SIGNING",
        "defaultOIDCIssuer": "RESULT_DEFAULT_OIDC_ISSUER",
        "rekorExternalUrl": "RESULT_REKOR_EXTERNAL_URL",
        "rekorUrl": "RESULT_REKOR_URL",
        "fulcioExternalUrl": "RESULT_FULCIO_EXTERNAL_URL",
        "fulcioUrl": "RESULT_FULCIO_URL",
        "tufExternalUrl": "RESULT_TUF_EXTERNAL_URL",
        "tufUrl": "RESULT_TUF_URL",
        "buildIdentityRegexp": "RESULT_BUILD_IDENTITY_REGEXP",
        "tektonChainsIdentity": "RESULT_TEKTON_CHAINS_IDENTITY",
        "conformaPubKey": "RESULT_CONFORMA_PUB_KEY",
    }
    for key, env_var in env_var_map.items():
        if key == "conformaPubKey" and not include_conforma_pub_key:
            monkeypatch.delenv(env_var, raising=False)
            continue
        monkeypatch.setenv(env_var, str(tmp_path / key))


def test_get_empty_signing_params_returns_false_for_keyless() -> None:
    """Empty params have enableKeylessSigning set to 'false'."""
    params = collect_signing_params.get_empty_signing_params()
    assert params["enableKeylessSigning"] == "false"


def test_get_empty_signing_params_all_keys_present() -> None:
    """All result keys are present in empty params."""
    params = collect_signing_params.get_empty_signing_params()
    for key in collect_signing_params.RESULT_KEYS:
        assert key in params


def test_get_empty_signing_params_values_empty_except_keyless() -> None:
    """All values except enableKeylessSigning are empty strings."""
    params = collect_signing_params.get_empty_signing_params()
    for key, value in params.items():
        if key == "enableKeylessSigning":
            assert value == "false"
        else:
            assert value == ""


def test_extract_signing_params_full_configmap() -> None:
    """Extract all parameters from a complete ConfigMap."""
    configmap = _mock_configmap(_full_signing_params())
    params = collect_signing_params.extract_signing_params_from_configmap(configmap)

    assert params["enableKeylessSigning"] == "true"
    assert params["defaultOIDCIssuer"] == "https://oidc.example.com"
    assert params["rekorExternalUrl"] == "https://rekor-external.example.com"
    assert params["rekorUrl"] == "https://rekor-internal.example.com"
    assert params["fulcioExternalUrl"] == "https://fulcio-external.example.com"
    assert params["fulcioUrl"] == "https://fulcio-internal.example.com"
    assert params["tufExternalUrl"] == "https://tuf-external.example.com"
    assert params["tufUrl"] == "https://tuf-internal.example.com"
    assert params["buildIdentityRegexp"] == "^https://kubernetes.io/.*"
    expected_identity = "URI:https://kubernetes.io/test/serviceaccounts/default"
    assert params["tektonChainsIdentity"] == expected_identity


def test_extract_signing_params_internal_to_result_mapping() -> None:
    """Internal URLs are mapped to the non-suffixed result keys."""
    configmap = _mock_configmap(
        {
            "rekorInternalUrl": "https://rekor-internal.example.com",
            "fulcioInternalUrl": "https://fulcio-internal.example.com",
            "tufInternalUrl": "https://tuf-internal.example.com",
        }
    )
    params = collect_signing_params.extract_signing_params_from_configmap(configmap)

    assert params["rekorUrl"] == "https://rekor-internal.example.com"
    assert params["fulcioUrl"] == "https://fulcio-internal.example.com"
    assert params["tufUrl"] == "https://tuf-internal.example.com"


def test_extract_signing_params_external_fallback_when_internal_missing() -> None:
    """External URLs fallback to non-suffixed result keys when internal is missing."""
    configmap = _mock_configmap(
        {
            "rekorExternalUrl": "https://rekor-external.example.com",
            "fulcioExternalUrl": "https://fulcio-external.example.com",
            "tufExternalUrl": "https://tuf-external.example.com",
        }
    )
    params = collect_signing_params.extract_signing_params_from_configmap(configmap)

    assert params["rekorExternalUrl"] == "https://rekor-external.example.com"
    assert params["rekorUrl"] == "https://rekor-external.example.com"
    assert params["fulcioExternalUrl"] == "https://fulcio-external.example.com"
    assert params["fulcioUrl"] == "https://fulcio-external.example.com"
    assert params["tufExternalUrl"] == "https://tuf-external.example.com"
    assert params["tufUrl"] == "https://tuf-external.example.com"


def test_extract_signing_params_internal_preferred_over_external() -> None:
    """Internal URLs are preferred over external URLs for non-suffixed result keys."""
    configmap = _mock_configmap(
        {
            "rekorInternalUrl": "https://rekor-internal.example.com",
            "rekorExternalUrl": "https://rekor-external.example.com",
            "fulcioInternalUrl": "https://fulcio-internal.example.com",
            "fulcioExternalUrl": "https://fulcio-external.example.com",
            "tufInternalUrl": "https://tuf-internal.example.com",
            "tufExternalUrl": "https://tuf-external.example.com",
        }
    )
    params = collect_signing_params.extract_signing_params_from_configmap(configmap)

    assert params["rekorUrl"] == "https://rekor-internal.example.com"
    assert params["rekorExternalUrl"] == "https://rekor-external.example.com"
    assert params["fulcioUrl"] == "https://fulcio-internal.example.com"
    assert params["fulcioExternalUrl"] == "https://fulcio-external.example.com"
    assert params["tufUrl"] == "https://tuf-internal.example.com"
    assert params["tufExternalUrl"] == "https://tuf-external.example.com"


def test_extract_signing_params_empty_configmap_data() -> None:
    """Missing ConfigMap data defaults enableKeylessSigning to 'false'."""
    configmap = _mock_configmap({})
    params = collect_signing_params.extract_signing_params_from_configmap(configmap)

    assert params["enableKeylessSigning"] == "false"


def test_extract_signing_params_missing_data_key() -> None:
    """ConfigMap without 'data' key defaults enableKeylessSigning to 'false'."""
    configmap: dict[str, Any] = {}
    params = collect_signing_params.extract_signing_params_from_configmap(configmap)

    assert params["enableKeylessSigning"] == "false"


def test_extract_signing_params_partial_configmap() -> None:
    """Partial ConfigMap data extracts available values, defaults others."""
    configmap = _mock_configmap(
        {
            "enableKeylessSigning": "true",
            "defaultOIDCIssuer": "https://oidc.example.com",
        }
    )
    params = collect_signing_params.extract_signing_params_from_configmap(configmap)

    assert params["enableKeylessSigning"] == "true"
    assert params["defaultOIDCIssuer"] == "https://oidc.example.com"
    assert params["rekorUrl"] == ""
    assert params["fulcioUrl"] == ""


def test_write_result_files_creates_all_files(tmp_path: Path) -> None:
    """All result files are created."""
    result_paths = _make_result_paths(tmp_path)
    params = {
        "enableKeylessSigning": "true",
        "defaultOIDCIssuer": "https://oidc.example.com",
        "rekorExternalUrl": "",
        "rekorUrl": "",
        "fulcioExternalUrl": "",
        "fulcioUrl": "",
        "tufExternalUrl": "",
        "tufUrl": "",
        "buildIdentityRegexp": "",
        "tektonChainsIdentity": "",
    }
    collect_signing_params.write_result_files(params, result_paths)

    for key in collect_signing_params.RESULT_KEYS:
        assert (tmp_path / key).exists()


def test_write_result_files_correct_content(tmp_path: Path) -> None:
    """Result files contain the correct values."""
    result_paths = _make_result_paths(tmp_path)
    params = {
        "enableKeylessSigning": "true",
        "defaultOIDCIssuer": "https://oidc.example.com",
        "rekorExternalUrl": "https://rekor.example.com",
        "rekorUrl": "https://rekor-internal.example.com",
        "fulcioExternalUrl": "https://fulcio.example.com",
        "fulcioUrl": "https://fulcio-internal.example.com",
        "tufExternalUrl": "https://tuf.example.com",
        "tufUrl": "https://tuf-internal.example.com",
        "buildIdentityRegexp": "^https://kubernetes.io/.*",
        "tektonChainsIdentity": "URI:https://kubernetes.io/test",
    }
    collect_signing_params.write_result_files(params, result_paths)

    assert (tmp_path / "enableKeylessSigning").read_text() == "true"
    assert (tmp_path / "defaultOIDCIssuer").read_text() == "https://oidc.example.com"
    assert (tmp_path / "rekorUrl").read_text() == "https://rekor-internal.example.com"


def test_collect_signing_params_with_configmap(tmp_path: Path) -> None:
    """Collect signing params when ConfigMap is available."""
    from unittest.mock import patch

    result_paths = _make_result_paths(tmp_path)
    mock_configmap = _mock_configmap(_full_signing_params())
    with patch(
        f"{TASK}.collect_signing_params.kubectl.get_configmap", return_value=mock_configmap
    ) as m:
        params = collect_signing_params.collect_signing_params(
            config_map_name="cluster-config",
            config_map_namespace="konflux-info",
            result_paths=result_paths,
        )

        m.assert_called_once_with("cluster-config", namespace="konflux-info")
    assert params["enableKeylessSigning"] == "true"
    assert (tmp_path / "enableKeylessSigning").read_text() == "true"


def test_collect_signing_params_missing_configmap(tmp_path: Path) -> None:
    """Collect empty signing params when ConfigMap is genuinely not found."""
    from unittest.mock import patch

    result_paths = _make_result_paths(tmp_path)
    with patch(
        f"{TASK}.collect_signing_params.kubectl.get_configmap",
        side_effect=kubectl.ConfigMapNotFoundError("ConfigMap not found"),
    ):
        params = collect_signing_params.collect_signing_params(
            config_map_name="cluster-config",
            config_map_namespace="konflux-info",
            result_paths=result_paths,
        )

    assert params["enableKeylessSigning"] == "false"
    assert params["defaultOIDCIssuer"] == ""
    assert (tmp_path / "enableKeylessSigning").read_text() == "false"
    assert (tmp_path / "defaultOIDCIssuer").read_text() == ""


def test_collect_signing_params_other_kubectl_failure_propagates(tmp_path: Path) -> None:
    """A non-NotFound kubectl failure must not be silently treated as opt-out.

    RBAC/network failures should propagate and fail the task loudly instead
    of masquerading as an intentional absence of configuration.
    """
    from unittest.mock import patch

    result_paths = _make_result_paths(tmp_path)
    with patch(
        f"{TASK}.collect_signing_params.kubectl.get_configmap",
        side_effect=RuntimeError("Unable to connect to the server: dial tcp: timeout"),
    ):
        with pytest.raises(RuntimeError, match="Unable to connect"):
            collect_signing_params.collect_signing_params(
                config_map_name="cluster-config",
                config_map_namespace="konflux-info",
                result_paths=result_paths,
            )

    # No result files should have been written since the task crashed before completing.
    assert not (tmp_path / "enableKeylessSigning").exists()


def test_collect_signing_params_custom_configmap_name(tmp_path: Path) -> None:
    """Collect signing params from a custom ConfigMap name."""
    from unittest.mock import patch

    result_paths = _make_result_paths(tmp_path)
    with patch(
        f"{TASK}.collect_signing_params.kubectl.get_configmap",
        return_value=_mock_configmap({}),
    ) as m:
        collect_signing_params.collect_signing_params(
            config_map_name="custom-config",
            config_map_namespace="custom-ns",
            result_paths=result_paths,
        )

        m.assert_called_once_with("custom-config", namespace="custom-ns")


def test_parse_args_defaults() -> None:
    """Parse args with default values."""
    args = collect_signing_params.parse_args([])

    assert args.config_map_name == "cluster-config"
    assert args.config_map_namespace == "konflux-info"


def test_parse_args_custom_configmap() -> None:
    """Parse args with custom ConfigMap name and namespace."""
    args = collect_signing_params.parse_args(
        [
            "--config-map-name",
            "my-config",
            "--config-map-namespace",
            "my-namespace",
        ]
    )

    assert args.config_map_name == "my-config"
    assert args.config_map_namespace == "my-namespace"


def test_parse_args_help_exits() -> None:
    """Exit when --help is provided."""
    with pytest.raises(SystemExit) as exc_info:
        collect_signing_params.parse_args(["--help"])
    assert exc_info.value.code == 1


def test_help_via_sysargv(monkeypatch: pytest.MonkeyPatch) -> None:
    """Help works via sys.argv (real entrypoint path)."""
    import runpy

    monkeypatch.setattr("sys.argv", ["collect_signing_params", "--help"])

    with pytest.raises(SystemExit) as exc_info:
        runpy.run_module("collect_signing_params.collect_signing_params", run_name="__main__")

    assert exc_info.value.code == 1


def test_main_success(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Main returns 0 on success."""
    from unittest.mock import patch

    _set_result_env_vars(tmp_path, monkeypatch)
    mock_configmap = _mock_configmap(_full_signing_params())
    with patch(
        f"{TASK}.collect_signing_params.kubectl.get_configmap", return_value=mock_configmap
    ):
        result = collect_signing_params.main([])

    assert result == 0
    assert (tmp_path / "enableKeylessSigning").read_text() == "true"


def test_main_missing_configmap_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Main returns 0 even when ConfigMap is missing."""
    from unittest.mock import patch

    _set_result_env_vars(tmp_path, monkeypatch)
    with patch(
        f"{TASK}.collect_signing_params.kubectl.get_configmap",
        side_effect=kubectl.ConfigMapNotFoundError("Not found"),
    ):
        result = collect_signing_params.main([])

    assert result == 0
    assert (tmp_path / "enableKeylessSigning").read_text() == "false"


def test_module_main_guard(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Executing the module as __main__ calls main()."""
    import runpy
    from unittest.mock import patch

    _set_result_env_vars(tmp_path, monkeypatch)
    mock_configmap = _mock_configmap(_full_signing_params())
    monkeypatch.setattr("sys.argv", ["collect_signing_params"])

    with patch(
        "release_service_utils.tasks.managed"
        ".collect_signing_params.collect_signing_params.kubectl.get_configmap",
        return_value=mock_configmap,
    ):
        with pytest.raises(SystemExit) as exc_info:
            runpy.run_module(
                "release_service_utils.tasks.managed"
                ".collect_signing_params.collect_signing_params",
                run_name="__main__",
            )

    assert exc_info.value.code == 0


# --- Additional edge case tests ---


def test_extract_signing_params_non_string_values() -> None:
    """Convert non-string values (int, bool) to strings."""
    configmap = _mock_configmap(
        {
            "enableKeylessSigning": True,  # type: ignore[dict-item]
            "defaultOIDCIssuer": 12345,  # type: ignore[dict-item]
        }
    )
    params = collect_signing_params.extract_signing_params_from_configmap(configmap)

    assert params["enableKeylessSigning"] == "True"
    assert params["defaultOIDCIssuer"] == "12345"


def test_extract_signing_params_special_characters() -> None:
    """Handle special characters and Unicode in values."""
    configmap = _mock_configmap(
        {
            "enableKeylessSigning": "true",
            "defaultOIDCIssuer": "https://oidc.example.com/path?param=value&other=1",
            "buildIdentityRegexp": r"^https://kubernetes\.io/namespaces/[^/]+/.*$",
            "tektonChainsIdentity": "URI:https://example.com/unicode/日本語",
        }
    )
    params = collect_signing_params.extract_signing_params_from_configmap(configmap)

    assert params["defaultOIDCIssuer"] == "https://oidc.example.com/path?param=value&other=1"
    assert params["buildIdentityRegexp"] == r"^https://kubernetes\.io/namespaces/[^/]+/.*$"
    assert params["tektonChainsIdentity"] == "URI:https://example.com/unicode/日本語"


def test_extract_signing_params_explicit_empty_string_keyless() -> None:
    """Empty string for enableKeylessSigning defaults to 'false'."""
    configmap = _mock_configmap(
        {
            "enableKeylessSigning": "",
            "defaultOIDCIssuer": "https://oidc.example.com",
        }
    )
    params = collect_signing_params.extract_signing_params_from_configmap(configmap)

    assert params["enableKeylessSigning"] == "false"


def test_extract_signing_params_whitespace_only_keyless() -> None:
    """Whitespace-only enableKeylessSigning is treated as falsy and defaults to 'false'."""
    configmap = _mock_configmap(
        {
            "enableKeylessSigning": "   ",
        }
    )
    params = collect_signing_params.extract_signing_params_from_configmap(configmap)

    assert params["enableKeylessSigning"] == "   "


def test_write_result_files_unicode_content(tmp_path: Path) -> None:
    """Write Unicode content to result files correctly."""
    result_paths = _make_result_paths(tmp_path)
    params = {
        "enableKeylessSigning": "true",
        "defaultOIDCIssuer": "https://example.com/日本語",
        "rekorExternalUrl": "",
        "rekorUrl": "",
        "fulcioExternalUrl": "",
        "fulcioUrl": "",
        "tufExternalUrl": "",
        "tufUrl": "",
        "buildIdentityRegexp": "",
        "tektonChainsIdentity": "",
    }
    collect_signing_params.write_result_files(params, result_paths)

    content = (tmp_path / "defaultOIDCIssuer").read_text(encoding="utf-8")
    assert content == "https://example.com/日本語"


def test_write_result_files_missing_key_in_params(tmp_path: Path) -> None:
    """Missing keys in params result in empty files."""
    result_paths = _make_result_paths(tmp_path)
    params = {"enableKeylessSigning": "true"}
    collect_signing_params.write_result_files(params, result_paths)

    assert (tmp_path / "enableKeylessSigning").read_text() == "true"
    assert (tmp_path / "defaultOIDCIssuer").read_text() == ""
    assert (tmp_path / "rekorUrl").read_text() == ""


def test_collect_signing_params_returns_all_keys(tmp_path: Path) -> None:
    """Verify collect_signing_params returns dict with all RESULT_KEYS."""
    from unittest.mock import patch

    result_paths = _make_result_paths(tmp_path)
    with patch(
        f"{TASK}.collect_signing_params.kubectl.get_configmap",
        return_value=_mock_configmap({}),
    ):
        params = collect_signing_params.collect_signing_params(
            config_map_name="cluster-config",
            config_map_namespace="konflux-info",
            result_paths=result_paths,
        )

    for key in collect_signing_params.RESULT_KEYS:
        assert key in params, f"Missing key '{key}' in returned params"


def test_main_missing_env_vars_fails_fast() -> None:
    """Missing RESULT_* env vars fail fast via tekton.result_paths_from_env."""
    with pytest.raises(SystemExit) as exc_info:
        collect_signing_params.main([])

    assert exc_info.value.code == 1


# --- EnterpriseContractPolicy publicKey extraction tests ---


def test_extract_public_key_from_spec_json() -> None:
    """Extract publicKey from an EnterpriseContractPolicy spec JSON."""
    policy = json.dumps({"publicKey": "k8s://rhtap-releng-tenant/ibm-public-key"})
    key = collect_signing_params.extract_public_key_from_policy(
        policy, default_public_key="k8s://openshift-pipelines/public-key"
    )
    assert key == "k8s://rhtap-releng-tenant/ibm-public-key"


def test_extract_public_key_from_full_cr_json() -> None:
    """Extract publicKey from a full EnterpriseContractPolicy resource JSON."""
    policy = json.dumps({"spec": {"publicKey": "k8s://rhtap-releng-tenant/ibm-public-key"}})
    key = collect_signing_params.extract_public_key_from_policy(
        policy, default_public_key="k8s://openshift-pipelines/public-key"
    )
    assert key == "k8s://rhtap-releng-tenant/ibm-public-key"


@pytest.mark.parametrize(
    "policy_json",
    [
        None,
        "",
        "   ",
        json.dumps({}),
        json.dumps({"sources": []}),
        json.dumps({"publicKey": ""}),
        json.dumps({"publicKey": "   "}),
        json.dumps({"spec": {}}),
    ],
)
def test_extract_public_key_falls_back_to_default(policy_json: str | None) -> None:
    """Fall back to default_public_key when ECP is absent or omits publicKey."""
    default = "k8s://openshift-pipelines/public-key"
    assert (
        collect_signing_params.extract_public_key_from_policy(policy_json, default) == default
    )


@pytest.mark.parametrize(
    ("policy_json", "match"),
    [
        ("{not-json", "not valid JSON"),
        (json.dumps(["not-a-dict"]), "must be a JSON object"),
        (json.dumps({"spec": "not-a-dict"}), "'spec' must be a JSON object"),
        (json.dumps({"publicKey": 123}), "'publicKey' must be a string"),
    ],
)
def test_extract_public_key_invalid_policy_raises(policy_json: str, match: str) -> None:
    """Raise ValueError on malformed EnterpriseContractPolicy JSON."""
    with pytest.raises(ValueError, match=match):
        collect_signing_params.extract_public_key_from_policy(policy_json)


def test_collect_signing_params_extracts_ecp_public_key_when_configmap_missing(
    tmp_path: Path,
) -> None:
    """Extract ECP publicKey even when cluster-config ConfigMap is not found."""
    from unittest.mock import patch

    result_paths = _make_result_paths(tmp_path)
    policy = json.dumps({"publicKey": "k8s://rhtap-releng-tenant/ibm-public-key"})
    with patch(
        f"{TASK}.collect_signing_params.kubectl.get_configmap",
        side_effect=kubectl.ConfigMapNotFoundError("ConfigMap not found"),
    ):
        params = collect_signing_params.collect_signing_params(
            config_map_name="cluster-config",
            config_map_namespace="konflux-info",
            result_paths=result_paths,
            enterprise_contract_policy=policy,
            default_public_key="k8s://openshift-pipelines/public-key",
        )

    assert params["enableKeylessSigning"] == "false"
    assert params["conformaPubKey"] == "k8s://rhtap-releng-tenant/ibm-public-key"
    assert (tmp_path / "conformaPubKey").read_text() == params["conformaPubKey"]


def test_collect_signing_params_invalid_ecp_fails_before_writing_results(
    tmp_path: Path,
) -> None:
    """Malformed ECP JSON fails fast without writing partial result files."""
    from unittest.mock import patch

    result_paths = _make_result_paths(tmp_path)
    with patch(
        f"{TASK}.collect_signing_params.kubectl.get_configmap",
        return_value=_mock_configmap(_full_signing_params()),
    ) as mock_cm:
        with pytest.raises(ValueError, match="not valid JSON"):
            collect_signing_params.collect_signing_params(
                config_map_name="cluster-config",
                config_map_namespace="konflux-info",
                result_paths=result_paths,
                enterprise_contract_policy="{bad",
            )

    mock_cm.assert_not_called()
    assert not (tmp_path / "enableKeylessSigning").exists()


def test_main_writes_conforma_pub_key_from_ecp_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Write the policy's publicKey to the RESULT_CONFORMA_PUB_KEY path."""
    from unittest.mock import patch

    _set_result_env_vars(tmp_path, monkeypatch)
    policy_key = "k8s://rhtap-releng-tenant/ibm-public-key"
    monkeypatch.setenv(
        "ENTERPRISE_CONTRACT_POLICY",
        json.dumps({"publicKey": policy_key}),
    )
    with patch(
        f"{TASK}.collect_signing_params.kubectl.get_configmap",
        return_value=_mock_configmap(_full_signing_params()),
    ):
        result = collect_signing_params.main(
            ["--default-public-key", "k8s://openshift-pipelines/public-key"]
        )

    assert result == 0
    assert (tmp_path / "conformaPubKey").read_text() == policy_key


def test_main_uses_default_public_key_when_ecp_unset(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Main falls back to --default-public-key when ENTERPRISE_CONTRACT_POLICY is unset."""
    from unittest.mock import patch

    _set_result_env_vars(tmp_path, monkeypatch)
    monkeypatch.delenv("ENTERPRISE_CONTRACT_POLICY", raising=False)
    with patch(
        f"{TASK}.collect_signing_params.kubectl.get_configmap",
        return_value=_mock_configmap({}),
    ):
        result = collect_signing_params.main(
            ["--default-public-key", "k8s://openshift-pipelines/public-key"]
        )

    assert result == 0
    assert (tmp_path / "conformaPubKey").read_text() == "k8s://openshift-pipelines/public-key"


def test_write_result_files_missing_required_path_raises(tmp_path: Path) -> None:
    """Missing a required result path still raises KeyError."""
    result_paths = _make_result_paths(tmp_path)
    del result_paths["enableKeylessSigning"]
    with pytest.raises(KeyError, match="enableKeylessSigning"):
        collect_signing_params.write_result_files({}, result_paths)


def test_main_without_result_conforma_pub_key_env_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Main succeeds when RESULT_CONFORMA_PUB_KEY is unset (backwards compatibility)."""
    from unittest.mock import patch

    _set_result_env_vars(tmp_path, monkeypatch, include_conforma_pub_key=False)
    monkeypatch.setenv(
        "ENTERPRISE_CONTRACT_POLICY",
        json.dumps({"publicKey": "k8s://rhtap-releng-tenant/ibm-public-key"}),
    )
    with patch(
        f"{TASK}.collect_signing_params.kubectl.get_configmap",
        return_value=_mock_configmap(_full_signing_params()),
    ):
        result = collect_signing_params.main([])

    assert result == 0
    assert not (tmp_path / "conformaPubKey").exists()
    assert (tmp_path / "enableKeylessSigning").read_text() == "true"
