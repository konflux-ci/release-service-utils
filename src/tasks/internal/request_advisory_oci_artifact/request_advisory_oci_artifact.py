#!/usr/bin/env python3
"""Request an advisory OCI artifact through an InternalRequest."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from release_service_utils.helpers import advisory_data
from release_service_utils.helpers import internal_request
from release_service_utils.helpers import tekton
from release_service_utils.helpers.logger import logger

PROG = "request_advisory_oci_artifact.py"
_PIPELINE = "create-advisory-oci-artifact"
_SUPPORTED_ADVISORY_ENVIRONMENTS = frozenset({"stage", "staging", "e2e", "production"})


@dataclass(frozen=True)
class TaskParams:
    """Hold Tekton parameters and the advisory OCI artifact result path."""

    advisory_url: str
    advisory_environment: str
    request_timeout: str
    pipeline_run_uid: str
    task_git_url: str
    task_git_revision: str
    advisory_oci_artifact_result: Path


def _advisory_secret_name(environment: str) -> str:
    """Return the advisory secret for a supported environment."""
    if environment not in _SUPPORTED_ADVISORY_ENVIRONMENTS:
        supported = ", ".join(sorted(_SUPPORTED_ADVISORY_ENVIRONMENTS))
        msg = f"Unsupported advisory environment '{environment}'. Expected one of: {supported}"
        raise ValueError(msg)
    return advisory_data.advisory_secret_name(environment)


def run_request_advisory_oci_artifact(params: TaskParams) -> None:
    """Create the InternalRequest, validate it, and write its OCI artifact result."""
    internal_request_name = internal_request.create(
        _PIPELINE,
        params={
            "advisory_url": params.advisory_url,
            "advisory_secret_name": _advisory_secret_name(params.advisory_environment),
            "taskGitUrl": params.task_git_url,
            "taskGitRevision": params.task_git_revision,
        },
        labels={internal_request.PIPELINERUN_UID_LABEL: params.pipeline_run_uid},
        sync=True,
        timeout=int(params.request_timeout),
    )
    logger.info("done (%s)", internal_request_name)

    results = internal_request.fetch_results(internal_request_name)
    internal_request.log_internal_run_names(results)

    if results.get("result") != "Success":
        logger.error("The InternalRequest to find the ADVISORY_OCI_ARTIFACT was unsuccessful")
        logger.error("%s", tekton.jq_raw_value(results.get("result")))
        msg = "The InternalRequest to find the ADVISORY_OCI_ARTIFACT was unsuccessful"
        raise RuntimeError(msg)

    advisory_oci_artifact = results.get("advisory_oci_artifact")
    if not isinstance(advisory_oci_artifact, str) or not advisory_oci_artifact.strip():
        msg = "The InternalRequest did not return a non-empty ADVISORY_OCI_ARTIFACT"
        raise RuntimeError(msg)
    logger.info("Got ADVISORY_OCI_ARTIFACT: %s", advisory_oci_artifact)
    params.advisory_oci_artifact_result.write_text(advisory_oci_artifact, encoding="utf-8")


def _params_from_env() -> TaskParams:
    """Build task parameters from Tekton ``PARAM_*`` and ``RESULT_*`` variables."""
    (advisory_oci_artifact_result,) = tekton.result_paths_from_env(
        "RESULT_ADVISORY_OCI_ARTIFACT",
    )
    request_timeout = tekton.require_env("PARAM_REQUEST_TIMEOUT")
    if int(request_timeout) <= 0:
        msg = "PARAM_REQUEST_TIMEOUT must be a positive integer"
        raise ValueError(msg)
    advisory_environment = os.environ.get("PARAM_ADVISORY_ENVIRONMENT", "staging").strip()
    return TaskParams(
        advisory_url=tekton.require_env("PARAM_ADVISORY_URL"),
        advisory_environment=advisory_environment or "staging",
        request_timeout=request_timeout,
        pipeline_run_uid=tekton.require_env("PARAM_PIPELINE_RUN_UID"),
        task_git_url=tekton.require_env("PARAM_TASK_GIT_URL"),
        task_git_revision=tekton.require_env("PARAM_TASK_GIT_REVISION"),
        advisory_oci_artifact_result=advisory_oci_artifact_result,
    )


def main() -> int:
    """Read Tekton inputs and always publish the success or failure result."""
    (result_path,) = tekton.result_paths_from_env("RESULT_RESULT")
    try:
        params = _params_from_env()
        params.advisory_oci_artifact_result.write_text("", encoding="utf-8")
        run_request_advisory_oci_artifact(params)
    except (Exception, SystemExit) as exc:
        if isinstance(exc, SystemExit) and exc.code in (0, None):
            raise
        tekton.write_failure_result(
            result_path,
            PROG,
            exc,
            workflow_action="requesting the advisory OCI artifact",
        )
        return 0

    result_path.write_text("Success", encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
