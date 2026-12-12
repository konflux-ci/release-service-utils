"""Create the CSPv2 InternalRequest and expose its results to Tekton."""

from __future__ import annotations

from release_service_utils.helpers import internal_request, tekton
from release_service_utils.helpers.logger import logger

PIPELINE_NAME = "push-to-cspv2"
TASK_GROUP_LABEL = internal_request.TASK_GROUP_LABEL
PIPELINERUN_UID_LABEL = internal_request.PIPELINERUN_UID_LABEL


def _result_text(results: dict, key: str) -> str:
    """Match jq -r output for a missing or present InternalRequest result."""
    value = results.get(key)
    return "null" if value is None else str(value)


def main() -> int:
    """Run the InternalRequest synchronously and write its task results."""
    push_result_path, expected_path, actual_path = tekton.result_paths_from_env(
        "RESULT_PUSH_RESULT",
        "RESULT_EXPECTED_CHECKSUM",
        "RESULT_ACTUAL_CHECKSUM",
    )

    pipeline_run_uid = tekton.require_env("PARAM_PIPELINERUN_UID")
    task_run_uid = tekton.require_env("PARAM_TASKRUN_UID")
    task_git_url = tekton.require_env("PARAM_TASK_GIT_URL")
    task_git_revision = tekton.require_env("PARAM_TASK_GIT_REVISION")
    request_timeout = int(tekton.require_env("PARAM_REQUEST_TIMEOUT"))

    internal_request_name = internal_request.create(
        PIPELINE_NAME,
        params={
            "taskGitUrl": task_git_url,
            "taskGitRevision": task_git_revision,
        },
        labels={
            TASK_GROUP_LABEL: task_run_uid,
            PIPELINERUN_UID_LABEL: pipeline_run_uid,
        },
        sync=True,
        timeout=request_timeout,
        pipeline_timeout="0h30m0s",
        task_timeout="0h20m0s",
        finally_timeout="0h10m0s",
    )
    logger.info("done (%s)", internal_request_name)

    results = internal_request.fetch_results(internal_request_name)
    push_result = _result_text(results, "result")
    expected_checksum = _result_text(results, "expectedChecksum")
    actual_checksum = _result_text(results, "actualChecksum")
    logger.info("Push result: %s", push_result)
    logger.info("Expected checksum: %s", expected_checksum)
    logger.info("Actual checksum:   %s", actual_checksum)

    push_result_path.write_text(push_result, encoding="utf-8")
    expected_path.write_text(expected_checksum, encoding="utf-8")
    actual_path.write_text(actual_checksum, encoding="utf-8")
    return 0
