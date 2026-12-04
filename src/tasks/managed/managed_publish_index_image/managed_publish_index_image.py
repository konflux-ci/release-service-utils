#!/usr/bin/env python3
"""Process managed index image publishing requests.

This script processes image publishing requests by extracting component details from
an Internal Request (IR) results JSON file. For each component, it extracts the
source index, target index, and build timestamp. It then initiates parallel, internal
Tekton requests to publish the target images (optionally including a timestamped version).
The script awaits the completion of all spawned requests and reports the status.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import logging
import traceback

from release_service_utils.helpers import retry_safety
from release_service_utils.helpers.internal_request import internal_request as ir_helpers
from release_service_utils.helpers.internal_request import (
    build_payload as _build_payload,
    cleanup_existing_requests as _cleanup_existing_requests,
    create_internal_request as _create_internal_request,
    fetch_results as _fetch_results,
    wait_for_completion as _wait_for_completion,
    InternalRequestWaitError,
)
from release_service_utils.helpers.logger import setup_logger
from release_service_utils.helpers.decorators import async_in_executor

# Create process pool executor for parallel execution
executor = ThreadPoolExecutor()


def _create_ir_wrapper(
    pipeline: str,
    params: list[tuple[str, str]],
    labels: list[tuple[str, str]] | None,
    task_timeout: str,
    pipeline_timeout: str,
    *,
    retry_safety_recorder: retry_safety.RetrySafetyRecorder,
) -> str:
    """Wrap build_payload + create_internal_request for async executor.

    Converts params and labels from list-of-tuples format to dict format.

    Args:
        pipeline: Name of the pipeline to run.
        params: List of tuples representing parameters for the pipeline.
        labels: List of tuples representing labels for the pipeline run.
        task_timeout: Timeout for individual tasks in the pipeline.
        pipeline_timeout: Timeout for the entire pipeline run.
        retry_safety_recorder: Shared recorder for index publishing requests.

    """
    params_dict = dict(params)
    labels_dict = dict(labels) if labels else {}

    payload = _build_payload(
        pipeline=pipeline,
        params=params_dict,
        labels=labels_dict,
        pipeline_git_url=params_dict["taskGitUrl"],
        pipeline_git_revision=params_dict["taskGitRevision"],
        pipeline_timeout=pipeline_timeout,
        task_timeout=task_timeout,
        finally_timeout="0h5m0s",
        service_account=None,
    )

    details = {"target_index": params_dict.get("targetIndex")}
    retry_safety_recorder.mark_unsafe_operation_started(
        "Started submitting an index image publishing request.",
        details=details,
    )
    request_name = _create_internal_request(payload)
    retry_safety_recorder.mark_unsafe_operation_completed(
        "Submitted an index image publishing request.",
        details=details,
    )
    return request_name


def _wait_for_ir_wrapper(name):
    """Wrap wait_for_completion for async executor.

    Args:
        name: Name of the InternalRequest to wait for.

    """
    _wait_for_completion(name=name)


create_internal_request = async_in_executor(executor)(_create_ir_wrapper)
wait_for_internal_request = async_in_executor(executor)(_wait_for_ir_wrapper)

PIPELINERUN_LABEL = "internal-services.appstudio.openshift.io/pipelinerun-uid"


def existing_cleanup_request_count(*, pipeline_run_id: str) -> int:
    """Return how many prior publishing requests cleanup would delete."""
    label_selector = (
        f"{PIPELINERUN_LABEL}={pipeline_run_id},"
        f"{ir_helpers.PIPELINE_NAME_LABEL}=publish-index-image-pipeline"
    )
    items = ir_helpers._fetch_internal_requests(
        name=None,
        label_selector=label_selector,
        k8s_api=ir_helpers._default_k8s_api(),
    )
    return sum(
        1
        for item in items
        if isinstance(item, dict)
        and isinstance(item.get("metadata", {}).get("name"), str)
        and item.get("metadata", {}).get("name")
    )


def cleanup_existing_requests_for_pipeline_run(
    *,
    pipeline_run_id: str,
    retry_safety_recorder: retry_safety.RetrySafetyRecorder,
) -> None:
    """Delete prior publishing InternalRequests and record retry safety when needed."""
    deleted_count = existing_cleanup_request_count(pipeline_run_id=pipeline_run_id)
    if deleted_count == 0:
        _cleanup_existing_requests(
            pipeline="publish-index-image-pipeline",
            labels={PIPELINERUN_LABEL: pipeline_run_id},
        )
        return

    retry_safety_recorder.mark_unsafe_operation_started(
        "Started cleaning up prior index image publishing requests.",
        details={"pipeline_run_id": pipeline_run_id},
    )
    _cleanup_existing_requests(
        pipeline="publish-index-image-pipeline",
        labels={PIPELINERUN_LABEL: pipeline_run_id},
    )
    retry_safety_recorder.mark_unsafe_operation_completed(
        "Cleaned up prior index image publishing requests.",
        count=deleted_count,
        details={
            "pipeline_run_id": pipeline_run_id,
            "deleted_request_count": deleted_count,
        },
    )


def format_seconds(seconds: int) -> str:
    """Format seconds into a string of the form 'XXhXXmXXs'."""
    total_seconds = int(seconds)
    hours, remainder = divmod(total_seconds, 3600)
    minutes, seconds = divmod(remainder, 60)

    return f"{hours:02}h{minutes:02}m{seconds:02}s"


def make_parser() -> argparse.ArgumentParser:
    """Create and return the argument parser for the script."""
    parser = argparse.ArgumentParser(description="Process image publishing requests.")
    parser.add_argument(
        "--data-file",
        type=str,
        required=True,
        help="Path to the merged data JSON file.",
    )
    parser.add_argument(
        "--request-timeout",
        type=int,
        default=360,
        help="Timeout for each individual request in seconds.",
    )
    parser.add_argument(
        "--retries",
        type=int,
        default=3,
        help="Number of retries for failed requests.",
    )
    parser.add_argument(
        "--log-level",
        type=str,
        default="DEBUG",
        help="Set the logging level (e.g., INFO, DEBUG, WARNING).",
    )
    parser.add_argument(
        "--task-git-url",
        type=str,
        default="https://github.com/example/repo.git",
        help="Git URL for the task repository.",
    )
    parser.add_argument(
        "--task-git-revision",
        type=str,
        default="main",
        help="Git revision (branch, tag, or commit) for the task repository.",
    )
    parser.add_argument(
        "--pipeline-run-id",
        type=str,
        default="default-run",
        help="Identifier for the current pipeline run.",
    )
    parser.add_argument(
        "--ir-results-file",
        type=str,
        default="ir_results.json",
        help="File to store internal request results.",
    )
    return parser


def main() -> int:
    """Run main function to process image publishing requests."""
    retry_safety_recorder = retry_safety.RetrySafetyRecorder.from_env()
    parser = make_parser()
    args = parser.parse_args()
    log = setup_logger(getattr(logging, args.log_level.upper(), logging.INFO))
    pipeline_timeout_seconds = args.request_timeout + 300
    pipeline_timeout = format_seconds(pipeline_timeout_seconds)
    task_timeout = format_seconds(args.request_timeout)

    with open(args.data_file) as f:
        data = json.load(f)
    credentials = data["fbc"]["publishingCredentials"]

    with open(args.ir_results_file) as f:
        components = json.load(f).get("components", [])

    # Cleanup existing IRs once before creating any new ones
    cleanup_existing_requests_for_pipeline_run(
        pipeline_run_id=args.pipeline_run_id,
        retry_safety_recorder=retry_safety_recorder,
    )

    ir_futures = {}
    failed = False
    for i, component in enumerate(components):
        target_index = component.get("target_index")
        target_index_with_timestamp = component.get("target_index_with_timestamp")
        source_index = component.get("index_image")
        source_index_resolved = component.get("index_image_resolved")
        ocp_version = component.get("ocp_version")

        log.debug(
            f"Extracted for component {i}: target_index={target_index}, "
            f"source_index={source_index}, ocp_version={ocp_version}"
        )

        publishing_pairs = [(target_index, source_index)]
        if target_index != target_index_with_timestamp:
            publishing_pairs.append((target_index_with_timestamp, source_index_resolved))

        for target, source in publishing_pairs:
            params = [
                ("sourceIndex", source),
                ("targetIndex", target),
                ("publishingCredentials", credentials),
                ("taskGitUrl", args.task_git_url),
                ("taskGitRevision", args.task_git_revision),
                ("retries", str(args.retries)),
                ("targetOcpVersion", str(ocp_version)),
            ]
            labels = [(PIPELINERUN_LABEL, args.pipeline_run_id)]

            log.debug(
                f"Creating internal request for component {i} "
                f"with params: {params} and labels: {labels}"
            )

            ft = create_internal_request(
                pipeline="publish-index-image-pipeline",
                params=params,
                labels=labels,
                task_timeout=task_timeout,
                pipeline_timeout=pipeline_timeout,
                retry_safety_recorder=retry_safety_recorder,
            )
            ir_futures[ft] = target

    # Collect created IR names and start waiting
    wait_futures = {}
    for ft in as_completed(ir_futures):
        pi = ir_futures[ft]
        try:
            ir_name = ft.result()
            log.debug(f"Waiting for internal request {ir_name} to complete " f"for {pi}")
            wait_ft = wait_for_internal_request(ir_name)
            wait_futures[wait_ft] = (ir_name, pi)
        except Exception as e:
            log.exception(f"Creating internal request for {pi} failed: {e}")
            log.exception(f"{traceback.format_tb(e.__traceback__)}")
            raise

    # Process wait results and check outcomes
    for ft in as_completed(wait_futures):
        ir_name, pi = wait_futures[ft]
        try:
            ft.result()
            results = _fetch_results(ir_name)
        except InternalRequestWaitError as e:
            # Timeout or failed IR - treat as failure
            failed = True
            results = _fetch_results(ir_name)
            request_message = results.get("requestMessage", "")
            log.error(
                f"ERROR: InternalRequest {ir_name} for {pi} timed out or failed: {e}",
                exc_info=e,
            )
            log.error(f"requestMessage: {request_message}")
            continue
        except Exception as e:
            log.error(f"ERROR: Waiting for {pi} failed", exc_info=e)
            failed = True
            continue

        request_message = results.get("requestMessage", "")
        log.info(f"published successfully ({pi})")
        log.debug(f"requestMessage: {request_message}")

    if failed:
        return 1
    return 0


if __name__ == "__main__":
    exit_code = 1
    try:
        exit_code = main()
    finally:
        executor.shutdown(wait=True, cancel_futures=False)
    raise SystemExit(exit_code)
