"""Create and wait for InternalRequest resources in Kubernetes.

This module creates an InternalRequest resource in a Kubernetes cluster using
the Kubernetes Python client. Parameters are passed as Python mappings rather
than CLI flags.


Sync and async behavior
-----------------------

In sync mode (the default), `create()` waits for the InternalRequest to reach
a completed status. On failure it raises `InternalRequestWaitError` with an
`exit_code` that mirrors the bash utilities:

    Succeeded          returns the InternalRequest name (no exception)
    Failed or rejected `exit_code` 21
    Timeout            `exit_code` 124

In async mode (`sync=False`), the InternalRequest is created and the function
returns immediately without waiting for status updates.


Usage
-----

::

    from internal_request import create

    ir_name = create(
        "create-advisory",
        params={
            "taskGitUrl": "https://github.com/konflux-ci/release-service-catalog.git",
            "taskGitRevision": "development",
            "advisory_name": "RHSA-2024:1234",
        },
        labels={
            "internal-services.appstudio.openshift.io/pipelinerun-uid": "<uid>",
        },
        sync=True,
        timeout=3600,
        service_account="release-service-account",
        pipeline_timeout="1h0m0s",
        task_timeout="0h55m0s",
        finally_timeout="0h5m0s",
    )


`create()` parameters
-------------------

`pipeline`
    Name of the pipeline under `internal/pipelines` in release-service-catalog.

`params`
    Mapping of parameter names to string values. Each entry becomes a
    `spec.params` field on the InternalRequest. Values may be valid JSON objects
    or arrays when serialized. `taskGitUrl` and `taskGitRevision` are required.

`labels`
    Optional mapping added to `metadata.labels`. When
    `internal-services.appstudio.openshift.io/pipelinerun-uid` is present,
    prior InternalRequests for the same pipeline run and pipeline name are
    deleted before creating a new one.

`sync`
    When true (default), block until the InternalRequest completes.

`timeout`
    Seconds to wait in sync mode. Defaults to 3600. Callers should allow at
    least ``duration_to_seconds(pipeline_timeout) + SPAWN_OVERHEAD_SECONDS`` so
    the poll loop outlives operator delay before the PipelineRun starts.

`service_account`
    Optional service account for the PipelineRun.

`pipeline_timeout`
    Total PipelineRun timeout in `XhYmZs` format. Defaults to `1h0m0s`.

`task_timeout`
    Task timeout in `XhYmZs` format. Defaults to `0h55m0s`.

`finally_timeout`
    Finally-task timeout in `XhYmZs` format. Defaults to `0h5m0s`.


Prerequisites
-------------

* The ``kubernetes`` Python package must be installed.
* When running in-cluster, a service account with permissions to manage
  ``InternalRequest`` resources must be mounted.


Note:
----
Intended for clusters whose API includes the `InternalRequest` resource type
(`appstudio.redhat.com/v1alpha1`).

"""

from __future__ import annotations

import hashlib
import json
import re
import socket
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from kubernetes import client as k8s_client
from kubernetes import config as k8s_config

from release_service_utils.helpers import retry
from release_service_utils.helpers import retry_safety
from release_service_utils.helpers.logger import logger

CREATOR_POD_LABEL = "internal-services.appstudio.openshift.io/creator-pod"
PIPELINE_NAME_LABEL = "internal-services.appstudio.openshift.io/pipeline-name"
PIPELINERUN_UID_LABEL = "internal-services.appstudio.openshift.io/pipelinerun-uid"
TASK_GROUP_LABEL = "internal-services.appstudio.openshift.io/group-id"
INTENTION_LABEL = "internal-services.appstudio.openshift.io/intention"
CLEANUP_PROPAGATION_SLEEP_SECONDS = 5
# Extra poll budget before the PipelineRun starts (operator reconcile and scheduling).
SPAWN_OVERHEAD_SECONDS = 300
# Base interval for the exponential backoff used while polling IR status.
IR_POLL_BASE_SLEEP_SECONDS = 5
# Upper bound on the poll interval: backoff grows 5, 10, 20, ... up to this
# cap, then polls at this fixed interval for the remainder of the wait.
IR_POLL_MAX_SLEEP_SECONDS = 300
EXIT_FAILED = 21
EXIT_TIMEOUT = 124
_DURATION_RE = re.compile(r"^(\d+)h(\d+)m(\d+)s$")

_IR_GROUP = "appstudio.redhat.com"
_IR_VERSION = "v1alpha1"
_IR_PLURAL = "internalrequests"
_NAMESPACE_FILE = Path("/var/run/secrets/kubernetes.io/serviceaccount/namespace")


def _hash_pod_name(pod_name: str) -> str:
    """Return the first 16 hex characters of the MD5 hash of *pod_name*.

    This produces a Kubernetes-label-safe value that distinguishes pods
    across Tekton retries (each retry creates a new pod) while remaining
    stable within a single attempt (all batches share the same pod).
    """
    return hashlib.md5(pod_name.encode(), usedforsecurity=False).hexdigest()[:16]


def _get_pod_name() -> str:
    """Return the current pod name, failing if the hostname is empty."""
    pod_name = socket.gethostname()
    if not pod_name:
        msg = "Pod hostname could not be determined"
        raise RuntimeError(msg)
    return pod_name


class InternalRequestWaitError(RuntimeError):
    """Raised when waiting for InternalRequests fails or times out."""

    def __init__(self, message: str, exit_code: int, name: str | None = None) -> None:
        """Store *message*, *exit_code*, and the optional InternalRequest *name*."""
        super().__init__(message)
        self.exit_code = exit_code
        self.name = name


class _InternalRequestNotComplete(Exception):
    """Raised when InternalRequests have not yet reached a terminal state."""


def _default_k8s_api() -> k8s_client.CustomObjectsApi:
    """Create a Kubernetes CustomObjects API client with auto-detected config.

    Two config loaders are tried in order:
    - load_incluster_config(): for code running inside a Kubernetes pod.
    - load_kube_config(): fallback for local development, testing and CI.
    """
    try:
        k8s_config.load_incluster_config()
    except k8s_config.ConfigException:
        k8s_config.load_kube_config()
    return k8s_client.CustomObjectsApi()


def _get_namespace() -> str:
    """Return the Kubernetes namespace for InternalRequest operations."""
    try:
        return _NAMESPACE_FILE.read_text().strip()
    except FileNotFoundError:
        _, context = k8s_config.list_kube_config_contexts()
        return context.get("context", {}).get("namespace", "default")


def duration_to_seconds(duration: str) -> int:
    """Convert an `XhYmZs` duration string to seconds."""
    match = _DURATION_RE.fullmatch(duration)
    if match is None:
        msg = f"duration must use XhYmZs format: {duration!r}"
        raise ValueError(msg)
    hours, minutes, seconds = (int(match.group(i)) for i in range(1, 4))
    return (hours * 3600) + (minutes * 60) + seconds


def seconds_to_duration(seconds: int) -> str:
    """Format *seconds* as zero-padded XhYmZs (e.g. 3661 -> 01h01m01s)."""
    hours = seconds // 3600
    minutes = (seconds % 3600) // 60
    secs = seconds % 60
    return f"{hours:02d}h{minutes:02d}m{secs:02d}s"


def validate_timeouts(
    *,
    timeout: int,
    pipeline_timeout: str,
    task_timeout: str,
    finally_timeout: str,
) -> None:
    """Validate timeout strings and their relationships."""
    for label, value in (
        ("pipeline_timeout", pipeline_timeout),
        ("task_timeout", task_timeout),
        ("finally_timeout", finally_timeout),
    ):
        if _DURATION_RE.fullmatch(value) is None:
            msg = f"{label} must use XhYmZs format, where X, Y, and Z are integers"
            raise ValueError(msg)

    pipeline_timeout_secs = duration_to_seconds(pipeline_timeout)
    task_timeout_secs = duration_to_seconds(task_timeout)
    finally_timeout_secs = duration_to_seconds(finally_timeout)
    all_tasks_timeout = task_timeout_secs + finally_timeout_secs
    if all_tasks_timeout > pipeline_timeout_secs:
        msg = (
            "The sum of the task and finally timeout cannot exceed the pipeline "
            f"timeout. Pipeline timeout is {pipeline_timeout_secs} and the sum "
            f"of the others is {all_tasks_timeout}."
        )
        raise ValueError(msg)

    if pipeline_timeout_secs > timeout:
        logger.warning(
            "The passed pipeline timeout is greater than the script timeout. "
            "This means the script can fail before the pipeline times out, "
            "should it take that long.",
        )


def build_payload(
    *,
    pipeline: str,
    params: Mapping[str, str],
    labels: Mapping[str, str],
    pipeline_git_url: str,
    pipeline_git_revision: str,
    pipeline_timeout: str,
    task_timeout: str,
    finally_timeout: str,
    service_account: str | None,
) -> dict[str, Any]:
    """Build the InternalRequest manifest payload."""
    creator_pod = _get_pod_name()
    merged_labels = dict(labels)
    merged_labels[PIPELINE_NAME_LABEL] = pipeline
    merged_labels[CREATOR_POD_LABEL] = _hash_pod_name(creator_pod)

    payload: dict[str, Any] = {
        "apiVersion": "appstudio.redhat.com/v1alpha1",
        "kind": "InternalRequest",
        "metadata": {
            "generateName": f"{pipeline}-",
            "labels": merged_labels,
        },
        "spec": {
            "pipeline": {
                "pipelineRef": {
                    "resolver": "git",
                    "params": [
                        {"name": "url", "value": pipeline_git_url},
                        {"name": "revision", "value": pipeline_git_revision},
                        {
                            "name": "pathInRepo",
                            "value": f"pipelines/internal/{pipeline}/{pipeline}.yaml",
                        },
                    ],
                },
            },
            "params": dict(params),
            "timeouts": {
                "pipeline": pipeline_timeout,
                "tasks": task_timeout,
                "finally": finally_timeout,
            },
        },
    }
    if service_account:
        payload["spec"]["serviceAccount"] = service_account
    return payload


_DELETION_TIMEOUT_SECONDS = 60
_DELETION_POLL_INTERVAL_SECONDS = 2


def _wait_for_deletion(
    ir_name: str,
    namespace: str,
    k8s_api: k8s_client.CustomObjectsApi,
    timeout: int = _DELETION_TIMEOUT_SECONDS,
) -> None:
    """Poll until an InternalRequest is fully removed (finalizers complete)."""
    end_time = time.time() + timeout
    while time.time() < end_time:
        try:
            k8s_api.get_namespaced_custom_object(
                group=_IR_GROUP,
                version=_IR_VERSION,
                namespace=namespace,
                plural=_IR_PLURAL,
                name=ir_name,
            )
        except k8s_client.ApiException as exc:
            if exc.status == 404:
                return
            raise
        time.sleep(_DELETION_POLL_INTERVAL_SECONDS)
    logger.warning("Timed out waiting for InternalRequest %s to be fully deleted", ir_name)


def _pipelinerun_uid_from_labels(labels: Mapping[str, str]) -> str:
    """Return the pipelinerun-uid label value when present."""
    return labels.get(PIPELINERUN_UID_LABEL, "")


def _fetch_internal_requests(
    *,
    name: str | None,
    label_selector: str | None,
    k8s_api: k8s_client.CustomObjectsApi,
) -> list[dict[str, Any]]:
    """Return InternalRequest objects as a list of parsed JSON dicts."""
    namespace = _get_namespace()

    if name is not None:
        item = k8s_api.get_namespaced_custom_object(
            group=_IR_GROUP,
            version=_IR_VERSION,
            namespace=namespace,
            plural=_IR_PLURAL,
            name=name,
        )
        return [item]

    result = k8s_api.list_namespaced_custom_object(
        group=_IR_GROUP,
        version=_IR_VERSION,
        namespace=namespace,
        plural=_IR_PLURAL,
        label_selector=label_selector or "",
    )
    items = result.get("items")
    return items if isinstance(items, list) else []


def _print_conditions(internal_requests: Sequence[dict[str, Any]]) -> None:
    """Log InternalRequest condition summaries."""
    logger.info("Conditions:")
    for item in internal_requests:
        ir_name = item.get("metadata", {}).get("name", "")
        conditions = item.get("status", {}).get("conditions", [])
        logger.info("  %s: %s", ir_name, json.dumps(conditions, separators=(",", ":")))


def _ir_output_path(ir_name: str) -> Path:
    """Return the wait-sidecar output path for an InternalRequest name."""
    return Path(f"/tmp/{ir_name}-output.json")


def _append_ir_output(ir_name: str, pipeline_run: str) -> None:
    """Append InternalRequest completion metadata to the output file."""
    output_path = _ir_output_path(ir_name)
    payload = json.dumps({"name": ir_name, "pipelineRun": pipeline_run})
    logger.info("writing results to %s", output_path)
    with output_path.open("a", encoding="utf-8") as output_file:
        output_file.write(f"{payload}\n")


def wait_for_completion(
    *,
    name: str | None = None,
    label_selector: str | None = None,
    timeout: int = 600,
    k8s_api: k8s_client.CustomObjectsApi | None = None,
    poll_base_sleep_seconds: int = IR_POLL_BASE_SLEEP_SECONDS,
    poll_max_sleep_seconds: int = IR_POLL_MAX_SLEEP_SECONDS,
) -> None:
    """Block until InternalRequests complete or *timeout* seconds elapse.

    One of *name* or *label_selector* must be set, but not both. Polls with
    exponential backoff starting at *poll_base_sleep_seconds* (5, 10, 20, ...)
    capped at *poll_max_sleep_seconds* (default 300s / 5 minutes), so quickly
    completing InternalRequests are observed promptly while long-running ones
    settle into a bounded fixed-interval poll instead of backing off
    unboundedly.

    Raises:
        ValueError: When neither or both selectors are provided.
        InternalRequestWaitError: When an IR fails or the wait times out.

    """
    has_name = bool(name)
    has_labels = bool(label_selector)
    if has_name == has_labels:
        msg = "exactly one of name or label_selector must be set"
        raise ValueError(msg)

    if k8s_api is None:
        k8s_api = _default_k8s_api()

    end_time = time.time() + timeout
    written_outputs: set[str] = set()

    def _poll_once() -> None:
        logger.info("Checking IR statuses...")
        internal_requests = _fetch_internal_requests(
            name=name,
            label_selector=label_selector,
            k8s_api=k8s_api,
        )
        logger.info(
            "Found %d InternalRequests matching the name or label",
            len(internal_requests),
        )

        done_count = 0
        failures: list[str] = []
        for item in internal_requests:
            ir_name = item.get("metadata", {}).get("name", "")
            conditions = item.get("status", {}).get("conditions") or []
            reason = ""
            message = ""
            if conditions and isinstance(conditions[0], dict):
                reason = str(conditions[0].get("reason") or "")
                message = str(conditions[0].get("message") or "")
            pipeline_run = item.get("status", {}).get("pipelineRun") or ""

            if not reason:
                logger.info("  %s: no condition yet", ir_name)
            elif reason == "Running":
                logger.info("  %s: running - pipelineRun: %s", ir_name, pipeline_run)
            elif reason == "Succeeded":
                logger.info("  %s: succeeded - pipelineRun: %s", ir_name, pipeline_run)
                if ir_name and ir_name not in written_outputs:
                    _append_ir_output(ir_name, pipeline_run)
                    written_outputs.add(ir_name)
                done_count += 1
            else:
                logger.error("  %s: %s - %s", ir_name, reason, message)
                if ir_name and ir_name not in written_outputs:
                    _append_ir_output(ir_name, pipeline_run)
                    written_outputs.add(ir_name)
                done_count += 1
                failures.append(f"{ir_name} ({reason}): {message}")

        if internal_requests and done_count == len(internal_requests):
            if not failures:
                _print_conditions(internal_requests)
                logger.info("Result: success")
                return
            _print_conditions(internal_requests)
            raise InternalRequestWaitError(
                "At least one InternalRequest failed: " + "; ".join(failures),
                EXIT_FAILED,
                name=name,
            )

        if time.time() > end_time:
            _print_conditions(internal_requests)
            raise InternalRequestWaitError(
                "Timeout while waiting for the InternalRequests to complete",
                EXIT_TIMEOUT,
                name=name,
            )

        raise _InternalRequestNotComplete()

    # Enough attempts for the full timeout at the minimum backoff interval.
    max_attempts = max(timeout // poll_base_sleep_seconds + 1, 2)
    retry.retry_with_exponential_backoff(
        _poll_once,
        max_attempts=max_attempts,
        retry_on=_InternalRequestNotComplete,
        base_sleep_seconds=poll_base_sleep_seconds,
        max_sleep_seconds=poll_max_sleep_seconds,
    )


def _cleanup_label_selector(pipeline: str, labels: Mapping[str, str]) -> str | None:
    """Build the cleanup label selector, or return None when required labels are absent."""
    pipelinerun_uid = _pipelinerun_uid_from_labels(labels)
    if not pipelinerun_uid:
        return None

    selector = f"{PIPELINERUN_UID_LABEL}={pipelinerun_uid},{PIPELINE_NAME_LABEL}={pipeline}"
    group_id = labels.get(TASK_GROUP_LABEL, "")
    if group_id:
        selector = f"{selector},{TASK_GROUP_LABEL}={group_id}"
    return selector


def cleanup_existing_requests(
    *,
    pipeline: str,
    labels: Mapping[str, str],
    preserve_same_pod: bool = False,
    k8s_api: k8s_client.CustomObjectsApi | None = None,
    retry_safety_recorder: retry_safety.RetrySafetyRecorder | None = None,
) -> None:
    """Delete prior InternalRequests for the same pipeline run and pipeline name.

    The list selector always includes ``pipelinerun-uid`` and ``pipeline-name``.
    When ``group-id`` (TaskRun UID) is present on *labels*, it is also included so
    cleanup stays scoped to retries of the same managed TaskRun.

    By default every matched request is deleted. When *preserve_same_pod* is true,
    requests stamped with this pod's ``creator-pod`` label are kept (concurrent
    same-attempt batches) and only requests with a different or missing
    ``creator-pod`` are deleted (prior Tekton retry orphans).
    """
    if k8s_api is None:
        k8s_api = _default_k8s_api()

    pipelinerun_uid = _pipelinerun_uid_from_labels(labels)
    label_selector = _cleanup_label_selector(pipeline, labels)
    if label_selector is None:
        logger.info("Cleanup skipped for pipeline=%s: no pipelinerun-uid label", pipeline)
        return

    group_id = labels.get(TASK_GROUP_LABEL, "")
    creator_hash = ""
    if preserve_same_pod:
        resolved_pod = _get_pod_name()
        creator_hash = _hash_pod_name(resolved_pod)
        logger.info(
            "Cleanup scanning InternalRequests: pipeline=%s, pipelinerun-uid=%s, "
            "group-id=%s, pod=%s, creator-pod=%s, preserve_same_pod=%s",
            pipeline,
            pipelinerun_uid,
            group_id or "<none>",
            resolved_pod,
            creator_hash,
            preserve_same_pod,
        )
    else:
        logger.info(
            "Cleanup scanning InternalRequests: pipeline=%s, pipelinerun-uid=%s, "
            "group-id=%s, preserve_same_pod=%s",
            pipeline,
            pipelinerun_uid,
            group_id or "<none>",
            preserve_same_pod,
        )

    try:
        items = _fetch_internal_requests(
            name=None, label_selector=label_selector, k8s_api=k8s_api
        )
    except k8s_client.ApiException:
        logger.error("Cleanup could not list InternalRequests; no deletion performed")
        raise

    siblings = []
    to_delete = []
    for item in items:
        if not isinstance(item, dict):
            logger.warning("Cleanup ignoring invalid InternalRequest entry")
            continue
        metadata = item.get("metadata", {})
        ir_name = metadata.get("name")
        if not isinstance(ir_name, str) or not ir_name:
            logger.warning("Cleanup ignoring InternalRequest with invalid name")
            continue
        if (
            preserve_same_pod
            and (metadata.get("labels") or {}).get(CREATOR_POD_LABEL) == creator_hash
        ):
            siblings.append(item)
        else:
            to_delete.append(item)

    if preserve_same_pod:
        logger.info(
            "Cleanup found %d InternalRequest(s): preserving %d same-pod sibling(s), "
            "deleting %d with a different or missing creator-pod "
            "(pipeline=%s, pipelinerun-uid=%s, group-id=%s, creator-pod=%s)",
            len(items),
            len(siblings),
            len(to_delete),
            pipeline,
            pipelinerun_uid,
            group_id or "<none>",
            creator_hash,
        )
    else:
        logger.info(
            "Cleanup found %d InternalRequest(s): deleting %d "
            "(pipeline=%s, pipelinerun-uid=%s, group-id=%s)",
            len(items),
            len(to_delete),
            pipeline,
            pipelinerun_uid,
            group_id or "<none>",
        )

    if not to_delete:
        logger.info("Cleanup: no InternalRequests will be deleted")
        return

    namespace = _get_namespace()

    for item in to_delete:
        ir_name = item["metadata"]["name"]
        details = {
            "internal_request_name": ir_name,
            "pipeline": pipeline,
            "pipeline_run_id": pipelinerun_uid,
        }
        logger.info("Deleting InternalRequest %s", ir_name)
        if retry_safety_recorder is not None:
            retry_safety_recorder.mark_unsafe_operation_started(
                "Found a prior InternalRequest that may already have mutated external state.",
                details=details,
            )
        try:
            k8s_api.delete_namespaced_custom_object(
                group=_IR_GROUP,
                version=_IR_VERSION,
                namespace=namespace,
                plural=_IR_PLURAL,
                name=ir_name,
            )
        except k8s_client.ApiException as exc:
            if exc.status == 404:
                logger.info("InternalRequest %s already deleted", ir_name)
                if retry_safety_recorder is not None:
                    retry_safety_recorder.mark_unsafe_operation_completed(
                        (
                            "Cancelled a prior InternalRequest whose external write "
                            "status is uncertain."
                        ),
                        details=details,
                    )
                continue
            raise
        _wait_for_deletion(ir_name, namespace, k8s_api)
        if retry_safety_recorder is not None:
            retry_safety_recorder.mark_unsafe_operation_completed(
                "Cancelled a prior InternalRequest whose external write status is uncertain.",
                details=details,
            )
        logger.info("Deleted InternalRequest %s", ir_name)

    logger.info(
        "Cleanup complete. Waiting %ds for PipelineRun cancellation to propagate...",
        CLEANUP_PROPAGATION_SLEEP_SECONDS,
    )
    time.sleep(CLEANUP_PROPAGATION_SLEEP_SECONDS)


def create_internal_request(
    payload: dict[str, Any],
    *,
    k8s_api: k8s_client.CustomObjectsApi | None = None,
) -> str:
    """Create an InternalRequest from *payload* and return its name."""
    if k8s_api is None:
        k8s_api = _default_k8s_api()

    namespace = _get_namespace()
    resource = k8s_api.create_namespaced_custom_object(
        group=_IR_GROUP,
        version=_IR_VERSION,
        namespace=namespace,
        plural=_IR_PLURAL,
        body=payload,
    )
    name = resource.get("metadata", {}).get("name")
    if not isinstance(name, str) or not name:
        msg = "API did not return an InternalRequest name"
        raise RuntimeError(msg)
    logger.info("Created InternalRequest: %s", name)
    return name


def fetch_results(
    internal_request_name: str,
    *,
    k8s_api: k8s_client.CustomObjectsApi | None = None,
) -> dict[str, Any]:
    """Read InternalRequest ``status.results`` from the API."""
    if k8s_api is None:
        k8s_api = _default_k8s_api()

    namespace = _get_namespace()
    resource = k8s_api.get_namespaced_custom_object(
        group=_IR_GROUP,
        version=_IR_VERSION,
        namespace=namespace,
        plural=_IR_PLURAL,
        name=internal_request_name,
    )
    results = resource.get("status", {}).get("results")
    return results if isinstance(results, dict) else {}


def log_internal_run_names(results: Mapping[str, Any]) -> None:
    """Log the internal PipelineRun and TaskRun names from InternalRequest results."""
    logger.info(
        "** internalRequestPipelineRunName: %s",
        results.get("internalRequestPipelineRunName") or "",
    )
    logger.info(
        "** internalRequestTaskRunName: %s",
        results.get("internalRequestTaskRunName") or "",
    )


def create(
    pipeline: str,
    *,
    params: Mapping[str, str],
    labels: Mapping[str, str] | None = None,
    sync: bool = True,
    timeout: int = 3600,
    service_account: str | None = None,
    pipeline_timeout: str = "1h0m0s",
    task_timeout: str = "0h55m0s",
    finally_timeout: str = "0h5m0s",
    cleanup: bool = True,
    preserve_same_pod: bool = False,
    k8s_api: k8s_client.CustomObjectsApi | None = None,
) -> str:
    """Create an InternalRequest and optionally wait for it to complete.

    Returns the created InternalRequest name. When *sync* is true, blocks until
    the InternalRequest completes using the same semantics as the bash utility.

    When *cleanup* is false it skips deleting prior InternalRequests for the same
    pipeline run. When cleanup is enabled, matched requests are deleted by default.
    Set *preserve_same_pod* for concurrent same-pod batches (for example signing)
    so cleanup keeps this pod's requests and only removes prior-retry orphans.
    """
    if not pipeline:
        msg = "pipeline is required"
        raise ValueError(msg)

    merged_labels = dict(labels or {})
    merged_params = dict(params)
    pipeline_git_url = merged_params.get("taskGitUrl")
    pipeline_git_revision = merged_params.get("taskGitRevision")
    if not pipeline_git_url or not pipeline_git_revision:
        msg = (
            "params must include taskGitUrl and taskGitRevision for the git "
            "resolver pipeline reference"
        )
        raise ValueError(msg)

    validate_timeouts(
        timeout=timeout,
        pipeline_timeout=pipeline_timeout,
        task_timeout=task_timeout,
        finally_timeout=finally_timeout,
    )

    if k8s_api is None:
        k8s_api = _default_k8s_api()
    if cleanup:
        cleanup_existing_requests(
            pipeline=pipeline,
            labels=merged_labels,
            preserve_same_pod=preserve_same_pod,
            k8s_api=k8s_api,
        )
    else:
        logger.info("Cleanup skipped for pipeline=%s: cleanup=False", pipeline)

    payload = build_payload(
        pipeline=pipeline,
        params=merged_params,
        labels=merged_labels,
        pipeline_git_url=pipeline_git_url,
        pipeline_git_revision=pipeline_git_revision,
        pipeline_timeout=pipeline_timeout,
        task_timeout=task_timeout,
        finally_timeout=finally_timeout,
        service_account=service_account,
    )
    internal_request_name = create_internal_request(payload, k8s_api=k8s_api)
    logger.info("InternalRequest '%s' created.", internal_request_name)

    if sync:
        logger.info("Sync flag set to true. Waiting for the InternalRequest to complete.")
        wait_for_completion(name=internal_request_name, timeout=timeout, k8s_api=k8s_api)

    return internal_request_name
