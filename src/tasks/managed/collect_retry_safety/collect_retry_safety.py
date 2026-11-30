#!/usr/bin/env python3
"""Collect retry-safety task results into one `safe-to-retry` Tekton result."""

from __future__ import annotations

import json
import sys
from pathlib import Path

from release_service_utils.helpers import retry_safety, tekton
from release_service_utils.helpers.logger import logger


def parse_retry_safety_results(
    raw_results: list[str],
) -> list[retry_safety.RetrySafetyReport]:
    """Parse retry-safety result strings from a Tekton array parameter."""
    reports: list[retry_safety.RetrySafetyReport] = []
    for index, raw_result in enumerate(raw_results):
        if not raw_result.strip():
            logger.info("Skipping empty retry-safety result at index %d", index)
            continue

        report_value = json.loads(raw_result)
        if not isinstance(report_value, dict):
            raise ValueError(f"retrySafetyResults[{index}] must decode to a JSON object")

        reports.append(retry_safety.RetrySafetyReport.from_dict(report_value))

    return reports


def collect_safe_to_retry(reports: list[retry_safety.RetrySafetyReport]) -> bool:
    """Return true when every parsed retry-safety report is safe to retry."""
    return all(report.is_safe_to_retry for report in reports)


def run(*, raw_results: list[str], result_path: Path) -> bool:
    """Collect retry-safety results and write the final safe-to-retry value."""
    reports = parse_retry_safety_results(raw_results)
    is_safe_to_retry = collect_safe_to_retry(reports)

    result_path.write_text(json.dumps(is_safe_to_retry), encoding="utf-8")
    logger.info(
        "Collected %d retry-safety report(s); safe to retry: %s",
        len(reports),
        is_safe_to_retry,
    )
    return is_safe_to_retry


def main() -> int:
    """Read environment variables, aggregate retry-safety, and write the result."""
    run(
        raw_results=sys.argv[1:],
        result_path=tekton.result_paths_from_env("RESULT_SAFE_TO_RETRY")[0],
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
