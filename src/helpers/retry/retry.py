"""Retry helpers with exponential backoff."""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import TypeVar

from release_service_utils.framework import Helper

T = TypeVar("T")


class RetryHelper(Helper):
    """Retry helpers with exponential backoff."""

    def retry_with_exponential_backoff(
        self,
        operation: Callable[[], T],
        *,
        max_attempts: int,
        retry_on: type[BaseException] | tuple[type[BaseException], ...] = Exception,
        base_sleep_seconds: int = 5,
        max_sleep_seconds: int | None = None,
        retry_if: Callable[[BaseException], bool] | None = None,
        sleep_fn: Callable[[float], None] | None = None,
    ) -> T:
        """Run ``operation`` up to ``max_attempts`` times, retrying selected failures.

        On each retry, waits ``base_sleep_seconds * 2 ** (attempt - 1)`` seconds (5,
        10, 20, 40, ... by default). If a failure is not in ``retry_on``, it is
        raised immediately. If retries are exhausted, the last matching exception is
        raised.

        When ``max_sleep_seconds`` is set, the computed delay is capped at that
        value, turning unbounded exponential growth into a fixed-interval poll
        once the cap is reached (e.g. 5, 10, 20, ..., cap, cap, cap, ...).
        """
        if max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        sleeper = time.sleep if sleep_fn is None else sleep_fn

        for attempt in range(1, max_attempts + 1):
            try:
                return operation()
            except retry_on as exc:
                if attempt >= max_attempts or (retry_if is not None and not retry_if(exc)):
                    raise
                sleep_seconds = base_sleep_seconds * (2 ** (attempt - 1))
                if max_sleep_seconds is not None:
                    sleep_seconds = min(sleep_seconds, max_sleep_seconds)
                sleeper(sleep_seconds)

        raise RuntimeError("unreachable")


# Singleton instance for backward compatibility
_helper = RetryHelper()

# Export instance methods as module-level functions
retry_with_exponential_backoff = _helper.retry_with_exponential_backoff
