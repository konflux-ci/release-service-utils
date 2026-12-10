"""Tests for the ``retry`` helper module."""

from __future__ import annotations

import pytest
from release_service_utils.helpers import retry
from release_service_utils.helpers.retry import RetryHelper


def test_retry_helper_class() -> None:
    """RetryHelper class can be instantiated and used."""
    helper = RetryHelper()
    assert helper.retry_with_exponential_backoff(lambda: "ok", max_attempts=1) == "ok"


def test_retry_with_exponential_backoff_succeeds_after_retries() -> None:
    """Matching failures sleep with exponential delays until success."""
    calls = {"n": 0}
    sleeps: list[float] = []

    def _op() -> str:
        calls["n"] += 1
        if calls["n"] < 3:
            raise ValueError("retry me")
        return "ok"

    out = retry.retry_with_exponential_backoff(
        _op,
        max_attempts=5,
        retry_on=ValueError,
        base_sleep_seconds=5,
        sleep_fn=sleeps.append,
    )
    assert out == "ok"
    assert calls["n"] == 3
    assert sleeps == [5, 10]


def test_retry_with_exponential_backoff_raises_after_last_attempt() -> None:
    """When all attempts fail with a retryable error, the last error is raised."""
    sleeps: list[float] = []

    def _op() -> None:
        raise ValueError("still failing")

    with pytest.raises(ValueError, match="still failing"):
        retry.retry_with_exponential_backoff(
            _op,
            max_attempts=3,
            retry_on=ValueError,
            base_sleep_seconds=5,
            sleep_fn=sleeps.append,
        )
    assert sleeps == [5, 10]


def test_retry_with_exponential_backoff_does_not_retry_other_exceptions() -> None:
    """Exceptions outside ``retry_on`` are raised immediately without sleeping."""
    sleeps: list[float] = []

    def _op() -> None:
        raise TypeError("no retry")

    with pytest.raises(TypeError, match="no retry"):
        retry.retry_with_exponential_backoff(
            _op,
            max_attempts=5,
            retry_on=ValueError,
            sleep_fn=sleeps.append,
        )
    assert sleeps == []


def test_retry_with_exponential_backoff_rejects_zero_attempts() -> None:
    """``max_attempts`` must be at least 1."""
    with pytest.raises(ValueError, match=">= 1"):
        retry.retry_with_exponential_backoff(lambda: None, max_attempts=0)


def test_retry_with_exponential_backoff_caps_sleep_at_max_sleep_seconds() -> None:
    """Backoff growth stops once ``max_sleep_seconds`` is reached."""
    sleeps: list[float] = []

    def _op() -> None:
        raise ValueError("still failing")

    with pytest.raises(ValueError, match="still failing"):
        retry.retry_with_exponential_backoff(
            _op,
            max_attempts=6,
            retry_on=ValueError,
            base_sleep_seconds=5,
            max_sleep_seconds=20,
            sleep_fn=sleeps.append,
        )
    assert sleeps == [5, 10, 20, 20, 20]


def test_retry_with_exponential_backoff_stops_when_retry_if_rejects() -> None:
    """A matching failure rejected by ``retry_if`` is raised without sleeping."""
    calls = {"n": 0}
    sleeps: list[float] = []

    def _op() -> None:
        calls["n"] += 1
        raise ValueError("permanent")

    with pytest.raises(ValueError, match="permanent"):
        retry.retry_with_exponential_backoff(
            _op,
            max_attempts=5,
            retry_on=ValueError,
            retry_if=lambda exc: "permanent" not in str(exc),
            sleep_fn=sleeps.append,
        )
    assert calls["n"] == 1
    assert sleeps == []
