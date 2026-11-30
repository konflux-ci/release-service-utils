"""Run the collect_retry_safety task."""

from __future__ import annotations

from release_service_utils.tasks.managed.collect_retry_safety.collect_retry_safety import main

if __name__ == "__main__":
    raise SystemExit(main())
