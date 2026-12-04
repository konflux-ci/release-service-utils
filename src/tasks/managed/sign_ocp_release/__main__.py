"""Run the OCP release signing task."""

from __future__ import annotations

from .sign_ocp_release import main

if __name__ == "__main__":
    raise SystemExit(main())
