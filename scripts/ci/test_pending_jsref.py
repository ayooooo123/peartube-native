#!/usr/bin/env python3
"""Fixtures for `check_pending_jsref.py`, run as `python3 scripts/ci/test_pending_jsref.py`.

Every case runs the real entry point, so the committed coverage measures the check the gate runs
rather than a copy of its logic. Both directions are committed, because a justification gate that
only proves its PASS direction cannot show that it rejects the line it exists to reject:

- the port case: a body that declares the unmerged commit, plainly or as a bullet, must pass;
- the pinned case: a body that claims the commit is already on app main must FAIL, which is the
  false pass the first review found - the lint accepted the exact opposite of the fact;
- the prefix case: a body that names only the first nine characters must FAIL, because the gate
  decides which single commit the port pairs and a prefix names none;
- the wrong-commit case: a full hash of another commit must FAIL;
- the control: a body with no dedicated line must FAIL, so a green run cannot come from the
  absence of the mechanism.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

CHECK = Path(__file__).with_name("check_pending_jsref.py")

SHA = "391e2c2cc4062f26b9c1459d18a182dd2d678bf2"
OTHER = "b5762b9092358b59b317c179ae62a62da0b2ed07"

DECLARED = f"Pending-jsRef: {SHA} is an unmerged app commit; it moves to app main when this change lands."

CASES: tuple[tuple[str, str, bool], ...] = (
    ("port case: the dedicated line declares the commit unmerged", DECLARED, True),
    ("port case: the dedicated line may be a bullet", f"- Pending-jsRef: {SHA} is an unmerged app commit", True),
    ("pinned case: the body claims the commit is already on app main", f"Pending-jsRef: {SHA} is already on app main.", False),
    ("prefix case: nine characters name no single commit", f"Pending-jsRef: {SHA[:9]} is an unmerged app commit", False),
    ("wrong-commit case: the line names another full hash", f"Pending-jsRef: {OTHER} is an unmerged app commit", False),
    ("control: no dedicated line", "## Summary\n\nThis body justifies nothing.\n", False),
)


def main() -> int:
    mismatches = 0
    for name, body, expected in CASES:
        done = subprocess.run(
            [sys.executable, "-B", str(CHECK), SHA],
            input=body,
            text=True,
            capture_output=True,
            check=False,
        )
        passed = done.returncode == 0
        verdict = "PASS" if passed else "FAIL"
        expected_verdict = "PASS" if expected else "FAIL"
        if passed == expected:
            print(f"ok    {verdict} (expected {expected_verdict})  {name}")
            continue
        mismatches += 1
        print(f"BAD   {verdict} (expected {expected_verdict})  {name}")
        for line in (done.stdout + done.stderr).strip().splitlines():
            print(f"      {line}")
    print(f"{len(CASES) - mismatches}/{len(CASES)} fixtures agree with the check")
    return 1 if mismatches else 0


if __name__ == "__main__":
    sys.exit(main())
