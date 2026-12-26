#!/usr/bin/env python3
"""Decide whether a pull request body justifies a JS_REF that is not on app main.

`ci.yml` fails when JS_REF names an app commit that app main does not have, unless this check
passes. The body must carry one dedicated line that names the commit and states that it is
unmerged:

    Pending-jsRef: <40-hex> is an unmerged app commit; it moves to app main when this change lands.

The check reads the DECLARATION, not the fact: the runner cannot tell whether an unmerged commit
will merge, so the line is the author's statement and the reviewer's evidence. A line that says
the commit is already on app main therefore FAILS - that is the false pass this gate exists to
catch, and it is the reason the words are required rather than a mention of `main`.

The commit is named by its full 40-character hash. A shorter prefix can match several commits, and
this gate decides which single app commit the port pairs, so a prefix is rejected rather than
matched case-insensitively.

Usage: python3 scripts/ci/check_pending_jsref.py <full-sha>   (the pull request body on stdin)

Exit 0 prints the line that justified the value; exit 1 prints why nothing did.
"""

from __future__ import annotations

import re
import sys

# One dedicated line: an optional bullet, `Pending-jsRef:`, the full commit, and the declaration.
# The lookahead keeps `commit` a whole word, so `committed` and `commits` do not satisfy it.
JUSTIFIES = re.compile(
    r"^[ \t]*(?:[-*][ \t]+)?pending-jsref:[ \t]+"
    r"([0-9a-f]{40})[ \t]+is an unmerged app commit(?![0-9a-zA-Z_])",
    re.IGNORECASE,
)

FULL_SHA = re.compile(r"[0-9a-f]{40}")

EXAMPLE = (
    'Pending-jsRef: {sha} is an unmerged app commit; '
    "it moves to app main when this change lands."
)


def check(body: str, sha: str) -> tuple[bool, str]:
    """Return (justified, message) for `sha` against the pull request body."""
    target = sha.strip().lower()
    if not FULL_SHA.fullmatch(target):
        return False, f"JS_REF is not a full app commit hash on app main: {sha}"
    read: list[str] = []
    for raw in body.splitlines():
        line = raw.rstrip("\r")
        if "pending-jsref" not in line.lower():
            continue
        match = JUSTIFIES.match(line)
        if match is not None and match.group(1).lower() == target:
            return True, f"the body justifies {target} as an unmerged app commit"
        read.append(line.strip())
    if read:
        return False, (
            f"the Pending-jsRef line must name this commit in full and state that it is unmerged, "
            f"for example \"{EXAMPLE.format(sha=target)}\". Read: "
            + " | ".join(read[:3])
        )
    return False, (
        f"the body carries no Pending-jsRef line; add one dedicated line, for example "
        f"\"{EXAMPLE.format(sha=target)}\""
    )


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print("usage: check_pending_jsref.py <full-sha>   (the pull request body on stdin)")
        return 2
    justified, message = check(sys.stdin.read(), argv[1])
    print(message)
    return 0 if justified else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
