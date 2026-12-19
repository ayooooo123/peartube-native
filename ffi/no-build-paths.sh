#!/bin/sh
# Fails when a published artifact holds a path of the machine that built it:
#
#   sh ffi/no-build-paths.sh <artifact> <prefix>...
#
#   prefix   a build path that --remap-path-prefix / -ffile-prefix-map must have rewritten
#            (build.sh passes $HOME, the workspace and $CARGO_HOME)
#
# It looks for those prefixes, not for any "/Users/" or "/home/" text: the engine's log
# redaction (src/diagnostics.rs) matches those words on purpose, so they are code, not leaks.
set -eu

usage='usage: no-build-paths.sh <artifact> <prefix>...'
artifact=${1:?$usage}
shift
[ "$#" -gt 0 ] || { echo "$usage" >&2; exit 2; }

for prefix in "$@"; do
  # An empty or root prefix matches every path: the caller passed a wrong one.
  case "$prefix" in
    '' | /) echo "no-build-paths.sh: refusing prefix '$prefix'" >&2; exit 2 ;;
  esac
  if strings "$artifact" | grep -Fq -- "$prefix"; then
    echo "$artifact: contains a build-machine path under $prefix" >&2
    strings "$artifact" | grep -F -- "$prefix" | head -n 5 >&2
    exit 1
  fi
done
