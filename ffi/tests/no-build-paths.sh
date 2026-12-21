#!/bin/sh
# Table test for ffi/no-build-paths.sh: run as `sh ffi/tests/no-build-paths.sh`.
set -eu

check="$(cd "$(dirname "$0")/.." && pwd)/no-build-paths.sh"
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT

home=/home/runner
workspace=$home/work/peartube-native
cargo_home=$home/.cargo
failed=0

# What a remapped engine library keeps: the redaction patterns' words, std's /rustc/ paths
# and remapped sources.
z='\0\0\0\0'
clean="$z/Users/$z/home/$z/rustc/0123456789abcdef/library/core/src/panic.rs$z~/src/peartube-native/src/app.rs$z"

# <name> <expected exit> <extra string or ''>
case_() {
  printf "$clean%s$z" "$3" > "$dir/$1"
  set +e
  sh "$check" "$dir/$1" "$home" "$workspace" "$cargo_home" 2> "$dir/$1.err"
  got=$?
  set -e
  if [ "$got" -ne "$2" ]; then
    echo "FAIL $1: exit $got, want $2" >&2
    cat "$dir/$1.err" >&2
    failed=1
  else
    echo "ok $1"
  fi
}

case_ redaction-words-only 0 ''
case_ workspace-source 1 "$workspace/peartube-native/src/app.rs"
case_ cargo-registry 1 "$cargo_home/registry/src/index.crates.io-6f17d22bba15001f/tokio-1.0.0/src/lib.rs"
case_ home-file 1 "$home/build/tmp/cc-out.o"

printf "$clean" > "$dir/empty-prefix"
set +e
sh "$check" "$dir/empty-prefix" "" 2> /dev/null
got=$?
set -e
if [ "$got" -ne 2 ]; then
  echo "FAIL empty-prefix: exit $got, want 2" >&2
  failed=1
else
  echo "ok empty-prefix"
fi

exit "$failed"
