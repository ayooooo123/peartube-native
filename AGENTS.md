# Agent notes

Read [docs/code-rules.md](docs/code-rules.md) before you change code. Other pages: see "Documentation" in [README.md](README.md).

## Pins

- `JS_REF`: the app commit that this port must match. The app is the reference, so when Rust and JS differ, Rust is wrong or [PARITY.md](PARITY.md) names the difference. To move the pin, follow "How to bump JS_REF" in PARITY.md.
- Port a behavior and update its PARITY.md row in the same change. Never run `node fixtures/gen/check.mjs --write` only to silence a difference.
- `STACK.lock`: the sibling crate commits that CI and releases build. A sibling change reaches CI only after you push it, run `sh ffi/stack-lock.sh` and commit `STACK.lock`.

## Checks (from CI)

The siblings and the app must be checked out beside this repository ([docs/testing.md](docs/testing.md)).

```sh
node fixtures/gen/check.mjs
sh ffi/tests/no-build-paths.sh
cargo metadata --locked --format-version 1 > /dev/null
cargo fmt --check -p peartube-native -p peartube-native-ffi
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --no-fail-fast -- --include-ignored --test-threads=1
ast-grep test
python3 scripts/ci/ast_grep_changed.py --base origin/main
python3 scripts/ci/test_guard.py --base origin/main
```

- Keep `--test-threads=1`. On a machine without LAN multicast, add the `--skip` list from `.github/workflows/ci.yml`.
- `--workspace` does not include `crates/peartube-bt` and `crates/peartube-torrent`. Pass `--manifest-path`; docs/testing.md has the commands.

## Traps

- FFI boundary: the C ABI is only the `pt_*` functions in `ffi/include/peartube_native.h`, and the main crate forbids `unsafe`. A change to a signature, a status code or a callback contract must raise `PT_ABI_VERSION`. The app pins FFI releases by commit and hash: see [ffi/README.md](ffi/README.md).
- `src/lib.rs` includes README.md as the crate docs. Give each code block there a language (`sh`, `text`), or `cargo test` compiles it as Rust.
