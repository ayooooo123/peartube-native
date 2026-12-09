#!/bin/sh
# Builds one pinned engine artifact for an `ffi-*` release:
#
#   sh ffi/build.sh <target> <out-dir>
#
#   target    android-arm64 | android-arm64-dev | android-armv7 | darwin-arm64
#             android-arm64-dev is the dev cargo profile, for the apps' debug builds
#   out-dir   receives the asset; nothing is written outside it and target/
#
# The release workflow runs this unchanged on ubuntu-latest and macos-latest
# (.github/workflows/release-ffi.yml); ffi/README.md lists the assets.
set -eu

usage='usage: build.sh <android-arm64|android-arm64-dev|android-armv7|darwin-arm64> <out-dir>'
target=${1:?$usage}
mkdir -p "${2:?$usage}"
out=$(cd "$2" && pwd)
repo=$(cd "$(dirname "$0")/.." && pwd)

# rustc separates CARGO_ENCODED_RUSTFLAGS arguments with 0x1f.
us=$(printf '\037')
cargo_home=${CARGO_HOME:-$HOME/.cargo}
# No build-machine paths in panic messages or debug info: the libraries are published.
workspace=$(dirname "$repo")
remap="--remap-path-prefix=$HOME=~"
remap="$remap${us}--remap-path-prefix=$workspace=~/src"
remap="$remap${us}--remap-path-prefix=$cargo_home/registry=~/.cargo/registry"
remap="$remap${us}--remap-path-prefix=$cargo_home/git=~/.cargo/git"
c_remap="-ffile-prefix-map=$HOME=~ -ffile-prefix-map=$workspace=~/src -ffile-prefix-map=$cargo_home=~/.cargo"

# Builds for one hyphenated triple need that triple's dashes as underscores in
# CC_/CXX_/AR_ and upper-cased in CARGO_TARGET_<triple>_LINKER.
env_name() { printf '%s' "$1" | tr '-' '_'; }
var_name() { printf '%s' "$1" | tr 'a-z-' 'A-Z_'; }

# Release assets use the engine profile (Cargo.toml); the dev asset matches a debug app build.
profile=engine
case "$target" in
  android-arm64-dev) profile=dev ;;
esac
# cargo writes the dev profile to target/<triple>/debug.
dir=$([ "$profile" = dev ] && echo debug || echo "$profile")

neon_flag="${us}--cfg${us}chacha20_force_neon"
target_flag=""
case "$target" in
  android-arm64|android-arm64-dev|android-armv7)
    case "$target" in
      android-armv7)
        triple=armv7-linux-androideabi
        cc=armv7a-linux-androideabi29-clang
        bindgen_target=armv7a-linux-androideabi29
        # Pin ARMv7-A + Thumb + NEON at API 29 (matching android/tv/build.gradle.kts minSdk=29)
        # so cc-rs cannot fall back to ARMv4t / API 21 (which breaks ring's x25519-asm-arm.S)
        # and libc++ stays off API 30's pthread_cond_clockwait.
        target_flag="--target=armv7a-linux-androideabi29 -march=armv7-a -mthumb -mfpu=neon "
        neon_flag=""
        # Omit --pack-dyn-relocs=relr on 32-bit API 29 (matching android/tv/build.gradle.kts)
        # so the library never emits standard DT_RELR, which Android 10's linker rejects.
        # Pin DT_SONAME because rustc omits -soname for cdylib targets and Android API 23+ honors DT_NEEDED literally.
        rustflags="-Clink-arg=-Wl,-soname,libpeartube_native_ffi.so,-z,max-page-size=16384,--icf=all,--gc-sections"
        ;;
      *)
        triple=aarch64-linux-android
        cc=aarch64-linux-android29-clang
        bindgen_target=aarch64-linux-android29
        # Explicitly pin --target=aarch64-linux-android29 on Android so compiler-cache shims
        # (whose basename is not *android29-clang*) cannot let cc-rs downgrade __ANDROID_API__ to 21.
        target_flag="--target=aarch64-linux-android29 "
        # Android 15 devices use 16 KiB pages; fold identical drop glue/stubs and pack relocs
        # (matching android/app/build.gradle.kts).
        rustflags="-Clink-arg=-Wl,-z,max-page-size=16384,--icf=all,--gc-sections,--pack-dyn-relocs=relr"
        ;;
    esac
    asset=peartube_native_ffi-$target.so

    ndk=${ANDROID_NDK_HOME:-}
    if [ -z "$ndk" ]; then
      sdk=${ANDROID_HOME:-${ANDROID_SDK_ROOT:-$HOME/Library/Android/sdk}}
      ndk=$(ls -d "$sdk"/ndk/* 2>/dev/null | sort -V | tail -n 1)
    fi
    if [ -z "$ndk" ] || [ ! -d "$ndk/toolchains/llvm/prebuilt" ]; then
      echo "no Android NDK: set ANDROID_NDK_HOME (nothing under \$ANDROID_HOME/ndk)" >&2
      exit 1
    fi
    # The NDK ships one host toolchain: darwin-x86_64 (Rosetta on arm Macs) or linux-x86_64.
    case $(uname -s) in
      Darwin) host=darwin-x86_64 ;;
      *) host=linux-x86_64 ;;
    esac
    bin=$ndk/toolchains/llvm/prebuilt/$host/bin
    [ -x "$bin/$cc" ] || { echo "no $cc under $ndk" >&2; exit 1; }

    name=$(env_name "$triple")
    export "CARGO_TARGET_$(var_name "$triple")_LINKER=$bin/$cc"
    export "CC_$name=$bin/$cc" "CXX_$name=$bin/$cc++" "AR_$name=$bin/llvm-ar"
    # bindgen (rocksdb) parses headers with its own clang: without the NDK sysroot it reads the host's /usr/include.
    export "BINDGEN_EXTRA_CLANG_ARGS_$name=--sysroot=$ndk/toolchains/llvm/prebuilt/$host/sysroot --target=$bindgen_target"
    strip=$bin/llvm-strip
    built=$repo/target/$triple/$dir/libpeartube_native_ffi.so
    ;;
  darwin-arm64)
    triple=aarch64-apple-darwin
    asset=peartube_native_ffi-darwin-arm64.dylib
    # Match desktop/bundle.sh's LSMinimumSystemVersion (13.0) so ld emits chained fixups
    # and properly 8-byte-aligns LC_SYMTAB.stroff even when nindirectsyms is odd.
    export MACOSX_DEPLOYMENT_TARGET=13.0
    # The host loads it from the app bundle as lib<name>.dylib, under @rpath.
    rustflags="-Clink-arg=-Wl,-install_name,@rpath/libpeartube_native_ffi.dylib,-dead_strip"
    built=$repo/target/$triple/$dir/libpeartube_native_ffi.dylib
    ;;
  *)
    echo "unsupported target $target (android-arm64 | android-arm64-dev | android-armv7 | darwin-arm64)" >&2
    exit 1
    ;;
esac

# These flags replace .cargo/config.toml's, so aarch64 targets repeat chacha20_force_neon.
export CARGO_ENCODED_RUSTFLAGS="$rustflags$neon_flag${us}$remap"
# RocksDB's own release builds pass -fno-rtti (its CMake default) and its code asks for no
# type information without ROCKSDB_USE_RTTI; librocksdb-sys leaves the compiler's default on,
# which is 0.2 MB of type records nothing reads. Remap C/C++ file/debug prefixes too so
# unstripped dev assets (e.g. android-arm64-dev) never embed build-machine paths.
export "CFLAGS_$(env_name "$triple")=${target_flag}$c_remap"
export "CXXFLAGS_$(env_name "$triple")=${target_flag}-fno-rtti $c_remap"
# Only the shared library is asked for. Cargo skips LTO for a target that also emits an rlib
# (ffi/Cargo.toml keeps `rlib` for tests/abi.rs), so `cargo build` would link the release
# asset without the profile's LTO. --target-dir: with CARGO_TARGET_DIR set, cargo built
# elsewhere and the steps below packaged whatever an earlier build left in target/.
cargo rustc --manifest-path "$repo/Cargo.toml" --target-dir "$repo/target" -p peartube-native-ffi \
  --lib --crate-type cdylib --profile "$profile" --target "$triple"

# The asset's whole ABI is eight pt_ functions (v1 + v2 bytes API). Reads nm's defined, exported
# symbols and fails on any other count or name: a dependency that exports C symbols of its own
# (the Soulseek client does, for its addon) would have them exported from this library too.
only_pt_exports() {
  awk -v asset="$asset" '
    { count++; if ($NF !~ /^_?pt_/) other = other " " $NF }
    END {
      if (count == 8 && other == "") exit 0
      print asset ": exports are not the eight pt_ symbols alone (" count " symbols;" other ")" > "/dev/stderr"
      exit 1
    }'
}

# A released asset is frozen: fail the build rather than publish a wrong one.
case "$target" in
  android-arm64|android-arm64-dev|android-armv7)
    "$strip" --strip-unneeded -o "$out/$asset" "$built"
    "$bin/llvm-readelf" -l "$out/$asset" | grep -Eq '^  LOAD .*0x4000$' ||
      { echo "$asset: LOAD segments are not 16 KiB aligned" >&2; exit 1; }
    if [ "$target" = android-armv7 ]; then
      if "$bin/llvm-readelf" -d "$out/$asset" | grep -Eq '\(RELR\)'; then
        echo "$asset: contains DT_RELR (unsupported on Android API 29)" >&2
        exit 1
      fi
      "$bin/llvm-readelf" -d "$out/$asset" | grep -Eq '\(SONAME\).*\[libpeartube_native_ffi\.so\]$' ||
        { echo "$asset: DT_SONAME is not libpeartube_native_ffi.so" >&2; exit 1; }
    fi
    "$bin/llvm-nm" -D --defined-only "$out/$asset" | only_pt_exports
    ;;
  darwin-arm64)
    # Local symbols are a third of the linked file and nothing reads them: the six pt_ exports stay.
    # strip drops the linker's ad hoc signature, which arm64 macOS needs to load the library.
    strip -x -o "$out/$asset" "$built"
    codesign --force --sign - "$out/$asset"
    [ "$(otool -D "$out/$asset" | sed -n 2p)" = "@rpath/libpeartube_native_ffi.dylib" ] ||
      { echo "$asset: install name is not @rpath/libpeartube_native_ffi.dylib" >&2; exit 1; }
    nm -gU "$out/$asset" | only_pt_exports
    stroff=$(otool -l "$out/$asset" | awk '/stroff/ { print $2; exit }')
    [ -n "$stroff" ] && [ $((stroff % 8)) -eq 0 ] ||
      { echo "$asset: LC_SYMTAB stroff ($stroff) is not 8-byte aligned" >&2; exit 1; }
    ;;
esac

# Home paths must not reach a published artifact.
if strings "$out/$asset" | grep -Eq '/(Users|home)/'; then
  echo "$asset: contains a build-machine path" >&2
  strings "$out/$asset" | grep -E '/(Users|home)/' | head -n 5 >&2
  exit 1
fi

echo "$out/$asset: $(wc -c < "$out/$asset" | tr -d ' ') bytes, $triple"
