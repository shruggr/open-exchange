#!/usr/bin/env bash
# Open Exchange as ONE executable (plan-go-host-g3-g5.md G5(c)): the build from the sibling worktrees on `next`,
# nothing tagged or published.
#
#   host-go/scripts/build.sh [<goos>/<goarch> ...]       default: this machine's
#
# 1. skein (SKEIN_DIR, default ../wt-skein-next beside this repository): the wasm kernel built
#    (kernel-zig: zig build web --release), then skein's own host-go/scripts/build.sh for this machine, which copies
#    the kernel and the default image into skein's module for go:embed (gitignored copies there) — the `replace`d
#    module needs them to compile.
# 2. The swap app's program: apps/swap/bin/config.wasm built (zig build bin); said when it differs from the
#    committed file. apps/swap/www is used as committed (scripts/www.sh only when the pages change).
# 3. The images packed: go run ./scripts/pack over ../image → embedded/images.bundle (skein's loader's output: the
#    git objects and each image's root and app CIDs, printed).
# 4. cmd/open-exchange built per target into host-go/bin/open-exchange-<goos>-<goarch>[.exe], stripped, cgo on
#    (wasmtime's static library and SQLite are C): this machine's own target with its C compiler, every other with
#    `zig cc` (mise's zig) — Linux against glibc 2.28, Windows against MinGW — and zig's libunwind; version
#    <Open Exchange commit>+<skein commit>.
# 5. This machine's binary run (`version`): it must carry the kernel built in step 1.
#
# Prints each target's result and size; exits non-zero when any step or target failed.
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"   # host-go/
OX="$(cd "$HERE/.." && pwd)"
SKEIN="$(cd "${SKEIN_DIR:-$OX/../wt-skein-next}" && pwd)"
OUT="$HERE/bin"

echo "== skein: $SKEIN ($(git -C "$SKEIN" describe --always --dirty))"
(cd "$SKEIN/kernel-zig" && mise exec -- zig build web --release) || { echo "build.sh: the kernel did not build" >&2; exit 1; }
"$SKEIN/host-go/scripts/build.sh" >/dev/null || { echo "build.sh: skein's host-go/scripts/build.sh failed" >&2; exit 1; }
KSUM="$(sha256sum "$SKEIN/kernel-zig/zig-out/web/skein-kernel.wasm" | cut -d' ' -f1)"
echo "kernel sha256:$KSUM (copied into skein's kernelwasm; the default image into imagesdefault)"

echo "== the swap app's program (zig build bin)"
(cd "$OX" && mise exec -- zig build bin) || { echo "build.sh: zig build bin failed" >&2; exit 1; }
if git -C "$OX" diff --quiet -- apps/swap/bin/config.wasm; then
  echo "apps/swap/bin/config.wasm: as committed"
else
  echo "apps/swap/bin/config.wasm: DIFFERS from the committed file (the images below pack the file as built)"
fi

echo "== the images (go run ./scripts/pack)"
(cd "$HERE" && mise exec -- go run ./scripts/pack -images "$OX/image" -out embedded/images.bundle) || { echo "build.sh: pack failed" >&2; exit 1; }

NATIVE="$(cd "$HERE" && mise exec -- go env GOOS)/$(cd "$HERE" && mise exec -- go env GOARCH)"
TARGETS=("$@")
[[ ${#TARGETS[@]} -eq 0 ]] && TARGETS=("$NATIVE")
VERSION="$(git -C "$OX" describe --always --dirty 2>/dev/null || echo dev)+$(git -C "$SKEIN" describe --always --dirty 2>/dev/null || echo dev)"
ZIG="$(cd "$OX" && mise which zig 2>/dev/null || true)"
mkdir -p "$OUT"

declare -a SUMMARY
failed=0
for t in "${TARGETS[@]}"; do
  goos="${t%/*}" goarch="${t#*/}"
  exe="$OUT/open-exchange-$goos-$goarch"
  [[ "$goos" == windows ]] && exe="$exe.exe"
  cc="" ldflags=""
  if [[ "$t" != "$NATIVE" ]]; then
    case "$t" in
      linux/amd64) triple=x86_64-linux-gnu.2.28 ldflags=-lunwind ;;
      linux/arm64) triple=aarch64-linux-gnu.2.28 ldflags=-lunwind ;;
      windows/amd64) triple=x86_64-windows-gnu ldflags=-lunwind ;;
      darwin/amd64) triple=x86_64-macos ;;
      darwin/arm64) triple=aarch64-macos ;;
      *) echo "build.sh: $t: no cross C target known" >&2; SUMMARY+=("$t FAILED (unknown target)"); failed=1; continue ;;
    esac
    if [[ -z "$ZIG" ]]; then
      echo "build.sh: $t: no zig (mise) for the cross C compiler" >&2
      SUMMARY+=("$t FAILED (no zig)"); failed=1; continue
    fi
    cc="$ZIG cc -target $triple"
  fi
  echo "== $t${cc:+ (CC=$cc)}"
  if (cd "$HERE" && env CGO_ENABLED=1 GOOS="$goos" GOARCH="$goarch" ${cc:+"CC=$cc"} ${ldflags:+"CGO_LDFLAGS=$ldflags"} \
        mise exec -- go build -trimpath -ldflags "-s -w -X main.version=$VERSION" -o "$exe" ./cmd/open-exchange); then
    size="$(stat -c %s "$exe")"
    SUMMARY+=("$t built $exe $size bytes ($(( size / 1048576 )) MiB)")
  else
    SUMMARY+=("$t FAILED (see the output above)"); failed=1; continue
  fi
  if [[ "$t" == "$NATIVE" ]]; then
    out="$("$exe" version 2>&1)"; rc=$?
    echo "$out"
    if [[ $rc -ne 0 ]] || ! grep -q "kernel sha256:$KSUM " <<<"$out"; then
      SUMMARY+=("$t RUN FAILED: not the kernel sha256:$KSUM (exit $rc)"); failed=1
    else
      SUMMARY+=("$t ran: version printed, kernel sha256:$KSUM")
    fi
  fi
done

echo "== summary"
printf '%s\n' "${SUMMARY[@]}"
exit $failed
