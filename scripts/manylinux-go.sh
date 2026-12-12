#!/usr/bin/env bash
# The Go command of Tailpipe's Linux release builds. goreleaser runs it as the build's `tool` (.goreleaser.linux-*.yml), with the
# arguments and environment it would give `go`, and it runs the real `go` inside the PyPA manylinux_2_28 image the build names in
# MANYLINUX_IMAGE (pinned by digest). The Linux binary is linked against that image's glibc 2.28 and gcc, so it starts on
# every Linux with glibc 2.28 or later.
#
# The Go toolchain is the runner's own (the `toolchain` line of go.mod, which setup-go installs), mounted into the image: the
# image has no Go, and the binary reports the Go version the repo pins. GOTOOLCHAIN=local, set by the goreleaser file, makes a
# toolchain that is not that version a failure, never a download.
#
# On a machine that is not Linux, set MANYLINUX_GOROOT to the folder of a Linux Go release of that version.
set -euo pipefail

fail() { echo "manylinux-go: $*" >&2; exit 1; }

[ -n "${MANYLINUX_IMAGE:-}" ] || fail "MANYLINUX_IMAGE is not set: it names the manylinux_2_28 image, with its digest"
command -v docker >/dev/null || fail "docker is not installed: the Linux build runs in the manylinux_2_28 image"

if [ -n "${MANYLINUX_GOROOT:-}" ]; then
  goroot="$MANYLINUX_GOROOT"
else
  [ "$(uname -s)" = Linux ] || fail "this machine's Go is not for Linux: set MANYLINUX_GOROOT to a Linux Go release's folder"
  goroot="$(go env GOROOT)"
fi
[ -x "$goroot/bin/go" ] || fail "$goroot/bin/go is not a Go command"

# The folders the image reads and writes, mounted at the same path as on the host so every path the build prints stays true.
modcache="$(go env GOMODCACHE)"
gocache="$(go env GOCACHE)"
mkdir -p "$modcache" "$gocache"

args=(run --rm --user "$(id -u):$(id -g)"
  -v "$PWD:$PWD" -w "$PWD"
  -v "$goroot:$goroot:ro"
  -v "$modcache:$modcache" -v "$gocache:$gocache"
  -e "GOROOT=$goroot" -e "GOMODCACHE=$modcache" -e "GOCACHE=$gocache"
  -e HOME=/tmp -e GOPATH=/tmp/go
  # go build stamps the git revision; git refuses a checkout it thinks another user owns, which a mounted folder can look like.
  -e GIT_CONFIG_COUNT=1 -e GIT_CONFIG_KEY_0=safe.directory -e "GIT_CONFIG_VALUE_0=$PWD")

# What goreleaser sets for the build (GOOS, GOARCH, CGO_ENABLED, CC, CXX, GOFLAGS, GOTOOLCHAIN ...). Never the host's PATH, HOME
# or GOROOT, which name programs and folders the image does not have.
while IFS= read -r name; do
  case "$name" in
    GOROOT | GOMODCACHE | GOCACHE | GOPATH | GOENV | GOBIN | GOTMPDIR) ;;
    GO[A-Z0-9_]* | CGO_[A-Z0-9_]* | CC | CXX | AR) args+=(-e "$name") ;;
  esac
done < <(compgen -e)

exec docker "${args[@]}" "$MANYLINUX_IMAGE" "$goroot/bin/go" "$@"
