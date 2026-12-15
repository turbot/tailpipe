#!/bin/sh
# Fails unless the container runs the OS version its smoke test job names.
# Usage: check_os_version.sh <VERSION_ID>   (for example 22.04, 8 or 2023)
# VERSION_ID in /etc/os-release must equal the argument, or start with it followed by a dot
# (Rocky Linux 8 reports 8.10).
# Used in release smoke tests, so a job named for a version never runs a newer image.

set -e

expected="$1"
if [ -z "$expected" ]; then
    echo "usage: $0 <VERSION_ID>" >&2
    exit 2
fi

OS_RELEASE="${OS_RELEASE_FILE:-/etc/os-release}"
actual=$(. "$OS_RELEASE" && printf '%s' "$VERSION_ID")

case "$actual" in
    "$expected" | "$expected".*)
        echo "OS version $actual matches the expected $expected"
        ;;
    *)
        echo "OS version mismatch: the job names $expected but the container runs ${actual:-unknown}" >&2
        exit 1
        ;;
esac
