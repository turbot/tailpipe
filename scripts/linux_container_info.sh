#!/bin/sh
# This is a script to get the information about the linux container.
# Used in release smoke tests.
#
# Usage: linux_container_info.sh [<ID> <VERSION_ID>]
# With an ID and a VERSION_ID (as /etc/os-release spells them, for example `ubuntu 22.04` or `rocky 8`),
# it fails unless the container is that system, so a job never tests a different release from the one
# its name says. VERSION_ID may be the major version alone: `rocky 8` matches Rocky Linux 8.10.

uname -a # uname information
cat /etc/os-release # OS version information
ldd --version # glibc version information

if [ $# -eq 0 ]; then
    exit 0
fi

if [ $# -ne 2 ]; then
    echo "usage: $0 [<ID> <VERSION_ID>]" >&2
    exit 2
fi

# read /etc/os-release in a subshell so its variables do not leak into this script
actual_id=$(. /etc/os-release && echo "$ID")
actual_version=$(. /etc/os-release && echo "$VERSION_ID")

case "$actual_version" in
    "$2" | "$2".*) version_ok=1 ;;
    *) version_ok=0 ;;
esac

if [ "$actual_id" != "$1" ] || [ "$version_ok" != 1 ]; then
    echo "Expected $1 $2 but this container is $actual_id $actual_version" >&2
    exit 1
fi

echo "Container is $actual_id $actual_version, as expected"
