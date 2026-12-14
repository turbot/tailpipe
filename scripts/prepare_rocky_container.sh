#!/bin/sh
# This is a script to install dependencies/packages and the tailpipe binary in the Rocky Linux 8 container.
# Rocky Linux 8 is the floor system (glibc 2.28). Used in release smoke tests.

set -e

# update dnf and install required packages
# (--allowerasing lets a full curl replace curl-minimal, as the other RHEL-family scripts do)
yum install -y tar gzip ca-certificates jq curl --allowerasing

# Extract the tailpipe binary
tar -xzf /artifacts/linux.tar.gz -C /usr/local/bin

# Make the binary executable
chmod +x /usr/local/bin/tailpipe

# Make the scripts executable
chmod +x /scripts/smoke_test.sh

echo "Rocky Linux container preparation completed successfully"
