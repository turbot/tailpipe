#!/bin/sh
# This is a script to install dependencies/packages, create user, and assign necessary permissions in an Ubuntu container (22.04 and 24.04).
# Used in release smoke tests.

set -e

# update apt and install required packages
apt-get update
apt-get install -y tar ca-certificates jq gzip

# Extract the tailpipe binary
tar -xzf /artifacts/linux.tar.gz -C /usr/local/bin

# Make the binary executable
chmod +x /usr/local/bin/tailpipe

# Make the scripts executable
chmod +x /scripts/smoke_test.sh 