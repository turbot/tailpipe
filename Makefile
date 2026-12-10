OUTPUT_DIR?=/usr/local/bin
PACKAGE_NAME          := github.com/turbot/tailpipe
GOLANG_CROSS_VERSION  ?= gcc13-osxcross-20251006102018

# sed 's/[\/_]/-/g': Replaces both slashes (/) and underscores (_) with hyphens (-).
# sed 's/[^a-zA-Z0-9.-]//g': Removes any character that isn’t alphanumeric, a dot (.), or a hyphen (-).
# This is to ensure that the branch name is a valid semver pre-release identifier.
.PHONY: build
build:
	$(eval TIMESTAMP := $(shell date +%Y%m%d%H%M%S))
	$(eval GIT_BRANCH := $(shell git rev-parse --abbrev-ref HEAD | sed 's/[\/_]/-/g' | sed 's/[^a-zA-Z0-9.-]//g'))

	go build -o $(OUTPUT_DIR) -ldflags "-X main.version=0.0.0-dev-$(GIT_BRANCH).$(TIMESTAMP)" .

.PHONY: release-dry-run
release-dry-run:
	@docker run \
		--rm \
		-e CGO_ENABLED=1 \
		-v /var/run/docker.sock:/var/run/docker.sock \
		-v `pwd`:/go/src/tailpipe \
		-v `pwd`/../pipe-fittings:/go/src/pipe-fittings \
		-v `pwd`/../tailpipe-plugin-sdk:/go/src/tailpipe-plugin-sdk \
		-v `pwd`/../tailpipe-plugin-core:/go/src/tailpipe-plugin-core \
		-w /go/src/tailpipe \
		ghcr.io/turbot/goreleaser-cross:${GOLANG_CROSS_VERSION} \
		--clean --skip=validate --skip=publish --snapshot

# Runs the Linux distro install test (.github/workflows/test-shipped.yml) against a released version.
# The release router starts the same workflow after each release.
# Usage: make test-shipped VERSION=v1.0.0
.PHONY: test-shipped
test-shipped:
	@test -n "$(VERSION)" || { echo "VERSION is required, for example: make test-shipped VERSION=v1.0.0" >&2; exit 1; }
	gh workflow run test-shipped.yml -f version=$(VERSION)

.PHONY: release-acceptance
release-acceptance:
	@docker run \
		--rm \
		--platform=linux/arm64 \
		-e CGO_ENABLED=1 \
		-v /var/run/docker.sock:/var/run/docker.sock \
		-v `pwd`:/go/src/tailpipe \
		-v `pwd`/../pipe-fittings:/go/src/pipe-fittings \
		-v `pwd`/../tailpipe-plugin-sdk:/go/src/tailpipe-plugin-sdk \
		-v `pwd`/../tailpipe-plugin-core:/go/src/tailpipe-plugin-core \
		-w /go/src/tailpipe \
		ghcr.io/turbot/goreleaser-cross:${GOLANG_CROSS_VERSION} \
		--clean --skip=validate --skip=publish --snapshot --config=.acceptance.goreleaser.yml

