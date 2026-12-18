OUTPUT_DIR?=/usr/local/bin
PACKAGE_NAME          := github.com/turbot/tailpipe

GOLANGCI_LINT_VERSION ?= v2.15.0

# Bare `make` builds (README's build step), whatever target comes first in this file.
.DEFAULT_GOAL := build

# The PR test's checks that need no cloud account, the same as the lint job, the unit tests and the acceptance suite of
# .github/workflows/test-pr.yml.
.PHONY: test-pr
test-pr: lint test test-acceptance

.PHONY: lint
lint:
	go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION) run --timeout=10m

.PHONY: test
test:
	go test -count=1 -timeout 30s ./...

# The acceptance suite, against a tailpipe built from this checkout into a temporary folder (not `make build`, which
# installs into OUTPUT_DIR). tests/acceptance/run-local.sh installs the chaos and aws plugins from the public registry into
# another temporary folder, so it needs network access but no cloud account. It also needs the bats submodules
# (`git submodule update --init`), jq, node, npm and npx.
.PHONY: test-acceptance
test-acceptance:
	bin=$$(mktemp -d) && trap 'rm -rf "$$bin"' EXIT && \
	go build -o "$$bin/tailpipe" . && \
	PATH="$$bin:$$PATH" TAILPIPE_UPDATE_CHECK=false tests/acceptance/run-local.sh

# sed 's/[\/_]/-/g': Replaces both slashes (/) and underscores (_) with hyphens (-).
# sed 's/[^a-zA-Z0-9.-]//g': Removes any character that isn’t alphanumeric, a dot (.), or a hyphen (-).
# This is to ensure that the branch name is a valid semver pre-release identifier.
.PHONY: build
build:
	$(eval TIMESTAMP := $(shell date +%Y%m%d%H%M%S))
	$(eval GIT_BRANCH := $(shell git rev-parse --abbrev-ref HEAD | sed 's/[\/_]/-/g' | sed 's/[^a-zA-Z0-9.-]//g'))

	go build -o $(OUTPUT_DIR) -ldflags "-X main.version=0.0.0-dev-$(GIT_BRANCH).$(TIMESTAMP)" .

# A release build with nothing published, as the release system builds it: goreleaser, and the goreleaser file of this machine's
# OS and architecture (.goreleaser.darwin.yml on a Mac; on Linux .goreleaser.linux-amd64.yml or .goreleaser.linux-arm64.yml, built
# in the manylinux_2_28 image by scripts/manylinux-go.sh, so it needs Docker and a Linux Go of the version go.mod's toolchain line
# names). It needs goreleaser v2.20.3, the version the release system installs. The files land in dist/.
# Usage: make release-dry-run [RELEASE_CONFIG=.goreleaser.linux-arm64.yml]
HOST_OS        := $(shell uname -s | tr '[:upper:]' '[:lower:]')
HOST_ARCH      := $(subst aarch64,arm64,$(subst x86_64,amd64,$(shell uname -m)))
RELEASE_CONFIG ?= $(if $(filter darwin,$(HOST_OS)),.goreleaser.darwin.yml,.goreleaser.linux-$(HOST_ARCH).yml)

.PHONY: release-dry-run
release-dry-run:
	@command -v goreleaser >/dev/null || { echo "goreleaser is not installed (the release system uses v2.20.3)" >&2; exit 1; }
	GOTOOLCHAIN=local goreleaser release --clean --skip=validate,publish,announce --snapshot --config=$(RELEASE_CONFIG)

# Runs the Linux distro install test (.github/workflows/test-shipped.yml) against a released version.
# The release router starts the same workflow after each release.
# Usage: make test-shipped VERSION=v1.0.0
.PHONY: test-shipped
test-shipped:
	@test -n "$(VERSION)" || { echo "VERSION is required, for example: make test-shipped VERSION=v1.0.0" >&2; exit 1; }
	gh workflow run test-shipped.yml -f version=$(VERSION)

# The Linux amd64 build the acceptance workflow (.github/workflows/11-test-acceptance.yaml) tests, made as the release makes it.
.PHONY: release-acceptance
release-acceptance:
	$(MAKE) release-dry-run RELEASE_CONFIG=.goreleaser.linux-amd64.yml
