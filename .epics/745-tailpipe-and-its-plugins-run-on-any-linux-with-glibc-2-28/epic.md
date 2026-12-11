---
kind: fleet/epic
title: Tailpipe and its plugins run on any Linux with glibc 2.28
owner: e-gineer
issue: 745
rank: 1
---

## Outcome

A person can install Tailpipe and any Turbot Tailpipe plugin on any Linux with glibc 2.28 or
later, for example Rocky Linux 8, RHEL 9, Amazon Linux 2023 or Ubuntu 22.04, and on macOS. It
works the first time. Plugins are pure Go, so they are static binaries that need no glibc. Each
binary is built with the patched Go version its repo pins. Each release proves this before it is
published, so a build change can not break an install again without someone seeing it first.

## Done when

- The Linux binaries (amd64 and arm64) of the latest Tailpipe release need glibc 2.28 or older,
  and GLIBCXX 3.4.25 or older (the C++ runtime of Rocky Linux 8), read from the released binaries.
- The Linux binaries (amd64 and arm64) of the latest Powerpipe release meet the same two limits.
- The Linux binaries of the latest core, aws, azure and gcp plugin releases are statically linked.
  Each one reports the Go version its repo pins, and that version was the newest patch of its Go
  line on the day of the release.
- The post-release distro check of a Tailpipe release passes on Rocky Linux 8, a RHEL 9 family
  system, Amazon Linux 2023 and the Ubuntu LTS releases it names. Each job runs the version its
  name says, with the latest core plugin installed fresh.
- A custom table read from CSV files, and one read from JSONL files, give the same rows, values
  and column types with the new Tailpipe and core plugin as with Tailpipe v0.10.1 and core v0.2.11.
  The test files use each CSV and JSONL format option the docs list.
- Tailpipe v0.10.1 with the new core plugin stops a CSV or JSONL custom table collection with a
  message that names the Tailpipe version it needs, and its other tables still collect.
- The new Tailpipe still collects a JSONL table from a plugin built on the old SDK (the gcp
  billing report table of gcp v0.6.1).
- A Tailpipe or Powerpipe release whose Linux binary needs a glibc newer than 2.28 stops before
  anything is published.
- A core, aws, azure or gcp release whose Linux binary is not static, or was built with a Go
  version other than the one its repo pins, stops before anything is published.
- The Linux binaries of the latest github, apache, nginx, pipes and chaos plugin releases are
  statically linked too.
- No Tailpipe or Powerpipe release is built in the Turbot-made cross-compile image
  (`ghcr.io/turbot/goreleaser-cross`).

## Already decided

- The Linux floor for the Tailpipe and Powerpipe CLIs is glibc 2.28, with the C++ runtime of
  RHEL 8 (GLIBCXX 3.4.25). This adds the RHEL 8 family to the systems we support.
- Linux CLI builds run in the PyPA `manylinux_2_28` image (AlmaLinux 8, GCC 14), pinned by digest.
  No release uses a build image that Turbot makes and maintains.
- Plugins are pure Go: cgo is off in their release builds, and the plugin SDK does not link DuckDB.
- CSV (`delimited`) and JSONL conversion moves from the plugin SDK into the CLI. The CLI reads
  the raw files with its own DuckDB and the same format options users write today.
- Compatibility: the new CLI still accepts already-converted JSONL from plugins on the old SDK.
  The CLI tells the plugin, in the collect request, that it converts CSV and JSONL itself. A plugin
  on the new SDK that does not get this from the CLI stops a CSV or JSONL collection with an error
  that names the Tailpipe version it needs. Its other tables work as before.
- Release order: the SDK first, then the CLI that converts, then core and gcp. aws and azure use
  neither format, so they may release after the SDK. Then the CLI raises its minimum core plugin
  version to the first pure-Go core.
- Each release is built with the exact Go version its repo pins, the newest patch of the Go line.
  Never a Go version that the toolchain picks without being asked, from the module's `go` line.
- The five plugins the fleet does not serve yet (github, apache, nginx, pipes, chaos) release
  nothing until they are on the fleet and on the new SDK.
- No DuckDB version changes in this epic: the CLI stays on the DuckDB it uses today.

## The fleet may decide

- Anything this brief leaves open, with the PR's review as the veto.

## Kept for a person

- Nothing is kept for a person.

## Out of scope

- DuckDB 2.0 and the move off the archived Go driver: a later piece of work, not tracked yet.
- Flowpipe's build (it needs glibc 2.29 today) and Steampipe (its binaries are static already).
- The MCP servers.
- Community plugins: on the old SDK they keep working with the new CLI. They move when their
  authors take the new SDK.
