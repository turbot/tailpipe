# Plan

The work in this repo. The other repos' issues (the SDK, the plugins, Powerpipe, the release system)
carry an `Epic:` line and are members of the epic; this plan names them only where an item here waits
on one.

## Area: cli-and-core

Title: Tailpipe CLI and the core plugin

The CLI converts CSV and JSONL files itself, so plugins need no DuckDB, and then requires the first
pure-Go core plugin.

## Area: release-and-checks

Title: Tailpipe build and release checks

How the Linux CLI is built and how each release is checked on real distros.

## Item: cli-converts-files

Issue: #748
Area: cli-and-core

## Item: min-core-version

Type: Task
Title: Tailpipe requires the first pure-Go core plugin
Area: cli-and-core
Depends-on: cli-converts-files
Depends-on: turbot/tailpipe-plugin-core#83 (released)

### What we want

Once the first static, pure-Go core plugin is released, Tailpipe raises the minimum core plugin version
it accepts to that release. A core plugin built before it, which links DuckDB and needs glibc 2.38, is
treated as out of date the way an older core is today.

### Why it matters

This is the last step of the brief's release order. It meets the "latest core plugin installed fresh"
part of the distro check, and moves existing installs off a core that does not start on RHEL 9, Amazon
Linux 2023, Ubuntu 22.04 or Debian 12.

### Success criteria

- A fresh install of the new Tailpipe installs a core plugin that is statically linked.
- With an older, DuckDB-linked core plugin installed, Tailpipe treats it as out of date and updates it
  to the pure-Go core, as it does for any core older than the minimum.
- The release that does this is published, and its changelog says which core plugin version it requires.

## Item: linux-build-manylinux

Type: Task
Title: Tailpipe's Linux binaries build for glibc 2.28
Area: release-and-checks

### What we want

The Linux release binaries (amd64 and arm64) are built in the PyPA `manylinux_2_28` image, one build per
architecture, each image pinned by digest, and macOS builds in an environment of its own. No release uses
the Turbot-made cross-compile image. The release settings tell the release system to stop any release
whose Linux binary needs a glibc newer than 2.28 or a GLIBCXX newer than 3.4.25, once it has that check.

### Why it matters

The v0.10.1 binary needs glibc 2.34 and does not start on RHEL 8 and its family. A test build in
`manylinux_2_28` with the DuckDB the CLI uses today needed only glibc 2.25 and passed the smoke test on
Rocky Linux 8 and 9 and Amazon Linux 2023. This item delivers the brief's glibc 2.28 binaries and its
no-Turbot-image rule. It is its own item because it lands only when the release system can build each OS
in its own environment, and its owner approves that.

### Success criteria

- The Linux binaries (amd64 and arm64) of the next Tailpipe release need glibc 2.28 or older and GLIBCXX
  3.4.25 or older, read from the released binaries.
- The next release's binary starts and prints its version on Rocky Linux 8 and on Amazon Linux 2023.
- The next release publishes the same macOS archives as before.
- No release, and no local release dry run, is built in the Turbot-made cross-compile image.
- A Linux binary that needs a glibc newer than 2.28 stops the release before anything is published.

### Out of scope

- Any change to the DuckDB version.

Question: Can Tailpipe's Linux build move now, that is, can the release system build each OS in its own environment?
Options: Arm it now; Keep it unarmed until the release system can. Recommendation: Keep it unarmed until the release system can.

**Left unarmed:** waits until the release system can build each OS in its own environment, a step epic 745 keeps for a person: @e-gineer

## Item: distro-check

Type: Task
Title: The post-release distro check covers Rocky Linux 8
Area: release-and-checks
Depends-on: linux-build-manylinux
Depends-on: turbot/tailpipe-plugin-core#83 (released)

### What we want

The post-release distro check gains a Rocky Linux 8 job, the floor system, and an Ubuntu 22.04 job beside
the Ubuntu 24 one; each Ubuntu job runs the Ubuntu version its name says instead of whatever the newest
image is. Every job
installs the Tailpipe version under test and the latest core plugin fresh, and runs the same smoke test.

### Why it matters

The check that failed on v0.10.1 does not cover the floor system, and its "Ubuntu 24" job pulls the
newest Ubuntu image, which is 26.04 now, so a pass says little about the version it names.

### Success criteria

- The check runs a Rocky Linux 8 job that installs the released Tailpipe and the latest core plugin and
  passes the smoke test.
- The check runs one job on Ubuntu 22.04 and one on Ubuntu 24.04, and each reports the version in its name.
- The check passes on Rocky Linux 8, a RHEL 9 family system, Amazon Linux 2023 and both Ubuntu releases
  for a release built on the floor.

## Brief coverage

- 1: linux-build-manylinux
- 2: none
- 3: none
- 4: distro-check, min-core-version
- 5: cli-converts-files
- 6: none
- 7: cli-converts-files
- 8: linux-build-manylinux
- 9: none
- 10: linux-build-manylinux
