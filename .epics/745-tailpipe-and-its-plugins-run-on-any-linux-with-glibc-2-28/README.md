# Design notes: Tailpipe and its plugins run on any Linux with glibc 2.28

These notes give the reasons, the numbers and the design behind `epic.md`. Every figure here
was measured on 2026-12-11 from published release binaries or from a test build. Nothing is
taken from memory.

## 1. What went wrong

The v0.10.1 post-release distro check failed on CentOS Stream 9 and Amazon Linux 2023. The
CLI itself started. It failed when it installed the latest core plugin:

```
tailpipe query "SELECT 1"
  -> installs core@latest (v0.2.11, released 2026-12-09)
  -> core: version `GLIBC_2.38' not found
           version `GLIBCXX_3.4.30' not found
```

### Why a binary needs a glibc version

When a C or C++ program is linked, the linker writes down the version of each glibc function
it uses. That version comes from the glibc **on the build machine**. At start-up, the loader
refuses to run the binary if the system's glibc is older.

Worked example: `fmod` is in every glibc. But glibc 2.38 added a new version of it.

```
built on glibc 2.38 or newer  ->  binary needs fmod@GLIBC_2.38  ->  fails on RHEL 9 (2.34)
built on glibc 2.28           ->  binary needs fmod@GLIBC_2.2.5 ->  runs everywhere
```

libstdc++ works the same way (`GLIBCXX_3.4.x`). A pure Go binary built with cgo off links no C
library, so it needs no glibc at all.

### Why the plugins need glibc

The plugins link DuckDB (C++) through cgo. The plugin SDK uses DuckDB in one place only: it
converts `delimited` (CSV) and `jsonl` files to JSONL with `read_csv` and `read_json`. Only core
(custom tables) and gcp (the billing report table) use those formats. But every plugin links the
SDK's table package, so every plugin links DuckDB.

### How it got worse

Plugins are built by the shared publish workflow in `turbot/steampipe-workflows`. Its cgo path
runs `goreleaser-cross` pinned by digest. On 2026-03-16 that pin moved from v1.24 to v1.26.
The v1.26 image has a newer glibc, so plugins built in it need glibc 2.38. The 2026-12-09
releases were built in it.

| Plugin | Version | Built | Needs (amd64) |
|---|---|---|---|
| core | 0.2.11 | 2026-12-09 | GLIBC 2.38, GLIBCXX 3.4.30 |
| aws | 0.14.3 | 2026-12-09 | GLIBC 2.38, GLIBCXX 3.4.30 |
| azure | 0.6.4 | 2026-12-09 | GLIBC 2.38, GLIBCXX 3.4.30 |
| gcp | 0.6.1 | 2026-12-09 | GLIBC 2.38, GLIBCXX 3.4.30 |
| apache | 0.3.1 | 2025-07-28 | GLIBC 2.29 |
| nginx | 0.3.1 | 2025-07-28 | GLIBC 2.29 |
| pipes | 0.4.2 | 2025-07-28 | GLIBC 2.29 |
| github | 0.5.1 | 2025-09-23 | GLIBC 2.29 |
| chaos | 0.2.3 | 2025-03-18 | static (no cgo) |

### The Go version problem

The image at that pin has Go 1.25.5. The plugins' `go.mod` says `go 1.26.0`. When the local Go is
older than the `go` line, Go downloads **exactly** that version. So core, aws, azure and gcp
were built with go1.26.0. That misses the security fixes in the twelve 1.26 patch releases
since then. `govulncheck` in binary mode finds 53 standard library functions with known
vulnerabilities in core 0.2.11 (present, not triaged), against 6 in the CLI (go1.26.11). The
`setup-go` step in the workflow runs on the host and never reaches the build container.

### The CLI has had this problem before

| Binary | Version | Needs | Built with |
|---|---|---|---|
| tailpipe | v0.10.1 | GLIBC 2.34, GLIBCXX 3.4.29 | go1.26.11 |
| powerpipe | v1.9.2 | GLIBC 2.34, GLIBCXX 3.4.29 | go1.26.11 |
| flowpipe | v1.2.4 | GLIBC 2.29, GLIBCXX 3.4.26 | go1.26.10 |
| steampipe | v2.6.0 | static | go1.26.11 |

Tailpipe v0.7.0 (2025-09-22) dropped RHEL 9 for the same reason: a newer libstdc++ on the
build machine. v0.7.1 fixed it by moving to
`ghcr.io/turbot/goreleaser-cross:gcc13-osxcross-20251006102018` (Red Hat UBI 9 minimal, glibc
2.34). That image's package is linked to no source repo, we found no Dockerfile for it, its tag
can move, and it was last pushed on 2025-10-06. Tailpipe and Powerpipe both build in it. The
plugins never got the same fix.

## 2. Why the floor is glibc 2.28

DuckDB 1.3 and later, including the 1.4.3 the CLI uses and 2.0, ship Linux builds made for
`manylinux_2_28`. The DuckDB extensions Tailpipe loads need it too: `ducklake` and
`sqlite_scanner` 1.4.3 need GLIBC 2.28 and GLIBCXX 3.4.22. So 2.28 is the lowest floor we can
have while we use DuckDB, and it is the floor DuckDB itself supports.

| System | glibc | GLIBCXX (newest) |
|---|---|---|
| Rocky Linux 8.10 | 2.28 | 3.4.25 |
| Rocky Linux 9.9 | 2.34 | 3.4.29 |
| Amazon Linux 2023 | 2.34 | 3.4.33 |
| Ubuntu 22.04 | 2.35 | 3.4.30 |
| Debian 12 | 2.36 | 3.4.30 |
| Ubuntu 24.04 | 2.39 | 3.4.33 |
| Debian 13 | 2.41 | 3.4.33 |

## 3. The build test that proves the CLI floor

We built the CLI (develop at 592fbcc) in the PyPA `manylinux_2_28` image (AlmaLinux 8.10,
GCC 14.2.1), with go1.26.11, `GOTOOLCHAIN=local`, `CC=gcc` and a plain `go build`:

- `quay.io/pypa/manylinux_2_28_aarch64@sha256:dfe4867a17a887bb249f5a293a001e063c4a2a28b063b1a3a6d72f479cada460`
- `quay.io/pypa/manylinux_2_28_x86_64@sha256:0f9ea13290d1f6b5c77cffbade29e127b0b1905a240afa4d79a18f5276c1a08d`

Results:

- Both binaries need only GLIBC 2.25 and GLIBCXX 3.4.22 (`fmod@GLIBC_2.2.5`). GCC's toolset
  links the newer C++ parts in statically, so the binary needs only the system's libstdc++.
- The full `scripts/smoke_test.sh` passed on Rocky 8, Rocky 9 (CentOS Stream 9 on amd64) and
  Amazon Linux 2023, on arm64 and amd64.
- On Rocky 8, `ducklake` and `sqlite_scanner` loaded (`duckdb_extensions()` shows
  `loaded=true`).
- The published v0.10.1 binary does not start on Rocky 8.
- Build time: 53 s on arm64; 130 s for amd64 under emulation.

Not covered by the test: macOS, the goreleaser config (it names `x86_64-linux-gnu-gcc`, which
manylinux does not have), the Shipyard release flow, Powerpipe, CSV and JSONL custom tables, and
starting a pure-Go core plugin (the smoke test used chaos, which was installed but never started).

We also built core and aws with the SDK's DuckDB import removed and `CGO_ENABLED=0`. Both
built as static binaries. The only other cgo users were `net` and `os/user`, which work
without C.

## 4. The design

### 4.1 Plugins without DuckDB

Today:

```
CLI ── collect (format: csv) ──► plugin (SDK + DuckDB 1.2.1)
                                   read_csv -> transforms -> tp_* columns -> JSONL
CLI ◄── JSONL files ───────────────┘
CLI: read_ndjson -> tp_index, tp_date, filter -> DuckLake
```

After:

```
CLI ── collect (format: csv, "I convert CSV and JSONL") ──► plugin (pure Go SDK)
                                   finds, downloads and extracts the files only
CLI ◄── raw CSV files + format options + source details ──┘
CLI: read_csv (DuckDB 1.4.3) -> transforms -> tp_* columns -> tp_index, tp_date, filter -> DuckLake
```

One engine does all the conversion. The format options users write in HCL already mirror
DuckDB's `read_csv` and `read_json` options, so they keep their meaning. The SDK clears column
transforms after it applies them today; the CLI now applies them itself.

### 4.2 Compatibility

| CLI | Plugin | CSV / JSONL tables | Other tables |
|---|---|---|---|
| new | new SDK | CLI converts | work |
| new | old SDK | plugin converts, as today | work |
| old (v0.10.1 or earlier) | new SDK | stop with "upgrade Tailpipe" | work |
| old | old SDK | as today | work |

Why we accept the break in row 3 (decided 2026-12-11): every shipped CLI installs
`core@latest` on a fresh install, so it can get the new core. Steampipe avoids this case by
keeping the old code path in the plugin. Here the old path *is* DuckDB, so keeping it keeps
cgo. The CLI's update check already tells users a new CLI is out. The collect request gets a
new field for this. Before, only the plugin told the CLI what it supports
(`GetSupportedOperations`, used for time ranges since June 2025).

### 4.3 Release order

```
SDK release ──► CLI release (converts) ──► core release ──► CLI raises MinCorePluginVersion
     │                                 └─► gcp release
     └─► aws release, azure release   (neither uses CSV or JSONL)
```

github, apache, nginx, pipes and chaos use neither format either, so they release after the SDK,
like aws and azure. Until each one is static it releases nothing: its next release in today's
shared build would need glibc 2.38 (section 1). The weekly release of github, apache, nginx and
pipes is held (`cadence: manual` in their release settings). chaos is not on the release system
(a test plugin that releases release candidates by hand), so a person pushes its tag.

### 4.4 CLI builds

- Linux: `manylinux_2_28`, pinned by digest, one build per architecture.
- macOS: there is no osxcross in manylinux, so macOS needs a build environment of its own. A
  macOS runner needs no image at all.
- Shipyard runs one `docker run` of `build.image` for every target today (see
  `go-cli-ship.yml` in the public `turbot/shipyard-workflows`). It needs to build each OS in
  its own environment. That work is filed in the release system's own repo.
- `.goreleaser.yml` names cross compilers (`x86_64-linux-gnu-gcc`, `oa64-clang`) that the
  new environments do not have. It changes to match.
- The `Makefile` names the Turbot image too, and moves with the release config.

### 4.5 The Go version

A release must use the Go version its repo pins, the newest patch, and fail if it cannot. It
must never let the toolchain download the version the `go` line names. One way: a `toolchain`
line in `go.mod`, plus `GOTOOLCHAIN=local` and a Go of that version in the build. The fleet
picks the way.

### 4.6 Checks before publish

| Check | How it can be read |
|---|---|
| Linux CLI binary needs glibc 2.28 or older, GLIBCXX 3.4.25 or older | the binary's version needs (`objdump -T`, or `readelf -V`) |
| Plugin binary is static (in each plugin repo's checks, before merge) | no program interpreter in the ELF header (`file`, or `readelf -l`) |
| Binary was built with the pinned Go | `go version -m <binary>` |

Unless a repo is set up for the fleet's workflow push, a fleet run can not push a workflow
change. It parks the file for a person to move into place. A check that runs inside `go test`,
which `test-pr` runs already, needs no workflow change. chaos gets the same `test-pr` workflow in
turbot/tailpipe-plugin-chaos#20.

The post-release distro check (`12-test-post-release-linux-distros.yaml`) also changes:

- Add Rocky Linux 8, the floor system.
- The job named "Ubuntu 24" pulls `ubuntu:latest`, which is 26.04 now. Pin each job to the
  version its name says.

## 5. Work by repo

| Repo | On the fleet | Work |
|---|---|---|
| turbot/tailpipe | yes | CLI converts CSV and JSONL; minimum core version; Linux build in manylinux; distro check |
| turbot/tailpipe-plugin-sdk | yes | no DuckDB; hand raw files to the CLI; the new collect field and its error |
| turbot/tailpipe-plugin-core, -gcp | yes | new SDK, cgo off, pinned Go; release after the CLI |
| turbot/tailpipe-plugin-aws, -azure | yes | new SDK, cgo off, pinned Go; release after the SDK |
| turbot/powerpipe | yes | Linux build in manylinux once Shipyard builds each OS on its own |
| turbot/tailpipe-plugin-github, -apache, -nginx, -pipes, -chaos | yes | new SDK, cgo off, pinned Go; release after the SDK |
| Shipyard (release system) | yes | build each OS in its own environment; the glibc check |

The issues in the other repos carry `Epic: turbot/tailpipe:745-tailpipe-and-its-plugins-run-on-any-linux-with-glibc-2-28`
and wait on each other with `Depends-on:` lines in the order of 4.3. Filed on 2026-12-11:

| Issue | Waits for |
|---|---|
| turbot/tailpipe-plugin-sdk#328: plugins built on the SDK need no C toolchain | this brief merged |
| turbot/tailpipe#748: Tailpipe converts CSV and JSONL files itself | #328 released |
| turbot/tailpipe-plugin-aws#334, turbot/tailpipe-plugin-azure#159: static, pure-Go release | #328 released |
| turbot/tailpipe-plugin-core#83, turbot/tailpipe-plugin-gcp#168: static, pure-Go release | #328 and #748 released |
| turbot/tailpipe-plugin-github#48, turbot/tailpipe-plugin-apache#66, turbot/tailpipe-plugin-nginx#84, turbot/tailpipe-plugin-pipes#78, turbot/tailpipe-plugin-chaos#19: static, pure-Go release | #328 released |

The fleet can not wait on a release in another repo. So each issue above that waits on one stays
held (`fleet:waiting`) until a person takes that label off after the release is out.

turbot/powerpipe#1371 (Powerpipe runs on any Linux with glibc 2.28) is filed unarmed: it is
armed once the release system can build each OS in its own environment.

The release system's two items (a build environment for each OS, and the glibc and Go checks
before publish) are filed in its own repo. The plan adds what is left in this repo: the minimum
core version after core#83 ships, the distro check, and the Linux build move once the release
system can build each OS on its own.

## 6. Risks

- **CSV type detection.** CSV and JSONL users move from DuckDB 1.2.1 (in the plugin) to 1.4.3
  (in the CLI). DuckDB's CSV sniffer changed between those versions. The parity criterion in
  `epic.md` is there to catch it.
- **Old CLIs.** Row 3 of 4.2. The error must say how to upgrade. It names no version, because
  the SDK releases before the CLI that converts. The core and gcp changelogs name the version.
- **Plugin publish checks.** The shared plugin workflow in `turbot/steampipe-workflows` builds and
  publishes in one job, and the fleet does not serve that repo. So each plugin repo fails a bad
  change before it merges, instead of stopping the publish itself.
- **The five plugins** joined the fleet on 2026-12-11. Three of them run a stale bot, which can
  hold fleet work on a public repo.
- **Fresh installs stay broken** on RHEL 9, Rocky 9, Amazon Linux 2023, Ubuntu 22.04 and
  Debian 12 until the first pure-Go core ships. We chose this over a stopgap rebuild in the
  Turbot image.
