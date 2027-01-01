## [0.13.0] - 2026-12-22

- Custom CSV, JSONL and grok tables now collect all their rows when the core plugin is installed by version beside the latest one; if Tailpipe cannot tell which plugin to use for a format, collection stops with an error naming them. (#775)
- A table's or column's `null_if` value is now saved as null in every column type, so a `-` in a typed column no longer loses the whole file, and a row whose value its column cannot read is reported alone while the file's other rows are saved. (#776)

## [0.12.0] - 2026-12-15

- Tailpipe now requires core plugin v0.3.0 or later, which runs on older Linux such as RHEL 9, Amazon Linux 2023 and Ubuntu 22.04; an older core plugin is updated automatically. (#767)
  - Update needs: core v0.3.0 stops `tailpipe collect` on unknown fields in source or format blocks (such as `pathz` for `paths`); correct them before updating.
- `tailpipe collect` now names the right line in your config when a source or connection block has a field its type does not have, so a mistyped field name is easy to find and fix. (#768)

## [0.11.0] - 2026-12-14

### What's new

- CSV and JSONL tables on plugins built with the new SDK need this version of Tailpipe, which reads those files itself. (#760)

### Improvements

- Tailpipe's Linux binaries (amd64 and arm64) now need only glibc 2.28, so Tailpipe starts on RHEL 8 and Rocky Linux 8. (#759)

## [0.10.1] - 2026-12-11

### What's new

- `tailpipe plugin install` now accepts a plugin pinned by OCI digest (`aws@sha256:<digest>`), and `plugin update` leaves it as it is. (#729)

### Bug fixes

- Updated Go dependencies to their latest compatible versions, including pipe-fittings v2.10.0 and the Tailpipe plugin SDK v0.10.0, with the latest bug and security fixes. (#724)

## [0.9.1] - 2026-12-01

- `tailpipe collect` no longer logs an error for a temporary file that is already gone, and when a file really cannot be deleted the log now shows the delete's own error. (#707)
- Ctrl+C now stops the `source`, `table`, `plugin` and `format` list and show commands at once, instead of waiting for a slow plugin. (#708)
- Fixed `tailpipe collect` sometimes reporting fewer failed rows and errors than a collection had. (#711)

## [0.9.0] - 2026-11-24

### What's new

- `tailpipe connect --no-install` writes the DuckDB start-up script without its `install` lines, for a DuckDB that has already loaded the `sqlite` and `ducklake` extensions and been locked. Without the flag the script is the same as before. (#701)

### Improvements

- Tailpipe now builds on newer versions of its Go dependencies, including cobra 1.10.2, viper 1.21.0, grpc 1.85.0, hcl 2.25.0 and go-duckdb 2.4.3, picking up their patch and minor fixes. (#689)

### Bug fixes

- `.inspect` now shows the right plugin for every table, including tables not named after their plugin, and a custom table shows the installed core version. (#686)
- Collecting a table that has no partitions configured now says so and how to add one, instead of "partition not found". A table or partition that does not exist is still reported as not found. (#687)
- Pressing Ctrl+C during `tailpipe collect` now stops it with the cancelled message and no "file does not exist" errors or crash, and it saves the rows it had already received. (#508) (#692)
- `tailpipe collect` now shows the database's error, and counts the rows as errors, when a partition's `filter` names a column that does not exist, where it saved 0 rows with no error before. (#696)

## [0.8.0] - 2026-11-21

### Security

- govulncheck now reports no vulnerabilities affecting Tailpipe: containerd v1.7.36, with its four unfixed advisories (GO-2026-6791, GO-2026-5622, GO-2026-5338, GO-2026-5064), is no longer a dependency. (#672)

### What's new

- Partitions removed from the configuration but still holding data now appear in `partition list`, `partition show`, `table` and `plugin` list and show, and can be removed with `partition delete`. (#675)

### Bug fixes

- Tailpipe now starts normally when the core plugin is installed but missing from the plugin versions record: it reinstalls the plugin and repairs the record, where before it crashed. (#671)
- `tailpipe collect` now completes when its last rows arrive while earlier rows are still being saved, where it could hang before, and it stays idle after each partition finishes instead of keeping a CPU core busy. (#676)

## [0.7.8] - 2026-11-20

### Security

- Bump `go.opentelemetry.io/otel/sdk` (and `otel`, `otel/metric`, `otel/sdk/metric`, `otel/trace`) from v1.45.0 to v1.47.0 to fix GHSA-q7gw-24fr-5p69 (CVE-2026-128085), and `golang.org/x/sys` from v0.47.0 to v0.48.0. (#656)
- Bump Go from 1.26.10 to 1.26.11, `golang.org/x/net` from v0.58.0 to v0.60.0 and `github.com/klauspost/compress` from v1.18.7 to v1.20.2, to fix CVE-2026-97054, CVE-2026-97032, CVE-2026-78663, CVE-2026-78669, CVE-2026-78660, CVE-2026-78659 and CVE-2026-116591. (#661)

### Internal

- Each release now gets release notes on GitHub, and the same release updates Homebrew and the tailpipe.io changelog page. (#658)

## v0.7.7 [2026-11-13]
_Dependencies_
* Bump `github.com/containerd/containerd` from v1.7.29 to v1.7.36.
* Bump `github.com/go-git/go-git/v5` from v5.16.5 to v5.19.2.
* Bump `github.com/hashicorp/go-getter` from v1.7.9 to v1.8.6.
* Bump `google.golang.org/grpc` from v1.79.3 to v1.83.2.
* Bump `golang.org/x/crypto` from v0.46.0 to v0.55.0 and `golang.org/x/net` from v0.48.0 to v0.58.0.
* Bump `go.opentelemetry.io/otel/sdk` from v1.43.0 to v1.45.0.
* Bump `oras.land/oras-go/v2` from v2.5.0 to v2.6.2.

## v0.7.6 [2026-11-01]
_Dependencies_
* Bump `github.com/klauspost/compress` from v1.18.0 to v1.18.7 to remediate CVE-2026-63209.
* Bump `github.com/go-jose/go-jose/v4` from v4.1.4 to v4.1.6 to remediate CVE-2026-116587.

## v0.7.5 [2026-10-22]
_Dependencies_
* Bump Go from 1.26.1 to 1.26.10, which rejects certificate chains through the compromised eMudhra intermediate CAs ([golang/go#82345](https://github.com/golang/go/issues/82345)).

## v0.7.4 [2026-05-19]
_Dependencies_
* Bump `pgx/v5` from v5.6.0 to v5.9.2 to remediate CVE-2026-41889.
* Bump Go from 1.24.0 to 1.26.1.
* Bump `go-jose/go-jose/v4` from v4.1.3 to v4.1.4.
* Bump `go.opentelemetry.io/otel/sdk` (and `otel`, `otel/metric`, `otel/sdk/metric`, `otel/trace`) from v1.40.0 to v1.43.0.

## v0.7.3 [2026-04-22]
_Bug fixes_
* Fix `tailpipe plugin install` failing with an opaque `403 Forbidden` when stale GHCR credentials are present in `~/.docker/config.json` (e.g. from a prior `docker login`). Now retries the OCI pull anonymously when stored credentials are rejected. ([pipe-fittings#792](https://github.com/turbot/pipe-fittings/pull/792))

_Dependencies_
* Bump `pipe-fittings/v2` from v2.7.0 to v2.9.1.

## v0.7.2 [2025-12-15]
_Dependencies_
* Upgrade `containerd` and `crypto` packages to remediate high and moderate vulnerabilities.

## v0.7.1 [2025-10-07]
_Bug Fixes_
* Build: Restored CentOS/RHEL 9 compatibility by pinning the build image to an older libstdc++/GCC baseline. Previous build linked against newer GLIBCXX symbols, causing Tailpipe to fail on CentOS/RHEL 9.

## v0.7.0 [2025-09-22]

### _Major Changes_
* Replace native Parquet conversion with a **DuckLake database backend**. ([#546](https://github.com/turbot/tailpipe/issues/546)) 
  - DuckLake is DuckDB’s new lakehouse format: data remains in Parquet files, but metadata is efficiently tracked in a
    separate DuckDB database.
  - DuckLake supports function-based partitioning, which allows data to be partitioned by year and month. This enables
    efficient file pruning on `tp_timestamp` without needing a separate `tp_date` filter. A `tp_date` column will still
    be present for compatibility, but it is no longer required for efficient query filtering.
  - Existing data will be **automatically migrated** the next time Tailpipe runs. Migration does **not**
    occur if progress output is disabled (`--progress=false`) or when using machine-readable output (`json`, `line`,
    `csv`).

  **Note:** For CentOS/RHEL users, the minimum supported version is now **CentOS Stream 10 / RHEL 10** due to `libstdc++` library compatibility.

* The `connect` command now returns the path to an **initialisation SQL script** instead of the database path. ([#550](https://github.com/turbot/tailpipe/issues/550))
  - The script sets up DuckDB with required extensions, attaches the Tailpipe database, and defines views with optional
    filters.
  - You can pass the generated script to DuckDB using the `--init` argument to immediately configure the session. For
    example:
    ```sh
    duckdb --init $(tailpipe connect)
    ```
    **Note:** The minimum supported DuckDB version is 1.4.0.

### _Bug Fixes_
* Include partitions for local plugins in the `tailpipe plugin list` command. ([#538](https://github.com/turbot/tailpipe/issues/538))


## v0.6.2 [2025-07-24]
_Bug fixes_
* Fix issue where `--to` was not respected for zero granularity data. ([#483](https://github.com/turbot/tailpipe/issues/483))
* Fix issue where the relative time passed to `from/to` args were getting parsed incorrectly. ([#485](https://github.com/turbot/tailpipe/issues/485))
* Fix issue where Tailpipe was crashing if the collection state file had nil trunk states from the previous collection. ([#489](https://github.com/turbot/tailpipe/issues/489))
* Fix `.inspect` output to show the plugin name for custom tables. ([#360](https://github.com/turbot/tailpipe/issues/360))
* Fix query JSON outputs to be consistent with DuckDB. ([#432](https://github.com/turbot/tailpipe/issues/432))

_Dependencies_
* Upgrade `go-viper/mapstructure/v2` and `oauth2` packages to remediate high and moderate vulnerabilities.

## v0.6.1 [2025-07-02]
_Bug fixes_
* Update core version to v0.2.9 - fix issue where collection state is not being saved for zero granularity collection. ([#251](https://github.com/turbot/tailpipe-plugin-sdk/issues/251))

## v0.6.0 [2025-07-02]
_What's new_
* Add `--to` flag for `collect`, allowing collection of standalone time ranges. ([#238](https://github.com/turbot/tailpipe/issues/238))
* Add `--overwrite` flag for `collect`, allowing recollection of existing data. ([#454](https://github.com/turbot/tailpipe/issues/454))

_Bug fixes_
* Fix issue where collection state end-objects are cleared when collection is complete, 
meaning no further data will be collected for that day. ([#250](https://github.com/turbot/tailpipe-plugin-sdk/issues/250))

_Behaviour Change_

When passing a `from` time to a collection, the existing partition data is no longer cleared before the collection starts. 
This means that data will not by default be recollected for time ranges that have already been collected. 
To recollect data for a time range, pass the new `--overwrite` flag to the `collect` command.

## v0.5.0 [2025-06-20]
_What's new_
* Added `tp_index` property to partition HCL. Use this to specify the source column for the `tp_index`.  ([#414](https://github.com/turbot/tailpipe/issues/414))
* Updated collection to apply the configured `tp_index`, or `default` if no `tp_index` is specified in the config. 
* Added `--reindex` arg to `compact`. When set, compact will reindex the partition using configured `tp_index` value. ([#413](https://github.com/turbot/tailpipe/issues/413))
  - Removed the partition argument from compact and replaced it with a positional argument.
  - Updated `compact` cleanup to delete empty folders.
* `collect` now always validates required columns are present. (Previously this was only done for custom tables.) ([#411](https://github.com/turbot/tailpipe/issues/411))
  
## v0.4.2 [2025-06-05]
_What's new_
* Enabled support for collecting only today's logs during log collection. ([#394](https://github.com/turbot/tailpipe/issues/394))
* Show available table names in autocomplete for DuckDB meta queries in interactive prompt. ([#357](https://github.com/turbot/tailpipe/issues/357))
* `.inspect` meta-command now shows `tp_` columns at the end. ([#401](https://github.com/turbot/tailpipe/issues/401))

## v0.4.1 [2025-05-19]
_Bug fixes_
* Update `MinCorePluginVersion` to v0.2.5.
* Fix issue where the core plugin was incorrectly throttling the downloads if no temp size limit was specified. ([#204](https://github.com/turbot/tailpipe-plugin-sdk/issues/204))

## v0.4.0 [2025-05-16]
_What's new_
* Add support for memory and temp storage limits for CLI and plugins. ([#396](https://github.com/turbot/tailpipe/issues/396), [#397](https://github.com/turbot/tailpipe/issues/397))
  * `memory_max_mb` controls CLI memory usage and conversion worker count and memory allocation.
  * `plugin_memory_max_mb` controls a per-plugin soft memory cap.
  * `temp_dir_max_mb` limits size of temp data written to disk during a conversion.
  * conversion worker count is now based on memory limit, if set.
  * JSONL to Parquet conversion is now executed in multiple passes, limiting the number of distinct partition keys per conversion.
* Detect and report when a plugin crashes. ([#341](https://github.com/turbot/tailpipe/issues/341))
* Update `show source` output to include source properties. ([#388](https://github.com/turbot/tailpipe/issues/388))

_Bug fixes_
* Fix issue where tailpipe was mentioning steampipe in one of the error messages. ([#389](https://github.com/turbot/tailpipe/issues/389))

## v0.3.2 [2025-04-25]
_What's new_
* Update `MinCorePluginVersion` to v0.2.2.
* Update tailpipe-plugin-sdk to v0.4.0.

_Bug fixes_
* Fix source file error for custom tables when using S3 or other external sources. ([#188](https://github.com/turbot/tailpipe-plugin-sdk/issues/188)) 

## v0.3.1 [2025-04-18]
_Bug fixes_
* Fix partition filter argument. ([#375](https://github.com/turbot/tailpipe/issues/375))

## v0.3.0 [2025-04-16]

_What's new_
* Add support for custom tables. (([#225](https://github.com/turbot/tailpipe/issues/225)))
* Add location to format list/show. ([#283](https://github.com/turbot/tailpipe/issues/283))
* Add plugin to source list/show. ([#337](https://github.com/turbot/tailpipe/issues/337))
* Improve display logic of conversion errors, since we log full error just display first line of error.

_Bug fixes_
* Plugin list command now correctly cases keys in JSON output 
* Add support to querydisplay.ColumnValueAsString for UUID/Decimal in format received from DuckDB
* Add comma separators to numeric output in query results. ([#685](https://github.com/turbot/pipe-fittings/issues/685))
* Fix multiple backtick escaping - if more than 2 properties are back-ticked, the third onwards not being escaped.

## v0.2.1 [2025-04-02]
_Bug fixes_
* Table introspection in json now displays descriptions correctly. ([#323](https://github.com/turbot/tailpipe/issues/323)):
* Fix resolution of the format before calling Collect when the format plugin is different from the table plugin.([#319](https://github.com/turbot/tailpipe/issues/319)):

## v0.2.0 [2025-04-02]
_What's new_
* Add support for plugins with custom formats  
  A `format` block can be defined in config and plugins can provide formats `types` and `presets` . Format are supported by the new Nginx and Apache plugins.
* Add `format list` and `format show` commands. ([#235](https://github.com/turbot/tailpipe/issues/235))
* Update the `plugin show` command to add exported formats and correctly display partitions, etc. ([#257](https://github.com/turbot/tailpipe/issues/257))
* Improve the error reporting in the collection UI ([#247](https://github.com/turbot/tailpipe/issues/247)).
* Update all SQL in code and messaging to be lower case.

## v0.1.3 [2025-03-17]
_What's new_
- Parquet creation is now transactional - write to temp file first then rename. ([#41](https://github.com/turbot/tailpipe/issues/41))
- Views are now created with QuotedIdentifiers allowing use of reserved keywords, etc. ([#205](https://github.com/turbot/tailpipe/issues/205))
- Updated status text for a collection with no active progress. ([#210](https://github.com/turbot/tailpipe/issues/210))

_Bug fixes_
- Fix issue where tailpipe was failing to install private turbot-hosted plugins. ([#201](https://github.com/turbot/tailpipe/issues/201))
- Sort columns before creating view to ensure they're correctly ordered. ([#59](https://github.com/turbot/tailpipe/issues/59))
- DeleteParquetFiles only prunes the partition folder. ([#227](https://github.com/turbot/tailpipe/issues/227))

## v0.1.2 [2025-02-21]
_What's new_
- The `--from` and `--to` arguments now support a wider range of time formats. ([#223](https://github.com/turbot/tailpipe/issues/223))

_Bug fixes_
- Fixes issue where passing the sql file name to tailpipe query was not working. ([#216](https://github.com/turbot/tailpipe/issues/216))
- Fixes issue where tailpipe was failing to install private turbot-hosted plugins. ([#201](https://github.com/turbot/tailpipe/issues/201))

## v0.1.1 [2025-02-10]
_Bug fixes_
- The `table show` command now correctly shows table description. ([#181](https://github.com/turbot/tailpipe/issues/181))
- Fixes issue where tailpipe plugin install/update failed if docker-credential-desktop was found not on PATH. ([#197](https://github.com/turbot/tailpipe/issues/197))

## v0.1.0 [2025-01-30]

Introducing Tailpipe, a high-performance data collection and querying tool that makes it easy to collect, store, and analyze log data.

With Tailpipe you can:

* Collect logs from various sources and store them efficiently
* Query your data with familiar SQL syntax using Tailpipe (or DuckDB!)
* Use Powerpipe to visualize your logs and run detections

Learn more at:
* Website - https://tailpipe.io
* Docs - https://tailpipe.io/docs
* Hub - https://hub.tailpipe.io
* Introduction - https://tailpipe.io/blog/introducing-tailpipe

