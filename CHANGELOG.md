# Changelog / 变更记录

This file records the user-visible changes of each release. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

Versions follow [Semantic Versioning](https://semver.org/). Before 1.0:

- A minor version bump (for example 0.1.x → 0.2.0) can contain incompatible changes, including changes to APIs, configuration keys, the command line and data formats.
- A patch version bump (for example 0.1.0 → 0.1.1) contains only compatible fixes.

The software version and the version of the storage format are independent of each other.

本文件记录每个版本对使用者可见的变化，只用英文写。版本号遵循[语义化版本](https://semver.org/lang/zh-CN/)：1.0 之前，次版本号加一可能有不兼容的改动，修订号加一只有兼容的修复。软件版本号和存储格式的版本号各自独立。

## [Unreleased]

## [0.2.0] - 2026-12-22

### Upgrade notes

Upgrade directly from 0.1.0. The version of the storage format does not change, and your configuration, `auth.token` and collector settings work without changes. Check these points before you upgrade:

- **You cannot fully go back to 0.1.0.** Alert evaluation records that 0.2.0 wrote have a new field. After a downgrade to 0.1.0, queries on `_alert_evaluations` return HTTP 500 while these records are in the retention period.
- **HTTP/2 is no longer accepted.** Amberlog accepts HTTP/1.1 and HTTP/1.0. Clients or reverse proxies that open HTTP/2 connections directly (without TLS negotiation, also called h2c or prior knowledge) must change to HTTP/1.1. Clients that negotiate the protocol are not affected.
- **Amberlog closes a connection when it does not receive a complete request header within 30 seconds.** This includes connections that are idle for 30 seconds. If your reverse proxy reuses connections to Amberlog, set its idle time to less than 30 seconds.
- **`auth.token` shorter than 32 characters** now causes an `auth_token_short` warning at startup. Amberlog still starts.
- **The log has new `access` events** for searches, field lists and catalog requests. To turn them off, set `log.access = "none"`.
- **`_alert_evaluations` has a new column, `target`.** Alert rules that select all columns of this table send it in the `rows` of the webhook.
- **`scan_files`, `scan_bytes` and `scan_records` in search responses can be lower than before**, because they now count only files from which data was read.
- **Local disk storage (`file://`)**: when the storage directory disappears while Amberlog runs, `/readyz` now returns 503.

### Added

- Access control: service tokens (`amberlog token new`), six built-in roles, permissions for each dataset, and an authorization file that Amberlog reads again while it runs. See `docs/access-control.md`.
- Single sign-on through OIDC: Amberlog accepts access tokens of your identity platform, and people can log in to the search UI.
- Access log events `access` and `access_denied`, and metrics for refused requests, for the authorization file and for the identity platform.
- `GET /api/version`, and an About dialog in the UI that shows the version.
- System table `_field_profile`: which fields of a dataset have values in a time range, and whether a field has only one value.
- `histogram(window_start, …)` in queries on `_reconciliation`, and the column `silent_source_names` in that table.
- Security response headers.

### Changed

- The search UI has a new design. The three screens have their own addresses (`/ui/search`, `/ui/ledger`, `/ui/reconciliation`), and the address contains the current query, so you can share it. There is a guide for the Search screen.
- The memory that cold compaction needs no longer grows with one day of data of a dataset.
- Seal compaction keeps records from the same few minutes together in the files, so that searches over a short time range can skip more data.
- Empty manifests no longer stay in the manifest list of a cold-tier table.

### Fixed

- A search that ran at the same time as a commit could wrongly disable the dataset until the next restart.
- A search that ran at the same time as a flush could return some records twice.
- `scan_*` values counted files from which no data was read.
- With local disk storage, the readiness probe created a storage directory again after it had disappeared, and `/readyz` returned 200.
- `amberlog evidence verify` now reports a receipt with unreadable chain heads as inconsistent.

### Security

- Updated `serde_json` (RUSTSEC-2026-0649, RUSTSEC-2026-0650), `url` (RUSTSEC-2026-0592), and `arrow` and `parquet` (RUSTSEC-2026-0595).

## [0.1.0] - 2026-10-28

### Added

- First public release.
- Log ingestion (JSON). Within the throughput limit, acknowledged records can be searched within 10 seconds; when the backlog exceeds its memory limit, overflow records are kept only in the WAL and can be searched only after they are read back into memory (see section 4.1 of Known limitations). Hot-tier storage (object storage plus a local write-ahead log).
- Search: an SQL search API, and a search UI in the browser at `/ui` (search, ledger and reconciliation screens). One search covers both the hot tier and the cold tier.
- Cold tier: an hour bucket is converted into an Apache Iceberg table after it passes the lake-entry watermark.
- External engines read the cold tier directly: through the in-bucket convention, or through the read-only Iceberg REST catalog endpoints.
- Deletion when the retention period expires, with deletion records.
- Export and independent verification of audit evidence (`amberlog evidence export`, `amberlog evidence verify`).
- Graceful retirement (`amberlog retire`): converts all data into Iceberg tables before handover.
- Dataset ledger and ingestion reconciliation (system tables `_ledger` and `_reconciliation`): per minute, compares the sent count that the collector reports with the confirmed count, and gives a verdict. Reconciliation compares only counts; it cannot prove that the collector missed nothing.
- Scheduled alerting with webhook notifications; a built-in alert rule `missed_collection` (off by default).
- Inbound TLS and server-side encryption for object storage; health checks and Prometheus metrics; Bearer token authentication.

---

Apache and Apache Iceberg are registered trademarks or trademarks of the Apache Software Foundation in the United States and other countries. Amberlog is not affiliated with or endorsed by the Apache Software Foundation. / Apache、Apache Iceberg 是 Apache 软件基金会在美国和其他国家的注册商标或商标。Amberlog 与 Apache 软件基金会没有隶属关系，也未获其认可。
