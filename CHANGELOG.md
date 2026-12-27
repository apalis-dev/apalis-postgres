# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.4.0](https://github.com/apalis-dev/apalis-postgres/releases/tag/v1.4.0)

- *ci(deps)*: bump cargo-bins/cargo-binstall from 1.30.0 to 1.31.0 ([#154](https://github.com/apalis-dev/apalis-postgres/pull/154))
## [1.3.0](https://github.com/apalis-dev/apalis-postgres/releases/tag/v1.3.0)

- *ci(deps)*: bump cargo-bins/cargo-binstall from 1.29.0 to 1.30.0 ([#151](https://github.com/apalis-dev/apalis-postgres/pull/151))
- *deps(deps)*: bump serde_json from 1.0.154 to 1.0.157 ([#149](https://github.com/apalis-dev/apalis-postgres/pull/149))
- *deps(deps)*: bump serde from 1.0.229 to 1.0.230 ([#148](https://github.com/apalis-dev/apalis-postgres/pull/148))
- *deps(deps)*: bump apalis-core from 1.2.0 to 1.3.0 ([#147](https://github.com/apalis-dev/apalis-postgres/pull/147))
- *ci(deps)*: bump cargo-bins/cargo-binstall from 1.28.0 to 1.29.0 ([#143](https://github.com/apalis-dev/apalis-postgres/pull/143))
- *ci(deps)*: bump cargo-bins/cargo-binstall from 1.27.0 to 1.28.0 ([#139](https://github.com/apalis-dev/apalis-postgres/pull/139))
- fix: ensure worker re-register obeys orphan timeout ([#150](https://github.com/apalis-dev/apalis-postgres/pull/150))

## [1.2.0](https://github.com/apalis-dev/apalis-postgres/releases/tag/v1.2.0)

- *ci(deps)*: bump cargo-bins/cargo-binstall from 1.26.2 to 1.27.0 ([#131](https://github.com/apalis-dev/apalis-postgres/pull/131))
## [1.1.1](https://github.com/apalis-dev/apalis-postgres/releases/tag/v1.1.1)

- fix: report metrics as `DOUBLE PRECISION` instead of `REAL` (float4), which rounded `MOST_RECENT_JOB` / `OLDEST_PENDING_JOB` to 128 seconds ([#129](https://github.com/apalis-dev/apalis-postgres/pull/129))

## [1.1.0](https://github.com/apalis-dev/apalis-postgres/releases/tag/v1.1.0)

- *ci(deps)*: bump cargo-bins/cargo-binstall from 1.23.0 to 1.26.2 ([#122](https://github.com/apalis-dev/apalis-postgres/pull/122))
- chore: add auto-release and auto-changelog scripts ([#124](https://github.com/apalis-dev/apalis-postgres/pull/124))
- perf: compute the queue statistics in a single pass over `apalis.jobs` instead of 18 `UNION ALL` aggregate branches, and drop the per-queue correlated subqueries for the workers and the activity ([#120](https://github.com/apalis-dev/apalis-postgres/issues/120))
- perf: add `idx_apalis_jobs_status_type_recent` and `idx_apalis_jobs_status_recent` so listing recent tasks no longer sorts the whole table ([#120](https://github.com/apalis-dev/apalis-postgres/issues/120))

## [1.0.0] - 2026-10-12

- bump: to v.1.0.0

## [1.0.0-rc.10] - 2026-10-08

- bump: to rc.10 compatible with apalis-core@1.0.0-rc.11
- deps(deps): bump thiserror from 2.0.20 to 2.0.21 ([#117](https://github.com/apalis-dev/apalis-postgres/pull/117))
- ci(deps): bump actions/stale from 10 to 11 ([#108](https://github.com/apalis-dev/apalis-postgres/pull/108))
- ci(deps): bump cargo-bins/cargo-binstall from 1.19.1 to 1.23.0 ([#114](https://github.com/apalis-dev/apalis-postgres/pull/114))

## [1.0.0-rc.9] - 2026-09-17

- fix: confine apalis's objects to the `apalis` schema (#86):
  - `generate_ulid` is now `apalis.generate_ulid` and no longer depends on `pgcrypto` — its random bytes come from core `gen_random_uuid()`. The sole caller (`apalis.push_job`) is repointed and the `public.generate_ulid` copy is dropped (via a new forward migration; existing migrations are not rewritten).
  - The sqlx migrations table is tracked in `apalis._sqlx_migrations` instead of `public._sqlx_migrations` (configured in a new `sqlx.toml`). This also isolates apalis's migration history from a user's own sqlx migrations on the same database, which previously collided over the shared default table name.
- bump: upgrade `sqlx` 0.8 → 0.9 (required for `sqlx.toml`); remap the runtime/TLS cargo features since 0.9 removed the combined `runtime-*-tls` flags.
- **Existing databases need a one-time manual step before upgrading** (fresh databases need nothing — `sqlx.toml` creates the `apalis` schema and tracking table). Move the migration history into the `apalis` schema and re-stamp the one edited migration's checksum — the first migration changed `CREATE SCHEMA` → `CREATE SCHEMA IF NOT EXISTS` so the `apalis` schema can be created before the tracking table on fresh installs. See "Upgrading to 1.0" in the README for the SQL; it applies to every apply path (`setup()`, sqlx-cli, copied migrations, or a merged `Migrator`).
- note: `pgcrypto` is no longer used by apalis but is left where an earlier version installed it (usually `public`). If nothing else needs it, you can `DROP EXTENSION pgcrypto;`.

## [1.0.0-rc.8] - 2026-05-08

- feat: idempotency for tasks (#81)
- chore: make JsonCodec publicly accessible (#79)

## [1.0.0-rc.7] - 2026-04-09

- bump: introducing rc.7

## [1.0.0-rc.6] - 2026-03-12

- bump: introducing rc.6

## [1.0.0-rc.4] - 2026-02-21

- bump: introducing rc.4

## [1.0.0-rc.3] - 2026-02-02

- bump: introducing rc.3

## [1.0.0-rc.2] - 2026-01-10

- bump: introducing rc.2
- feat: use DateTime abstraction from apalis-sql
- bump: update apalis deps to rc.2

## [1.0.0-rc.1] - 2025-12-27

- bump: introducing rc.1 (#45)
- fix: Add primary keys for database tables (#45)

## [1.0.0-beta.3] - 2025-12-06

- fix: correct allowSelfAssign param as bool (#25)
- fix: ensure automated release (#27)
- fix: ensure workflow_call (#28)

## [0.7.1] - 2025-03-17

### 🐛 Bug Fixes

- Reenqueue oprphaned before starting streaming (#507)
- PostgresStorage get_jobs status conditional (#524)

### 💼 Other

- Generic retry persist check (#498)
- Add associated types to the `Backend` trait (#516)

## [0.6.4] - 2024-12-03

### 🐛 Bug Fixes

- Allow polling only when worker is ready (#472)

## [0.5.5] - 2024-05-20

### 🐛 Bug Fixes

- Wrong timestamp type for pg (#321)

## [0.4.9] - 2024-01-03

### 🚀 Features

- Configurable worker set as dead (#220)

## [0.4.7] - 2023-11-15

### 🐛 Bug Fixes

- Allow cargo build --all-features (#204)

## [0.4.5] - 2023-10-08

### 💼 Other

- Api to get migrations

## [0.4.4] - 2023-07-31

### 🐛 Bug Fixes

- Change approach for mysql

### 💼 Other

- Sqlx to v0.7

## [0.3.0] - 2022-06-05
