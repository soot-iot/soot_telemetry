# Changelog

All notable changes to `soot_telemetry` are documented here. The format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and
the project adheres to semantic versioning.

## [Unreleased]

### Added
- `SootTelemetry.ClickHouse.Reader.series/2`: numeric columns of a
  stream over a time range, aggregated in ClickHouse into time buckets
  (average, minimum, maximum and count per bucket and column), one
  series per device for the devices with the most rows, one device, or
  all rows. It goes through `authorize/2` like the other reads, so it is
  restricted to the actor's tenant; the range and bucket width are query
  parameters; at most 500 buckets, 8 columns and 20 series per call.
  `numeric_columns/1` lists the columns that can be charted.
- `SootTelemetry.ClickHouse.Reader`: `latest/2`, `summary/2` and
  `snapshot/2` read a registered stream's latest rows, row count and
  newest row time from ClickHouse as an actor. `authorize/2` is the one
  place that decides what the actor may read: the stream row and schema
  are read through their Ash policies, and a stream with a `tenant_id`
  column is restricted to the actor's tenant. Identifiers come from the
  stream row and schema descriptor; values are query parameters.
  ClickHouse failures come back as `{:error, {:clickhouse, message}}`.
- Policy tests for an admin pausing and resuming a stream.

### Fixed
- A batch inserted twice (same deduplication token) was stored once but
  still passed to every materialized view on the table a second time,
  so a `soot_segments` rollup counted it twice.
  `SootTelemetry.Writer.ClickHouse` now inserts with
  `deduplicate_blocks_in_dependent_materialized_views = 1`.
- `mix soot_telemetry.install` run again after a generated resource was
  deleted generates it again, and queued a second
  `ash.codegen install_soot_telemetry`: two migrations of one name,
  which Ecto refuses to run. The name now gets a numeric suffix
  (`install_soot_telemetry_2`, `_3`, ...) when a migration carrying it
  exists in `priv/<repo>/migrations`.

### Changed
- `mix credo` uses the shared `AshPki.Credo.NoAuthorizeFalse` check
  (compiled into ash_pki when the project has credo) instead of a copy
  in `priv/credo/checks/`.

### Changed — installer (breaking)
- `mix soot_telemetry.install` generates AshPostgres-backed
  `<App>.TelemetrySchema`, `<App>.TelemetryStream` and
  `<App>.IngestSession` plus the domain `<App>.Telemetry` listing them,
  and registers them under `config :soot_telemetry, schema:,
  stream_row:, ingest_session:`. It no longer registers
  `SootTelemetry.Domain` (ETS resources, no migrations) in the host.
- It composes `soot_core.install` (Repo, device and PKI resources,
  `:device_mtls` pipeline), works on a bare application run directly
  (`:ash_postgres` is added and fetched), sets
  `default_string_length_count`, and queues one `ash.codegen` named
  `install_soot_telemetry` instead of `initialize`. That one migration
  also holds the `soot_core` and `ash_pki` tables when those installers
  generated their resources in the same run (their `install_soot_core`
  / `install_ash_pki` are replaced, not chained with `_and_`).
- The tests against a real ClickHouse are tagged `:clickhouse` and run
  only when `SOOT_TELEMETRY_TEST_CLICKHOUSE_URL` is set. The default
  used to be `http://localhost:8123`, so a plain `mix test` created
  tables in whatever ClickHouse was listening there.
- It no longer creates `priv/migrations/clickhouse/.gitkeep`.
- `simple_sat` is a regular dependency.

### Changed — sequence claim and stored atoms
- `SootTelemetry.Ingest.Sequence` takes its node-local lock only for
  `Ash.DataLayer.Ets`. On any other data layer the conditional update is
  the whole mechanism, which is what makes it correct across nodes.
- Stream `name` / `module` and the `stream_name` of schemas and
  sessions are `:atom` attributes with `unsafe_to_atom?: true`: rows of
  a stream whose module the VM has not loaded (or that was deleted)
  failed to load from Postgres with `cannot load "x" as type
  Ash.Type.Atom`.

### Added — idempotent ClickHouse inserts
- `SootTelemetry.Writer.ClickHouse` sends an
  `insert_deduplication_token` per batch (device, stream, fingerprint,
  sequence range, body digest), so a batch re-inserted after a crash
  between insert and session commit, or after an insert outlived its
  claim, is stored once.
- Generated DDL for non-replicated `*MergeTree` engines carries
  `SETTINGS non_replicated_deduplication_window = 10000` (override via
  `clickhouse settings`); the migrator adds the setting to existing
  plain MergeTree tables that lack it. `DDL.settings/1`,
  `DDL.deduplication_window/1`.

### Added — generated-app integration test
- `test/integration/generated_app.sh` and a `generated-app` CI job:
  bare app, installer, Postgres migration, ClickHouse migrate, enrolled
  devices uploading Arrow batches through the plugs, concurrency on
  real Postgres, retried inserts on real ClickHouse, a restart.

### Changed — ingest contract (breaking)
- The ingest plug decodes the Arrow body (new dependency:
  `{:arrow, github: "lawik/arrow", branch: "main"}`) and validates it
  against the schema descriptor before anything is written: column
  names and types, `required` columns present and free of nulls, no
  `server_set` columns, the `monotonic` column strictly increasing and
  equal to `x-sequence-start` / `x-sequence-end` at its ends (or, with
  no such column, a row count equal to the range). Failures are
  `400 invalid_body` with a `code`; a malformed body is no longer a
  `500 writer_error` from ClickHouse. New options `:max_rows`.
- Replay protection is exact. The 16-sequence grace window is gone. An
  exact retry of the last accepted batch is acknowledged with `204` and
  not inserted again; a retry with the same start and a later end has
  only its new rows inserted; any other batch at or below the
  high-water mark is `409 sequence_regression`. Check-and-advance is a
  claim taken with one conditional update on the `IngestSession` row;
  a concurrent upload for the same (device, stream) gets the new
  `503 upload_in_progress`. A failed write no longer advances anything.
- Identity comes from the authenticated device, not the certificate or
  the body. The plug reads `conn.assigns.soot_core_device` (option
  `:device_assign`) and needs `:id`, `:tenant_id` and optionally
  `:state` from it (`SootTelemetry.Ingest.Device`); it no longer
  matches on `%AshPki.Plug.MTLS.Actor{}`, and resolves the certificate
  through `SootCore.Plug.MTLS.Resolver` itself when only the mTLS plug
  ran. `IngestSession.device_id` / `tenant_id`, the writer batch's
  `:device_id` / `:tenant_id`, the rate-limit keys and the ClickHouse
  `tenant_id` column now hold the `soot_core` device id and tenant id
  (UUIDs) instead of the certificate id, certificate fingerprint and
  SAN tenant slug.
- `device_id` is a `server_set` column, like `tenant_id`. A field named
  `:device_id` or `:tenant_id` that is not `server_set: true` no longer
  compiles. Stream fingerprints change for every stream that declared
  a device-supplied `device_id`.
- `tenant_scope` is enforced. `:per_tenant` streams must declare
  `field :tenant_id, :string, server_set: true, required: true` and
  list `:tenant_id` first in `order_by`; devices without a tenant get
  `403 tenant_required`. `:shared` streams accept any authenticated
  device, cannot have a `required` `:tenant_id`, and are not subject to
  the per-tenant rate limit.
- A `monotonic` field must be a device-supplied integer column.
- New error responses: `401 device_required` (was `mtls_required`),
  `403 unknown_device`, `403 device_not_operational`,
  `403 tenant_required`, `400 invalid_body`, `503 upload_in_progress`.
- `IngestSession`: new attributes `last_sequence_start`, `claim_token`,
  `claim_expires_at`; new actions `claim`, `commit`, `release`; the
  `record_batch` action is removed.
- Removed `SootTelemetry.Plug.Ingest.TenantSan`.
- `mix sobelow` is aliased to `sobelow --config` so it can fail.

### Added — registry and DDL lifecycle
- `config :soot_telemetry, streams: [...]` lists the stream modules;
  `SootTelemetry.Registry` is a child spec that registers them when the
  host application starts (and fails the boot if it cannot).
- `SootTelemetry.ClickHouse.Migrator` and `mix soot_telemetry.migrate`
  apply DDL: create missing tables, add missing columns, update or
  remove the TTL, all derived from the live table so re-running is a
  no-op. Non-additive differences are reported per stream.
- `ClickHouse.DDL.columns/1`, `add_columns/3`, `ttl/1`, `table_name/1`;
  `Writer.ClickHouse.connection_options/1`; `Schema` action `activate`.
- `mix soot_telemetry.install` writes the `:streams` config and adds
  `SootTelemetry.Registry` to the host's supervision tree.

### Changed — registry and DDL lifecycle (breaking)
- `Registry.register/2` on an existing stream now rewrites `module`,
  `tenant_scope`, `retention` and `partitioning` from the declaration
  (and `clickhouse_table` when the option is given). It used to update
  `current_schema_id` only.
- Schema statuses mean something: registering a new fingerprint
  deprecates the schema it replaces; registering an earlier declaration
  reactivates its row; a fingerprint whose schema is `:retired` is
  refused (`{:error, {:schema_retired, _}}`). The ingest plug answers
  `500 no_active_schema` when the current schema is not `:active`.
- `ClickHouse.DDL.alter_for_descriptor_change/3` emits
  `ADD COLUMN IF NOT EXISTS`.
- `mix soot_telemetry.gen_migrations` defaults to the configured
  streams and refuses modules that are not streams; it no longer starts
  the application.

### Changed
- Toolchain: Elixir 1.20.5 / OTP 29.1.3 (`elixir: "~> 1.18"`). Ash
  `~> 3.39`, spark `~> 2.7`, plug `~> 1.20`, ch `~> 0.9`, igniter
  `~> 0.9`.
- `SootTelemetry.Writer.ClickHouse` no longer sends a bare
  `INSERT … FORMAT ArrowStream`. The body is read through ClickHouse's
  `input()` function restricted to the device-supplied columns, and
  `server_set` columns (`tenant_id`, `device_id`, `ingest_ts`) are
  filled from the authenticated device and the receive time. Previously nothing filled
  them and a device could write its own `tenant_id`.
- `SootTelemetry.Writer.batch/0` has a new required `:descriptor` key
  (the stored schema descriptor).
- `SootTelemetry.Plug.Ingest` takes the stream from the URL — the
  `stream_name` path parameter or the path segment left by
  `forward "/ingest"` — and requires `x-stream` to match it
  (`400 stream_mismatch`, or `400 missing_header`). Before, the header
  alone decided when the plug was mounted with `forward "/ingest"`.
- A `telemetry_stream` declaration is now checked at compile time
  (`SootTelemetry.Stream.Transformers.ValidateStream`): `server_set`
  only on `:tenant_id` / `:ingest_ts`, `dictionary` only on strings and
  binaries, `order_by` columns must be declared and `required: true`,
  one `monotonic` field at most, unique field names, a `retention`
  that can become a TTL. The installer's stream templates mark
  `device_id` and `tenant_id` `required: true` accordingly.
- `paused true` in the DSL now does something: the registry pauses the
  stream on registration.

### Fixed
- `ClickHouse.DDL` rendered optional dictionary columns as
  `Nullable(LowCardinality(String))`, which ClickHouse rejects; it is
  now `LowCardinality(Nullable(String))`.
- `ClickHouse.DDL` rendered the retention TTL as `ts + INTERVAL …` on a
  `DateTime64` column, which ClickHouse rejects; it is now
  `toDateTime(ts) + INTERVAL …`.
- The docs for `server_set` and `monotonic` described behaviour
  (rejecting device-sent columns, column-based replay protection) that
  was not implemented. It is now.

### Added
- `SootTelemetry.Writer.ClickHouse` — pass-through writer over the
  `:ch` driver. Forwards the request body verbatim to ClickHouse as
  `INSERT INTO <table> FORMAT <format>` (default `ArrowStream`); no
  decoding. Insert failures are logged at error level with full batch
  context and surfaced as `{:error, {:clickhouse_insert_failed, _}}`
  so the ingest plug returns a 500. `SootTelemetry.Application`
  auto-starts the connection pool when this writer is configured.
- `mix soot_telemetry.install` now writes
  `config :soot_telemetry, :writer, SootTelemetry.Writer.ClickHouse`
  into the consumer's `config/config.exs`. The library's own
  application-env default stays `Writer.Noop` so soot_telemetry's test
  suite can run with zero infra; consumer projects always boot against
  ClickHouse, which is mandatory in the soot stack.
- Configurable `max_body_bytes` plug option on `SootTelemetry.Plug.Ingest`.
- `SootTelemetry.Plug.Ingest.TenantSan` — extracted SAN-tenant resolver
  with its own test surface.
- `SootTelemetry.IngestSession.Changes.ClampSequenceHighWater` — keeps
  the per-session high-water monotone across in-grace late batches.

### Changed
- `Schema` identity is now `(stream_name, fingerprint)`; the lookup
  action is `get_for_stream_fingerprint/2`.
- `Plug.Ingest` returns a structured `500 writer_error` instead of
  crashing when a writer returns `{:error, _}`.
- `tenant_id_from_actor/1` guards against `nil` SANs.
- `record_session/4` logs IngestSession write failures via
  `Logger.warning` instead of silently dropping them.

## [0.1.0] - 2026-04-26

### Added
- Initial Phase 4 release: telemetry stream DSL, schema fingerprinting,
  Ash resources for `Schema`, `StreamRow`, and `IngestSession`,
  `/ingest/:stream_name` Plug, ETS-backed token-bucket rate limiter,
  ClickHouse `CREATE TABLE`/`ALTER TABLE` generator, and the
  `mix soot_telemetry.gen_migrations` task.
