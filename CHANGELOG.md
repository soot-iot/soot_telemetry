# Changelog

All notable changes to `soot_telemetry` are documented here. The format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and
the project adheres to semantic versioning.

## [Unreleased]

### Changed
- Toolchain: Elixir 1.20.5 / OTP 29.1.3 (`elixir: "~> 1.18"`). Ash
  `~> 3.39`, spark `~> 2.7`, plug `~> 1.20`, ch `~> 0.9`, igniter
  `~> 0.9`.
- `SootTelemetry.Writer.ClickHouse` no longer sends a bare
  `INSERT … FORMAT ArrowStream`. The body is read through ClickHouse's
  `input()` function restricted to the device-supplied columns, and
  `server_set` columns (`tenant_id`, `ingest_ts`) are filled from the
  client certificate and the receive time. Previously nothing filled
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
- Docs for `server_set` and `monotonic` described behaviour (rejecting
  device-sent columns, in-memory projection, column-based replay
  protection) that was never implemented; they now describe what the
  code does.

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
