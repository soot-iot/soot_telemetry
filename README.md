# `soot_telemetry`

The backend telemetry layer of the Soot IoT framework: a Spark DSL for
declaring Arrow-typed telemetry streams, schema fingerprints, the
`POST /ingest/<stream>` plug devices upload batches to, a ClickHouse
writer that forwards those batches, and a ClickHouse DDL generator.

Depends on [`ash_pki`](https://github.com/soot-iot/ash_pki) (mTLS plug +
actor), [`soot_core`](https://github.com/soot-iot/soot_core) (tenant +
device resources) and the [`ch`](https://hex.pm/packages/ch) ClickHouse
driver. Targets Elixir 1.20 / OTP 29 (`~> 1.18` in `mix.exs`).

## DSL

A telemetry stream is declared on a plain Spark module:

```elixir
defmodule MyApp.Telemetry.Vibration do
  use SootTelemetry.Stream.Definition

  telemetry_stream do
    name :vibration
    tenant_scope :per_tenant
    retention months: 12

    fields do
      field :ts, :timestamp_us, required: true
      field :ingest_ts, :timestamp_us, server_set: true
      field :device_id, :string, dictionary: true, required: true
      field :tenant_id, :string, dictionary: true, server_set: true, required: true
      field :axis_x, :float32
      field :axis_y, :float32
      field :axis_z, :float32
      field :sequence, :uint64, monotonic: true
    end

    clickhouse do
      engine "MergeTree"
      order_by [:tenant_id, :device_id, :ts]
      partition_by "toYYYYMM(ts)"
    end
  end
end
```

Field flags:

| flag | effect |
|------|--------|
| `required: true` | non-nullable ClickHouse column; otherwise `Nullable(_)` |
| `dictionary: true` | `LowCardinality(_)` column and a dictionary-encoding hint for the device. `:string` / `:binary` only |
| `server_set: true` | the device does not send the column; the ClickHouse writer fills it. Supported on `:tenant_id` (tenant slug from the client certificate) and `:ingest_ts` (time the batch was received) |
| `monotonic: true` | marks the column holding the per-device sequence number. Descriptive only — the server never reads it |

A declaration is rejected at compile time when it cannot work:
`server_set` on any other column, `dictionary` on a numeric column, an
`order_by` column that is undeclared or not `required: true` (ClickHouse
refuses nullable sorting keys), more than one `monotonic` field, a
duplicated field name, or a `retention` that cannot be turned into a TTL
(it must be a single `days:` / `months:` / `years:` pair, and needs a
`:ts` column unless `clickhouse ttl` is set).

`paused true` on the stream makes `SootTelemetry.Registry` register it
paused.

`SootTelemetry.Schema.Fingerprint.compute/1` produces a stable
hex-SHA-256 fingerprint of the schema descriptor (stream name, tenant
scope, and every field with its flags, in declaration order); key
ordering inside the descriptor doesn't change the hash. The descriptor
is what devices receive in their contract bundle.

## Resources

* `SootTelemetry.Schema` — immutable, versioned schema rows. One row per
  unique fingerprint per stream.
* `SootTelemetry.StreamRow` — registered streams. Points at
  `current_schema_id`. Lifecycle: `:active` ⇄ `:paused`, terminal
  `:retired`.
* `SootTelemetry.IngestSession` — per-(client certificate, stream)
  sequence high-water + batch/byte counters. Used for the sequence
  regression check and observability. Its `device_id` attribute holds
  the certificate id, not a `soot_core` device id.

All three ship as ETS-backed defaults built from the
`SootTelemetry.Resource.*` extensions; a deployment declares its own
(e.g. AshPostgres-backed) modules with the same extension and points
`config :soot_telemetry, stream_row: …, schema: …, ingest_session: …`
at them.

## Registry

`SootTelemetry.Registry.register/1` upserts the Schema and StreamRow
rows for a module. Re-running with an unchanged module is idempotent;
a fingerprint change creates a new schema row, advances the version,
and updates the stream's `current_schema_id`. Nothing calls it for you:
run it from your application's start-up.

```elixir
SootTelemetry.Registry.register_all([
  MyApp.Telemetry.Vibration,
  MyApp.Telemetry.Power
])
```

## Ingest endpoint

`SootTelemetry.Plug.Ingest` handles `POST /ingest/<stream>`. Mount it
behind `AshPki.Plug.MTLS`, either forwarded so the stream is the
remaining path segment (what `mix soot_telemetry.install` generates in a
Phoenix router) or with a `stream_name` path parameter:

```elixir
# Phoenix router, in a scope piped through AshPki.Plug.MTLS
forward "/ingest", SootTelemetry.Plug.Ingest

# Plug.Router
forward "/ingest/:stream_name", to: Plug.Builder.compile([
  {AshPki.Plug.MTLS, [require_known_certificate: true]},
  SootTelemetry.Plug.Ingest
])
```

Required headers:

| header                  | meaning                                                         |
|-------------------------|-----------------------------------------------------------------|
| `x-stream`              | stream name; must equal the stream in the URL path              |
| `x-schema-fingerprint`  | must match the active schema's fingerprint (mismatch → 409 + hint URL) |
| `x-sequence-start`      | first sequence number in the batch                              |
| `x-sequence-end`        | last sequence number in the batch                               |

Response codes:

| status | when                                                      |
|--------|-----------------------------------------------------------|
| 204    | written                                                   |
| 400    | malformed/missing headers, `x-stream` ≠ path, sequence inversion |
| 401    | no mTLS actor                                             |
| 404    | unknown stream                                            |
| 405    | non-POST                                                  |
| 409    | fingerprint mismatch *or* sequence regression past the grace window |
| 413    | body exceeds `:max_body_bytes` (default 16 MiB)           |
| 423    | stream is paused or retired                               |
| 429    | per-device or per-tenant rate-limit exhausted (with `retry-after`) |
| 500    | writer error (including a body ClickHouse cannot parse) / no active schema |

### What the server does with the body

The body is an Arrow IPC stream. This library never decodes it and has
no Arrow dependency: the plug checks headers and the certificate, then
hands the bytes to the configured `SootTelemetry.Writer`.

`SootTelemetry.Writer.ClickHouse` (what `mix soot_telemetry.install`
configures; the library default is the discarding `Writer.Noop`) sends
one `INSERT` per request, with the body read through ClickHouse's
`input()` table function:

```sql
INSERT INTO "telemetry_vibration" (`ts`, `device_id`, …, `ingest_ts`, `tenant_id`)
SELECT `ts`, `device_id`, …, toDateTime64('2026-04-27 12:00:00.000000', 6, 'UTC'), 'acme'
FROM input('`ts` DateTime64(6, \'UTC\'), `device_id` LowCardinality(String), …')
FORMAT ArrowStream
```

So ClickHouse, not Elixir, enforces the shape:

* `server_set` columns are filled from the certificate's tenant and the
  receive time. If a device sends them anyway they are **ignored**, not
  rejected — as is any other column the schema does not declare.
* A declared column missing from the body becomes NULL (or the type
  default when the column is not nullable).
* A body that is not valid Arrow, or whose column types cannot be
  converted, fails the insert and the device gets `500 writer_error`.

Known limits, all of which would need the server to read the Arrow body:

* The `x-sequence-*` headers are trusted. Nothing checks them against
  the `monotonic` column or the number of rows in the body.
* Sequence handling is a regression guard, not de-duplication. A batch
  is refused only when it starts more than 16 below the highest
  accepted `x-sequence-end`; a batch re-sent inside that window is
  inserted again. The high-water mark is keyed on the certificate id
  (it resets when a certificate is renewed) and is updated without a
  lock, so two concurrent uploads from one device can both pass.
* `required` is not enforced on the body: a required column that is
  missing or NULL in the batch is stored as the type default (`''`,
  `0`).
* `device_id` is an ordinary device-supplied column; a device can write
  any value into it. Only `tenant_id` is tied to the certificate.
* A certificate with no tenant in its SAN is still accepted;
  `tenant_id` is then NULL / empty.

## Rate limiting

Token-bucket, ETS-backed. Two bucket kinds:

* `{:device_stream, device_id, stream_id}` — per-device cap.
* `{:tenant_stream, tenant_id, stream_id}` — per-tenant aggregate cap.

Both are checked per batch. Either rejection short-circuits the
request. Configure in `config/runtime.exs`:

```elixir
config :soot_telemetry, :rate_limits,
  device_stream: [capacity: 60, refill_per_second: 10],
  tenant_stream: [capacity: 6_000, refill_per_second: 1_000]
```

## ClickHouse DDL

`SootTelemetry.ClickHouse.DDL.create_table/2` renders a
`CREATE TABLE IF NOT EXISTS` statement matching the DSL declaration.
Type mapping covers every Arrow logical type the DSL accepts (see the
table in the moduledoc); `required: false` columns are wrapped in
`Nullable(_)`, `dictionary: true` columns in `LowCardinality(_)`
(outermost), and `retention` / `clickhouse ttl` are surfaced as the
table TTL. The output for a stream using every type and flag is run
against a real ClickHouse in the test suite.

`alter_for_descriptor_change/3` diffs two stored schema descriptors and
returns the additive `ALTER TABLE ADD COLUMN` statements; non-additive
changes (removed column, type change) return `{:error, :non_additive}`
so the operator is forced to handle them explicitly.

## Mix tasks

```sh
mix soot_telemetry.gen_migrations \
      --out priv/migrations/V0001__telemetry_streams.sql \
      --stream MyApp.Telemetry.Vibration \
      --stream MyApp.Telemetry.Power \
      [--database iot]
```

`mix soot_telemetry.install` (Igniter) registers `SootTelemetry.Domain`,
generates `cpu` / `memory` / `disk` stream modules (plus
`outdoor_temperature` with `--example`), mounts the ingest route, and
sets the ClickHouse writer and `:clickhouse_url` in the host's config.

## Not implemented

* Decoding or validating the Arrow body in Elixir (see the limits
  above).
* Applying DDL. `gen_migrations` writes a `.sql` file; running it, and
  running the `ALTER TABLE` statements from
  `alter_for_descriptor_change/3` on a schema change, is up to you.
* Backfill on schema change, multi-region replication.

## Tests

```sh
docker run -d --rm --name soot-telemetry-ch -p 127.0.0.1:8123:8123 \
  -e CLICKHOUSE_DB=default_test -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 \
  clickhouse/clickhouse-server:25.4-alpine
mix test
```

`test/soot_telemetry/writer/clickhouse_local_test.exs` needs that
ClickHouse (`SOOT_TELEMETRY_TEST_CLICKHOUSE_URL` overrides
`http://localhost:8123`); everything else runs without infrastructure.
It inserts the Arrow IPC stream fixtures in `test/fixtures/arrow`,
which are generated with the pure-Elixir
[`arrow`](https://github.com/lawik/arrow) library devices use
(`test/fixtures/arrow/generate.exs`).
