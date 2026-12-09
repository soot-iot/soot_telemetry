# `soot_telemetry`

The backend telemetry layer of the Soot IoT framework: a Spark DSL for
declaring Arrow-typed telemetry streams, schema fingerprints, the
`POST /ingest/<stream>` plug devices upload batches to (which validates
every batch against the schema and de-duplicates retries), a ClickHouse
writer, and a ClickHouse DDL generator.

Depends on [`ash_pki`](https://github.com/soot-iot/ash_pki) (mTLS
plug), [`soot_core`](https://github.com/soot-iot/soot_core) (tenant +
device resources, certificate → device resolver), the
[`ch`](https://hex.pm/packages/ch) ClickHouse driver and the pure-Elixir
[`arrow`](https://github.com/lawik/arrow) library (a git dependency
until its 0.2 is on Hex). Targets Elixir 1.20 / OTP 29 (`~> 1.18` in
`mix.exs`).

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
      field :device_id, :string, dictionary: true, server_set: true, required: true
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
| `required: true` | non-nullable ClickHouse column (otherwise `Nullable(_)`); the device must send the column, without nulls |
| `dictionary: true` | `LowCardinality(_)` column and a dictionary-encoding hint for the device. `:string` / `:binary` only |
| `server_set: true` | the device does not send the column (a batch that does is refused); the ClickHouse writer fills it. Supported on `:tenant_id` and `:device_id` (the authenticated device's tenant and id, as UUID strings) and `:ingest_ts` (time the batch was received) |
| `monotonic: true` | the integer column holding the rows' per-(device, stream) sequence numbers. The ingest plug checks it against the `x-sequence-*` headers |

`tenant_scope` says whose data the stream holds:

* `:per_tenant` (default) — every row belongs to the tenant of the
  device that wrote it. The stream must declare
  `field :tenant_id, :string, server_set: true, required: true` and
  list `:tenant_id` first in `order_by`. A device without a tenant is
  refused (`403 tenant_required`), and the per-tenant rate limit
  applies.
* `:shared` — one data set across tenants. Any authenticated device may
  write; `:tenant_id` is optional and, when declared, nullable; only the
  per-device rate limit applies.

A declaration is rejected at compile time when it cannot work:
`server_set` on any other column, a `:tenant_id` or `:device_id` field
that is not `server_set` (identity never comes from the request body),
a stream that breaks the `tenant_scope` rules above, `dictionary` on a
numeric column, an `order_by` column that is undeclared or not
`required: true` (ClickHouse refuses nullable sorting keys), more than
one `monotonic` field or one that is not a device-supplied integer, a
duplicated field name, or a `retention` that cannot be turned into a
TTL (it must be a single `days:` / `months:` / `years:` pair, and needs
a `:ts` column unless `clickhouse ttl` is set).

`paused true` on the stream makes `SootTelemetry.Registry` register it
paused.

`SootTelemetry.Schema.Fingerprint.compute/1` produces a stable
hex-SHA-256 fingerprint of the schema descriptor (stream name, tenant
scope, and every field with its flags, in declaration order); key
ordering inside the descriptor doesn't change the hash. The descriptor
is what devices receive in their contract bundle.

## Resources

* `SootTelemetry.Schema` — versioned schema rows, one per unique
  fingerprint per stream. Fingerprint and descriptor never change; the
  status is `:active` for the stream's current schema, `:deprecated`
  for the ones it replaced, `:retired` when an operator rules one out.
* `SootTelemetry.StreamRow` — registered streams. Points at
  `current_schema_id`. Lifecycle: `:active` ⇄ `:paused`, terminal
  `:retired`.
* `SootTelemetry.IngestSession` — one row per (device, stream): the
  start and end of the last accepted batch, the claim of an upload in
  flight, and batch/byte counters. `device_id` and `tenant_id` are the
  `soot_core` device and tenant ids.

All three ship as ETS-backed defaults built from the
`SootTelemetry.Resource.*` extensions; a deployment declares its own
(e.g. AshPostgres-backed) modules with the same extension and points
`config :soot_telemetry, stream_row: …, schema: …, ingest_session: …`
at them (`mix soot_telemetry.install` generates all three, see "Mix
tasks"). The ingest session's `claim` / `commit` / `release` actions
are conditional updates, so the data layer behind it must apply an
update's filter and write in one statement (AshPostgres does).

## From declaration to a working stream

Three steps, in this order on every deploy:

1. **Declare** the stream module and list it in config:

   ```elixir
   config :soot_telemetry,
     streams: [MyApp.Telemetry.Vibration, MyApp.Telemetry.Power]
   ```

2. **Migrate ClickHouse**: `mix soot_telemetry.migrate`, or in a release
   `bin/my_app eval "SootTelemetry.ClickHouse.Migrator.migrate!()"`.
   For each configured stream it compares the declaration with the
   table as it exists and creates the table, adds missing columns
   (`ALTER TABLE … ADD COLUMN IF NOT EXISTS`) or updates the TTL
   (`MODIFY TTL` / `REMOVE TTL`), and gives a plain `MergeTree` table
   that has none a deduplication log (`MODIFY SETTING
   non_replicated_deduplication_window`). It is derived from the live table, so
   running it again does nothing. Changes that adding cannot make — a
   removed or retyped column, a different `order_by` — are reported per
   stream and left for you; that stream is not touched and the task
   exits non-zero. The engine, `partition_by` and other `settings` of
   an existing table are not compared.

3. **Register at boot**: put `SootTelemetry.Registry` in your
   supervision tree after the Repo.

   ```elixir
   children = [MyApp.Repo, SootTelemetry.Registry, MyAppWeb.Endpoint]
   ```

   It registers every configured stream before the next child starts
   and fails the boot if one cannot be registered. A new stream gets
   schema version 1. A changed declaration gets the next version, which
   becomes the stream's current, `:active` schema, while the previous
   one becomes `:deprecated`; from then on the ingest endpoint accepts
   the new fingerprint only and answers the old one with
   `409 fingerprint_mismatch`. Reverting a declaration reactivates its
   old schema row. The stream row's `module`, `tenant_scope`,
   `retention` and `partitioning` follow the declaration on every
   registration; `clickhouse_table` changes only when
   `Registry.register(module, clickhouse_table: …)` says so. Pause and
   retirement set at runtime survive re-registration.

`mix soot_telemetry.install` does 1 and 3 for the streams it generates.
`SootTelemetry.Registry.register/2` and `register_all/2` do step 3 from
code.

Migrate before the new code serves traffic. If a new schema is
registered first, inserts fail until the columns exist: devices get
`500 writer_error`, nothing is recorded, and their retries succeed once
the migration has run.

## Ingest endpoint

`SootTelemetry.Plug.Ingest` handles `POST /ingest/<stream>`. Mount it
behind the plugs that authenticate the device — `AshPki.Plug.MTLS` and
`SootCore.Plug.MTLS.Resolver` for mTLS — either forwarded so the stream
is the remaining path segment (what `mix soot_telemetry.install`
generates in a Phoenix router) or with a `stream_name` path parameter:

```elixir
# Phoenix router, in a scope piped through the two plugs above
forward "/ingest", SootTelemetry.Plug.Ingest

# Plug.Router
forward "/ingest/:stream_name", to: Plug.Builder.compile([
  {AshPki.Plug.MTLS, [require_known_certificate: true]},
  SootCore.Plug.MTLS.Resolver,
  SootTelemetry.Plug.Ingest
])
```

### Who is writing

The plug reads the authenticated device from `conn.assigns` (key
`:soot_core_device`, or the plug's `:device_assign` option) and needs
only this from it (`SootTelemetry.Ingest.Device`):

| key          | meaning |
|--------------|---------|
| `:id`        | stable device identity, a UUID string; must survive credential renewal |
| `:tenant_id` | the device's tenant, a UUID string, or `nil` |
| `:state`     | optional; when present it must be `:operational` |

A `SootCore.Device` fits as it is, and so does any map another
authentication plug assigns. When the default assign is missing but
`AshPki.Plug.MTLS` ran, the plug runs `SootCore.Plug.MTLS.Resolver`
itself, so a pipeline with only the mTLS plug works.

The stored `device_id` and `tenant_id` columns, the sequence high-water
mark and the rate limits are all keyed on that device. Renewing a
certificate changes none of them.

### Request

| header                  | meaning                                                         |
|-------------------------|-----------------------------------------------------------------|
| `x-stream`              | stream name; must equal the stream in the URL path              |
| `x-schema-fingerprint`  | must match the stream's current schema fingerprint (mismatch → 409 + hint URL) |
| `x-sequence-start`      | sequence number of the first row in the body                    |
| `x-sequence-end`        | sequence number of the last row in the body                     |

The body is an Arrow IPC stream with the schema's device-supplied
columns. It is decoded with the [`arrow`](https://github.com/lawik/arrow)
library and checked in full before anything is written
(`SootTelemetry.Ingest.Batch`):

* every column is a declared, device-supplied field of the right Arrow
  type; columns are matched by name, an optional column may be omitted,
  `string` / `binary` columns may be dictionary-encoded;
* `required` columns are present and contain no nulls;
* a `server_set` column in the body is refused;
* with a `monotonic` field, its column is strictly increasing, starts at
  `x-sequence-start` and ends at `x-sequence-end` (gaps are fine);
  without one, the body holds exactly `end - start + 1` rows;
* at least one row.

A body that fails gets `400 {"error": "invalid_body", "code": …}` with
the offending column or the decoder's message, and never reaches
ClickHouse. Codes: `invalid_arrow`, `unknown_column`,
`server_set_column`, `duplicate_column`, `missing_column`,
`column_type_mismatch`, `null_in_required_column`, `empty_batch`,
`sequence_mismatch`, `row_count_mismatch`.

Decoding is bounded: the body by `:max_body_bytes` (default 16 MiB),
each Arrow message — also after LZ4/ZSTD decompression — by the same
number, record batches by `:max_rows` (default 1,000,000); the body is
read one message at a time and nothing decoded is retained.

### Sequence numbers, retries and replays

Per (device, stream) the server keeps the start and end of the last
batch it accepted. For a batch `[start, end]`:

| batch                                           | result |
|-------------------------------------------------|--------|
| first ever, or `start` above the stored end     | written, `204` |
| same `start`, same `end` as the last batch      | `204`, nothing written (the device missed the response) |
| same `start`, later `end`                       | only the rows above the stored end are written, `204` |
| anything else at or below the stored end        | `409 sequence_regression` with `seen_high_water` |

The decision and the write are tied together by a claim on the session
row, taken with a single conditional update, so two copies of a batch
arriving at once cannot both be inserted: the loser gets
`503 upload_in_progress` (`retry-after: 1`). If the writer fails the
claim is dropped, nothing is recorded and the device's retry is
written.

On Postgres the conditional update is the whole mechanism (`UPDATE …
WHERE` the row is as the caller read it and unclaimed), so it holds
across any number of nodes on one database; no lock is involved. Only
the ETS default, which cannot do that atomically, adds a node-local
lock.

One window is left open by the claim: the node dies between the
ClickHouse insert and the session update, or the insert outlives
`:claim_lease_ms` (default 60 s). The device's retry is then inserted a
second time. The ClickHouse writer closes it on the store's side: every
insert carries an `insert_deduplication_token` derived from device,
stream, sequence range and a digest of the body, and ClickHouse drops an
insert whose token it has seen. That needs a table with a deduplication
log: a `Replicated*MergeTree`, or a plain `MergeTree` with
`non_replicated_deduplication_window`, which the generated DDL sets to
10 000 inserts (declare the setting under `clickhouse settings` for
another value) and `mix soot_telemetry.migrate` adds to existing tables.
Rows can still be stored twice when the retry is not byte-identical
(rows appended, or re-encoded), when more inserts than the window holds
reached the table in between, or with a custom writer or an engine
without deduplication. See `SootTelemetry.Ingest.Sequence` and
`SootTelemetry.Writer.ClickHouse`.

What a device must do:

1. Number the rows of a stream with strictly increasing integers and
   persist the last number used.
2. Send `x-sequence-start` / `x-sequence-end` equal to the first and
   last row's numbers (and fill the `monotonic` column with them).
3. After a failed or unanswered upload, send again with the **same
   start and the same rows under the same numbers**; later rows may be
   appended. Do not renumber or drop rows from the front of a batch
   that has been sent until a response for it arrives.
4. On `409 sequence_regression`, continue numbering above
   `seen_high_water`. On `503`, retry after `retry-after`.

### Responses

| status | when                                                      |
|--------|-----------------------------------------------------------|
| 204    | stored, by this request or by the earlier one it repeats  |
| 400    | malformed/missing headers, `x-stream` ≠ path, sequence inversion, `invalid_body` |
| 401    | `device_required`: no authenticated device on the connection |
| 403    | `unknown_device` (valid certificate, no device), `device_not_operational`, `tenant_required` |
| 404    | unknown stream                                            |
| 405    | non-POST                                                  |
| 409    | `fingerprint_mismatch` or `sequence_regression`           |
| 413    | body exceeds `:max_body_bytes`                            |
| 423    | stream is paused or retired                               |
| 429    | per-device or per-tenant rate limit exhausted (with `retry-after`) |
| 500    | `writer_error` (nothing recorded; retry) / `no_active_schema` |
| 503    | `upload_in_progress` (with `retry-after`)                 |

### Writing to ClickHouse

`SootTelemetry.Writer.ClickHouse` (what `mix soot_telemetry.install`
configures; the library default is the discarding `Writer.Noop`) sends
one `INSERT` per accepted batch, with the body read through ClickHouse's
`input()` table function and the `server_set` columns added from the
authenticated device and the receive time:

```sql
INSERT INTO "telemetry_vibration" (`ts`, `axis_x`, …, `ingest_ts`, `device_id`, `tenant_id`)
SELECT `ts`, `axis_x`, …, toDateTime64('2026-04-27 12:00:00.000000', 6, 'UTC'), '<device uuid>', '<tenant uuid>'
FROM input('`ts` DateTime64(6, \'UTC\'), `axis_x` Nullable(Float32), …')
FORMAT ArrowStream
```

## Reading rows back

`SootTelemetry.ClickHouse.Reader` reads a registered stream's rows for
an operator page or a console check: the latest rows, the row count and
the time of the newest row, and numeric columns over a time range as
one value per time bucket, for a chart. It is not a query layer (no
free-form filters or pagination, and one fixed aggregation).

```elixir
actor = %{role: :admin, tenant_id: tenant_id}

{:ok, %{columns: columns, rows: rows}} =
  SootTelemetry.ClickHouse.Reader.latest(:vibration, actor: actor, limit: 50)

{:ok, %{count: count, newest: newest}} =
  SootTelemetry.ClickHouse.Reader.summary(:vibration, actor: actor, device_id: device_id)

# both at once
{:ok, %{columns: _, rows: _, count: _, newest: _}} =
  SootTelemetry.ClickHouse.Reader.snapshot(:vibration, actor: actor)
```

Rows are maps keyed by column name, newest first (by `ts`, else the
first timestamp field, else `ingest_ts`). `:limit` defaults to 50 and
is capped at 1000.

```elixir
{:ok, %{bucket: 300, series: series, other_devices: 0}} =
  SootTelemetry.ClickHouse.Reader.series(:vibration,
    actor: actor,
    columns: ["axis_x", "axis_y"],
    from: ~U[2026-04-27 00:00:00Z],
    until: ~U[2026-04-28 00:00:00Z]
  )

# series: [%{device_id: "…", rows: 1440,
#            points: [%{at: ~U[2026-04-27 00:00:00Z],
#                       values: %{"axis_x" => %{avg: 0.4, min: 0.1, max: 0.9, count: 5}}}, …]}, …]
```

`series/2` aggregates in ClickHouse: per time bucket and column the
average, minimum and maximum of the non-`NULL` values and their number.
The bucket width follows the range (the smallest of 1 s, 2 s, 5 s, ...,
1 d that gives at most 300 buckets: 15 s for an hour, 5 min for a day,
1 h for a week) or is given with `:bucket`; a range may not have more
than 500 buckets. Buckets are aligned to the Unix epoch in UTC and the
range is widened to whole buckets. A bucket without rows is absent, so
a gap in the data is a gap in `points`. By default there is one series
per device, for the 8 devices (`:max_series`, at most 20) with the most
rows in the range, and `other_devices` counts the rest; `device_id:`
gives that device's series and `group: :none` one series over all rows.
`:columns` takes up to 8 integer or float columns of the schema;
`Reader.numeric_columns/1` lists the candidates of an `authorize/2`
scope.

Authorization is decided in one function, `Reader.authorize/2`, which
every read goes through:

* the stream row and its schema are read through Ash as the actor, so
  the resource policies decide who may see a stream (by default an
  actor with `role: :admin`); anyone else gets `{:error, :forbidden}`;
* a stream with a `tenant_id` column (every `tenant_scope :per_tenant`
  stream) is only read with `tenant_id = <the actor's tenant_id>`; an
  actor without a `tenant_id` gets `{:error, :forbidden}`;
* a `tenant_scope :shared` stream without a `tenant_id` column is read
  whole by whoever may read the stream row.

Table and column names come from the stream row and the schema
descriptor and are quoted as identifiers; the tenant id, device id,
limit, time range and bucket width are ClickHouse query parameters. Queries run on the writer's
connection pool. An unreachable ClickHouse, a missing table or a pool
that is not running is `{:error, {:clickhouse, message}}`.

## Rate limiting

Token-bucket, ETS-backed. Two bucket kinds:

* `{:device_stream, device_id, stream_id}` — per-device cap.
* `{:tenant_stream, tenant_id, stream_id}` — per-tenant aggregate cap,
  on `tenant_scope :per_tenant` streams only.

Both are checked per batch, before the body is read. Either rejection
short-circuits the request. Configure in `config/runtime.exs`:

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
table TTL.

`DDL.add_columns/3` diffs the columns a table has against the declared
ones and returns the `ALTER TABLE … ADD COLUMN IF NOT EXISTS`
statements, or `{:error, {:non_additive, differences}}` for a removed
or retyped column. `alter_for_descriptor_change/3` does the same
between two stored schema descriptors.
`SootTelemetry.ClickHouse.Migrator` is what runs them.

The migrator, the generated DDL for a stream using every type and flag,
and the writer are all exercised against a real ClickHouse in the test
suite.

## Mix tasks

```sh
mix soot_telemetry.migrate [--dry-run] [--stream MyApp.Telemetry.Vibration] [--database iot]

mix soot_telemetry.gen_migrations --out priv/migrations/clickhouse/telemetry.sql \
      [--stream MyApp.Telemetry.Vibration] [--database iot]
```

Both default to the streams in `config :soot_telemetry, streams:`.
`migrate` applies DDL as described above; `gen_migrations` only writes
the `CREATE TABLE` statements to a file, for review or for a deployment
that applies SQL with its own tooling.

`mix soot_telemetry.install` (Igniter; also `mix igniter.install
soot_telemetry`) sets a host application up from nothing:

* composes `soot_core.install` (and through it `ash_pki.install` and
  `ash_postgres.install`; `:ash_postgres` is added and fetched if the
  project lacks it): Repo, device and PKI resources, the `:device_mtls`
  router pipeline;
* generates `<App>.TelemetrySchema`, `<App>.TelemetryStream` and
  `<App>.IngestSession` on AshPostgres (tables `telemetry_schemas`,
  `telemetry_streams`, `telemetry_ingest_sessions`), the domain
  `<App>.Telemetry` that lists them (so `mix ash.codegen` sees them),
  and registers all four in config; the one queued migration is named
  `install_soot_telemetry` (never `initialize`; `_2`, `_3`, ... when a
  migration of that name exists) and also holds the `soot_core` and
  `ash_pki` tables on a first install; a re-run that generates nothing
  queues none;
* sets `config :ash, default_string_length_count: :codepoints` if unset;
* generates `cpu` / `memory` / `disk` stream modules (plus
  `outdoor_temperature` with `--example`), lists them under `:streams`,
  adds `SootTelemetry.Registry` to the application's children after the
  Repo;
* mounts `forward "/ingest", SootTelemetry.Plug.Ingest` in the
  `:device_mtls` scope when the project has a Phoenix router;
* sets the ClickHouse writer and `:clickhouse_url` in the host's config.

Then `mix ash.setup` and `mix soot_telemetry.migrate`.

## Out of scope

* Non-additive schema changes (dropping or retyping a column, changing
  the sorting key) and backfills. The migrator reports them; carrying
  them out is an operator decision.
* Multi-region replication.
* Sequence numbers above 2^63 − 1.

## Tests

```sh
mix test          # everything that needs no infrastructure

docker run -d --rm --name soot-telemetry-ch -p 127.0.0.1:18123:8123 \
  -e CLICKHOUSE_DB=default_test -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 \
  clickhouse/clickhouse-server:26.11-alpine
SOOT_TELEMETRY_TEST_CLICKHOUSE_URL=http://127.0.0.1:18123 mix test
```

The writer, migrator and `mix soot_telemetry.migrate` tests
(`test/soot_telemetry/writer/clickhouse_local_test.exs`,
`clickhouse/migrator_test.exs`, `mix_tasks_test.exs`) are tagged
`:clickhouse`. They create and drop tables and databases, so they run
only when `SOOT_TELEMETRY_TEST_CLICKHOUSE_URL` names the server to use
(with a user allowed to create databases); there is no default URL, and
without the variable `mix test` says that it skips them. CI sets it.
Request bodies in the tests are built with the same `arrow` library
devices encode with (`test/support/arrow_body.ex`).

`test/integration/generated_app.sh` (its own CI job) proves the
installer and the Postgres side, which the unit tests run on ETS:

```sh
DATABASE_URL=ecto://postgres:postgres@127.0.0.1:5432/soot_telemetry_generated_app \
CLICKHOUSE_URL=http://127.0.0.1:8123 test/integration/generated_app.sh
```

It generates a bare application, runs the installer, the Postgres
migration and `mix soot_telemetry.migrate`, enrolls devices through
`SootCore.Plug.Enroll` and uploads Arrow batches through the mTLS,
resolver and ingest plugs into ClickHouse; then the session claim as a
conditional `UPDATE` (30 concurrent claims, one winner), concurrent
uploads of the same and of different batches (one insert each), an
insert whose answer is lost and one that outlives its claim (ClickHouse
keeps one copy), and a second BEAM that reads rows of a stream it has
never loaded.
