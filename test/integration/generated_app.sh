#!/usr/bin/env bash
# End-to-end check of `mix soot_telemetry.install` against a freshly
# generated application on Postgres and ClickHouse.
#
#   DATABASE_URL=ecto://postgres:postgres@127.0.0.1:5432/soot_telemetry_generated_app \
#   CLICKHOUSE_URL=http://127.0.0.1:8123 \
#     test/integration/generated_app.sh
#
# Creates a throwaway Mix project in a temp directory whose only
# dependencies are this checkout and igniter (no ash_postgres, no config:
# the installer has to bring all of that), runs the installer, runs the
# Postgres migration it generated, creates the ClickHouse tables with
# `mix soot_telemetry.migrate`, and then runs the two check scripts
# inside the app, each in its own BEAM:
#
#   generated_app_check.exs    a device enrolls and uploads Arrow batches
#                              through the plugs; concurrent uploads;
#                              the session claim on Postgres; retried
#                              inserts on ClickHouse
#   generated_app_restart.exs  what a restarted node finds
#
# The Postgres database named in DATABASE_URL and a ClickHouse database
# with a random name are created by the script and dropped at the end
# (set KEEP_GENERATED_APP=1 to keep them and the project for a look).
set -euo pipefail

: "${DATABASE_URL:?set DATABASE_URL to a database this script may create and drop}"
: "${CLICKHOUSE_URL:?set CLICKHOUSE_URL to the HTTP endpoint of a ClickHouse server}"

repo="$(cd "$(dirname "$0")/../.." && pwd)"
work="$(mktemp -d)"
app="$work/telemetry_host"
export MIX_ENV=dev
export CLICKHOUSE_DATABASE="soot_telemetry_generated_app_$$_$RANDOM"

clickhouse() { curl -sS --fail-with-body "$CLICKHOUSE_URL/" --data-binary "$1"; }

cleanup() {
  status=$?
  if [ -n "${KEEP_GENERATED_APP:-}" ]; then
    echo "kept: $app (ClickHouse database $CLICKHOUSE_DATABASE)"
    exit $status
  fi
  if [ -d "$app/_build" ]; then (cd "$app" && mix ecto.drop --quiet >/dev/null 2>&1 || true); fi
  clickhouse "DROP DATABASE IF EXISTS $CLICKHOUSE_DATABASE" >/dev/null 2>&1 || true
  rm -rf "$work"
  exit $status
}
trap cleanup EXIT

step() { printf '\n==> %s\n' "$*"; }
fail() { echo "$*"; exit 1; }

step "Generating host application in $app"
(cd "$work" && mix new telemetry_host --sup >/dev/null)
cd "$app"

cat > mix.exs <<MIX
defmodule TelemetryHost.MixProject do
  use Mix.Project

  def project do
    [app: :telemetry_host, version: "0.1.0", elixir: "~> 1.18", deps: deps()]
  end

  def application do
    [extra_applications: [:logger], mod: {TelemetryHost.Application, []}]
  end

  defp deps do
    [
      {:soot_telemetry, path: "$repo"},
      {:igniter, "~> 0.9"}
    ]
  end
end
MIX

mix deps.get >/dev/null

step "mix soot_telemetry.install"
mix soot_telemetry.install --yes

grep -q "{:ash_postgres," mix.exs || fail "installer did not add :ash_postgres"
grep -q "default_string_length_count: :codepoints" config/config.exs ||
  fail "installer did not set default_string_length_count"
grep -q "TelemetryHost.Telemetry" config/config.exs || fail "domain not registered in :ash_domains"
grep -q "SootTelemetry.Registry" lib/telemetry_host/application.ex ||
  fail "SootTelemetry.Registry not in the supervision tree"
empty="$(find . -path ./deps -prune -o -path ./_build -prune -o -type f -empty -print)"
test -z "$empty" || fail "empty files generated: $empty"

# Point the generated app at the services under test. The pool is larger
# than the number of parallel uploads the check fires, and the rate
# limits are out of the way of a check that sends hundreds of requests
# for one device.
cat >> config/dev.exs <<'CONFIG'

config :telemetry_host, TelemetryHost.Repo, url: System.fetch_env!("DATABASE_URL"), pool_size: 40
config :logger, level: :warning

config :soot_telemetry,
  clickhouse_url: System.fetch_env!("CLICKHOUSE_URL"),
  rate_limits: [
    device_stream: [capacity: 1_000_000, refill_per_second: 1_000_000],
    tenant_stream: [capacity: 1_000_000, refill_per_second: 1_000_000]
  ]

config :soot_telemetry, SootTelemetry.Writer.ClickHouse,
  database: System.fetch_env!("CLICKHOUSE_DATABASE"),
  pool_size: 8
CONFIG

step "The installer's codegen: one migration, named, with every table"
# (plus the `_extensions_1` migration AshPostgres writes alongside it)
ls priv/repo/migrations/*_install_soot_telemetry.exs >/dev/null ||
  fail "no migration named install_soot_telemetry: $(ls priv/repo/migrations)"
if ls priv/repo/migrations | grep -v -E '_install_soot_telemetry(_extensions_[0-9]+)?\.exs$'; then
  fail "migrations not named after install_soot_telemetry"
fi
for table in telemetry_schemas telemetry_streams telemetry_ingest_sessions \
  tenants devices certificate_authorities certificates; do
  grep -rq "create table(:$table," priv/repo/migrations || fail "no migration creates table $table"
done

step "mix format --check-formatted (the generated code follows the exported formatter rules)"
mix format --check-formatted

step "mix compile --warnings-as-errors"
mix compile --warnings-as-errors

step "mix ash.setup"
# A database left behind by an interrupted or kept run.
mix ecto.drop --quiet >/dev/null 2>&1 || true
mix ash.setup

step "mix ash.codegen --check (nothing left to generate)"
mix ash.codegen --check

step "Running the installer again changes nothing and generates no migration"
before="$(ls priv/repo/migrations | wc -l)"
mix soot_telemetry.install --yes
test "$(ls priv/repo/migrations | wc -l)" = "$before" ||
  fail "re-running the installer generated migrations: $(ls priv/repo/migrations)"
mix ash.codegen --check

step "mix soot_telemetry.migrate (ClickHouse database $CLICKHOUSE_DATABASE)"
clickhouse "CREATE DATABASE $CLICKHOUSE_DATABASE"
mix soot_telemetry.migrate
for table in telemetry_cpu telemetry_memory telemetry_disk; do
  test "$(clickhouse "EXISTS TABLE $CLICKHOUSE_DATABASE.$table")" = "1" ||
    fail "ClickHouse table $table was not created"
done
mix soot_telemetry.migrate | tee "$work/migrate.log"
test "$(grep -c 'up to date' "$work/migrate.log")" = "3" ||
  fail "a second migrate was not a no-op"

step "Checks inside the application"
mix run "$repo/test/integration/generated_app_check.exs" "$work/state"

step "Checks after a restart (separate BEAM)"
mix run "$repo/test/integration/generated_app_restart.exs" "$work/state"

# Last, because it rewrites the schema: a resource that is gone (file,
# snapshot and table) is generated again by the installer, and the
# migration for it must not reuse the name of the first one, or Ecto
# refuses to migrate at all.
step "Re-installing after a generated resource was deleted: a second, differently named migration"
rm lib/telemetry_host/ingest_session.ex
rm -rf priv/resource_snapshots/repo/telemetry_ingest_sessions
mix run --no-start -e '
  {:ok, _} = Application.ensure_all_started(:ecto_sql)
  {:ok, _} = Application.ensure_all_started(:postgrex)
  {:ok, _} = TelemetryHost.Repo.start_link()
  TelemetryHost.Repo.query!("DROP TABLE telemetry_ingest_sessions")
' 2>/dev/null || fail "could not drop telemetry_ingest_sessions"
mix soot_telemetry.install --yes
test -f lib/telemetry_host/ingest_session.ex || fail "installer did not generate IngestSession again"
ls priv/repo/migrations/*_install_soot_telemetry_2.exs >/dev/null ||
  fail "no migration named install_soot_telemetry_2: $(ls priv/repo/migrations)"
test "$(ls priv/repo/migrations/*_install_soot_telemetry.exs | wc -l)" = 1 ||
  fail "two migrations named install_soot_telemetry"
mix ash.migrate
mix ash.codegen --check

step "generated app OK"
