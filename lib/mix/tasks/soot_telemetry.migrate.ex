defmodule Mix.Tasks.SootTelemetry.Migrate do
  @shortdoc "Create or alter the ClickHouse tables of the telemetry streams"

  @moduledoc """
  Bring the ClickHouse tables in line with the declared telemetry
  streams: create the missing ones, add missing columns, update the TTL.

      mix soot_telemetry.migrate
      mix soot_telemetry.migrate --dry-run
      mix soot_telemetry.migrate --stream MyApp.Telemetry.Vibration --database iot

  Without `--stream` it works on the modules listed under
  `config :soot_telemetry, streams: [...]`. It connects with the same
  settings as `SootTelemetry.Writer.ClickHouse` (`:clickhouse_url` and
  the writer's own config).

  It is safe to run any number of times: every statement is derived from
  what the table looks like now, and nothing is run for a table that
  already matches. A change it cannot make by adding (a removed or
  retyped column, another `order_by` or engine) is reported, that
  stream is left alone, and the task exits non-zero.

  See `SootTelemetry.ClickHouse.Migrator` for the rules and for running
  the same thing from a release.

  ## Options

    * `--stream MODULE` — a stream module; repeat for several.
    * `--database NAME` — qualify table names with this database.
    * `--dry-run` — print the statements without running them.
  """

  use Mix.Task

  alias SootTelemetry.ClickHouse.Migrator

  @switches [stream: [:string, :keep], database: :string, dry_run: :boolean]

  @impl Mix.Task
  def run(args) do
    Mix.Task.run("app.config")
    {:ok, _} = Application.ensure_all_started(:ch)
    {opts, _} = OptionParser.parse!(args, strict: @switches)

    streams = Mix.Tasks.SootTelemetry.GenMigrations.streams(opts)
    dry_run? = Keyword.get(opts, :dry_run, false)

    {status, results} =
      Migrator.migrate(streams, Keyword.take(opts, [:database]) ++ [dry_run: dry_run?])

    Enum.each(results, &report(&1, dry_run?))

    if status == :error do
      Mix.raise("some telemetry tables could not be migrated; see above")
    end
  end

  defp report(%{action: :error} = result, _dry_run?) do
    Mix.shell().error("#{result.table}: #{Migrator.describe_error(result.error)}")
  end

  defp report(%{action: :none} = result, _dry_run?) do
    Mix.shell().info("#{result.table}: up to date")
  end

  defp report(result, dry_run?) do
    verb =
      case {result.action, dry_run?} do
        {:create, false} -> "created"
        {:create, true} -> "would create"
        {:alter, false} -> "altered"
        {:alter, true} -> "would alter"
      end

    Mix.shell().info("#{result.table}: #{verb}")
    Enum.each(result.statements, &Mix.shell().info("  " <> String.replace(&1, "\n", "\n  ")))
  end
end
