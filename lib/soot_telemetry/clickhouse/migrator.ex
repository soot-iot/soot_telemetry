defmodule SootTelemetry.ClickHouse.Migrator do
  @moduledoc """
  Brings the ClickHouse tables in line with the declared streams.

      SootTelemetry.ClickHouse.Migrator.migrate()

  or, from a checkout, `mix soot_telemetry.migrate`. Both work on the
  stream modules listed under `config :soot_telemetry, streams: [...]`
  unless given others.

  For each stream the migrator looks at the table as it is in ClickHouse
  (`system.tables`, `system.columns`) and decides:

    * **no table** — run the `CREATE TABLE IF NOT EXISTS` statement from
      `SootTelemetry.ClickHouse.DDL.create_table/2`.
    * **a table missing declared columns** — one
      `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` per missing column
      (`DDL.add_columns/3`).
    * **a table whose TTL differs from the declared one** (`retention`
      or `clickhouse ttl`) — `ALTER TABLE ... MODIFY TTL ...`, or
      `REMOVE TTL` when the stream no longer declares one. Rows already
      past the new TTL go at ClickHouse's next TTL merge.
    * **a plain `MergeTree` table without a deduplication log** —
      `ALTER TABLE ... MODIFY SETTING
      non_replicated_deduplication_window = N`, so that the writer's
      `insert_deduplication_token` takes effect
      (`DDL.deduplication_window/1`). A table that already has the
      setting, whatever its value, is left alone.
    * **nothing to do** — no statement.

  Because every decision is made from the live table, running it again
  does nothing, and it does not matter how the table got to where it is.

  What cannot be done by adding is not attempted. A column that was
  removed from the declaration or changed type, or a different
  `order_by`, make the stream's result
  `{:error, {:incompatible, reasons}}`; none of its statements run, the
  other streams are still migrated, and `migrate/2` returns `{:error,
  results}`. Resolve those by hand (ClickHouse cannot change a sorting
  key in place; a new table and a backfill is the usual way), then run
  it again. The engine, `partition_by` and other `settings` of an
  existing table are not compared: ClickHouse rewrites them (a managed service
  substitutes its own engine, expressions are stored normalised), and
  none of them can be changed in place anyway.

  ## Where it runs

  Migrate before the new code starts taking traffic: the ingest plug
  accepts a schema as soon as `SootTelemetry.Registry` has registered
  it, and an insert into a table that lacks a new column fails (the
  device gets a 500 and retries). In a release:

      bin/my_app eval "SootTelemetry.ClickHouse.Migrator.migrate!()"

  ## Options

    * `:conn` — a `Ch` connection or pool to use. Without it a
      connection is opened for the duration of the call from the same
      settings `SootTelemetry.Writer.ClickHouse` uses.
    * `:database` — qualify table names with this database. Default: the
      connection's database.
    * `:tables` — `%{stream_name => table}` for streams registered under
      a custom `clickhouse_table`. Default: `telemetry_<stream name>`.
    * `:dry_run` — plan only; nothing is executed.
  """

  alias SootTelemetry.ClickHouse.DDL
  alias SootTelemetry.Stream.Info
  alias SootTelemetry.Writer.ClickHouse, as: Writer

  @typedoc "What happened, or with `dry_run: true` would happen, to one stream's table."
  @type result :: %{
          stream: atom(),
          module: module(),
          table: String.t(),
          action: :create | :alter | :none | :error,
          statements: [String.t()],
          error: nil | {:incompatible, [term()]} | {:clickhouse, term()}
        }

  @doc """
  Migrate the tables of `modules` (default: the configured streams).

  Returns `{:ok, results}` when every stream is created, altered or
  already up to date, `{:error, results}` when at least one could not
  be; each result says which.
  """
  @spec migrate([module()] | nil, keyword()) :: {:ok, [result()]} | {:error, [result()]}
  def migrate(modules \\ nil, opts \\ []) do
    modules = modules || SootTelemetry.streams()

    with_conn(opts, fn conn ->
      results = Enum.map(modules, &migrate_stream(conn, &1, opts))
      if Enum.any?(results, &(&1.action == :error)), do: {:error, results}, else: {:ok, results}
    end)
  end

  @doc "Like `migrate/2`, raising when a stream could not be migrated."
  @spec migrate!([module()] | nil, keyword()) :: [result()]
  def migrate!(modules \\ nil, opts \\ []) do
    case migrate(modules, opts) do
      {:ok, results} ->
        results

      {:error, results} ->
        failed = Enum.filter(results, &(&1.action == :error))

        raise "soot_telemetry: could not migrate " <>
                Enum.map_join(failed, "; ", &"#{&1.table}: #{describe_error(&1.error)}")
    end
  end

  @doc "A one-line description of a result's `:error`."
  @spec describe_error(term()) :: String.t()
  def describe_error({:incompatible, reasons}), do: Enum.map_join(reasons, ", ", &describe/1)
  def describe_error({:clickhouse, %{__exception__: true} = e}), do: Exception.message(e)
  def describe_error(other), do: inspect(other)

  defp describe({:removed, name}),
    do: "column #{name} exists in the table but is no longer declared"

  defp describe({:changed, name, existing, wanted}),
    do: "column #{name} is #{existing} in the table and #{wanted} in the declaration"

  defp describe({:order_by, existing, wanted}),
    do: "the table is ordered by (#{existing}) and the declaration by (#{wanted})"

  # ─── one stream ────────────────────────────────────────────────────────

  defp migrate_stream(conn, module, opts) do
    name = Info.name(module)
    table = Map.get(Keyword.get(opts, :tables, %{}), name, DDL.table_name(module))
    database = Keyword.get(opts, :database)
    qualified = if database, do: "#{database}.#{table}", else: table

    result = %{
      stream: name,
      module: module,
      table: qualified,
      action: :none,
      statements: [],
      error: nil
    }

    with {:ok, existing} <- describe_table(conn, database, table),
         {:ok, statements} <- plan(conn, module, existing, database, table, qualified),
         :ok <- run(conn, statements, opts) do
      %{result | action: action(existing, statements), statements: statements}
    else
      {:error, reason} -> %{result | action: :error, error: reason}
    end
  end

  defp action(nil, _statements), do: :create
  defp action(_existing, []), do: :none
  defp action(_existing, _statements), do: :alter

  defp plan(_conn, module, nil, database, table, _qualified) do
    create = DDL.create_table(module, database: database, table: table)
    {:ok, [String.trim_trailing(create, ";")]}
  end

  defp plan(conn, module, existing, _database, _table, qualified) do
    with :ok <- compatible(module, existing),
         {:ok, add} <- add_columns(qualified, existing, module),
         {:ok, ttl} <- ttl_statements(conn, qualified, existing, module) do
      {:ok, add ++ ttl ++ deduplication_statements(qualified, existing, module)}
    end
  end

  @dedup_setting "non_replicated_deduplication_window"

  # Only for an engine that is still what was declared: a managed
  # service that substituted a replicated or shared engine deduplicates
  # without the setting.
  defp deduplication_statements(qualified, existing, module) do
    with {:ok, window} <- DDL.deduplication_window(module),
         true <- String.ends_with?(existing.engine, "MergeTree"),
         false <- String.starts_with?(existing.engine, ["Replicated", "Shared"]),
         false <- String.contains?(existing.create_query, @dedup_setting) do
      ["ALTER TABLE #{qualified} MODIFY SETTING #{@dedup_setting} = #{window}"]
    else
      _ -> []
    end
  end

  defp add_columns(qualified, existing, module) do
    case DDL.add_columns(qualified, existing.columns, DDL.columns(module)) do
      {:ok, statements} -> {:ok, statements}
      {:error, {:non_additive, differences}} -> {:error, {:incompatible, differences}}
    end
  end

  defp compatible(module, existing) do
    wanted = Enum.map_join(Info.clickhouse(module).order_by, ", ", &Atom.to_string/1)

    if existing.sorting_key == wanted do
      :ok
    else
      {:error, {:incompatible, [{:order_by, existing.sorting_key, wanted}]}}
    end
  end

  # ClickHouse stores the TTL expression in its own spelling
  # (`toIntervalMonth(12)` for `INTERVAL 12 MONTH`), so the declared one
  # is put through the server's formatter before the two are compared.
  defp ttl_statements(conn, qualified, existing, module) do
    case {DDL.ttl(module), existing.ttl} do
      {nil, nil} ->
        {:ok, []}

      {nil, _ttl} ->
        {:ok, ["ALTER TABLE #{qualified} REMOVE TTL"]}

      {wanted, current} ->
        case normalise_ttl(conn, wanted) do
          {:ok, ^current} -> {:ok, []}
          {:ok, _other} -> {:ok, ["ALTER TABLE #{qualified} MODIFY TTL #{wanted}"]}
          {:error, _} = error -> error
        end
    end
  end

  defp normalise_ttl(conn, expression) do
    statement = "ALTER TABLE t MODIFY TTL " <> expression

    with {:ok, [[formatted]]} <-
           query(conn, "SELECT formatQuerySingleLine({statement:String})", %{
             "statement" => statement
           }) do
      {:ok, formatted_ttl(formatted)}
    end
  end

  # ─── ClickHouse ────────────────────────────────────────────────────────

  defp describe_table(conn, database, table) do
    params = %{"table" => table, "database" => database || ""}
    in_database = "database = if({database:String} = '', currentDatabase(), {database:String})"

    with {:ok, tables} <-
           query(
             conn,
             "SELECT sorting_key, create_table_query, engine FROM system.tables " <>
               "WHERE #{in_database} AND name = {table:String}",
             params
           ),
         {:ok, columns} <-
           query(
             conn,
             "SELECT name, type FROM system.columns " <>
               "WHERE #{in_database} AND table = {table:String} ORDER BY position",
             params
           ) do
      case tables do
        [] ->
          {:ok, nil}

        [[sorting_key, create_query, engine]] ->
          {:ok,
           %{
             sorting_key: sorting_key,
             engine: engine,
             create_query: create_query,
             ttl: table_ttl(create_query),
             columns: Enum.map(columns, fn [name, type] -> {name, type} end)
           }}
      end
    end
  end

  # In a stored CREATE TABLE the table TTL is the last clause but for
  # SETTINGS.
  defp table_ttl(create_query) do
    case Regex.run(~r/\sTTL\s+(.+?)(?:\s+SETTINGS\s.*)?$/s, create_query) do
      [_, ttl] -> String.trim(ttl)
      nil -> nil
    end
  end

  # The formatter prints `ALTER TABLE t (MODIFY TTL <expr>)`; older
  # servers leave the parentheses out.
  defp formatted_ttl(formatted) do
    case Regex.run(~r/^ALTER TABLE t \(MODIFY TTL\s+(.+)\)$/s, formatted) ||
           Regex.run(~r/^ALTER TABLE t MODIFY TTL\s+(.+)$/s, formatted) do
      [_, ttl] -> String.trim(ttl)
      nil -> nil
    end
  end

  defp run(_conn, [], _opts), do: :ok

  defp run(conn, [statement | rest], opts) do
    if Keyword.get(opts, :dry_run, false) do
      :ok
    else
      with {:ok, _} <- query(conn, statement, %{}), do: run(conn, rest, opts)
    end
  end

  defp query(conn, statement, params) do
    case Ch.query(conn, statement, params) do
      {:ok, %{rows: rows}} -> {:ok, rows}
      {:error, reason} -> {:error, {:clickhouse, reason}}
    end
  end

  defp with_conn(opts, fun) do
    case Keyword.fetch(opts, :conn) do
      {:ok, conn} ->
        fun.(conn)

      :error ->
        {:ok, conn} = Ch.start_link(Keyword.put(Writer.connection_options(), :pool_size, 1))

        try do
          fun.(conn)
        after
          GenServer.stop(conn)
        end
    end
  end
end
