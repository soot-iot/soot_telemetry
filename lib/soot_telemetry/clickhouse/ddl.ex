defmodule SootTelemetry.ClickHouse.DDL do
  @moduledoc """
  Render `CREATE TABLE` statements for telemetry streams.

  Type mapping:

      :int8         → Int8
      :int16        → Int16
      :int32        → Int32
      :int64        → Int64
      :uint8        → UInt8
      :uint16       → UInt16
      :uint32       → UInt32
      :uint64       → UInt64
      :float32      → Float32
      :float64      → Float64
      :bool         → UInt8
      :string       → String
      :binary       → String
      :timestamp_us → DateTime64(6, 'UTC')
      :timestamp_ms → DateTime64(3, 'UTC')
      :timestamp_s  → DateTime
      :date32       → Date

  `required: false` columns wrap the type in `Nullable(_)`;
  `dictionary: true` wraps the result in `LowCardinality(_)`, so an
  optional dictionary string is `LowCardinality(Nullable(String))`.

  Engine, ORDER BY, PARTITION BY, and TTL come from the `clickhouse` block.

  ## Insert deduplication

  `SootTelemetry.Writer.ClickHouse` sends every batch with an
  `insert_deduplication_token`, so that a batch inserted twice (see
  `SootTelemetry.Ingest.Sequence`, "Atomicity") is stored once. A
  `Replicated*MergeTree` table honours the token out of the box. A plain
  `*MergeTree` table only does when it keeps a deduplication log, which
  is off by default, so for those engines the statement carries
  `SETTINGS non_replicated_deduplication_window = #{10_000}`: the
  number of most recent inserted blocks whose tokens the table
  remembers. Declare the setting in the stream's `clickhouse settings`
  to choose another window (`0` turns deduplication off).
  Without an explicit `ttl`, `retention` (e.g. `[months: 12]`) becomes a
  TTL on the `ts` column: `toDateTime(ts) + INTERVAL 12 MONTH` for a
  `DateTime64` `ts`, `ts + INTERVAL …` otherwise.
  """

  alias SootTelemetry.Schema.Descriptor
  alias SootTelemetry.Stream.{Field, Info}

  @doc """
  Render the full `CREATE TABLE IF NOT EXISTS` statement for a stream
  module.
  """
  @spec create_table(module(), keyword()) :: String.t()
  def create_table(module, opts \\ []) do
    table = Keyword.get(opts, :table, default_table_name(module))
    db = Keyword.get(opts, :database)
    fully_qualified = if db, do: "#{db}.#{table}", else: table

    column_lines =
      module
      |> Info.fields()
      |> Enum.map_join(",\n", &("    " <> render_column(&1)))

    ch = Info.clickhouse(module)
    engine = ch.engine || "MergeTree"

    order_by = Enum.map_join(ch.order_by, ", ", &Atom.to_string/1)

    base = """
    CREATE TABLE IF NOT EXISTS #{fully_qualified} (
    #{column_lines}
    )
    ENGINE = #{engine}
    ORDER BY (#{order_by})\
    """

    base
    |> append_partition_by(ch.partition_by)
    |> append_ttl(ttl(module))
    |> append_settings(settings(module))
    |> Kernel.<>(";")
  end

  @doc "Render `CREATE TABLE …` for every module in a list, joined by blank lines."
  @spec create_tables([module()], keyword()) :: String.t()
  def create_tables(modules, opts \\ []) do
    Enum.map_join(modules, "\n\n", &create_table(&1, opts))
  end

  @doc """
  Diff two schema descriptors (as stored on `SootTelemetry.Schema`) and
  return the `ALTER TABLE` statements for the additive changes (new
  columns only). Anything that isn't additive returns
  `{:error, :non_additive}` so the operator is forced to handle it
  explicitly.

  `SootTelemetry.ClickHouse.Migrator` applies the same diff against the
  columns a live table actually has; see `add_columns/3`.
  """
  @spec alter_for_descriptor_change(String.t(), map(), map()) ::
          {:ok, [String.t()]} | {:error, :non_additive}
  def alter_for_descriptor_change(table, from_descriptor, to_descriptor) do
    case add_columns(table, columns(from_descriptor), columns(to_descriptor)) do
      {:ok, statements} -> {:ok, Enum.map(statements, &(&1 <> ";"))}
      {:error, {:non_additive, _}} -> {:error, :non_additive}
    end
  end

  @typedoc "A column as ClickHouse reports it: name and type."
  @type column :: {name :: String.t(), type :: String.t()}

  @typedoc "Why a table cannot be brought to a declaration by adding columns."
  @type difference ::
          {:removed, name :: String.t()}
          | {:changed, name :: String.t(), existing :: String.t(), wanted :: String.t()}

  @doc """
  The columns of a stream module or of a stored schema descriptor, as
  `{name, ClickHouse type}` in declaration order.
  """
  @spec columns(module() | map()) :: [column()]
  def columns(module) when is_atom(module) do
    Enum.map(Info.fields(module), fn f ->
      {Atom.to_string(f.name), column_type(f.type, f.required, f.dictionary)}
    end)
  end

  def columns(descriptor) when is_map(descriptor) do
    case Descriptor.fields(descriptor) do
      {:ok, fields} ->
        Enum.map(fields, &{&1.name, column_type(&1.type, &1.required, &1.dictionary)})

      {:error, _} ->
        []
    end
  end

  @doc """
  The statements that bring a table with the columns `existing` to the
  columns `wanted`, when adding columns is all it takes.

  Each statement is `ALTER TABLE <table> ADD COLUMN IF NOT EXISTS ...`,
  so running the list twice is harmless. A column that `existing` has
  and `wanted` does not, or whose type differs, cannot be handled by
  adding: the result is `{:error, {:non_additive, differences}}` and no
  statement is produced.
  """
  @spec add_columns(String.t(), [column()], [column()]) ::
          {:ok, [String.t()]} | {:error, {:non_additive, [difference(), ...]}}
  def add_columns(table, existing, wanted) do
    wanted_types = Map.new(wanted)
    existing_types = Map.new(existing)

    differences =
      Enum.flat_map(existing, fn {name, type} ->
        case Map.fetch(wanted_types, name) do
          :error -> [{:removed, name}]
          {:ok, ^type} -> []
          {:ok, wanted_type} -> [{:changed, name, type, wanted_type}]
        end
      end)

    case differences do
      [] ->
        {:ok,
         for {name, type} <- wanted, not is_map_key(existing_types, name) do
           "ALTER TABLE #{table} ADD COLUMN IF NOT EXISTS #{name} #{type}"
         end}

      differences ->
        {:error, {:non_additive, differences}}
    end
  end

  @doc "The default table name of a stream: `telemetry_<name>`."
  @spec table_name(module()) :: String.t()
  def table_name(module), do: default_table_name(module)

  @doc """
  The table TTL expression of a stream — `clickhouse ttl` if set,
  otherwise the one derived from `retention` — or `nil`.
  """
  @spec ttl(module()) :: String.t() | nil
  def ttl(module) do
    Info.clickhouse(module).ttl ||
      ttl_from_retention(Info.retention(module), Info.field(module, :ts))
  end

  @dedup_setting :non_replicated_deduplication_window
  @dedup_window 10_000

  @doc """
  The table settings of a stream: the declared `clickhouse settings`,
  plus `non_replicated_deduplication_window` for a non-replicated
  `*MergeTree` engine that does not declare it (see the moduledoc).
  """
  @spec settings(module()) :: keyword()
  def settings(module) do
    ch = Info.clickhouse(module)

    case deduplication_window(module) do
      {:ok, window} -> Keyword.delete(ch.settings, @dedup_setting) ++ [{@dedup_setting, window}]
      :none -> ch.settings
    end
  end

  @doc """
  `{:ok, blocks}` when the stream's table needs
  `non_replicated_deduplication_window` to deduplicate inserts by token:
  the declared value, or the default for a non-replicated `*MergeTree`
  engine. `:none` for a replicated or shared engine (which deduplicate
  without it) and for engines that are not MergeTrees.
  """
  @spec deduplication_window(module()) :: {:ok, non_neg_integer()} | :none
  def deduplication_window(module) do
    ch = Info.clickhouse(module)

    cond do
      Keyword.has_key?(ch.settings, @dedup_setting) ->
        {:ok, Keyword.fetch!(ch.settings, @dedup_setting)}

      plain_merge_tree?(ch.engine || "MergeTree") ->
        {:ok, @dedup_window}

      true ->
        :none
    end
  end

  defp plain_merge_tree?(engine) do
    name = engine |> String.split("(", parts: 2) |> hd() |> String.trim()

    String.ends_with?(name, "MergeTree") and
      not String.starts_with?(name, ["Replicated", "Shared"])
  end

  # ─── helpers ───────────────────────────────────────────────────────────

  defp default_table_name(module) do
    "telemetry_" <> Atom.to_string(Info.name(module))
  end

  @doc """
  The ClickHouse column type for an Arrow logical type and its flags.

  Nullability goes inside `LowCardinality`: ClickHouse accepts
  `LowCardinality(Nullable(String))` and rejects the reverse nesting.
  """
  @spec column_type(Field.type(), boolean(), boolean()) :: String.t()
  def column_type(type, required?, dictionary?) do
    base = clickhouse_type(type)
    typed = if required?, do: base, else: "Nullable(#{base})"
    if dictionary?, do: "LowCardinality(#{typed})", else: typed
  end

  defp render_column(%Field{} = f) do
    Atom.to_string(f.name) <> " " <> column_type(f.type, f.required, f.dictionary)
  end

  defp clickhouse_type(:int8), do: "Int8"
  defp clickhouse_type(:int16), do: "Int16"
  defp clickhouse_type(:int32), do: "Int32"
  defp clickhouse_type(:int64), do: "Int64"
  defp clickhouse_type(:uint8), do: "UInt8"
  defp clickhouse_type(:uint16), do: "UInt16"
  defp clickhouse_type(:uint32), do: "UInt32"
  defp clickhouse_type(:uint64), do: "UInt64"
  defp clickhouse_type(:float32), do: "Float32"
  defp clickhouse_type(:float64), do: "Float64"
  defp clickhouse_type(:bool), do: "UInt8"
  defp clickhouse_type(:string), do: "String"
  defp clickhouse_type(:binary), do: "String"
  defp clickhouse_type(:timestamp_us), do: "DateTime64(6, 'UTC')"
  defp clickhouse_type(:timestamp_ms), do: "DateTime64(3, 'UTC')"
  defp clickhouse_type(:timestamp_s), do: "DateTime"
  defp clickhouse_type(:date32), do: "Date"

  defp append_partition_by(sql, nil), do: sql
  defp append_partition_by(sql, expr), do: sql <> "\nPARTITION BY " <> expr

  defp append_ttl(sql, nil), do: sql
  defp append_ttl(sql, expr), do: sql <> "\nTTL " <> expr

  defp append_settings(sql, []), do: sql

  defp append_settings(sql, settings) do
    rendered = Enum.map_join(settings, ", ", fn {k, v} -> "#{k} = #{format_setting(v)}" end)

    sql <> "\nSETTINGS " <> rendered
  end

  defp format_setting(v) when is_binary(v), do: ~s('#{v}')
  defp format_setting(v), do: to_string(v)

  # ClickHouse only accepts Date / DateTime TTL expressions, so a
  # DateTime64 `ts` is narrowed first. The stream verifier guarantees a
  # single-unit retention and a `ts` column whenever this is reached
  # with a non-empty retention.
  defp ttl_from_retention([{unit, n}], %Field{type: type}) do
    column = if type in [:timestamp_us, :timestamp_ms], do: "toDateTime(ts)", else: "ts"
    "#{column} + INTERVAL #{n} #{interval_unit(unit)}"
  end

  defp ttl_from_retention(_retention, _ts), do: nil

  defp interval_unit(:days), do: "DAY"
  defp interval_unit(:months), do: "MONTH"
  defp interval_unit(:years), do: "YEAR"
end
