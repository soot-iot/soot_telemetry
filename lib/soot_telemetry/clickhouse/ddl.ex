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
  Without an explicit `ttl`, `retention` (e.g. `[months: 12]`) becomes a
  TTL on the `ts` column: `toDateTime(ts) + INTERVAL 12 MONTH` for a
  `DateTime64` `ts`, `ts + INTERVAL …` otherwise.
  """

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
    |> append_ttl(ch.ttl || ttl_from_retention(Info.retention(module), Info.field(module, :ts)))
    |> append_settings(ch.settings)
    |> Kernel.<>(";")
  end

  @doc "Render `CREATE TABLE …` for every module in a list, joined by blank lines."
  @spec create_tables([module()], keyword()) :: String.t()
  def create_tables(modules, opts \\ []) do
    Enum.map_join(modules, "\n\n", &create_table(&1, opts))
  end

  @doc """
  Diff two schema descriptors (as stored on `SootTelemetry.Schema`) and
  return a list of `ALTER TABLE` statements describing the additive
  changes (new columns only). Anything that isn't additive returns
  `{:error, :non_additive}` so the operator is forced to handle it
  explicitly.
  """
  @spec alter_for_descriptor_change(String.t(), map(), map()) ::
          {:ok, [String.t()]} | {:error, :non_additive}
  def alter_for_descriptor_change(
        table,
        %{"fields" => from} = _from_desc,
        %{"fields" => to} = _to_desc
      ) do
    diff(from, to, table)
  end

  def alter_for_descriptor_change(table, %{fields: from}, %{fields: to}),
    do: diff(from, to, table)

  defp diff(from, to, table) do
    from_names = MapSet.new(from, &normalize_name/1)
    added = Enum.filter(to, &(not MapSet.member?(from_names, normalize_name(&1))))

    removed_or_changed =
      Enum.any?(from, fn old ->
        case Enum.find(to, &(normalize_name(&1) == normalize_name(old))) do
          nil -> true
          new -> not field_compatible?(old, new)
        end
      end)

    if removed_or_changed do
      {:error, :non_additive}
    else
      stmts =
        added
        |> Enum.map(fn f ->
          "ALTER TABLE #{table} ADD COLUMN #{render_column(struct_from_descriptor(f))};"
        end)

      {:ok, stmts}
    end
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

  defp render_column(%{name: name, type: type, required: req?, dictionary: dict?}),
    do: render_column(%Field{name: name, type: type, required: req?, dictionary: dict?})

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

  defp normalize_name(%Field{name: n}), do: to_string(n)
  defp normalize_name(%{name: n}), do: to_string(n)
  defp normalize_name(%{"name" => n}), do: to_string(n)

  defp field_compatible?(old, new) do
    fetch(old, :type) == fetch(new, :type) and
      fetch(old, :required) == fetch(new, :required) and
      fetch(old, :dictionary) == fetch(new, :dictionary)
  end

  defp fetch(map, key) when is_map(map) do
    Map.get(map, key) ||
      Map.get(map, to_string(key)) ||
      Map.get(map, Atom.to_string(key))
  end

  defp struct_from_descriptor(%{"name" => name, "type" => type} = m) do
    %Field{
      name: maybe_atom(name),
      type: maybe_atom(type),
      required: Map.get(m, "required", false),
      dictionary: Map.get(m, "dictionary", false),
      server_set: Map.get(m, "server_set", false),
      monotonic: Map.get(m, "monotonic", false)
    }
  end

  defp struct_from_descriptor(%Field{} = f), do: f
  defp struct_from_descriptor(%{name: _} = m), do: struct(Field, m)

  # Schema descriptors are persisted as :map with string keys; we
  # round-trip through atoms because the DSL works in atoms. Field
  # names and types must already exist as atoms — they're declared in
  # the consumer app's DSL at compile time. String.to_existing_atom/1
  # turns a stale stored descriptor (atom no longer in the BEAM) into
  # an explicit ArgumentError instead of growing the atom table.
  defp maybe_atom(v) when is_atom(v), do: v
  defp maybe_atom(v) when is_binary(v), do: String.to_existing_atom(v)
end
