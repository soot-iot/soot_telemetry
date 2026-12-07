defmodule SootTelemetry.ClickHouse.Insert do
  @moduledoc """
  Build the `INSERT` statement the ClickHouse writer sends in front of a
  device's request body.

  The body is never decoded in Elixir. Instead the statement reads it
  through ClickHouse's `input()` table function, declared with only the
  columns a device may supply, and adds the server-owned columns in the
  `SELECT`:

      INSERT INTO "telemetry_vibration" (`ts`, `axis_x`, `tenant_id`, `ingest_ts`)
      SELECT `ts`, `axis_x`, 'acme', toDateTime64('2026-04-27 12:00:00.000000', 6, 'UTC')
      FROM input('`ts` DateTime64(6, \\'UTC\\'), `axis_x` Nullable(Float32)')
      FORMAT ArrowStream

  Consequences:

    * a `server_set` column present in the body is not part of the
      `input()` structure, so ClickHouse ignores it — a device cannot
      choose its own `tenant_id` or `ingest_ts`;
    * any other column the schema does not declare is ignored the same
      way;
    * a declared column missing from the body is filled with NULL (or
      the type default for a non-nullable column), per ClickHouse's
      `input_format_arrow_allow_missing_columns` default.

  Server-owned values are matched by column name; see
  `server_columns/0`.
  """

  alias SootTelemetry.ClickHouse.DDL
  alias SootTelemetry.Stream.Field

  @server_columns %{
    "tenant_id" => :tenant_id,
    "ingest_ts" => :received_at
  }

  @typedoc "Values for the server-owned columns."
  @type server_values :: %{
          optional(:tenant_id) => String.t() | nil,
          optional(:received_at) => DateTime.t() | nil
        }

  @doc """
  The `server_set` column names the writer knows how to fill, mapped to
  the `t:SootTelemetry.Writer.batch/0` key each one is taken from.
  """
  @spec server_columns() :: %{String.t() => atom()}
  def server_columns, do: @server_columns

  @doc """
  Render the statement for `table` (already quoted), a schema
  descriptor as stored on `SootTelemetry.Schema`, and the server-owned
  values.
  """
  @spec statement(String.t(), map(), server_values(), String.t()) ::
          {:ok, String.t()} | {:error, term()}
  def statement(quoted_table, descriptor, server_values, format) do
    with {:ok, fields} <- fields(descriptor),
         {server, [_ | _] = client} <- Enum.split_with(fields, & &1.server_set) do
      server = Enum.filter(server, &Map.has_key?(@server_columns, &1.name))
      {:ok, render(quoted_table, client, server, server_values, format)}
    else
      {_server, []} -> {:error, :no_client_columns}
      {:error, _} = error -> error
    end
  end

  defp render(quoted_table, client, server, server_values, format) do
    columns = Enum.map_join(client ++ server, ", ", &quote_ident(&1.name))

    selects =
      Enum.map(client, &quote_ident(&1.name)) ++
        Enum.map(server, &server_expr(&1, server_values))

    structure =
      Enum.map_join(client, ", ", fn f ->
        quote_ident(f.name) <> " " <> DDL.column_type(f.type, f.required, f.dictionary)
      end)

    "INSERT INTO #{quoted_table} (#{columns}) " <>
      "SELECT #{Enum.join(selects, ", ")} " <>
      "FROM input(#{string_literal(structure)}) FORMAT #{format}"
  end

  # ─── descriptor normalisation ──────────────────────────────────────────

  # Descriptors arrive with atom keys/values (ETS data layer) or string
  # keys/values (a JSON column). Names stay strings so a stored
  # descriptor never has to exist as atoms in this VM.
  defp fields(descriptor) do
    case get(descriptor, :fields) do
      [_ | _] = raw_fields -> normalise(raw_fields, [])
      _ -> {:error, :invalid_descriptor}
    end
  end

  defp normalise([], acc), do: {:ok, Enum.reverse(acc)}

  defp normalise([raw | rest], acc) do
    with {:ok, field} <- field(raw), do: normalise(rest, [field | acc])
  end

  defp field(raw) when is_map(raw) do
    name = get(raw, :name)
    type = known_type(get(raw, :type))

    if name in [nil, ""] or is_nil(type) do
      {:error, {:invalid_descriptor_field, raw}}
    else
      {:ok,
       %{
         name: to_string(name),
         type: type,
         required: get(raw, :required) == true,
         dictionary: get(raw, :dictionary) == true,
         server_set: get(raw, :server_set) == true
       }}
    end
  end

  defp field(raw), do: {:error, {:invalid_descriptor_field, raw}}

  defp known_type(type) do
    wanted = to_string(type)
    Enum.find(Field.types(), &(Atom.to_string(&1) == wanted))
  end

  defp get(map, key) when is_map(map) do
    case Map.fetch(map, key) do
      {:ok, value} -> value
      :error -> Map.get(map, Atom.to_string(key))
    end
  end

  defp get(_, _), do: nil

  # ─── SQL rendering ─────────────────────────────────────────────────────

  defp server_expr(%{name: name}, values) do
    case Map.get(values, Map.fetch!(@server_columns, name)) do
      nil ->
        "NULL"

      %DateTime{} = dt ->
        "toDateTime64(#{string_literal(format_datetime(dt))}, 6, 'UTC')"

      value when is_binary(value) ->
        string_literal(value)
    end
  end

  defp format_datetime(%DateTime{} = dt) do
    dt
    |> DateTime.shift_zone!("Etc/UTC")
    |> Calendar.strftime("%Y-%m-%d %H:%M:%S.%f")
  end

  defp quote_ident(name) do
    "`" <> (name |> String.replace("\\", "\\\\") |> String.replace("`", "\\`")) <> "`"
  end

  defp string_literal(value) do
    "'" <> (value |> String.replace("\\", "\\\\") |> String.replace("'", "\\'")) <> "'"
  end
end
