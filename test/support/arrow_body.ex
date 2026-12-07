defmodule SootTelemetry.Test.ArrowBody do
  @moduledoc """
  Builds Arrow IPC stream request bodies with the same `arrow` library
  devices encode telemetry with.
  """

  alias Arrow.{Array, Type}
  alias Arrow.Ipc.Stream, as: ArrowStream

  @ts Type.timestamp(:microsecond, "UTC")
  @t0 1_777_291_200_000_000

  @doc "The Arrow type for timestamps in microseconds, UTC."
  def ts_type, do: @ts

  @doc "Microseconds since the epoch for 2026-04-27 12:00:00Z plus `seconds`."
  def ts(seconds \\ 0), do: @t0 + seconds * 1_000_000

  @doc """
  Encode `columns` — `{name, arrow_type, values}` or
  `{name, arrow_type, values, opts}` — as one record batch. `opts`:
  `dictionary: true` dictionary-encodes the column, `nullable: false`
  marks the field non-nullable. Encoder options (`compression:`) go in
  `encode_opts`.
  """
  def encode(columns, encode_opts \\ []) do
    {schema, batch, dictionaries} = record_batch(columns)
    ArrowStream.encode(schema, [batch], dictionaries, encode_opts)
  end

  @doc "Encode several lists of columns (same schema) as several record batches."
  def encode_batches([first | _] = batches) do
    {schema, _, _} = record_batch(first)

    arrow_batches =
      Enum.map(batches, fn columns ->
        {^schema, batch, dictionaries} = record_batch(columns)
        true = dictionaries == %{}
        batch
      end)

    ArrowStream.encode(schema, arrow_batches)
  end

  defp record_batch(columns) do
    {fields, arrays, dictionaries} =
      columns
      |> Enum.with_index()
      |> Enum.reduce({[], [], %{}}, fn {column, id}, {fields, arrays, dictionaries} ->
        {name, type, values, opts} = normalise(column)
        nullable = Keyword.get(opts, :nullable, true)

        if Keyword.get(opts, :dictionary, false) do
          {indices, dictionary} = Array.dictionary_from_list(type, values)

          field =
            Arrow.field(name, type,
              nullable: nullable,
              dictionary: Arrow.dictionary_encoding(id, Type.int32())
            )

          {[field | fields], [Array.dictionary(id, indices) | arrays],
           Map.put(dictionaries, id, dictionary)}
        else
          field = Arrow.field(name, type, nullable: nullable)
          {[field | fields], [Array.from_list(field, values) | arrays], dictionaries}
        end
      end)

    schema = Arrow.schema(Enum.reverse(fields))
    {schema, Arrow.record_batch(schema, Enum.reverse(arrays)), dictionaries}
  end

  defp normalise({name, type, values}), do: {name, type, values, []}
  defp normalise({name, type, values, opts}), do: {name, type, values, opts}

  @doc """
  The columns a well-behaved device sends for the `Vibration` fixture
  stream, one row per sequence number in `sequences`. `axis_x` is the
  sequence number as a float, so a stored row can be traced back.
  """
  def vibration_columns(sequences) do
    sequences = Enum.to_list(sequences)

    [
      {"ts", @ts, Enum.map(sequences, &ts/1), nullable: false},
      {"axis_x", Type.float32(), Enum.map(sequences, &(&1 * 1.0))},
      {"axis_y", Type.float32(), Enum.map(sequences, fn _ -> 0.0 end)},
      {"axis_z", Type.float32(), Enum.map(sequences, fn _ -> nil end)},
      {"sequence", Type.uint64(), sequences}
    ]
  end

  @doc "An encoded `Vibration` batch for `sequences`."
  def vibration(sequences), do: sequences |> vibration_columns() |> encode()

  @doc "Replace (or append) the column called `name`."
  def put_column(columns, {name, _, _} = column), do: put_column(columns, name, column)
  def put_column(columns, {name, _, _, _} = column), do: put_column(columns, name, column)

  defp put_column(columns, name, column) do
    if Enum.any?(columns, &(elem(&1, 0) == name)) do
      Enum.map(columns, &if(elem(&1, 0) == name, do: column, else: &1))
    else
      columns ++ [column]
    end
  end

  @doc "Remove the column called `name`."
  def drop_column(columns, name), do: Enum.reject(columns, &(elem(&1, 0) == name))
end
