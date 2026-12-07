defmodule SootTelemetry.Ingest.Batch do
  @moduledoc """
  Checks an ingest request body against the stream's schema descriptor
  before anything is written.

  The body is an Arrow IPC *stream*: one Schema message, then record
  batches (and the dictionaries their columns refer to). `check/5` reads
  it with the pure-Elixir `arrow` library and accepts it only when all
  of the following hold.

  ## Columns

  Columns are matched to the descriptor's fields by name; their order in
  the body does not matter.

    * Every column is a field of the descriptor. A column the schema
      does not declare is `unknown_column`; one declared `server_set`
      is `server_set_column` (the server fills those, a device may not).
    * No column appears twice (`duplicate_column`).
    * Every device-supplied field that is `required`, and the
      `monotonic` field if the stream has one, is present
      (`missing_column`). An optional field may be left out; it is
      stored as NULL.
    * Each column has the Arrow type of its field (`column_type_mismatch`):

      | field type                  | Arrow type                                  |
      |-----------------------------|---------------------------------------------|
      | `int8` … `int64`            | signed integer of that width                |
      | `uint8` … `uint64`          | unsigned integer of that width              |
      | `float32` / `float64`       | single / double precision floating point    |
      | `bool`                      | bool                                        |
      | `string`                    | utf8, plain or dictionary-encoded           |
      | `binary`                    | binary, plain or dictionary-encoded         |
      | `timestamp_us` / `_ms` / `_s` | timestamp of that unit, any or no timezone |
      | `date32`                    | date in days                                |

      `dictionary: true` on a field is a hint to the device; either
      encoding is accepted whether or not it is set.

  ## Values

    * A `required` column has no nulls (`null_in_required_column`).
    * The body has at least one row (`empty_batch`).

  ## Sequence numbers

  With a `monotonic` field, its column is the rows' sequence numbers:
  no nulls, strictly increasing over the whole body, the first equal to
  `x-sequence-start` and the last to `x-sequence-end`
  (`sequence_mismatch`). Gaps are allowed.

  Without one, rows are numbered implicitly from `x-sequence-start`, so
  the body must hold exactly `x-sequence-end - x-sequence-start + 1`
  rows (`row_count_mismatch`).

  ## Anything else

  A body that is not a well-formed Arrow IPC stream, uses an Arrow
  feature the library does not read, or goes over a limit below is
  `invalid_arrow`, with the decoder's message.

  ## Limits

  The body is decoded one message at a time and nothing decoded is kept,
  so memory use is that of the body plus one decoded message.

    * `:max_message_bytes` — the largest single message, and the most a
      compressed (LZ4 / ZSTD) message may expand to. Defaults to the
      size of the body limit the caller applied.
    * `:max_rows` — the most rows one record batch may declare (default
      1,000,000).

  Values are validated in full (`validate: :full`): offsets, null
  counts, dictionary indices and UTF-8 in `string` columns.
  """

  alias Arrow.Array
  alias Arrow.Ipc.Stream, as: ArrowStream
  alias SootTelemetry.Schema.Descriptor

  @default_max_rows 1_000_000
  @default_max_message_bytes 16 * 1024 * 1024
  @feed_bytes 256 * 1024

  @typedoc "Why a body was refused: a stable code and details for the response."
  @type rejection :: {:invalid_body, code :: String.t(), details :: map()}

  @type summary :: %{rows: pos_integer()}

  @doc """
  Validate `body` against `descriptor` and the sequence range the
  request declared.
  """
  @spec check(binary(), map(), non_neg_integer(), non_neg_integer(), keyword()) ::
          {:ok, summary()} | {:error, rejection() | :invalid_descriptor}
  def check(body, descriptor, seq_start, seq_end, opts \\ [])
      when is_binary(body) and is_integer(seq_start) and is_integer(seq_end) do
    with {:ok, fields} <- descriptor_fields(descriptor) do
      state = %{
        fields: fields,
        plan: nil,
        rows: 0,
        first: nil,
        last: nil
      }

      decoder = ArrowStream.decoder(decoder_opts(opts))

      with {:ok, state} <- feed(body, decoder, state) do
        conclude(state, seq_start, seq_end)
      end
    end
  end

  @doc """
  Re-encode `body` without the rows whose sequence number is at or below
  `high_water`: the rows of a retried batch the server already stored.

  `body` must have passed `check/5` for the same descriptor, and
  `seq_start` is the `x-sequence-start` it was checked with.
  Returns the new body and the sequence number of its first row.
  """
  @spec drop_through(binary(), map(), non_neg_integer(), non_neg_integer(), keyword()) ::
          {:ok, binary(), non_neg_integer()} | {:error, rejection() | :invalid_descriptor}
  def drop_through(body, descriptor, seq_start, high_water, opts \\ []) do
    with {:ok, fields} <- descriptor_fields(descriptor),
         {:ok, payload} <- decode(body, decoder_opts(opts)) do
      %{schema: schema, batches: batches, dictionaries: dictionaries} = payload
      sequence_index = sequence_index(schema, fields)

      {kept, first, _next} =
        Enum.reduce(batches, {[], nil, seq_start}, &keep_new(&1, &2, sequence_index, high_water))

      case kept do
        [] ->
          reject("sequence_mismatch", %{reason: "no rows above the high-water mark"})

        _ ->
          {:ok, ArrowStream.encode(schema, Enum.reverse(kept), dictionaries), first}
      end
    end
  end

  defp keep_new(batch, {kept, first, next}, sequence_index, high_water) do
    {skip, batch_first} = rows_to_skip(batch, sequence_index, next, high_water)

    case batch.length - skip do
      0 -> {kept, first, next + batch.length}
      rest -> {[slice(batch, skip, rest) | kept], first || batch_first, next + batch.length}
    end
  end

  # ─── decoding ──────────────────────────────────────────────────────────

  defp decoder_opts(opts) do
    [
      validate: :full,
      max_rows: Keyword.get(opts, :max_rows, @default_max_rows),
      max_message_size: Keyword.get(opts, :max_message_bytes, @default_max_message_bytes)
    ]
  end

  defp descriptor_fields(descriptor) do
    case Descriptor.fields(descriptor) do
      {:ok, fields} -> {:ok, fields}
      {:error, _} -> {:error, :invalid_descriptor}
    end
  end

  defp decode(body, opts) do
    case ArrowStream.decode(body, opts) do
      {:ok, payload} -> {:ok, payload}
      {:error, error} -> {:error, invalid_arrow(error)}
    end
  end

  defp feed(<<>>, decoder, state) do
    case ArrowStream.finish(decoder) do
      :ok -> {:ok, state}
      {:error, error} -> {:error, invalid_arrow(error)}
    end
  end

  defp feed(body, decoder, state) do
    {chunk, rest} = split(body)

    with {:ok, events, decoder} <- feed_chunk(decoder, chunk),
         {:ok, state} <- events(events, state) do
      feed(rest, decoder, state)
    end
  end

  defp split(body) when byte_size(body) <= @feed_bytes, do: {body, <<>>}
  defp split(<<chunk::binary-size(@feed_bytes), rest::binary>>), do: {chunk, rest}

  defp feed_chunk(decoder, chunk) do
    case ArrowStream.feed(decoder, chunk) do
      {:ok, events, decoder} -> {:ok, events, decoder}
      {:error, error} -> {:error, invalid_arrow(error)}
    end
  end

  defp invalid_arrow(%Arrow.DecodeError{kind: kind, message: message}),
    do: {:invalid_body, "invalid_arrow", %{kind: Atom.to_string(kind), reason: message}}

  # ─── events ────────────────────────────────────────────────────────────

  defp events([], state), do: {:ok, state}

  defp events([event | rest], state) do
    with {:ok, state} <- event(event, state), do: events(rest, state)
  end

  defp event({:schema, schema}, state) do
    with {:ok, plan} <- plan(schema, state.fields), do: {:ok, %{state | plan: plan}}
  end

  defp event({:record_batch, batch, dictionaries}, %{plan: plan} = state) do
    with :ok <- required_values(plan.required, batch, dictionaries),
         {:ok, state} <- sequence_values(plan.sequence, batch, state) do
      {:ok, %{state | rows: state.rows + batch.length}}
    end
  end

  defp event(_other, state), do: {:ok, state}

  # ─── schema ────────────────────────────────────────────────────────────

  # Match the body's columns to the descriptor and note which ones need
  # their values looked at: `required` holds `{index, name}` of the
  # columns that must not contain nulls, `sequence` the `{index, name}`
  # of the monotonic column.
  defp plan(%{fields: columns}, fields) do
    by_name = Map.new(fields, &{&1.name, &1})
    names = Enum.map(columns, & &1.name)

    with :ok <- no_duplicates(names),
         :ok <- each(columns, &column(&1, by_name)),
         :ok <- all_present(fields, names) do
      indexed = Enum.with_index(columns, fn column, index -> {index, by_name[column.name]} end)

      {:ok,
       %{
         required: for({index, %{required: true, name: name}} <- indexed, do: {index, name}),
         sequence:
           Enum.find_value(indexed, fn
             {index, %{monotonic: true, name: name}} -> {index, name}
             _ -> nil
           end)
       }}
    end
  end

  defp no_duplicates(names) do
    case names -- Enum.uniq(names) do
      [] -> :ok
      [name | _] -> reject("duplicate_column", %{column: name})
    end
  end

  defp column(%{name: name} = column, by_name) do
    case Map.fetch(by_name, name) do
      :error ->
        reject("unknown_column", %{column: name})

      {:ok, %{server_set: true}} ->
        reject("server_set_column", %{column: name})

      {:ok, field} ->
        if type_matches?(field.type, column) do
          :ok
        else
          reject("column_type_mismatch", %{
            column: name,
            expected: Atom.to_string(field.type),
            got: describe(column)
          })
        end
    end
  end

  defp all_present(fields, names) do
    missing =
      for field <- fields,
          not field.server_set,
          field.required or field.monotonic,
          field.name not in names,
          do: field.name

    case missing do
      [] -> :ok
      [name | _] -> reject("missing_column", %{column: name})
    end
  end

  @integers %{
    int8: {8, true},
    int16: {16, true},
    int32: {32, true},
    int64: {64, true},
    uint8: {8, false},
    uint16: {16, false},
    uint32: {32, false},
    uint64: {64, false}
  }
  @integer_types Map.keys(@integers)
  @timestamp_units %{timestamp_us: :microsecond, timestamp_ms: :millisecond, timestamp_s: :second}
  @timestamp_types Map.keys(@timestamp_units)

  defp type_matches?(type, %{children: [], dictionary: nil, type: arrow}),
    do: plain_type_matches?(type, arrow)

  defp type_matches?(type, %{children: [], dictionary: %{}, type: arrow})
       when type in [:string, :binary],
       do: plain_type_matches?(type, arrow)

  defp type_matches?(_type, _column), do: false

  defp plain_type_matches?(type, %{name: :int, bit_width: width, signed: signed})
       when type in @integer_types,
       do: Map.fetch!(@integers, type) == {width, signed}

  defp plain_type_matches?(:float32, %{name: :floating_point, precision: :single}), do: true
  defp plain_type_matches?(:float64, %{name: :floating_point, precision: :double}), do: true
  defp plain_type_matches?(:bool, %{name: :bool}), do: true
  defp plain_type_matches?(:string, %{name: :utf8}), do: true
  defp plain_type_matches?(:binary, %{name: :binary}), do: true
  defp plain_type_matches?(:date32, %{name: :date, unit: :day}), do: true

  defp plain_type_matches?(type, %{name: :timestamp, unit: unit}) when type in @timestamp_types,
    do: Map.fetch!(@timestamp_units, type) == unit

  defp plain_type_matches?(_type, _arrow), do: false

  defp describe(%{type: type, dictionary: dictionary}) do
    params =
      type
      |> Map.delete(:name)
      |> Enum.sort()
      |> Enum.map_join(", ", fn {key, value} -> "#{key}: #{inspect(value)}" end)

    base = if params == "", do: "#{type.name}", else: "#{type.name}(#{params})"
    if dictionary, do: "dictionary<#{base}>", else: base
  end

  # ─── values ────────────────────────────────────────────────────────────

  defp required_values(required, batch, dictionaries) do
    each(required, fn {index, name} ->
      column = Enum.at(batch.columns, index)

      if Array.null_count(column) == 0 and dictionary_nulls(column, dictionaries) == 0 do
        :ok
      else
        reject("null_in_required_column", %{column: name})
      end
    end)
  end

  # An index can be valid and still point at a null dictionary value.
  defp dictionary_nulls(%{dictionary_id: id}, dictionaries) do
    case Map.fetch(dictionaries, id) do
      {:ok, values} -> Array.null_count(values)
      :error -> 0
    end
  end

  defp dictionary_nulls(_column, _dictionaries), do: 0

  defp sequence_values(nil, _batch, state), do: {:ok, state}

  defp sequence_values({index, name}, batch, state) do
    column = Enum.at(batch.columns, index)

    if Array.null_count(column) > 0 do
      reject("sequence_mismatch", %{column: name, reason: "the sequence column contains nulls"})
    else
      column
      |> Array.reduce({:ok, state.first, state.last}, &next_sequence/2)
      |> case do
        {:ok, first, last} ->
          {:ok, %{state | first: first, last: last}}

        {:error, previous, value} ->
          reject("sequence_mismatch", %{
            column: name,
            reason: "sequence numbers must be strictly increasing",
            previous: previous,
            got: value
          })
      end
    end
  end

  defp next_sequence(_value, {:error, _, _} = error), do: error
  defp next_sequence(value, {:ok, nil, nil}), do: {:ok, value, value}
  defp next_sequence(value, {:ok, first, last}) when value > last, do: {:ok, first, value}
  defp next_sequence(value, {:ok, _first, last}), do: {:error, last, value}

  # ─── the whole body ────────────────────────────────────────────────────

  defp conclude(%{rows: 0}, _seq_start, _seq_end), do: reject("empty_batch", %{})

  defp conclude(%{plan: %{sequence: nil}, rows: rows}, seq_start, seq_end) do
    expected = seq_end - seq_start + 1

    if rows == expected do
      {:ok, %{rows: rows}}
    else
      reject("row_count_mismatch", %{rows: rows, expected: expected})
    end
  end

  defp conclude(%{plan: %{sequence: {_, name}}} = state, seq_start, seq_end) do
    if state.first == seq_start and state.last == seq_end do
      {:ok, %{rows: state.rows}}
    else
      reject("sequence_mismatch", %{
        column: name,
        reason: "the sequence column does not span x-sequence-start..x-sequence-end",
        first: state.first,
        last: state.last
      })
    end
  end

  # ─── trimming ──────────────────────────────────────────────────────────

  defp sequence_index(%{fields: columns}, fields) do
    monotonic = Enum.find(fields, & &1.monotonic)
    monotonic && Enum.find_index(columns, &(&1.name == monotonic.name))
  end

  # Without a sequence column the rows are numbered from `next`.
  defp rows_to_skip(batch, nil, next, high_water) do
    skip = (high_water - next + 1) |> max(0) |> min(batch.length)
    {skip, next + skip}
  end

  defp rows_to_skip(batch, index, _next, high_water) do
    batch.columns
    |> Enum.at(index)
    |> Array.reduce({0, nil}, fn
      value, {skip, nil} when value <= high_water -> {skip + 1, nil}
      value, {skip, nil} -> {skip, value}
      _value, found -> found
    end)
  end

  defp slice(batch, 0, _length), do: batch

  defp slice(batch, skip, length) do
    columns = Enum.map(batch.columns, &(&1 |> Array.slice(skip, length) |> Array.copy()))
    Arrow.record_batch(batch.schema, columns)
  end

  # ─── helpers ───────────────────────────────────────────────────────────

  defp reject(code, details), do: {:error, {:invalid_body, code, details}}

  defp each(items, fun) do
    Enum.reduce_while(items, :ok, fn item, :ok ->
      case fun.(item) do
        :ok -> {:cont, :ok}
        error -> {:halt, error}
      end
    end)
  end
end
