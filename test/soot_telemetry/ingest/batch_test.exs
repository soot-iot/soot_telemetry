defmodule SootTelemetry.Ingest.BatchTest do
  use ExUnit.Case, async: true

  alias Arrow.Type
  alias SootTelemetry.Ingest.Batch
  alias SootTelemetry.Schema.Fingerprint
  alias SootTelemetry.Test.ArrowBody
  alias SootTelemetry.Test.Fixtures.{AllTypes, AmbientA, Vibration}

  @vibration Fingerprint.descriptor(Vibration)
  @ambient Fingerprint.descriptor(AmbientA)

  defp check(columns, range \\ 1..3, descriptor \\ @vibration, opts \\ []) do
    Batch.check(ArrowBody.encode(columns), descriptor, range.first, range.last, opts)
  end

  defp rejected(result) do
    assert {:error, {:invalid_body, code, details}} = result
    {code, details}
  end

  describe "a well-formed batch" do
    test "is accepted" do
      assert {:ok, %{rows: 3}} = check(ArrowBody.vibration_columns(1..3))
    end

    test "column order does not matter" do
      assert {:ok, %{rows: 3}} = check(Enum.reverse(ArrowBody.vibration_columns(1..3)))
    end

    test "an optional column may be left out" do
      columns = ArrowBody.vibration_columns(1..3) |> ArrowBody.drop_column("axis_z")
      assert {:ok, %{rows: 3}} = check(columns)
    end

    test "a descriptor that went through JSON works the same" do
      descriptor = @vibration |> Jason.encode!() |> Jason.decode!()
      assert {:ok, %{rows: 3}} = check(ArrowBody.vibration_columns(1..3), 1..3, descriptor)
    end

    test "several record batches are read as one body" do
      body =
        ArrowBody.encode_batches([
          ArrowBody.vibration_columns(1..2),
          ArrowBody.vibration_columns(3..5)
        ])

      assert {:ok, %{rows: 5}} = Batch.check(body, @vibration, 1, 5)
    end

    test "sequence numbers may have gaps" do
      assert {:ok, %{rows: 3}} = check(ArrowBody.vibration_columns([10, 12, 20]), 10..20)
    end

    test "an LZ4-compressed body is read" do
      body = ArrowBody.encode(ArrowBody.vibration_columns(1..500), compression: :lz4_frame)
      assert {:ok, %{rows: 500}} = Batch.check(body, @vibration, 1, 500)
    end

    test "every declared type, plain and dictionary-encoded" do
      n = [1, 2]
      opt = fn name, type, values -> {name, type, values} end

      columns = [
        {"ts", Type.date32(), [20_000, 20_001], nullable: false},
        opt.("i8", Type.int8(), [-1, nil]),
        opt.("i16", Type.int16(), n),
        opt.("i32", Type.int32(), n),
        {"i64", Type.int64(), n, nullable: false},
        opt.("u8", Type.uint8(), n),
        opt.("u16", Type.uint16(), n),
        opt.("u32", Type.uint32(), n),
        opt.("u64", Type.uint64(), n),
        opt.("f32", Type.float32(), [1.5, nil]),
        opt.("f64", Type.float64(), [1.5, 2.5]),
        opt.("flag", Type.bool(), [true, false]),
        opt.("note", Type.utf8(), ["a", nil]),
        {"site", Type.utf8(), ["x", "x"], dictionary: true},
        {"kind", Type.utf8(), ["k", "k"], dictionary: true, nullable: false},
        opt.("blob", Type.binary(), [<<0, 255>>, nil]),
        {"blob_dict", Type.binary(), [<<1>>, <<1>>], dictionary: true},
        opt.("at_us", Type.timestamp(:microsecond, "UTC"), n),
        opt.("at_ms", Type.timestamp(:millisecond), n),
        opt.("at_s", Type.timestamp(:second, "Europe/Stockholm"), n)
      ]

      assert {:ok, %{rows: 2}} = check(columns, 7..8, Fingerprint.descriptor(AllTypes))
    end
  end

  describe "columns" do
    test "a server_set column is refused" do
      for {name, type, values} <- [
            {"tenant_id", Type.utf8(), ["evil", "evil", "evil"]},
            {"device_id", Type.utf8(), ["other", "other", "other"]},
            {"ingest_ts", ArrowBody.ts_type(), [1, 2, 3]}
          ] do
        columns = ArrowBody.vibration_columns(1..3) ++ [{name, type, values}]
        assert {"server_set_column", %{column: ^name}} = rejected(check(columns))
      end
    end

    test "an undeclared column is refused" do
      columns = ArrowBody.vibration_columns(1..3) ++ [{"extra", Type.int32(), [1, 2, 3]}]
      assert {"unknown_column", %{column: "extra"}} = rejected(check(columns))
    end

    test "a duplicated column is refused" do
      columns = ArrowBody.vibration_columns(1..3) ++ [{"axis_x", Type.float32(), [1.0, 2.0, 3.0]}]
      assert {"duplicate_column", %{column: "axis_x"}} = rejected(check(columns))
    end

    test "a missing required column is refused" do
      columns = ArrowBody.vibration_columns(1..3) |> ArrowBody.drop_column("ts")
      assert {"missing_column", %{column: "ts"}} = rejected(check(columns))
    end

    test "a missing sequence column is refused" do
      columns = ArrowBody.vibration_columns(1..3) |> ArrowBody.drop_column("sequence")
      assert {"missing_column", %{column: "sequence"}} = rejected(check(columns))
    end

    test "a column of the wrong type is refused, naming both types" do
      mismatches = [
        {"axis_x", Type.float64(), [1.0, 2.0, 3.0]},
        {"axis_x", Type.utf8(), ["1", "2", "3"]},
        {"sequence", Type.int64(), [1, 2, 3]},
        {"sequence", Type.uint32(), [1, 2, 3]},
        {"ts", Type.timestamp(:millisecond, "UTC"), [1, 2, 3]},
        {"ts", Type.int64(), [1, 2, 3]}
      ]

      for {name, _, _} = column <- mismatches do
        columns = ArrowBody.vibration_columns(1..3) |> ArrowBody.put_column(column)

        assert {"column_type_mismatch", %{column: ^name, expected: expected, got: got}} =
                 rejected(check(columns))

        assert is_binary(expected) and is_binary(got)
      end
    end

    test "a dictionary-encoded numeric column is refused" do
      columns =
        ArrowBody.vibration_columns(1..3)
        |> ArrowBody.put_column({"axis_x", Type.float32(), [1.0, 1.0, 2.0], dictionary: true})

      assert {"column_type_mismatch", %{got: "dictionary<floating_point" <> _}} =
               rejected(check(columns))
    end

    test "a nested column is refused" do
      item = Arrow.field("item", Type.float32())
      list = Arrow.field("axis_x", Type.list(), children: [item])
      ts = Arrow.field("ts", ArrowBody.ts_type(), nullable: false)
      seq = Arrow.field("sequence", Type.uint64())
      schema = Arrow.schema([ts, list, seq])

      batch =
        Arrow.record_batch(schema, [
          Arrow.Array.from_list(ts, [ArrowBody.ts()]),
          Arrow.Array.from_list(list, [[1.0]]),
          Arrow.Array.from_list(seq, [1])
        ])

      body = Arrow.Ipc.Stream.encode(schema, [batch])

      assert {"column_type_mismatch", %{column: "axis_x"}} =
               rejected(Batch.check(body, @vibration, 1, 1))
    end
  end

  describe "values" do
    test "a null in a required column is refused" do
      columns =
        ArrowBody.vibration_columns(1..3)
        |> ArrowBody.put_column(
          {"ts", ArrowBody.ts_type(), [ArrowBody.ts(), nil, ArrowBody.ts()]}
        )

      assert {"null_in_required_column", %{column: "ts"}} = rejected(check(columns))
    end

    test "a null in a required dictionary column is refused" do
      base = fn kind ->
        [
          {"ts", Type.date32(), [20_000, 20_001], nullable: false},
          {"i64", Type.int64(), [1, 2], nullable: false},
          {"kind", Type.utf8(), kind, dictionary: true}
        ]
      end

      descriptor = Fingerprint.descriptor(AllTypes)
      assert {:ok, _} = check(base.(["a", "b"]), 1..2, descriptor)

      assert {"null_in_required_column", %{column: "kind"}} =
               rejected(check(base.(["a", nil]), 1..2, descriptor))
    end

    test "nulls in an optional column are fine" do
      columns =
        ArrowBody.vibration_columns(1..3)
        |> ArrowBody.put_column({"axis_x", Type.float32(), [nil, nil, nil]})

      assert {:ok, _} = check(columns)
    end

    test "a body without rows is refused" do
      assert {"empty_batch", _} = rejected(check(ArrowBody.vibration_columns([]), 1..1))
    end

    test "invalid UTF-8 in a string column is refused" do
      schema =
        Arrow.schema([Arrow.field("ts", ArrowBody.ts_type()), Arrow.field("note", Type.utf8())])

      note =
        Arrow.Array.new(Type.utf8(),
          length: 1,
          offsets: <<0::32-little, 2::32-little>>,
          values: <<255, 254>>
        )

      ts = Arrow.Array.from_list(ArrowBody.ts_type(), [1])
      batch = %{schema: schema, length: 1, columns: [ts, note]}
      {head, _} = Arrow.Ipc.Stream.schema_message_frame(schema)
      {frame, _, _} = Arrow.Ipc.Stream.record_batch_message_frame(batch)
      body = IO.iodata_to_binary([head, frame, Arrow.Ipc.Stream.eos()])

      descriptor = %{
        name: :notes,
        tenant_scope: :shared,
        fields: [
          %{name: :ts, type: :timestamp_us},
          %{name: :note, type: :string}
        ]
      }

      assert {"invalid_arrow", %{reason: reason}} = rejected(Batch.check(body, descriptor, 1, 1))
      assert reason =~ "UTF-8"
    end
  end

  describe "sequence numbers" do
    test "the column must start at x-sequence-start and end at x-sequence-end" do
      columns = ArrowBody.vibration_columns(1..3)

      for range <- [0..3, 2..3, 1..4, 1..2] do
        assert {"sequence_mismatch", %{column: "sequence", first: 1, last: 3}} =
                 rejected(check(columns, range))
      end
    end

    test "the column must be strictly increasing" do
      for sequences <- [[1, 1, 3], [1, 3, 2], [3, 2, 1]] do
        range = Enum.min(sequences)..Enum.max(sequences)

        assert {"sequence_mismatch", %{reason: reason}} =
                 rejected(check(ArrowBody.vibration_columns(sequences), range))

        assert reason =~ "strictly increasing"
      end
    end

    test "ordering is checked across record batches" do
      body =
        ArrowBody.encode_batches([
          ArrowBody.vibration_columns(3..4),
          ArrowBody.vibration_columns(1..2)
        ])

      assert {"sequence_mismatch", %{previous: 4, got: 1}} =
               rejected(Batch.check(body, @vibration, 1, 4))
    end

    test "a null sequence number is refused" do
      columns =
        ArrowBody.vibration_columns(1..3)
        |> ArrowBody.put_column({"sequence", Type.uint64(), [1, nil, 3]})

      assert {"sequence_mismatch", %{reason: reason}} = rejected(check(columns))
      assert reason =~ "nulls"
    end

    test "without a sequence column the row count must fill the range" do
      columns = fn n ->
        [
          {"ts", ArrowBody.ts_type(), Enum.map(1..n, &ArrowBody.ts/1), nullable: false},
          {"temperature", Type.float32(), Enum.map(1..n, &(&1 * 1.0))}
        ]
      end

      assert {:ok, %{rows: 3}} = check(columns.(3), 5..7, @ambient)

      assert {"row_count_mismatch", %{rows: 3, expected: 4}} =
               rejected(check(columns.(3), 5..8, @ambient))

      assert {"row_count_mismatch", %{rows: 3, expected: 2}} =
               rejected(check(columns.(3), 5..6, @ambient))
    end
  end

  describe "bodies that are not Arrow" do
    test "garbage, an empty body and a truncated stream are refused, not raised" do
      good = ArrowBody.vibration(1..3)

      for body <- [
            "",
            "definitely not an arrow stream",
            :crypto.strong_rand_bytes(512),
            binary_part(good, 0, div(byte_size(good), 2)),
            binary_part(good, 0, byte_size(good) - 40)
          ] do
        assert {"invalid_arrow", %{kind: kind, reason: reason}} =
                 rejected(Batch.check(body, @vibration, 1, 3))

        assert kind in ["malformed", "unsupported"]
        assert is_binary(reason)
      end
    end

    test "an Arrow IPC file is not a stream" do
      {schema, batch} = schema_and_batch(1..3)
      file = Arrow.Ipc.File.encode(schema, [batch])
      assert {"invalid_arrow", _} = rejected(Batch.check(file, @vibration, 1, 3))
    end

    test "flipping any single byte never raises" do
      good = ArrowBody.vibration(1..3)

      for index <- 0..(byte_size(good) - 1)//7 do
        <<head::binary-size(^index), byte, rest::binary>> = good
        body = <<head::binary, Bitwise.bxor(byte, 0xFF), rest::binary>>

        case Batch.check(body, @vibration, 1, 3) do
          {:ok, _} -> :ok
          {:error, {:invalid_body, code, details}} when is_binary(code) and is_map(details) -> :ok
        end
      end
    end

    defp schema_and_batch(sequences) do
      columns = ArrowBody.vibration_columns(sequences)
      fields = Enum.map(columns, &Arrow.field(elem(&1, 0), elem(&1, 1)))
      arrays = Enum.zip_with(fields, columns, &Arrow.Array.from_list(&1, elem(&2, 2)))
      schema = Arrow.schema(fields)
      {schema, Arrow.record_batch(schema, arrays)}
    end
  end

  describe "limits" do
    test "more rows than :max_rows is refused" do
      body = ArrowBody.vibration(1..50)
      assert {:ok, _} = Batch.check(body, @vibration, 1, 50, max_rows: 50)

      assert {"invalid_arrow", %{kind: "unsupported", reason: reason}} =
               rejected(Batch.check(body, @vibration, 1, 50, max_rows: 49))

      assert reason =~ "max_rows"
    end

    test "a message larger than :max_message_bytes is refused" do
      body = ArrowBody.vibration(1..2000)

      assert {"invalid_arrow", %{kind: "unsupported", reason: reason}} =
               rejected(Batch.check(body, @vibration, 1, 2000, max_message_bytes: 4096))

      assert reason =~ "max_message_size"
    end

    test "a compressed message may not expand past :max_message_bytes" do
      columns = [
        {"ts", ArrowBody.ts_type(), List.duplicate(ArrowBody.ts(), 20_000), nullable: false},
        {"temperature", Type.float32(), List.duplicate(1.0, 20_000)}
      ]

      body = ArrowBody.encode(columns, compression: :lz4_frame)
      assert byte_size(body) < 8_192

      assert {"invalid_arrow", %{kind: "unsupported"}} =
               rejected(Batch.check(body, @ambient, 1, 20_000, max_message_bytes: 8_192))

      assert {:ok, %{rows: 20_000}} = Batch.check(body, @ambient, 1, 20_000)
    end

    test "a body larger than one feed chunk is read" do
      body = ArrowBody.vibration(1..40_000)
      assert byte_size(body) > 512 * 1024
      assert {:ok, %{rows: 40_000}} = Batch.check(body, @vibration, 1, 40_000)
    end
  end

  describe "drop_through/5" do
    defp decode_rows(body) do
      {:ok, %{schema: schema, batches: batches, dictionaries: dictionaries}} =
        Arrow.Ipc.Stream.decode(body, validate: :full)

      names = Enum.map(schema.fields, & &1.name)

      Enum.flat_map(batches, fn batch ->
        batch.columns
        |> Enum.map(&Arrow.Array.to_list(&1, dictionaries))
        |> Enum.zip_with(&Map.new(Enum.zip(names, &1)))
      end)
    end

    test "keeps only the rows above the high-water mark" do
      body = ArrowBody.vibration(1..6)
      assert {:ok, trimmed, 4} = Batch.drop_through(body, @vibration, 1, 3)

      rows = decode_rows(trimmed)
      assert Enum.map(rows, & &1["sequence"]) == [4, 5, 6]
      assert Enum.map(rows, & &1["axis_x"]) == [4.0, 5.0, 6.0]
      assert {:ok, %{rows: 3}} = Batch.check(trimmed, @vibration, 4, 6)
    end

    test "uses the sequence column, so gaps are honoured" do
      body = ArrowBody.vibration([10, 12, 20, 21])
      assert {:ok, trimmed, 20} = Batch.drop_through(body, @vibration, 10, 15)
      assert Enum.map(decode_rows(trimmed), & &1["sequence"]) == [20, 21]
    end

    test "works across record batches and drops the ones that end up empty" do
      body =
        ArrowBody.encode_batches([
          ArrowBody.vibration_columns(1..2),
          ArrowBody.vibration_columns(3..5)
        ])

      assert {:ok, trimmed, 4} = Batch.drop_through(body, @vibration, 1, 3)
      assert Enum.map(decode_rows(trimmed), & &1["sequence"]) == [4, 5]
    end

    test "counts rows from x-sequence-start when there is no sequence column" do
      columns = [
        {"ts", ArrowBody.ts_type(), Enum.map(1..5, &ArrowBody.ts/1), nullable: false},
        {"temperature", Type.float32(), [1.0, 2.0, 3.0, 4.0, 5.0]}
      ]

      body = ArrowBody.encode(columns)
      assert {:ok, trimmed, 13} = Batch.drop_through(body, @ambient, 10, 12)
      assert Enum.map(decode_rows(trimmed), & &1["temperature"]) == [4.0, 5.0]
    end

    test "keeps dictionary-encoded and variable-width columns intact" do
      columns = [
        {"ts", Type.date32(), [1, 2, 3], nullable: false},
        {"i64", Type.int64(), [1, 2, 3], nullable: false},
        {"kind", Type.utf8(), ["a", "b", "a"], dictionary: true},
        {"note", Type.utf8(), ["first", nil, "third"]}
      ]

      descriptor = Fingerprint.descriptor(AllTypes)
      body = ArrowBody.encode(columns)
      assert {:ok, trimmed, 9} = Batch.drop_through(body, descriptor, 7, 8)
      assert [%{"kind" => "a", "note" => "third", "i64" => 3}] = decode_rows(trimmed)
    end
  end
end
