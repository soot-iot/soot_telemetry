defmodule SootTelemetry.Writer.ClickHouseLocalTest do
  @moduledoc """
  End-to-end tests against a real ClickHouse server.

  Tagged `:clickhouse`: they run only when
  `SOOT_TELEMETRY_TEST_CLICKHOUSE_URL` names a server, which needs a
  `default_test` database (see `SootTelemetry.Test.ClickHouse`).

  Each test creates its table from `SootTelemetry.ClickHouse.DDL` (so
  the generated DDL is proven to be accepted) and drops it afterwards.
  Request bodies are Arrow IPC streams built with the same pure-Elixir
  `arrow` library devices use (`SootTelemetry.Test.ArrowBody`).
  """

  use ExUnit.Case, async: false

  @moduletag :clickhouse

  import ExUnit.CaptureLog
  import SootTelemetry.Test.Ingest, only: [device: 0, headers: 2, post: 4, error: 1]

  alias Arrow.Type
  alias SootTelemetry.ClickHouse.DDL
  alias SootTelemetry.Registry
  alias SootTelemetry.Schema.Fingerprint
  alias SootTelemetry.StreamRow
  alias SootTelemetry.Test.{ArrowBody, Factories}
  alias SootTelemetry.Test.Fixtures.{AllTypes, Vibration}
  alias SootTelemetry.Writer.ClickHouse

  @database "default_test"
  @pool_name :soot_telemetry_writer_local_test_pool
  @admin :soot_telemetry_writer_local_test_admin
  @received_at ~U[2026-04-27 12:30:00.250000Z]

  setup_all do
    conn_opts = SootTelemetry.Test.ClickHouse.conn_opts!() ++ [database: @database]

    start_supervised!(
      Supervisor.child_spec({Ch, conn_opts ++ [name: @admin, pool_size: 1]}, id: @admin)
    )

    %{conn_opts: conn_opts}
  end

  setup ctx do
    Factories.reset!()

    table = "soot_telemetry_writer_test_" <> random_suffix()
    create = DDL.create_table(Vibration, database: @database, table: table)
    {:ok, _} = Ch.query(@admin, String.trim_trailing(create, ";"))

    prev_writer_env = Application.get_env(:soot_telemetry, ClickHouse)
    prev_ch_module = Application.get_env(:soot_telemetry, :ch_module)
    prev_writer = Application.get_env(:soot_telemetry, :writer)

    Application.put_env(
      :soot_telemetry,
      ClickHouse,
      ctx.conn_opts ++ [name: @pool_name, pool_size: 1]
    )

    Application.delete_env(:soot_telemetry, :ch_module)

    start_supervised!(ClickHouse)
    {:ok, %{schema: schema}} = Registry.register(Vibration, clickhouse_table: table)

    on_exit(fn ->
      drop_table!(table)
      restore(:soot_telemetry, ClickHouse, prev_writer_env)
      restore(:soot_telemetry, :ch_module, prev_ch_module)
      restore(:soot_telemetry, :writer, prev_writer)
    end)

    {:ok, table: table, schema: schema}
  end

  defp restore(app, key, nil), do: Application.delete_env(app, key)
  defp restore(app, key, value), do: Application.put_env(app, key, value)

  defp random_suffix do
    :crypto.strong_rand_bytes(6) |> Base.encode16(case: :lower)
  end

  defp drop_table!(table) do
    {:ok, _} = Ch.query(@admin, "DROP TABLE IF EXISTS #{@database}.#{table}")
  end

  defp count_rows(table) do
    {:ok, %{rows: [[count]]}} = Ch.query(@admin, "SELECT count() FROM #{@database}.#{table}")
    count
  end

  defp fetch_rows(table) do
    {:ok, %{rows: rows}} =
      Ch.query(
        @admin,
        "SELECT sequence, device_id, tenant_id, ingest_ts, axis_x, axis_z, ts " <>
          "FROM #{@database}.#{table} ORDER BY sequence"
      )

    rows
  end

  defp batch(body, overrides \\ []) do
    base = %{
      body: body,
      stream: :vibration,
      fingerprint: Fingerprint.compute(Vibration),
      descriptor: Fingerprint.descriptor(Vibration),
      sequence_start: 1,
      sequence_end: 3,
      device_id: "device-1",
      tenant_id: "tenant-1",
      received_at: @received_at
    }

    Map.merge(base, Map.new(overrides))
  end

  describe "ArrowStream insert" do
    test "a device batch lands with the server-owned columns filled in", %{table: table} do
      assert :ok = ClickHouse.write(batch(ArrowBody.vibration(1..3)))

      assert [
               [
                 1,
                 "device-1",
                 "tenant-1",
                 @received_at,
                 1.0,
                 nil,
                 ~U[2026-04-27 12:00:01.000000Z]
               ],
               [
                 2,
                 "device-1",
                 "tenant-1",
                 @received_at,
                 2.0,
                 nil,
                 ~U[2026-04-27 12:00:02.000000Z]
               ],
               [
                 3,
                 "device-1",
                 "tenant-1",
                 @received_at,
                 3.0,
                 nil,
                 ~U[2026-04-27 12:00:03.000000Z]
               ]
             ] = fetch_rows(table)
    end

    test "server-owned columns in a body are never read", %{table: table} do
      # The plug refuses such a body; this is the writer's own line of
      # defence should one reach it.
      columns =
        ArrowBody.vibration_columns(1..3) ++
          [
            {"tenant_id", Type.utf8(), ["evil", "evil", "evil"]},
            {"device_id", Type.utf8(), ["other", "other", "other"]},
            {"ingest_ts", ArrowBody.ts_type(), [1, 2, 3]}
          ]

      assert :ok = ClickHouse.write(batch(ArrowBody.encode(columns)))

      rows = fetch_rows(table)
      assert length(rows) == 3

      assert Enum.all?(rows, fn [_, device, tenant, ingest_ts, _, _, _] ->
               device == "device-1" and tenant == "tenant-1" and ingest_ts == @received_at
             end)
    end

    test "server-owned values with quotes are stored literally", %{table: table} do
      tenant = "o'brien\\ \"x\""
      device = "dev`ice'; DROP TABLE x --"
      body = ArrowBody.vibration(1..3)
      assert :ok = ClickHouse.write(batch(body, tenant_id: tenant, device_id: device))
      assert [[_, ^device, ^tenant, _, _, _, _] | _] = fetch_rows(table)
    end

    test "a descriptor that went through JSON works the same", %{table: table} do
      descriptor = Vibration |> Fingerprint.descriptor() |> Jason.encode!() |> Jason.decode!()

      assert :ok = ClickHouse.write(batch(ArrowBody.vibration(1..3), descriptor: descriptor))
      assert count_rows(table) == 3
    end

    test "an LZ4-compressed body is accepted", %{table: table} do
      body = ArrowBody.encode(ArrowBody.vibration_columns(1..200), compression: :lz4_frame)
      assert :ok = ClickHouse.write(batch(body, sequence_end: 200))
      assert count_rows(table) == 200
    end
  end

  describe "inserting the same batch again" do
    test "is stored once: ClickHouse drops the repeat by its deduplication token", %{
      table: table
    } do
      body = ArrowBody.vibration(1..3)

      assert :ok = ClickHouse.write(batch(body))
      # A later attempt has another ingest_ts, so the data itself differs.
      later = DateTime.add(@received_at, 61, :second)
      assert :ok = ClickHouse.write(batch(body, received_at: later))
      assert :ok = ClickHouse.write(batch(body, received_at: later))

      assert count_rows(table) == 3
      assert Enum.all?(fetch_rows(table), fn row -> Enum.at(row, 3) == @received_at end)
    end

    test "a materialized view over the table rolls the batch up once", %{table: table} do
      target = "#{@database}.#{table}_rollup"

      {:ok, _} =
        Ch.query(
          @admin,
          "CREATE TABLE #{target} (device_id String, samples AggregateFunction(count)) " <>
            "ENGINE = AggregatingMergeTree ORDER BY device_id " <>
            "SETTINGS non_replicated_deduplication_window = 100"
        )

      {:ok, _} =
        Ch.query(
          @admin,
          "CREATE MATERIALIZED VIEW #{target}_mv TO #{target} AS " <>
            "SELECT toString(device_id) AS device_id, countState() AS samples " <>
            "FROM #{@database}.#{table} GROUP BY device_id"
        )

      on_exit(fn ->
        Ch.query(@admin, "DROP VIEW IF EXISTS #{target}_mv")
        Ch.query(@admin, "DROP TABLE IF EXISTS #{target}")
      end)

      body = ArrowBody.vibration(1..3)
      assert :ok = ClickHouse.write(batch(body))
      later = DateTime.add(@received_at, 61, :second)
      assert :ok = ClickHouse.write(batch(body, received_at: later))

      assert count_rows(table) == 3

      assert {:ok, %{rows: [[3]]}} =
               Ch.query(@admin, "SELECT countMerge(samples) FROM #{target}")
    end

    test "another range, device or body is another insert", %{table: table} do
      assert :ok = ClickHouse.write(batch(ArrowBody.vibration(1..3)))

      assert :ok =
               ClickHouse.write(
                 batch(ArrowBody.vibration(4..6), sequence_start: 4, sequence_end: 6)
               )

      assert :ok = ClickHouse.write(batch(ArrowBody.vibration(1..3), device_id: "device-2"))
      assert count_rows(table) == 9
    end

    test "a table without a deduplication log stores the repeat", %{table: table} do
      {:ok, _} =
        Ch.query(
          @admin,
          "ALTER TABLE #{@database}.#{table} MODIFY SETTING non_replicated_deduplication_window = 0"
        )

      body = ArrowBody.vibration(1..3)
      assert :ok = ClickHouse.write(batch(body))
      assert :ok = ClickHouse.write(batch(body))
      assert count_rows(table) == 6
    end
  end

  describe "generated DDL" do
    test "a stream using every type and flag is accepted by ClickHouse" do
      table = "soot_telemetry_all_types_" <> random_suffix()
      create = DDL.create_table(AllTypes, database: @database, table: table)

      assert {:ok, _} = Ch.query(@admin, String.trim_trailing(create, ";"))
      drop_table!(table)
    end
  end

  describe "failure surface" do
    test "a body that is not Arrow is rejected and logged", %{table: table} do
      log =
        capture_log(fn ->
          assert {:error, {:clickhouse_insert_failed, %Ch.Error{}}} =
                   ClickHouse.write(batch("definitely not an arrow stream"))
        end)

      assert log =~ "ClickHouse insert failed"
      assert log =~ "stream=:vibration"
      assert log =~ ~s|table="#{table}"|
      assert log =~ "format=ArrowStream"
      assert log =~ "device=\"device-1\""
      assert count_rows(table) == 0
    end

    test "a missing table is rejected and logged", %{table: table} do
      drop_table!(table)

      log =
        capture_log(fn ->
          assert {:error, {:clickhouse_insert_failed, %Ch.Error{} = err}} =
                   ClickHouse.write(batch(ArrowBody.vibration(1..3)))

          assert Exception.message(err) =~ ~r/doesn't exist|UNKNOWN_TABLE|Unknown table/
        end)

      assert log =~ ~s|table="#{table}"|
    end
  end

  describe "through the ingest plug" do
    setup do
      Application.put_env(:soot_telemetry, :writer, ClickHouse)
      {:ok, device: device()}
    end

    defp upload(ctx, range) do
      post(ctx.device, :vibration, ArrowBody.vibration(range), headers(ctx.schema, range))
    end

    test "rows carry the authenticated device and its tenant", %{table: table} = ctx do
      before = DateTime.utc_now()
      assert upload(ctx, 1..3).status == 204

      rows = fetch_rows(table)
      assert length(rows) == 3

      for [_, device, tenant, ingest_ts, _, _, _] <- rows do
        assert device == ctx.device.id
        assert tenant == ctx.device.tenant_id
        assert DateTime.compare(ingest_ts, DateTime.add(before, -1, :second)) == :gt
      end
    end

    test "a non-Arrow body is a 400 and never reaches ClickHouse", %{table: table} = ctx do
      log =
        capture_log(fn ->
          conn = post(ctx.device, :vibration, "garbage", headers(ctx.schema, 1..3))
          assert conn.status == 400
          assert %{"error" => "invalid_body", "code" => "invalid_arrow"} = error(conn)
        end)

      refute log =~ "ClickHouse insert failed"
      assert count_rows(table) == 0
    end

    test "an exact retry is acknowledged without a second insert", %{table: table} = ctx do
      assert upload(ctx, 1..3).status == 204
      assert upload(ctx, 1..3).status == 204
      assert count_rows(table) == 3
    end

    test "a retry with rows appended inserts only the new rows", %{table: table} = ctx do
      assert upload(ctx, 1..3).status == 204
      assert upload(ctx, 1..5).status == 204

      # The re-encoded tail is what ClickHouse received the second time.
      assert Enum.map(fetch_rows(table), fn [seq, _, _, _, axis_x, _, _] -> {seq, axis_x} end) ==
               [{1, 1.0}, {2, 2.0}, {3, 3.0}, {4, 4.0}, {5, 5.0}]
    end

    test "an insert ClickHouse refuses is a 500 and the retry is written",
         %{table: table} = ctx do
      {:ok, _} =
        Ch.query(@admin, "RENAME TABLE #{@database}.#{table} TO #{@database}.#{table}_away")

      capture_log(fn ->
        conn = upload(ctx, 1..3)
        assert conn.status == 500
        assert error(conn)["error"] == "writer_error"
      end)

      {:ok, _} =
        Ch.query(@admin, "RENAME TABLE #{@database}.#{table}_away TO #{@database}.#{table}")

      assert upload(ctx, 1..3).status == 204
      assert count_rows(table) == 3
    end

    test "the registered table is the one written to", %{table: table} = ctx do
      {:ok, %StreamRow{clickhouse_table: ^table}} =
        StreamRow.get_by_name(:vibration, authorize?: false)

      assert upload(ctx, 1..3).status == 204
      assert count_rows(table) == 3
    end
  end
end
