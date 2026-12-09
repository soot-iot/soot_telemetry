defmodule SootTelemetry.ClickHouse.ReaderLocalTest do
  @moduledoc """
  The reader against a real ClickHouse server: rows written by the
  ClickHouse writer are read back, scoped to the actor's tenant.

  Tagged `:clickhouse` (see `SootTelemetry.Test.ClickHouse`).
  """
  use ExUnit.Case, async: false

  @moduletag :clickhouse

  alias SootTelemetry.Actors
  alias SootTelemetry.ClickHouse.{DDL, Reader}
  alias SootTelemetry.Registry
  alias SootTelemetry.Schema.Fingerprint
  alias SootTelemetry.Test.{ArrowBody, Factories}
  alias SootTelemetry.Test.Fixtures.Vibration
  alias SootTelemetry.Writer.ClickHouse

  @database "default_test"
  @pool_name :soot_telemetry_reader_local_test_pool
  @admin :soot_telemetry_reader_local_test_admin

  @tenant_a "0b1e2f3a-0000-4000-8000-00000000000a"
  @tenant_b "0b1e2f3a-0000-4000-8000-00000000000b"
  @device_1 "0b1e2f3a-0000-4000-8000-0000000000d1"
  @device_2 "0b1e2f3a-0000-4000-8000-0000000000d2"
  @device_3 "0b1e2f3a-0000-4000-8000-0000000000d3"

  setup_all do
    conn_opts = SootTelemetry.Test.ClickHouse.conn_opts!() ++ [database: @database]

    start_supervised!(
      Supervisor.child_spec({Ch, conn_opts ++ [name: @admin, pool_size: 1]}, id: @admin)
    )

    %{conn_opts: conn_opts}
  end

  setup ctx do
    Factories.reset!()

    table =
      "soot_telemetry_reader_test_" <> Base.encode16(:crypto.strong_rand_bytes(6), case: :lower)

    create = DDL.create_table(Vibration, database: @database, table: table)
    {:ok, _} = Ch.query(@admin, String.trim_trailing(create, ";"))

    previous =
      for key <- [ClickHouse, :ch_module], do: {key, Application.get_env(:soot_telemetry, key)}

    Application.put_env(
      :soot_telemetry,
      ClickHouse,
      ctx.conn_opts ++ [name: @pool_name, pool_size: 1]
    )

    Application.delete_env(:soot_telemetry, :ch_module)

    start_supervised!(ClickHouse)
    {:ok, _} = Registry.register(Vibration, clickhouse_table: table)

    on_exit(fn ->
      {:ok, _} = Ch.query(@admin, "DROP TABLE IF EXISTS #{@database}.#{table}")

      for {key, value} <- previous do
        if value,
          do: Application.put_env(:soot_telemetry, key, value),
          else: Application.delete_env(:soot_telemetry, key)
      end
    end)

    # tenant A: device 1 rows 1..3, device 2 rows 11..12; tenant B: device 3 rows 21..24
    write!(@tenant_a, @device_1, 1..3)
    write!(@tenant_a, @device_2, 11..12)
    write!(@tenant_b, @device_3, 21..24)

    {:ok, table: table}
  end

  defp write!(tenant, device, sequences) do
    first..last//_ = sequences

    :ok =
      ClickHouse.write(%{
        body: ArrowBody.vibration(sequences),
        stream: :vibration,
        fingerprint: Fingerprint.compute(Vibration),
        descriptor: Fingerprint.descriptor(Vibration),
        sequence_start: first,
        sequence_end: last,
        device_id: device,
        tenant_id: tenant,
        received_at: ~U[2026-04-27 12:30:00.250000Z]
      })
  end

  defp sequences(rows), do: Enum.map(rows, & &1["sequence"])

  test "latest rows of the actor's tenant, newest first, decoded" do
    assert {:ok, %{columns: columns, rows: rows}} =
             Reader.latest(:vibration, actor: Actors.admin(@tenant_a))

    assert sequences(rows) == [12, 11, 3, 2, 1]
    assert Enum.all?(rows, &(&1["tenant_id"] == @tenant_a))

    assert Enum.map(columns, & &1.name) ==
             ~w(ts ingest_ts device_id tenant_id axis_x axis_y axis_z sequence)

    assert %{
             "ts" => ~U[2026-04-27 12:00:12.000000Z],
             "ingest_ts" => ~U[2026-04-27 12:30:00.250000Z],
             "device_id" => @device_2,
             "axis_x" => 12.0,
             "axis_z" => nil
           } = hd(rows)
  end

  test "another tenant's admin gets that tenant's rows only" do
    assert {:ok, %{rows: rows}} = Reader.latest(:vibration, actor: Actors.admin(@tenant_b))
    assert sequences(rows) == [24, 23, 22, 21]

    assert {:ok, %{count: 4, newest: ~U[2026-04-27 12:00:24.000000Z]}} =
             Reader.summary(:vibration, actor: Actors.admin(@tenant_b))
  end

  test "a device of another tenant yields nothing, not that tenant's rows" do
    assert {:ok, %{rows: [], count: 0, newest: nil}} =
             Reader.snapshot(:vibration, actor: Actors.admin(@tenant_a), device_id: @device_3)
  end

  test "device filter, limit, summary and snapshot" do
    actor = Actors.admin(@tenant_a)

    assert {:ok, %{rows: rows}} = Reader.latest(:vibration, actor: actor, device_id: @device_1)
    assert sequences(rows) == [3, 2, 1]

    assert {:ok, %{rows: rows}} = Reader.latest(:vibration, actor: actor, limit: 2)
    assert sequences(rows) == [12, 11]

    assert {:ok, %{count: 5, newest: ~U[2026-04-27 12:00:12.000000Z]}} =
             Reader.summary(:vibration, actor: actor)

    assert {:ok,
            %{count: 3, newest: ~U[2026-04-27 12:00:03.000000Z], rows: [_], columns: [_ | _]}} =
             Reader.snapshot(:vibration, actor: actor, device_id: @device_1, limit: 1)
  end

  test "hostile filter values are compared as values" do
    assert {:ok, %{rows: []}} =
             Reader.latest(:vibration,
               actor: Actors.admin(@tenant_a),
               device_id: "' OR 1=1 --"
             )

    assert {:ok, %{count: 0}} = Reader.summary(:vibration, actor: Actors.admin("' OR '1'='1"))
  end

  test "an actor without the admin role, or without a tenant, reads nothing" do
    assert {:error, :forbidden} =
             Reader.latest(:vibration, actor: %{role: :viewer, tenant_id: @tenant_a})

    assert {:error, :forbidden} = Reader.snapshot(:vibration, actor: Actors.admin())
  end

  test "a missing table is an error tuple", %{table: table} do
    {:ok, _} = Ch.query(@admin, "DROP TABLE #{@database}.#{table}")

    assert {:error, {:clickhouse, message}} =
             Reader.snapshot(:vibration, actor: Actors.admin(@tenant_a))

    assert message =~ "UNKNOWN_TABLE" or message =~ "does not exist"
  end

  describe "series" do
    @range [from: ~U[2026-04-27 12:00:00Z], until: ~U[2026-04-27 12:01:00Z]]

    test "buckets of the actor's tenant, per device, with avg, min, max and count" do
      assert {:ok, result} =
               Reader.series(
                 :vibration,
                 [actor: Actors.admin(@tenant_a), columns: ["axis_x", "axis_z"], bucket: 2] ++
                   @range
               )

      assert %{bucket: 2, other_devices: 0, time_column: "ts"} = result

      assert [%{device_id: @device_1, rows: 3} = one, %{device_id: @device_2, rows: 2} = two] =
               result.series

      # rows at 12:00:01, :02 and :03 with axis_x 1.0, 2.0, 3.0; axis_z is NULL throughout
      assert one.points == [
               %{
                 at: ~U[2026-04-27 12:00:00Z],
                 values: %{"axis_x" => %{avg: 1.0, min: 1.0, max: 1.0, count: 1}}
               },
               %{
                 at: ~U[2026-04-27 12:00:02Z],
                 values: %{"axis_x" => %{avg: 2.5, min: 2.0, max: 3.0, count: 2}}
               }
             ]

      assert two.points == [
               %{
                 at: ~U[2026-04-27 12:00:10Z],
                 values: %{"axis_x" => %{avg: 11.0, min: 11.0, max: 11.0, count: 1}}
               },
               %{
                 at: ~U[2026-04-27 12:00:12Z],
                 values: %{"axis_x" => %{avg: 12.0, min: 12.0, max: 12.0, count: 1}}
               }
             ]
    end

    test "the same numbers as ClickHouse gives when asked directly", %{table: table} do
      {:ok, %{rows: [[avg, min, max, count]]}} =
        Ch.query(
          @admin,
          "SELECT avg(axis_x), min(axis_x), max(axis_x), count() FROM #{@database}.#{table} " <>
            "WHERE tenant_id = {t:String} AND ts >= '2026-04-27 12:00:00' AND ts < '2026-04-27 12:01:00'",
          %{"t" => @tenant_a}
        )

      assert {:ok, %{series: [%{device_id: nil, rows: ^count, points: [point]}]}} =
               Reader.series(
                 :vibration,
                 [actor: Actors.admin(@tenant_a), columns: ["axis_x"], bucket: 60, group: :none] ++
                   @range
               )

      assert point == %{
               at: ~U[2026-04-27 12:00:00Z],
               values: %{"axis_x" => %{avg: avg, min: min, max: max, count: count}}
             }
    end

    test "range bounds: from is inclusive, until exclusive" do
      assert {:ok, %{series: [%{device_id: @device_1, rows: 2}]}} =
               Reader.series(:vibration,
                 actor: Actors.admin(@tenant_a),
                 columns: ["axis_x"],
                 bucket: 1,
                 from: ~U[2026-04-27 12:00:02Z],
                 until: ~U[2026-04-27 12:00:11Z]
               )
    end

    test "one device, the series limit, and another tenant" do
      actor = Actors.admin(@tenant_a)

      assert {:ok, %{series: [%{device_id: @device_2, rows: 2}], other_devices: 0}} =
               Reader.series(
                 :vibration,
                 [actor: actor, columns: ["axis_x"], device_id: @device_2] ++ @range
               )

      assert {:ok, %{series: [%{device_id: @device_1}], other_devices: 1}} =
               Reader.series(
                 :vibration,
                 [actor: actor, columns: ["axis_x"], max_series: 1] ++ @range
               )

      # tenant B's device asked for by tenant A's admin: nothing
      assert {:ok, %{series: [], other_devices: 0}} =
               Reader.series(
                 :vibration,
                 [actor: actor, columns: ["axis_x"], device_id: @device_3] ++ @range
               )

      assert {:ok, %{series: [%{device_id: @device_3, rows: 4}]}} =
               Reader.series(
                 :vibration,
                 [actor: Actors.admin(@tenant_b), columns: ["axis_x"]] ++ @range
               )
    end

    test "an integer column, and a range without rows" do
      actor = Actors.admin(@tenant_a)

      assert {:ok, %{series: [%{points: [%{values: %{"sequence" => sequence}}]} | _]}} =
               Reader.series(
                 :vibration,
                 [actor: actor, columns: ["sequence"], bucket: 60] ++ @range
               )

      assert sequence == %{avg: 2.0, min: 1, max: 3, count: 3}

      assert {:ok, %{series: [], other_devices: 0}} =
               Reader.series(:vibration,
                 actor: actor,
                 columns: ["axis_x"],
                 from: ~U[2026-04-28 00:00:00Z],
                 until: ~U[2026-04-28 01:00:00Z]
               )
    end

    test "an unreachable table is an error tuple", %{table: table} do
      {:ok, _} = Ch.query(@admin, "DROP TABLE #{@database}.#{table}")

      assert {:error, {:clickhouse, _}} =
               Reader.series(
                 :vibration,
                 [actor: Actors.admin(@tenant_a), columns: ["axis_x"]] ++ @range
               )
    end
  end

  test "an unreachable server is an error tuple" do
    stop_supervised!(ClickHouse)

    Application.put_env(:soot_telemetry, ClickHouse,
      scheme: "http",
      hostname: "127.0.0.1",
      port: 1,
      name: @pool_name,
      pool_size: 1
    )

    start_supervised!(ClickHouse)

    assert {:error, {:clickhouse, message}} =
             Reader.snapshot(:vibration, actor: Actors.admin(@tenant_a), timeout: 2_000)

    assert is_binary(message)
  end
end
