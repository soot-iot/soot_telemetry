defmodule SootTelemetry.ClickHouse.ReaderTest do
  @moduledoc """
  Authorization, statement text and error handling of the reader, with
  the ClickHouse client replaced by a recorder. The same reads against
  a real server are in `reader_local_test.exs`.
  """
  use ExUnit.Case, async: false

  alias SootTelemetry.Actors
  alias SootTelemetry.ClickHouse.Reader
  alias SootTelemetry.Registry
  alias SootTelemetry.Test.Factories
  alias SootTelemetry.Test.Fixtures.{AmbientA, Vibration}

  defmodule RecordingCh do
    @moduledoc false

    def query(pool, statement, params, opts) do
      send(self(), {:ch_query, pool, IO.iodata_to_binary(statement), params, opts})

      case Process.get(:reader_ch_response) do
        nil -> {:ok, %{rows: default_rows(IO.iodata_to_binary(statement))}}
        fun when is_function(fun, 1) -> fun.(statement)
        response -> response
      end
    end

    defp default_rows("SELECT count()" <> _), do: [[0, nil]]
    defp default_rows(_statement), do: []
  end

  @tenant "0b1e2f3a-0000-4000-8000-000000000001"
  @other_tenant "0b1e2f3a-0000-4000-8000-000000000002"
  @device "0b1e2f3a-0000-4000-8000-0000000000d1"

  setup do
    Factories.reset!()
    previous = Application.get_env(:soot_telemetry, :ch_module)
    Application.put_env(:soot_telemetry, :ch_module, RecordingCh)

    on_exit(fn ->
      if previous,
        do: Application.put_env(:soot_telemetry, :ch_module, previous),
        else: Application.delete_env(:soot_telemetry, :ch_module)
    end)

    {:ok, _} = Registry.register(Vibration)
    {:ok, _} = Registry.register(AmbientA)
    :ok
  end

  defp admin(tenant \\ @tenant), do: Actors.admin(tenant)

  defp last_query do
    assert_received {:ch_query, pool, statement, params, opts}
    %{pool: pool, statement: statement, params: params, opts: opts}
  end

  describe "who may read" do
    test "no actor" do
      assert {:error, :actor_required} = Reader.latest(:vibration, [])
      assert {:error, :actor_required} = Reader.summary(:vibration, actor: nil)
      assert {:error, :actor_required} = Reader.snapshot(:vibration, actor: nil)
      refute_received {:ch_query, _, _, _, _}
    end

    test "an actor the stream row's policy refuses: no statement is sent" do
      for actor <- [%{role: :viewer, tenant_id: @tenant}, %{id: "someone"}] do
        assert {:error, :forbidden} = Reader.latest(:vibration, actor: actor)
        assert {:error, :forbidden} = Reader.summary(:vibration, actor: actor)
        assert {:error, :forbidden} = Reader.snapshot(:vibration, actor: actor)
        assert {:error, :forbidden} = Reader.latest(:ambient_a, actor: actor)
      end

      refute_received {:ch_query, _, _, _, _}
    end

    test "an admin without a tenant cannot read a stream that has a tenant_id column" do
      assert {:error, :forbidden} = Reader.latest(:vibration, actor: Actors.admin())

      assert {:error, :forbidden} =
               Reader.summary(:vibration, actor: %{role: :admin, tenant_id: nil})

      assert {:error, :forbidden} =
               Reader.snapshot(:vibration, actor: %{role: :admin, tenant_id: ""})

      refute_received {:ch_query, _, _, _, _}
    end

    test "every statement on a tenant stream is restricted to the actor's tenant" do
      assert {:ok, _} = Reader.latest(:vibration, actor: admin())
      latest = last_query()
      assert latest.statement =~ "WHERE `tenant_id` = {tenant_id:String}"
      assert latest.params["tenant_id"] == @tenant

      assert {:ok, _} = Reader.summary(:vibration, actor: admin(@other_tenant))
      summary = last_query()
      assert summary.statement =~ "WHERE `tenant_id` = {tenant_id:String}"
      assert summary.params["tenant_id"] == @other_tenant

      assert {:ok, _} = Reader.snapshot(:vibration, actor: admin(), device_id: @device)
      first = last_query()
      second = last_query()

      for query <- [first, second] do
        assert query.statement =~
                 "WHERE `tenant_id` = {tenant_id:String} AND `device_id` = {device_id:String}"

        assert query.params["tenant_id"] == @tenant
        assert query.params["device_id"] == @device
      end
    end

    test "a tenant the caller names is ignored: the actor's tenant is the only source" do
      assert {:ok, _} =
               Reader.latest(
                 :vibration,
                 [actor: admin(), tenant_id: @other_tenant] |> Keyword.new()
               )

      assert last_query().params["tenant_id"] == @tenant
    end

    test "a shared stream without a tenant_id column is read unrestricted by whoever may read the stream" do
      assert {:ok, _} = Reader.latest(:ambient_a, actor: Actors.admin())
      query = last_query()
      refute query.statement =~ "WHERE"
      assert query.params == %{"limit" => 50}
    end

    test "authorize/2 reports what it resolved" do
      assert {:ok, scope} = Reader.authorize(:vibration, admin())
      assert scope.table == "telemetry_vibration"
      assert scope.tenant_id == @tenant
      assert scope.time_column == "ts"
      assert scope.device_column?
      assert %{name: "axis_x", type: :float32} in scope.columns

      assert {:ok, %{tenant_id: nil, device_column?: false}} =
               Reader.authorize(:ambient_a, admin())
    end
  end

  describe "statements" do
    test "latest: declared columns, quoted identifiers, newest first, limit as a parameter" do
      assert {:ok, %{columns: columns, rows: []}} =
               Reader.latest(:vibration, actor: admin(), limit: 7)

      query = last_query()

      assert query.statement ==
               "SELECT `ts`, `ingest_ts`, `device_id`, `tenant_id`, `axis_x`, `axis_y`, `axis_z`, " <>
                 "`sequence` FROM `telemetry_vibration` WHERE `tenant_id` = {tenant_id:String} " <>
                 "ORDER BY `ts` DESC LIMIT {limit:UInt32}"

      assert query.params == %{"tenant_id" => @tenant, "limit" => 7}
      assert query.pool == SootTelemetry.Writer.ClickHouse.pool_name()
      assert Enum.map(columns, & &1.name) |> hd() == "ts"
    end

    test "summary: count and the newest time" do
      Process.put(:reader_ch_response, {:ok, %{rows: [[3, ~U[2026-04-27 12:00:03.000000Z]]]}})

      assert {:ok, %{count: 3, newest: ~U[2026-04-27 12:00:03.000000Z]}} =
               Reader.summary(:vibration, actor: admin())

      assert last_query().statement ==
               "SELECT count(), max(`ts`) FROM `telemetry_vibration` " <>
                 "WHERE `tenant_id` = {tenant_id:String}"
    end

    test "an empty table has no newest row, whatever max() returned" do
      Process.put(:reader_ch_response, {:ok, %{rows: [[0, ~U[1970-01-01 00:00:00.000000Z]]]}})
      assert {:ok, %{count: 0, newest: nil}} = Reader.summary(:vibration, actor: admin())
    end

    test "values never reach the statement text" do
      hostile = "x' OR 1=1 --"
      assert {:ok, _} = Reader.latest(:vibration, actor: admin(hostile), device_id: "d`; DROP")
      query = last_query()
      refute query.statement =~ "OR 1=1"
      refute query.statement =~ "DROP"
      assert query.params["tenant_id"] == hostile
      assert query.params["device_id"] == "d`; DROP"
    end

    test "a table name is quoted, with an optional database part" do
      {:ok, _} = Registry.register(Vibration, clickhouse_table: "tele`metry.vib`ration")
      assert {:ok, _} = Reader.latest(:vibration, actor: admin())
      assert last_query().statement =~ "FROM `tele\\`metry`.`vib\\`ration` WHERE"
    end

    test "the limit is clamped and defaults to 50" do
      assert {:ok, _} = Reader.latest(:vibration, actor: admin())
      assert last_query().params["limit"] == 50

      assert {:ok, _} = Reader.latest(:vibration, actor: admin(), limit: 1_000_000)
      assert last_query().params["limit"] == 1_000

      assert {:ok, _} = Reader.latest(:vibration, actor: admin(), limit: 0)
      assert last_query().params["limit"] == 50
    end

    test "rows come back as maps keyed by column name" do
      Process.put(
        :reader_ch_response,
        {:ok, %{rows: [[~U[2026-04-27 12:00:01.000000Z], 21.5]]}}
      )

      assert {:ok, %{rows: [row]}} = Reader.latest(:ambient_a, actor: admin())
      assert row == %{"ts" => ~U[2026-04-27 12:00:01.000000Z], "temperature" => 21.5}
    end

    test "a device filter on a stream without a device_id column" do
      assert {:error, :no_device_column} =
               Reader.latest(:ambient_a, actor: admin(), device_id: @device)

      refute_received {:ch_query, _, _, _, _}
    end
  end

  describe "series" do
    @from ~U[2026-04-27 12:00:00Z]
    @until ~U[2026-04-27 13:00:00Z]

    defp series_opts(extra \\ []),
      do: Keyword.merge([actor: admin(), columns: ["axis_x"], from: @from, until: @until], extra)

    test "who may read: the same decision as every other read" do
      assert {:error, :actor_required} = Reader.series(:vibration, columns: ["axis_x"])

      assert {:error, :forbidden} =
               Reader.series(:vibration, series_opts(actor: %{role: :viewer, tenant_id: @tenant}))

      assert {:error, :forbidden} = Reader.series(:vibration, series_opts(actor: Actors.admin()))
      refute_received {:ch_query, _, _, _, _}
    end

    test "statements: tenant restriction, range and bucket as parameters, devices ranked first" do
      Process.put(:reader_ch_response, fn statement ->
        if IO.iodata_to_binary(statement) =~ "ORDER BY n DESC",
          do: {:ok, %{rows: [[@device, 3]]}},
          else: {:ok, %{rows: [[1_777_291_200, @device, 3, 2.0, 1.0, 3.0, 3]]}}
      end)

      assert {:ok, result} = Reader.series(:vibration, series_opts())

      ranking = last_query()
      buckets = last_query()

      range =
        "WHERE `tenant_id` = {tenant_id:String} AND `ts` >= toDateTime({from:UInt32}, 'UTC') " <>
          "AND `ts` < toDateTime({until:UInt32}, 'UTC')"

      assert ranking.statement ==
               "SELECT `device_id`, count() AS n FROM `telemetry_vibration` #{range} " <>
                 "GROUP BY `device_id` ORDER BY n DESC, `device_id` ASC LIMIT {limit:UInt32}"

      assert buckets.statement ==
               "SELECT intDiv(toUnixTimestamp(toDateTime(`ts`, 'UTC')), {bucket:UInt32}) * {bucket:UInt32} AS b, " <>
                 "`device_id` AS d, count(), avg(`axis_x`), min(`axis_x`), max(`axis_x`), count(`axis_x`) " <>
                 "FROM `telemetry_vibration` #{range} AND `device_id` IN {devices:Array(String)} " <>
                 "GROUP BY b, `device_id` ORDER BY b ASC"

      assert buckets.params == %{
               "tenant_id" => @tenant,
               "from" => 1_777_291_200,
               "until" => 1_777_294_800,
               "bucket" => 15,
               "devices" => [@device]
             }

      assert %{from: @from, until: @until, bucket: 15, time_column: "ts", other_devices: 0} =
               result

      assert result.columns == [%{name: "axis_x", type: :float32}]

      assert result.series == [
               %{
                 device_id: @device,
                 rows: 3,
                 points: [
                   %{
                     at: @from,
                     values: %{"axis_x" => %{avg: 2.0, min: 1.0, max: 3.0, count: 3}}
                   }
                 ]
               }
             ]
    end

    test "one device, and all rows as one series" do
      assert {:ok, %{series: []}} = Reader.series(:vibration, series_opts(device_id: @device))
      assert last_query().params["device_id"] == @device

      assert {:ok, %{series: [%{device_id: nil, rows: 0, points: []}]}} =
               Reader.series(:vibration, series_opts(group: :none))

      query = last_query()
      assert query.statement =~ "'' AS d"
      assert query.statement =~ "GROUP BY b ORDER BY b ASC"
      refute query.statement =~ "IN {devices"
      refute_received {:ch_query, _, _, _, _}
    end

    test "a shared stream without tenant or device columns is one series" do
      assert {:ok, %{series: [%{device_id: nil}]}} =
               Reader.series(:ambient_a, series_opts(columns: ["temperature"]))

      query = last_query()
      assert query.statement =~ "FROM `telemetry_ambient_a` WHERE `ts` >= toDateTime("
      refute Map.has_key?(query.params, "tenant_id")
    end

    test "the bucket follows the range and stays under the bucket limit" do
      for {seconds, bucket} <- [
            {3_600, 15},
            {6 * 3_600, 120},
            {86_400, 300},
            {7 * 86_400, 3_600},
            {365 * 86_400, 86_400}
          ] do
        from = DateTime.add(@until, -seconds, :second)

        assert {:ok, %{bucket: ^bucket}} =
                 Reader.series(:vibration, series_opts(from: from, group: :none))
      end

      assert {:error, :too_many_buckets} =
               Reader.series(
                 :vibration,
                 series_opts(from: DateTime.add(@until, -3 * 365 * 86_400, :second))
               )

      assert {:ok, %{bucket: 60, from: ~U[2026-04-27 12:00:00Z], until: ~U[2026-04-27 12:31:00Z]}} =
               Reader.series(
                 :vibration,
                 series_opts(
                   bucket: 60,
                   from: ~U[2026-04-27 12:00:20Z],
                   until: ~U[2026-04-27 12:30:10Z]
                 )
               )

      assert {:error, :too_many_buckets} = Reader.series(:vibration, series_opts(bucket: 1))
    end

    test "columns must be numeric columns of the schema" do
      assert {:error, :no_columns} = Reader.series(:vibration, series_opts(columns: []))

      assert {:error, {:unknown_column, "nope`; DROP"}} =
               Reader.series(:vibration, series_opts(columns: ["nope`; DROP"]))

      assert {:error, {:not_numeric, "device_id"}} =
               Reader.series(:vibration, series_opts(columns: ["device_id"]))

      assert {:error, :too_many_columns} =
               Reader.series(:vibration, series_opts(columns: Enum.map(1..9, &"c#{&1}")))

      refute_received {:ch_query, _, _, _, _}
    end

    test "a range that ends before it starts, or is not a time" do
      assert {:error, :invalid_range} =
               Reader.series(:vibration, series_opts(from: @until, until: @from))

      assert {:error, :invalid_range} = Reader.series(:vibration, series_opts(from: "yesterday"))
      assert {:error, :invalid_range} = Reader.series(:vibration, series_opts(bucket: 0))
    end

    test "the number of series is limited; the rest are counted" do
      devices = for n <- 1..30, do: ["device-#{n}", 100 - n]

      Process.put(:reader_ch_response, fn statement ->
        if IO.iodata_to_binary(statement) =~ "ORDER BY n DESC",
          do: {:ok, %{rows: devices}},
          else: {:ok, %{rows: []}}
      end)

      assert {:ok, %{series: series, other_devices: 22}} =
               Reader.series(:vibration, series_opts())

      assert length(series) == 8
      assert hd(series) == %{device_id: "device-1", rows: 99, points: []}

      assert {:ok, %{series: series, other_devices: 10}} =
               Reader.series(:vibration, series_opts(max_series: 500))

      assert length(series) == 20
    end

    test "numeric_columns/1 leaves out ids and sequence numbers" do
      {:ok, scope} = Reader.authorize(:vibration, admin())
      assert Enum.map(Reader.numeric_columns(scope), & &1.name) == ~w(axis_x axis_y axis_z)

      assert Enum.map(Reader.numeric_columns(scope.columns), & &1.name) ==
               ~w(axis_x axis_y axis_z sequence)
    end

    test "ClickHouse failing is an error tuple" do
      Process.put(:reader_ch_response, {:error, %RuntimeError{message: "Code: 60."}})
      assert {:error, {:clickhouse, "Code: 60."}} = Reader.series(:vibration, series_opts())
    end

    test "rows of another shape than the statements ask for are an error tuple" do
      Process.put(:reader_ch_response, {:ok, %{rows: [["one column"]]}})

      assert {:error, {:clickhouse, "unexpected result: " <> _}} =
               Reader.series(:vibration, series_opts())

      assert {:error, {:clickhouse, "unexpected result: " <> _}} =
               Reader.series(:vibration, series_opts(group: :none))
    end
  end

  describe "failures" do
    test "an unknown stream" do
      assert {:error, :unknown_stream} = Reader.latest(:nope, actor: admin())

      assert {:error, :unknown_stream} =
               Reader.latest("never_an_atom_#{System.unique_integer()}", actor: admin())
    end

    test "a stream named by string" do
      assert {:ok, _} = Reader.latest("vibration", actor: admin())
    end

    test "ClickHouse returns an error" do
      Process.put(
        :reader_ch_response,
        {:error, %RuntimeError{message: "Code: 60. UNKNOWN_TABLE"}}
      )

      assert {:error, {:clickhouse, "Code: 60. UNKNOWN_TABLE"}} =
               Reader.latest(:vibration, actor: admin())

      assert {:error, {:clickhouse, _}} = Reader.snapshot(:vibration, actor: admin())
    end

    test "a pool without a connection: what happened, without the pool-tuning advice" do
      Process.put(
        :reader_ch_response,
        {:error,
         %DBConnection.ConnectionError{
           message:
             "[Elixir.SootTelemetry.Supervisor] connection not available and request was " <>
               "dropped from queue after 843ms. " <>
               "This means requests are coming in and your connection pool cannot serve them fast enough."
         }}
      )

      assert {:error,
              {:clickhouse,
               "no connection to ClickHouse: connection not available and request was " <>
                 "dropped from queue after 843ms"}} = Reader.latest(:vibration, actor: admin())
    end

    test "the pool is not running" do
      Application.delete_env(:soot_telemetry, :ch_module)

      assert {:error, {:clickhouse, message}} = Reader.latest(:vibration, actor: admin())
      assert message =~ "not running"
    end

    test "the client raises or exits" do
      Process.put(:reader_ch_response, fn _ -> raise "boom" end)
      assert {:error, {:clickhouse, "boom"}} = Reader.summary(:vibration, actor: admin())

      Process.put(:reader_ch_response, fn _ -> exit(:timeout) end)

      assert {:error, {:clickhouse, "query exited: :timeout"}} =
               Reader.summary(:vibration, actor: admin())
    end
  end
end
