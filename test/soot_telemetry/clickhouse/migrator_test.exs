defmodule SootTelemetry.ClickHouse.MigratorTest do
  @moduledoc """
  Runs the migrator against a real ClickHouse (see
  `SootTelemetry.Writer.ClickHouseLocalTest` for how to start one).
  """

  use ExUnit.Case, async: false

  import ExUnit.CaptureLog
  import SootTelemetry.Test.Ingest, only: [device: 0, headers: 3, post: 4, error: 1]

  alias Arrow.Type
  alias SootTelemetry.ClickHouse.Migrator
  alias SootTelemetry.Registry
  alias SootTelemetry.Test.{ArrowBody, Factories}
  alias SootTelemetry.Writer.ClickHouse

  @database "default_test"
  @admin :soot_telemetry_migrator_test_admin

  # One stream, `:gauge`, as it evolves. Each module is what the same
  # source file would declare at that point in its history.
  defmodule V1 do
    use SootTelemetry.Stream.Definition

    telemetry_stream do
      name :gauge
      tenant_scope(:per_tenant)
      retention(months: 12)

      fields do
        field :ts, :timestamp_us, required: true
        field :tenant_id, :string, dictionary: true, server_set: true, required: true
        field :device_id, :string, dictionary: true, server_set: true, required: true
        field :sequence, :uint64, monotonic: true, required: true
        field :level, :float32
      end

      clickhouse do
        order_by([:tenant_id, :device_id, :ts])
        partition_by("toYYYYMM(ts)")
      end
    end
  end

  defmodule V2AddsColumns do
    use SootTelemetry.Stream.Definition

    telemetry_stream do
      name :gauge
      tenant_scope(:per_tenant)
      retention(days: 90)

      fields do
        field :ts, :timestamp_us, required: true
        field :tenant_id, :string, dictionary: true, server_set: true, required: true
        field :device_id, :string, dictionary: true, server_set: true, required: true
        field :sequence, :uint64, monotonic: true, required: true
        field :level, :float32
        field :unit, :string, dictionary: true
        field :ingest_ts, :timestamp_us, server_set: true
      end

      clickhouse do
        order_by([:tenant_id, :device_id, :ts])
        partition_by("toYYYYMM(ts)")
      end
    end
  end

  defmodule RetypesColumn do
    use SootTelemetry.Stream.Definition

    telemetry_stream do
      name :gauge
      tenant_scope(:per_tenant)

      fields do
        field :ts, :timestamp_us, required: true
        field :tenant_id, :string, dictionary: true, server_set: true, required: true
        field :device_id, :string, dictionary: true, server_set: true, required: true
        field :sequence, :uint64, monotonic: true, required: true
        field :level, :float64
      end

      clickhouse do
        order_by([:tenant_id, :ts])
      end
    end
  end

  defmodule NoRetention do
    use SootTelemetry.Stream.Definition

    telemetry_stream do
      name :gauge
      tenant_scope(:per_tenant)

      fields do
        field :ts, :timestamp_us, required: true
        field :tenant_id, :string, dictionary: true, server_set: true, required: true
        field :device_id, :string, dictionary: true, server_set: true, required: true
        field :sequence, :uint64, monotonic: true, required: true
        field :level, :float32
      end

      clickhouse do
        order_by([:tenant_id, :device_id, :ts])
        partition_by("toYYYYMM(ts)")
      end
    end
  end

  setup_all do
    uri = URI.parse(System.get_env("SOOT_TELEMETRY_TEST_CLICKHOUSE_URL", "http://localhost:8123"))
    conn_opts = [scheme: uri.scheme, hostname: uri.host, port: uri.port, database: @database]

    start_supervised!(
      Supervisor.child_spec({Ch, conn_opts ++ [name: @admin, pool_size: 1]}, id: @admin)
    )

    %{conn_opts: conn_opts}
  end

  setup ctx do
    Factories.reset!()

    table =
      "soot_telemetry_migrator_" <> (:crypto.strong_rand_bytes(6) |> Base.encode16(case: :lower))

    previous = Application.get_env(:soot_telemetry, ClickHouse)
    Application.put_env(:soot_telemetry, ClickHouse, ctx.conn_opts ++ [pool_size: 1])

    on_exit(fn ->
      Ch.query!(@admin, "DROP TABLE IF EXISTS #{@database}.#{table}")

      if previous,
        do: Application.put_env(:soot_telemetry, ClickHouse, previous),
        else: Application.delete_env(:soot_telemetry, ClickHouse)
    end)

    {:ok, table: table, opts: [tables: %{gauge: table}]}
  end

  defp columns(table) do
    Ch.query!(
      @admin,
      "SELECT name, type FROM system.columns WHERE database = {db:String} AND table = {t:String} " <>
        "ORDER BY position",
      %{"db" => @database, "t" => table}
    ).rows
    |> Enum.map(&List.to_tuple/1)
  end

  defp create_query(table) do
    [[query]] =
      Ch.query!(
        @admin,
        "SELECT create_table_query FROM system.tables WHERE database = {db:String} AND name = {t:String}",
        %{"db" => @database, "t" => table}
      ).rows

    query
  end

  describe "migrate/2" do
    test "creates a missing table from the declaration", %{table: table, opts: opts} do
      assert {:ok, [result]} = Migrator.migrate([V1], opts)
      assert %{stream: :gauge, module: V1, table: ^table, action: :create, error: nil} = result
      assert [create] = result.statements
      assert create =~ "CREATE TABLE IF NOT EXISTS #{table}"

      assert columns(table) == [
               {"ts", "DateTime64(6, 'UTC')"},
               {"tenant_id", "LowCardinality(String)"},
               {"device_id", "LowCardinality(String)"},
               {"sequence", "UInt64"},
               {"level", "Nullable(Float32)"}
             ]

      assert create_query(table) =~ "TTL toDateTime(ts) + toIntervalMonth(12)"
    end

    test "running it again does nothing", %{table: table, opts: opts} do
      assert {:ok, [%{action: :create}]} = Migrator.migrate([V1], opts)
      before = create_query(table)

      for _ <- 1..3 do
        assert {:ok, [%{action: :none, statements: []}]} = Migrator.migrate([V1], opts)
      end

      assert create_query(table) == before
    end

    test "gives a table created without a deduplication log one", %{table: table, opts: opts} do
      create =
        V1
        |> SootTelemetry.ClickHouse.DDL.create_table(database: @database, table: table)
        |> String.replace(~r/\nSETTINGS .*;$/s, "")

      refute create =~ "non_replicated_deduplication_window"
      Ch.query!(@admin, create)

      assert {:ok, [%{action: :alter, statements: [statement]}]} = Migrator.migrate([V1], opts)
      assert statement =~ "MODIFY SETTING non_replicated_deduplication_window = 10000"
      assert create_query(table) =~ "non_replicated_deduplication_window = 10000"

      assert {:ok, [%{action: :none}]} = Migrator.migrate([V1], opts)
    end

    test "adds the columns a changed declaration needs and updates the TTL", %{
      table: table,
      opts: opts
    } do
      {:ok, _} = Migrator.migrate([V1], opts)

      assert {:ok, [%{action: :alter, statements: statements}]} =
               Migrator.migrate([V2AddsColumns], opts)

      assert statements == [
               "ALTER TABLE #{table} ADD COLUMN IF NOT EXISTS unit LowCardinality(Nullable(String))",
               "ALTER TABLE #{table} ADD COLUMN IF NOT EXISTS ingest_ts Nullable(DateTime64(6, 'UTC'))",
               "ALTER TABLE #{table} MODIFY TTL toDateTime(ts) + INTERVAL 90 DAY"
             ]

      assert {"unit", "LowCardinality(Nullable(String))"} in columns(table)
      assert {"ingest_ts", "Nullable(DateTime64(6, 'UTC'))"} in columns(table)
      assert create_query(table) =~ "TTL toDateTime(ts) + toIntervalDay(90)"

      assert {:ok, [%{action: :none}]} = Migrator.migrate([V2AddsColumns], opts)
    end

    test "removes the TTL when the declaration no longer has one", %{table: table, opts: opts} do
      {:ok, _} = Migrator.migrate([V1], opts)

      assert {:ok, [%{action: :alter, statements: ["ALTER TABLE " <> _ = statement]}]} =
               Migrator.migrate([NoRetention], opts)

      assert statement =~ "REMOVE TTL"
      refute create_query(table) =~ " TTL "
      assert {:ok, [%{action: :none}]} = Migrator.migrate([NoRetention], opts)
    end

    test "dry_run plans without executing", %{table: table, opts: opts} do
      assert {:ok, [%{action: :create, statements: [_]}]} =
               Migrator.migrate([V1], opts ++ [dry_run: true])

      assert columns(table) == []

      {:ok, _} = Migrator.migrate([V1], opts)

      assert {:ok, [%{action: :alter, statements: [_, _, _]}]} =
               Migrator.migrate([V2AddsColumns], opts ++ [dry_run: true])

      refute {"unit", "LowCardinality(Nullable(String))"} in columns(table)
    end

    test "a change that is not additive is reported and nothing is run", %{
      table: table,
      opts: opts
    } do
      {:ok, _} = Migrator.migrate([V1], opts)
      before = create_query(table)

      assert {:error,
              [%{action: :error, statements: [], error: {:incompatible, reasons}} = result]} =
               Migrator.migrate([RetypesColumn], opts)

      assert reasons == [{:order_by, "tenant_id, device_id, ts", "tenant_id, ts"}]
      assert Migrator.describe_error(result.error) =~ "ordered by (tenant_id, device_id, ts)"
      assert create_query(table) == before

      assert_raise RuntimeError, ~r/could not migrate #{table}/, fn ->
        Migrator.migrate!([RetypesColumn], opts)
      end
    end

    test "a retyped or dropped column is incompatible", %{table: table, opts: opts} do
      {:ok, _} = Migrator.migrate([V2AddsColumns], opts)
      Ch.query!(@admin, "ALTER TABLE #{@database}.#{table} MODIFY COLUMN level Nullable(Float64)")

      assert {:error, [%{error: {:incompatible, reasons}}]} = Migrator.migrate([V1], opts)

      assert {:changed, "level", "Nullable(Float64)", "Nullable(Float32)"} in reasons
      assert {:removed, "unit"} in reasons
      assert {:removed, "ingest_ts"} in reasons
    end

    test "one stream failing does not stop the others", %{table: table, opts: opts} do
      {:ok, _} = Migrator.migrate([V1], opts)
      other = table <> "_ambient"
      on_exit(fn -> Ch.query!(@admin, "DROP TABLE IF EXISTS #{@database}.#{other}") end)

      tables = %{gauge: table, ambient_a: other}

      assert {:error, [%{action: :error}, %{action: :create, table: ^other}]} =
               Migrator.migrate([RetypesColumn, SootTelemetry.Test.Fixtures.AmbientA],
                 tables: tables
               )

      assert columns(other) != []
    end

    test "uses the configured streams and an explicit database", %{table: table} do
      previous = Application.get_env(:soot_telemetry, :streams)
      Application.put_env(:soot_telemetry, :streams, [V1])

      on_exit(fn ->
        if previous,
          do: Application.put_env(:soot_telemetry, :streams, previous),
          else: Application.delete_env(:soot_telemetry, :streams)
      end)

      qualified = "#{@database}.#{table}"

      assert {:ok, [%{action: :create, table: ^qualified}]} =
               Migrator.migrate(nil, tables: %{gauge: table}, database: @database)

      assert {:ok, [%{action: :none}]} =
               Migrator.migrate(nil, tables: %{gauge: table}, database: @database)
    end

    test "an unreachable ClickHouse is an error result, not a crash", %{opts: opts} do
      Application.put_env(:soot_telemetry, ClickHouse,
        scheme: "http",
        hostname: "127.0.0.1",
        port: 1,
        pool_size: 1
      )

      capture_log(fn ->
        assert {:error, [%{action: :error, error: {:clickhouse, _}} = result]} =
                 Migrator.migrate([V1], opts)

        assert is_binary(Migrator.describe_error(result.error))
      end)
    end
  end

  describe "a declaration change, end to end" do
    setup ctx do
      writer = Application.get_env(:soot_telemetry, :writer)

      Application.put_env(
        :soot_telemetry,
        ClickHouse,
        ctx.conn_opts ++ [pool_size: 1, name: :soot_telemetry_migrator_test_pool]
      )

      Application.put_env(:soot_telemetry, :writer, ClickHouse)
      start_supervised!(ClickHouse)

      on_exit(fn ->
        if writer,
          do: Application.put_env(:soot_telemetry, :writer, writer),
          else: Application.delete_env(:soot_telemetry, :writer)
      end)

      {:ok, device: device()}
    end

    # Timestamps are current: the table has a TTL, and ClickHouse drops
    # rows that are already past it.
    defp gauge_body(sequences, extra) do
      now = System.os_time(:microsecond)

      ArrowBody.encode(
        [
          {"ts", ArrowBody.ts_type(), Enum.map(sequences, &(now + &1)), nullable: false},
          {"sequence", Type.uint64(), Enum.to_list(sequences), nullable: false},
          {"level", Type.float32(), Enum.map(sequences, &(&1 * 1.0))}
        ] ++ extra
      )
    end

    defp upload(ctx, schema, range, extra \\ []) do
      post(ctx.device, :gauge, gauge_body(range, extra), headers(schema, range, :gauge))
    end

    test "migrate, register, ingest; change, migrate, register, ingest", %{table: table} = ctx do
      # First deploy.
      {:ok, [%{action: :create}]} = Migrator.migrate([V1], ctx.opts)
      {:ok, %{schema: v1}} = Registry.register(V1, clickhouse_table: table)
      assert upload(ctx, v1, 1..3).status == 204

      # The declaration gains a device-supplied column and a server-set one.
      {:ok, [%{action: :alter}]} = Migrator.migrate([V2AddsColumns], ctx.opts)
      {:ok, %{schema: v2}} = Registry.register(V2AddsColumns)
      assert {v1.version, v2.version} == {1, 2}

      # A device still on the old contract is told to fetch the new one...
      conn = upload(ctx, v1, 4..6)
      assert conn.status == 409
      assert %{"error" => "fingerprint_mismatch", "expected" => expected} = error(conn)
      assert expected == v2.fingerprint

      # ...and its retry under the new schema lands in the altered table.
      unit = {"unit", Type.utf8(), ["bar", "bar", "bar"], dictionary: true}
      assert upload(ctx, v2, 4..6, [unit]).status == 204

      rows =
        Ch.query!(
          @admin,
          "SELECT sequence, level, unit, ingest_ts IS NOT NULL, device_id, tenant_id " <>
            "FROM #{@database}.#{table} ORDER BY sequence"
        ).rows

      device_id = ctx.device.id
      tenant_id = ctx.device.tenant_id

      assert [
               [1, 1.0, nil, 0, ^device_id, ^tenant_id],
               [2, 2.0, nil, 0, ^device_id, ^tenant_id],
               [3, 3.0, nil, 0, ^device_id, ^tenant_id],
               [4, 4.0, "bar", 1, ^device_id, ^tenant_id],
               [5, 5.0, "bar", 1, ^device_id, ^tenant_id],
               [6, 6.0, "bar", 1, ^device_id, ^tenant_id]
             ] = rows
    end

    test "registering before migrating: the insert fails, and succeeds once migrated",
         %{table: table} = ctx do
      {:ok, _} = Migrator.migrate([V1], ctx.opts)
      {:ok, _} = Registry.register(V1, clickhouse_table: table)
      {:ok, %{schema: v2}} = Registry.register(V2AddsColumns)

      unit = {"unit", Type.utf8(), ["bar", "bar", "bar"]}

      capture_log(fn ->
        conn = upload(ctx, v2, 1..3, [unit])
        assert conn.status == 500
        assert error(conn)["error"] == "writer_error"
      end)

      {:ok, [%{action: :alter}]} = Migrator.migrate([V2AddsColumns], ctx.opts)
      assert upload(ctx, v2, 1..3, [unit]).status == 204

      assert [[3]] = Ch.query!(@admin, "SELECT count() FROM #{@database}.#{table}").rows
    end
  end
end
