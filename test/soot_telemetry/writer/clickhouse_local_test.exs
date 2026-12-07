defmodule SootTelemetry.Writer.ClickHouseLocalTest do
  @moduledoc """
  End-to-end tests against a real ClickHouse server.

  ClickHouse is expected at `http://localhost:8123` (override with
  `SOOT_TELEMETRY_TEST_CLICKHOUSE_URL`) with a `default_test` database:

      docker run -d --rm --name soot-telemetry-ch -p 127.0.0.1:8123:8123 \\
        -e CLICKHOUSE_DB=default_test -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 \\
        clickhouse/clickhouse-server:25.4-alpine

  Each test creates its table from `SootTelemetry.ClickHouse.DDL` (so
  the generated DDL is proven to be accepted) and drops it afterwards.
  Request bodies are the Arrow IPC stream fixtures under
  `test/fixtures/arrow`, produced by the same pure-Elixir `arrow`
  library devices use.
  """

  use ExUnit.Case, async: false

  import ExUnit.CaptureLog
  import Plug.Conn
  import Plug.Test

  alias AshPki.Plug.MTLS.Actor
  alias SootTelemetry.ClickHouse.DDL
  alias SootTelemetry.Plug.Ingest
  alias SootTelemetry.Registry
  alias SootTelemetry.Schema.Fingerprint
  alias SootTelemetry.StreamRow
  alias SootTelemetry.Test.Factories
  alias SootTelemetry.Test.Fixtures.Vibration
  alias SootTelemetry.Writer.ClickHouse

  @database "default_test"
  @pool_name :soot_telemetry_writer_local_test_pool
  @admin :soot_telemetry_writer_local_test_admin
  @fixtures Path.expand("../../fixtures/arrow", __DIR__)
  @received_at ~U[2026-04-27 12:30:00.250000Z]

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

  defp fixture(name), do: File.read!(Path.join(@fixtures, name))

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
        "SELECT sequence, device_id, tenant_id, ingest_ts, axis_x, ts " <>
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
      device_id: "cert-fingerprint",
      tenant_id: "acme",
      received_at: @received_at
    }

    Map.merge(base, Map.new(overrides))
  end

  describe "ArrowStream insert" do
    test "a device batch lands with the server-owned columns filled in", %{table: table} do
      assert :ok = ClickHouse.write(batch(fixture("vibration_client_columns.arrows")))

      assert [
               [1, "dev-arrow", "acme", @received_at, 1.5, ~U[2026-04-27 12:00:00.000000Z]],
               [2, "dev-arrow", "acme", @received_at, 2.5, ~U[2026-04-27 12:00:01.000000Z]],
               [3, "dev-arrow", "acme", @received_at, nil, ~U[2026-04-27 12:00:02.000000Z]]
             ] = fetch_rows(table)
    end

    test "tenant_id and ingest_ts sent by the device are ignored", %{table: table} do
      assert :ok = ClickHouse.write(batch(fixture("vibration_with_server_columns.arrows")))

      rows = fetch_rows(table)
      assert length(rows) == 3

      assert Enum.all?(rows, fn [_, _, tenant, ingest_ts, _, _] ->
               tenant == "acme" and ingest_ts == @received_at
             end)
    end

    test "a certificate without a tenant stores the column default, not a device value", %{
      table: table
    } do
      body = fixture("vibration_with_server_columns.arrows")
      assert :ok = ClickHouse.write(batch(body, tenant_id: nil))

      assert Enum.map(fetch_rows(table), fn [_, _, tenant, _, _, _] -> tenant end) ==
               ["", "", ""]
    end

    test "a tenant slug with quotes is stored literally", %{table: table} do
      tenant = "o'brien\\ \"x\""
      body = fixture("vibration_client_columns.arrows")
      assert :ok = ClickHouse.write(batch(body, tenant_id: tenant))
      assert [[_, _, ^tenant, _, _, _] | _] = fetch_rows(table)
    end

    test "a descriptor that went through JSON works the same", %{table: table} do
      descriptor = Vibration |> Fingerprint.descriptor() |> Jason.encode!() |> Jason.decode!()
      body = fixture("vibration_client_columns.arrows")

      assert :ok = ClickHouse.write(batch(body, descriptor: descriptor))
      assert count_rows(table) == 3
    end
  end

  describe "generated DDL" do
    alias SootTelemetry.Test.Fixtures.AllTypes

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
      assert log =~ "device=\"cert-fingerprint\""
      assert count_rows(table) == 0
    end

    test "a missing table is rejected and logged", %{table: table} do
      drop_table!(table)

      log =
        capture_log(fn ->
          assert {:error, {:clickhouse_insert_failed, %Ch.Error{} = err}} =
                   ClickHouse.write(batch(fixture("vibration_client_columns.arrows")))

          assert Exception.message(err) =~ ~r/doesn't exist|UNKNOWN_TABLE|Unknown table/
        end)

      assert log =~ ~s|table="#{table}"|
    end
  end

  describe "through the ingest plug" do
    setup do
      Application.put_env(:soot_telemetry, :writer, ClickHouse)
      :ok
    end

    defp actor do
      %Actor{
        certificate_id: Ecto.UUID.generate(),
        issuer_id: nil,
        subject_dn: "/CN=device-001",
        serial: "1",
        fingerprint: "cert-fingerprint",
        san: [{:uniformResourceIdentifier, ~c"device://acme/devices/device-001"}],
        pem: "",
        raw_cert: nil
      }
    end

    defp post(body, schema, headers \\ []) do
      conn(:post, "/vibration", body)
      |> assign(:ash_pki_actor, actor())
      |> put_req_header("x-stream", "vibration")
      |> put_req_header("x-schema-fingerprint", schema.fingerprint)
      |> put_req_header("x-sequence-start", "1")
      |> put_req_header("x-sequence-end", "3")
      |> then(&Enum.reduce(headers, &1, fn {k, v}, c -> put_req_header(c, k, v) end))
      |> Ingest.call(Ingest.init([]))
    end

    test "204 and rows carry the certificate's tenant", %{table: table, schema: schema} do
      before = DateTime.utc_now()
      conn = post(fixture("vibration_with_server_columns.arrows"), schema)
      assert conn.status == 204

      rows = fetch_rows(table)
      assert length(rows) == 3

      for [_, device, tenant, ingest_ts, _, _] <- rows do
        assert device == "dev-arrow"
        assert tenant == "acme"
        assert DateTime.compare(ingest_ts, DateTime.add(before, -1, :second)) == :gt
      end
    end

    test "a non-Arrow body is a 500 writer_error and writes nothing", %{
      table: table,
      schema: schema
    } do
      capture_log(fn ->
        conn = post("garbage", schema)
        assert conn.status == 500
        assert Jason.decode!(conn.resp_body)["error"] == "writer_error"
      end)

      assert count_rows(table) == 0
    end

    test "the registered table is the one written to", %{table: table, schema: schema} do
      {:ok, %StreamRow{clickhouse_table: ^table}} =
        StreamRow.get_by_name(:vibration, authorize?: false)

      assert post(fixture("vibration_client_columns.arrows"), schema).status == 204
      assert count_rows(table) == 3
    end
  end
end
