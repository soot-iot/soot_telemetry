defmodule SootTelemetry.RegistryTest do
  use ExUnit.Case, async: false

  alias SootTelemetry.{Registry, Schema, StreamRow}
  alias SootTelemetry.Test.Factories
  alias SootTelemetry.Test.Fixtures.{Power, Vibration}

  setup do
    Factories.reset!()
    :ok
  end

  test "register/1 creates schema and stream rows" do
    {:ok, %{schema: schema, stream: stream}} = Registry.register(Vibration)

    assert schema.stream_name == :vibration
    assert schema.version == 1
    assert is_binary(schema.fingerprint)
    assert schema.descriptor["name"] == "vibration" or schema.descriptor[:name] == :vibration

    assert stream.name == :vibration
    assert stream.module == Vibration
    assert stream.tenant_scope == :per_tenant
    assert stream.current_schema_id == schema.id
    assert stream.clickhouse_table == "telemetry_vibration"
  end

  test "register/1 is idempotent for an unchanged module" do
    {:ok, %{schema: s1, stream: st1}} = Registry.register(Vibration)
    {:ok, %{schema: s2, stream: st2}} = Registry.register(Vibration)

    assert s1.id == s2.id
    assert st1.id == st2.id
  end

  test "registering a different module produces a different schema row" do
    {:ok, %{schema: vs}} = Registry.register(Vibration)
    {:ok, %{schema: ps}} = Registry.register(Power)

    refute vs.id == ps.id
    refute vs.fingerprint == ps.fingerprint
  end

  test "register_all/1 returns one result per module" do
    {:ok, results} = Registry.register_all([Vibration, Power])
    assert length(results) == 2

    {:ok, schemas} = Ash.read(Schema, authorize?: false)
    assert length(schemas) == 2

    {:ok, streams} = Ash.read(StreamRow, authorize?: false)
    assert length(streams) == 2
  end

  test "register honours custom clickhouse_table override" do
    {:ok, %{stream: stream}} = Registry.register(Vibration, clickhouse_table: "vibrations_v2")
    assert stream.clickhouse_table == "vibrations_v2"
  end

  describe "paused streams" do
    alias SootTelemetry.Test.Fixtures.AllTypes

    test "a stream declared `paused true` is registered paused" do
      {:ok, %{stream: stream}} = Registry.register(AllTypes)
      assert stream.status == :paused
    end

    test "re-registering keeps a runtime pause and a retirement" do
      {:ok, %{stream: stream}} = Registry.register(Vibration)
      assert stream.status == :active

      {:ok, _} = StreamRow.pause(stream, authorize?: false)
      {:ok, %{stream: again}} = Registry.register(Vibration)
      assert again.status == :paused

      {:ok, _} = StreamRow.retire(again, authorize?: false)
      {:ok, %{stream: retired}} = Registry.register(Vibration)
      assert retired.status == :retired
    end
  end

  describe "a changed declaration" do
    # Two declarations of the same stream, as an edit to one module
    # would produce them.
    defmodule MeterV1 do
      use SootTelemetry.Stream.Definition

      telemetry_stream do
        name :meter
        tenant_scope(:shared)
        retention(months: 6)

        fields do
          field :ts, :timestamp_us, required: true
          field :watts, :float32
        end

        clickhouse do
          order_by([:ts])
          partition_by("toYYYYMM(ts)")
        end
      end
    end

    defmodule MeterV2 do
      use SootTelemetry.Stream.Definition

      telemetry_stream do
        name :meter
        tenant_scope(:per_tenant)
        retention(days: 30)

        fields do
          field :ts, :timestamp_us, required: true
          field :tenant_id, :string, server_set: true, required: true
          field :watts, :float32
          field :volts, :float32
        end

        clickhouse do
          order_by([:tenant_id, :ts])
          partition_by("toYYYYMMDD(ts)")
        end
      end
    end

    defp schemas do
      {:ok, schemas} = Schema.for_stream(:meter, authorize?: false)
      schemas |> Enum.sort_by(& &1.version) |> Enum.map(&{&1.version, &1.status})
    end

    test "a new fingerprint becomes the next version and the old one is deprecated" do
      {:ok, %{schema: v1, stream: before}} = Registry.register(MeterV1)
      {:ok, %{schema: v2, stream: stream}} = Registry.register(MeterV2)

      assert {v1.version, v2.version} == {1, 2}
      assert stream.id == before.id
      assert stream.current_schema_id == v2.id
      assert schemas() == [{1, :deprecated}, {2, :active}]
    end

    test "the stream row follows the declaration" do
      {:ok, %{stream: before}} = Registry.register(MeterV1)
      assert before.module == MeterV1
      assert before.tenant_scope == :shared
      assert before.retention == %{months: 6}
      assert before.partitioning == "toYYYYMM(ts)"

      {:ok, %{stream: stream}} = Registry.register(MeterV2)
      assert stream.module == MeterV2
      assert stream.tenant_scope == :per_tenant
      assert stream.retention == %{days: 30}
      assert stream.partitioning == "toYYYYMMDD(ts)"
      assert stream.clickhouse_table == "telemetry_meter"
    end

    test "going back to an earlier declaration reactivates its schema row" do
      {:ok, %{schema: v1}} = Registry.register(MeterV1)
      {:ok, _} = Registry.register(MeterV2)
      {:ok, %{schema: again, stream: stream}} = Registry.register(MeterV1)

      assert again.id == v1.id
      assert again.status == :active
      assert stream.current_schema_id == v1.id
      assert schemas() == [{1, :active}, {2, :deprecated}]
    end

    test "a retired schema is never made current again" do
      {:ok, %{schema: v1}} = Registry.register(MeterV1)
      {:ok, %{stream: stream}} = Registry.register(MeterV2)
      {:ok, _} = Schema.retire(v1, authorize?: false)

      assert {:error, {:schema_retired, %{stream: :meter, version: 1}}} =
               Registry.register(MeterV1)

      {:ok, unchanged} = StreamRow.get_by_name(:meter, authorize?: false)
      assert unchanged.current_schema_id == stream.current_schema_id
    end

    test "the table name only changes when asked" do
      {:ok, _} = Registry.register(MeterV1, clickhouse_table: "meters")
      {:ok, %{stream: kept}} = Registry.register(MeterV2)
      assert kept.clickhouse_table == "meters"

      {:ok, %{stream: moved}} = Registry.register(MeterV2, clickhouse_table: "meters_v2")
      assert moved.clickhouse_table == "meters_v2"
    end

    test "registering an unchanged module writes nothing" do
      {:ok, %{stream: first}} = Registry.register(MeterV1)
      Process.sleep(2)
      {:ok, %{stream: second}} = Registry.register(MeterV1)
      assert second.updated_at == first.updated_at
    end
  end

  describe "as a child of the host's supervisor" do
    setup do
      previous = Application.get_env(:soot_telemetry, :streams)

      on_exit(fn ->
        if previous,
          do: Application.put_env(:soot_telemetry, :streams, previous),
          else: Application.delete_env(:soot_telemetry, :streams)
      end)
    end

    test "registers the configured streams before the next child starts" do
      Application.put_env(:soot_telemetry, :streams, [Vibration, Power])
      test = self()

      probe = %{
        id: :probe,
        start:
          {Task, :start_link,
           [
             fn ->
               {:ok, streams} = Ash.read(StreamRow, authorize?: false)
               send(test, {:registered, streams |> Enum.map(& &1.name) |> Enum.sort()})
             end
           ]},
        restart: :temporary
      }

      start_supervised!(%{
        id: :host,
        type: :supervisor,
        start: {Supervisor, :start_link, [[Registry, probe], [strategy: :one_for_one]]}
      })

      assert_receive {:registered, [:power, :vibration]}
    end

    test "streams can be named on the child" do
      start_supervised!({Registry, streams: [Power]})
      assert {:ok, %{name: :power}} = StreamRow.get_by_name(:power, authorize?: false)
      assert {:error, _} = StreamRow.get_by_name(:vibration, authorize?: false)
    end

    test "a stream that cannot be registered stops the host from starting" do
      {:ok, %{schema: schema}} = Registry.register(Power)
      {:ok, _} = Schema.retire(schema, authorize?: false)

      assert {:error, {{:stream_registration_failed, {:schema_retired, _}}, _child}} =
               start_supervised({Registry, streams: [Power]})
    end
  end
end
