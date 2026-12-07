defmodule SootTelemetry.StreamDslTest do
  use ExUnit.Case, async: true

  alias SootTelemetry.Stream.Info
  alias SootTelemetry.Test.Fixtures.{Power, Vibration}

  describe "section options" do
    test "name and tenant_scope are reachable through Info" do
      assert Info.name(Vibration) == :vibration
      assert Info.per_tenant?(Vibration)
      assert Info.retention(Vibration) == [months: 12]
    end

    test "paused? defaults to false" do
      refute Info.paused?(Vibration)
    end
  end

  describe "fields/1" do
    test "preserves declaration order" do
      names = Vibration |> Info.fields() |> Enum.map(& &1.name)

      assert names == [
               :ts,
               :ingest_ts,
               :device_id,
               :tenant_id,
               :axis_x,
               :axis_y,
               :axis_z,
               :sequence
             ]
    end

    test "carries flags accurately" do
      ingest_ts = Info.field(Vibration, :ingest_ts)
      assert ingest_ts.server_set
      refute ingest_ts.required

      device_id = Info.field(Vibration, :device_id)
      assert device_id.dictionary

      sequence = Info.field(Vibration, :sequence)
      assert sequence.monotonic
    end

    test "client_fields strips server_set columns" do
      names = Vibration |> Info.client_fields() |> Enum.map(& &1.name)
      refute :ingest_ts in names
      refute :tenant_id in names
      assert :ts in names
    end

    test "server_fields includes only the server-set columns" do
      names = Vibration |> Info.server_fields() |> Enum.map(& &1.name)
      assert names == [:ingest_ts, :tenant_id]
    end

    test "monotonic_field returns the unique flag-bearing field" do
      assert Info.monotonic_field(Vibration).name == :sequence
      assert Info.monotonic_field(Power).name == :sequence
    end
  end

  describe "clickhouse/1" do
    test "exposes engine, order_by, partition_by" do
      ch = Info.clickhouse(Vibration)
      assert ch.engine == "MergeTree"
      assert ch.order_by == [:tenant_id, :device_id, :ts]
      assert ch.partition_by == "toYYYYMM(ts)"
    end

    test "missing partition_by returns nil" do
      assert Info.clickhouse(Power).partition_by == nil
    end
  end

  describe "DSL parse-time validation" do
    test "rejects an unknown field type" do
      assert_raise Spark.Error.DslError, fn ->
        defmodule Elixir.SootTelemetry.Test.DslRejected.BadType do
          use SootTelemetry.Stream.Definition

          telemetry_stream do
            name :bad_type

            fields do
              field :x, :not_a_real_type
            end

            clickhouse do
              order_by([:x])
            end
          end
        end
      end
    end

    test "rejects missing stream name" do
      assert_raise Spark.Error.DslError, fn ->
        defmodule Elixir.SootTelemetry.Test.DslRejected.NoName do
          use SootTelemetry.Stream.Definition

          telemetry_stream do
            fields do
              field :ts, :timestamp_us
            end
          end
        end
      end
    end
  end

  describe "ValidateStream" do
    defp verifier_message(name, body) do
      module = Module.concat(SootTelemetry.Test.DslRejected, name)

      error =
        assert_raise Spark.Error.DslError, fn ->
          Code.compile_string("""
          defmodule #{inspect(module)} do
            use SootTelemetry.Stream.Definition

            telemetry_stream do
              #{body}
            end
          end
          """)
        end

      Exception.message(error)
    end

    test "server_set on a column the writer cannot fill" do
      message =
        verifier_message(ServerSetOther, """
        name :server_set_other
        fields do
          field :ts, :timestamp_us, required: true
          field :region, :string, server_set: true
        end
        clickhouse do
          order_by [:ts]
        end
        """)

      assert message =~ "only supported on :tenant_id and :ingest_ts"
    end

    test "server_set tenant_id with the wrong type" do
      message =
        verifier_message(ServerSetType, """
        name :server_set_type
        fields do
          field :ts, :timestamp_us, required: true
          field :tenant_id, :uint64, server_set: true
        end
        """)

      assert message =~ "server_set field :tenant_id must have type :string"
    end

    test "a stream with only server_set fields" do
      message =
        verifier_message(OnlyServer, """
        name :only_server
        fields do
          field :ingest_ts, :timestamp_us, server_set: true
        end
        """)

      assert message =~ "at least one field that is not `server_set: true`"
    end

    test "dictionary on a numeric column" do
      message =
        verifier_message(DictNumeric, """
        name :dict_numeric
        fields do
          field :code, :int32, dictionary: true
        end
        """)

      assert message =~ "`dictionary: true` is only supported on :string and :binary"
    end

    test "two monotonic fields" do
      message =
        verifier_message(TwoMonotonic, """
        name :two_monotonic
        fields do
          field :a, :uint64, monotonic: true
          field :b, :uint64, monotonic: true
        end
        """)

      assert message =~ "only one field may be `monotonic: true`"
    end

    test "a duplicated field name" do
      message =
        verifier_message(Duplicate, """
        name :duplicate
        fields do
          field :a, :uint64
          field :a, :float32
        end
        """)

      assert message =~ "field :a is declared more than once"
    end

    test "order_by naming an undeclared or nullable column" do
      undeclared =
        verifier_message(OrderUndeclared, """
        name :order_undeclared
        fields do
          field :ts, :timestamp_us, required: true
        end
        clickhouse do
          order_by [:device_id, :ts]
        end
        """)

      assert undeclared =~ "order_by column :device_id is not a declared field"

      nullable =
        verifier_message(OrderNullable, """
        name :order_nullable
        fields do
          field :ts, :timestamp_us, required: true
          field :device_id, :string, dictionary: true
        end
        clickhouse do
          order_by [:device_id, :ts]
        end
        """)

      assert nullable =~ "order_by column :device_id must be declared `required: true`"
    end

    test "retention that cannot be turned into a TTL" do
      two_units =
        verifier_message(RetentionUnits, """
        name :retention_units
        retention months: 1, days: 2
        fields do
          field :ts, :timestamp_us, required: true
        end
        """)

      assert two_units =~ "retention must be a single"

      no_ts =
        verifier_message(RetentionNoTs, """
        name :retention_no_ts
        retention months: 1
        fields do
          field :seen_at, :timestamp_us, required: true
        end
        """)

      assert no_ts =~ "declare a :ts timestamp field"
    end
  end
end
