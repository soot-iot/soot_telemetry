defmodule SootTelemetry.ClickHouse.DDLTest do
  use ExUnit.Case, async: true

  alias SootTelemetry.ClickHouse.DDL
  alias SootTelemetry.Schema.Fingerprint
  alias SootTelemetry.Test.Fixtures.{Power, Vibration}

  describe "create_table/2" do
    test "renders engine, ORDER BY, PARTITION BY, TTL" do
      sql = DDL.create_table(Vibration)

      assert sql =~ "CREATE TABLE IF NOT EXISTS telemetry_vibration"
      assert sql =~ "ENGINE = MergeTree"
      assert sql =~ "ORDER BY (tenant_id, device_id, ts)"
      assert sql =~ "PARTITION BY toYYYYMM(ts)"
      assert sql =~ "TTL toDateTime(ts) + INTERVAL 12 MONTH"
    end

    test "type mapping covers Arrow logical types correctly" do
      sql = DDL.create_table(Vibration)

      assert sql =~ "ts DateTime64(6, 'UTC')"
      assert sql =~ "axis_x Nullable(Float32)"
      assert sql =~ "device_id LowCardinality(String)"
      assert sql =~ "sequence Nullable(UInt64)"
    end

    test "required columns are not Nullable" do
      sql = DDL.create_table(Vibration)
      assert sql =~ "    ts DateTime64(6, 'UTC'),"
      refute sql =~ ~r/^    ts Nullable/m
    end

    test "a plain MergeTree keeps a deduplication log" do
      assert DDL.create_table(Vibration) =~
               "SETTINGS non_replicated_deduplication_window = 10000;"

      assert DDL.deduplication_window(Vibration) == {:ok, 10_000}
    end

    test "replicated engines deduplicate on their own; a declared window is kept" do
      defmodule Replicated do
        use SootTelemetry.Stream.Definition

        telemetry_stream do
          name :replicated
          tenant_scope(:shared)

          fields do
            field :seen_at, :timestamp_s, required: true
          end

          clickhouse do
            engine("ReplicatedMergeTree('/clickhouse/tables/{shard}/t', '{replica}')")
            order_by([:seen_at])
          end
        end
      end

      defmodule OwnWindow do
        use SootTelemetry.Stream.Definition

        telemetry_stream do
          name :own_window
          tenant_scope(:shared)

          fields do
            field :seen_at, :timestamp_s, required: true
          end

          clickhouse do
            engine("ReplacingMergeTree")
            order_by([:seen_at])
            settings(non_replicated_deduplication_window: 50)
          end
        end
      end

      assert DDL.deduplication_window(Replicated) == :none
      refute DDL.create_table(Replicated) =~ "SETTINGS"

      assert DDL.deduplication_window(OwnWindow) == {:ok, 50}
      assert DDL.create_table(OwnWindow) =~ "SETTINGS non_replicated_deduplication_window = 50;"
    end

    test "no PARTITION BY when not configured" do
      sql = DDL.create_table(Power)
      refute sql =~ "PARTITION BY"
    end

    test "no TTL when retention is empty and clickhouse :ttl is unset" do
      sql = DDL.create_table(Power)
      refute sql =~ "TTL "
    end

    test "database option produces a fully-qualified table name" do
      sql = DDL.create_table(Vibration, database: "iot")
      assert sql =~ "CREATE TABLE IF NOT EXISTS iot.telemetry_vibration"
    end

    test "table option overrides the default name" do
      sql = DDL.create_table(Vibration, table: "vibrations_v2")
      assert sql =~ "CREATE TABLE IF NOT EXISTS vibrations_v2"
    end
  end

  describe "create_table/2 — every type" do
    alias SootTelemetry.Test.Fixtures.AllTypes

    test "nullability goes inside LowCardinality" do
      sql = DDL.create_table(AllTypes)

      assert sql =~ "    site LowCardinality(Nullable(String)),"
      assert sql =~ "    kind LowCardinality(String),"
      assert sql =~ "    blob_dict LowCardinality(Nullable(String)),"
      refute sql =~ "Nullable(LowCardinality"
    end

    test "a Date / DateTime ts is used in the TTL as is, settings are rendered" do
      sql = DDL.create_table(AllTypes)

      assert sql =~ "    ts Date,"
      assert sql =~ "TTL ts + INTERVAL 30 DAY"

      assert sql =~
               "SETTINGS index_granularity = 4096, non_replicated_deduplication_window = 10000;"
    end

    test "an explicit clickhouse ttl wins over retention" do
      defmodule ExplicitTtl do
        use SootTelemetry.Stream.Definition

        telemetry_stream do
          name :explicit_ttl
          tenant_scope(:shared)
          retention(years: 2)

          fields do
            field :seen_at, :timestamp_s, required: true
          end

          clickhouse do
            order_by([:seen_at])
            ttl("seen_at + INTERVAL 1 WEEK")
          end
        end
      end

      sql = DDL.create_table(ExplicitTtl)
      assert sql =~ "TTL seen_at + INTERVAL 1 WEEK"
      refute sql =~ "YEAR"
    end
  end

  describe "create_tables/2" do
    test "joins multiple statements with blank lines" do
      sql = DDL.create_tables([Vibration, Power])
      [first, second] = String.split(sql, "\n\n", trim: true)
      assert first =~ "telemetry_vibration"
      assert second =~ "telemetry_power"
    end
  end

  describe "alter_for_descriptor_change/3" do
    test "additive change emits ADD COLUMN" do
      from = %{
        "fields" => [
          %{"name" => "ts", "type" => "timestamp_us", "required" => true, "dictionary" => false}
        ]
      }

      to = %{
        "fields" => [
          %{"name" => "ts", "type" => "timestamp_us", "required" => true, "dictionary" => false},
          %{"name" => "extra", "type" => "float32", "required" => false, "dictionary" => false}
        ]
      }

      assert {:ok, [stmt]} = DDL.alter_for_descriptor_change("telemetry_x", from, to)
      assert stmt == "ALTER TABLE telemetry_x ADD COLUMN IF NOT EXISTS extra Nullable(Float32);"
    end

    test "removed column → :non_additive" do
      from = %{
        "fields" => [
          %{"name" => "a", "type" => "int32", "required" => true, "dictionary" => false}
        ]
      }

      to = %{"fields" => []}
      assert {:error, :non_additive} = DDL.alter_for_descriptor_change("t", from, to)
    end

    test "changed type → :non_additive" do
      from = %{
        "fields" => [
          %{"name" => "x", "type" => "int32", "required" => true, "dictionary" => false}
        ]
      }

      to = %{
        "fields" => [
          %{"name" => "x", "type" => "int64", "required" => true, "dictionary" => false}
        ]
      }

      assert {:error, :non_additive} = DDL.alter_for_descriptor_change("t", from, to)
    end
  end

  describe "columns/1" do
    test "a module and its stored descriptor render the same columns" do
      from_module = DDL.columns(Vibration)
      descriptor = Vibration |> Fingerprint.descriptor() |> Jason.encode!() |> Jason.decode!()

      assert from_module == DDL.columns(descriptor)
      assert {"ts", "DateTime64(6, 'UTC')"} in from_module
      assert {"tenant_id", "LowCardinality(String)"} in from_module
      assert {"axis_x", "Nullable(Float32)"} in from_module
    end
  end

  describe "add_columns/3" do
    @existing [{"ts", "DateTime64(6, 'UTC')"}, {"watts", "Nullable(Float32)"}]

    test "one idempotent statement per missing column, in declaration order" do
      wanted =
        [{"ts", "DateTime64(6, 'UTC')"}, {"volts", "Float32"}] ++
          tl(@existing) ++ [{"note", "Nullable(String)"}]

      assert DDL.add_columns("db.t", @existing, wanted) ==
               {:ok,
                [
                  "ALTER TABLE db.t ADD COLUMN IF NOT EXISTS volts Float32",
                  "ALTER TABLE db.t ADD COLUMN IF NOT EXISTS note Nullable(String)"
                ]}
    end

    test "nothing to add" do
      assert DDL.add_columns("t", @existing, @existing) == {:ok, []}
      assert DDL.add_columns("t", @existing, Enum.reverse(@existing)) == {:ok, []}
    end

    test "removed and retyped columns are reported, and nothing is generated" do
      wanted = [{"ts", "DateTime64(3, 'UTC')"}, {"extra", "Int8"}]

      assert DDL.add_columns("t", @existing, wanted) ==
               {:error,
                {:non_additive,
                 [
                   {:changed, "ts", "DateTime64(6, 'UTC')", "DateTime64(3, 'UTC')"},
                   {:removed, "watts"}
                 ]}}
    end
  end

  describe "ttl/1" do
    test "derived from retention, or nil" do
      assert DDL.ttl(Vibration) == "toDateTime(ts) + INTERVAL 12 MONTH"
      assert DDL.ttl(Power) == nil
    end
  end
end
