defmodule SootTelemetry.Test.Fixtures.Vibration do
  @moduledoc false
  use SootTelemetry.Stream.Definition

  telemetry_stream do
    name :vibration
    tenant_scope(:per_tenant)
    retention(months: 12)

    fields do
      field :ts, :timestamp_us, required: true
      field :ingest_ts, :timestamp_us, server_set: true
      field :device_id, :string, dictionary: true, server_set: true, required: true
      field :tenant_id, :string, dictionary: true, server_set: true, required: true
      field :axis_x, :float32
      field :axis_y, :float32
      field :axis_z, :float32
      field :sequence, :uint64, monotonic: true
    end

    clickhouse do
      engine("MergeTree")
      order_by([:tenant_id, :device_id, :ts])
      partition_by("toYYYYMM(ts)")
    end
  end
end

defmodule SootTelemetry.Test.Fixtures.AmbientA do
  @moduledoc """
  Same field set as `AmbientB`, different stream name. Used to assert
  that fingerprint collisions across streams resolve to distinct
  Schema rows.
  """
  use SootTelemetry.Stream.Definition

  telemetry_stream do
    name :ambient_a
    tenant_scope(:shared)

    fields do
      field :ts, :timestamp_us, required: true
      field :temperature, :float32
    end

    clickhouse do
      order_by([:ts])
    end
  end
end

defmodule SootTelemetry.Test.Fixtures.AmbientB do
  @moduledoc false
  use SootTelemetry.Stream.Definition

  telemetry_stream do
    name :ambient_b
    tenant_scope(:shared)

    fields do
      field :ts, :timestamp_us, required: true
      field :temperature, :float32
    end

    clickhouse do
      order_by([:ts])
    end
  end
end

defmodule SootTelemetry.Test.Fixtures.Power do
  @moduledoc false
  use SootTelemetry.Stream.Definition

  telemetry_stream do
    name :power
    tenant_scope(:per_tenant)

    fields do
      field :ts, :timestamp_us, required: true
      field :device_id, :string, dictionary: true, server_set: true, required: true
      field :tenant_id, :string, dictionary: true, server_set: true, required: true
      field :watts, :float32
      field :sequence, :uint64, monotonic: true
    end

    clickhouse do
      engine("MergeTree")
      order_by([:tenant_id, :device_id, :ts])
    end
  end
end

defmodule SootTelemetry.Test.Fixtures.AllTypes do
  @moduledoc """
  One column of every Arrow logical type the DSL accepts, in the
  optional and dictionary variants, plus a date-typed `ts` so the
  derived TTL takes the non-`DateTime64` branch.
  """
  use SootTelemetry.Stream.Definition

  telemetry_stream do
    name :all_types
    tenant_scope(:shared)
    retention(days: 30)
    paused(true)

    fields do
      field :ts, :date32, required: true
      field :ingest_ts, :timestamp_s, server_set: true
      field :tenant_id, :string, server_set: true
      field :device_id, :string, dictionary: true, server_set: true
      field :i8, :int8
      field :i16, :int16
      field :i32, :int32
      field :i64, :int64, required: true
      field :u8, :uint8
      field :u16, :uint16
      field :u32, :uint32
      field :u64, :uint64
      field :f32, :float32
      field :f64, :float64
      field :flag, :bool
      field :note, :string
      field :site, :string, dictionary: true
      field :kind, :string, dictionary: true, required: true
      field :blob, :binary
      field :blob_dict, :binary, dictionary: true
      field :at_us, :timestamp_us
      field :at_ms, :timestamp_ms
      field :at_s, :timestamp_s
    end

    clickhouse do
      order_by([:kind, :i64, :ts])
      settings(index_granularity: 4096)
    end
  end
end
