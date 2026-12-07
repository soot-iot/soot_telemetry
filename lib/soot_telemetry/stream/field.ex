defmodule SootTelemetry.Stream.Field do
  @moduledoc """
  One column in a telemetry stream.

    * `type` — the Arrow logical type.
    * `required: true` — a non-nullable column in ClickHouse; otherwise
      the column is `Nullable`.
    * `dictionary: true` — a `LowCardinality` column in ClickHouse, and
      a hint to the device to dictionary-encode it. Strings and
      binaries only.
    * `required: true` also means the device must send the column and
      may not put a null in it; the ingest plug refuses a batch that
      does.
    * `server_set: true` — the device does not send the column; the
      ClickHouse writer fills it in the `INSERT` (see
      `SootTelemetry.ClickHouse.Insert`). A batch that carries such a
      column is refused with a 400. Supported on `:tenant_id` and
      `:device_id` (the authenticated device's tenant and id) and
      `:ingest_ts` (the time the batch was received). A field named
      `:tenant_id` or `:device_id` must be `server_set`.
    * `monotonic: true` — marks the column that carries the rows'
      per-(device, stream) sequence numbers; an integer column. The
      ingest plug requires it to be present, strictly increasing, and
      to start and end at the request's `x-sequence-start` /
      `x-sequence-end`. A stream without one numbers its rows
      implicitly from `x-sequence-start`.
  """

  defstruct [
    :name,
    :type,
    required: false,
    dictionary: false,
    server_set: false,
    monotonic: false,
    __spark_metadata__: nil
  ]

  @types [
    :int8,
    :int16,
    :int32,
    :int64,
    :uint8,
    :uint16,
    :uint32,
    :uint64,
    :float32,
    :float64,
    :bool,
    :string,
    :binary,
    :timestamp_us,
    :timestamp_ms,
    :timestamp_s,
    :date32
  ]

  @type type :: unquote(Enum.reduce(@types, &{:|, [], [&1, &2]}))

  @type t :: %__MODULE__{
          name: atom(),
          type: type(),
          required: boolean(),
          dictionary: boolean(),
          server_set: boolean(),
          monotonic: boolean()
        }

  @doc "All valid Arrow logical types accepted by the DSL."
  @spec types() :: [atom()]
  def types, do: @types
end
