defmodule SootTelemetry.Stream.Field do
  @moduledoc """
  One column in a telemetry stream.

    * `type` — the Arrow logical type.
    * `required: true` — a non-nullable column in ClickHouse; otherwise
      the column is `Nullable`.
    * `dictionary: true` — a `LowCardinality` column in ClickHouse, and
      a hint to the device to dictionary-encode it. Strings and
      binaries only.
    * `server_set: true` — the device does not send the column; the
      ClickHouse writer fills it in the `INSERT` (see
      `SootTelemetry.ClickHouse.Insert`). A value a device sends for it
      anyway is ignored, not rejected. Supported on `:tenant_id` (from
      the client certificate) and `:ingest_ts` (the time the batch was
      received).
    * `monotonic: true` — marks the column that carries the
      per-(device, stream) sequence number. It is part of the
      descriptor so devices know which column to fill, but the server
      never reads it: replay protection works on the `x-sequence-start`
      / `x-sequence-end` request headers.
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
