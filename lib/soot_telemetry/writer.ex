defmodule SootTelemetry.Writer do
  @moduledoc """
  Behavior for handing a validated batch downstream.

  The library's application-env default is `SootTelemetry.Writer.Noop`,
  which records no rows. That default exists *only* so soot_telemetry's
  own test suite can run without ClickHouse — every consumer project
  has `mix soot_telemetry.install` write
  `config :soot_telemetry, :writer, SootTelemetry.Writer.ClickHouse`
  into `config/config.exs`, which forwards Arrow batches to ClickHouse
  over the `ch` driver.

  The writer is invoked *after* the ingest plug has validated headers,
  fingerprint, body, sequence, rate limits, and authorization. It is
  not responsible for any of those concerns.

  `:body` is an Arrow IPC stream that passed
  `SootTelemetry.Ingest.Batch.check/5` for `:descriptor`, the stored
  schema descriptor (`SootTelemetry.Schema.descriptor`) the fingerprint
  was matched against. It is the request body as the device sent it,
  except for a retry that repeats rows the server already has: then it
  is re-encoded without them, and `:sequence_start` is the first row
  that is left. `:device_id` and `:tenant_id` are the authenticated
  device's id and tenant id (`SootTelemetry.Ingest.Device`), never
  values from the body; `:tenant_id` is `nil` for a device without a
  tenant on a shared stream.

  A writer must either store the whole batch and return `:ok`, or
  return an error: on an error the plug answers 500 and the device
  sends the batch again.
  """

  @type batch :: %{
          required(:body) => binary(),
          required(:stream) => atom(),
          required(:fingerprint) => String.t(),
          required(:descriptor) => map(),
          required(:sequence_start) => non_neg_integer(),
          required(:sequence_end) => non_neg_integer(),
          required(:device_id) => String.t(),
          required(:tenant_id) => String.t() | nil,
          required(:received_at) => DateTime.t()
        }

  @callback write(batch()) :: :ok | {:error, term()}

  @doc "Configured writer module; defaults to `SootTelemetry.Writer.Noop`."
  @spec configured() :: module()
  def configured do
    Application.get_env(:soot_telemetry, :writer, SootTelemetry.Writer.Noop)
  end

  @doc "Write a batch through the configured writer."
  @spec write(batch()) :: :ok | {:error, term()}
  def write(batch), do: configured().write(batch)
end

defmodule SootTelemetry.Writer.Noop do
  @moduledoc "Default writer: validates the batch shape and discards."
  @behaviour SootTelemetry.Writer

  @impl true
  def write(%{body: _, stream: _, fingerprint: _} = _batch), do: :ok
end
