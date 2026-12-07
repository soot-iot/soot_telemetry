defmodule SootTelemetry.IngestSession do
  @moduledoc """
  Default `IngestSession` resource shipped with `soot_telemetry`.

  One row per (device, stream): the start and end of the last batch
  accepted from the device (`last_sequence_start`,
  `sequence_high_water`), the claim an upload in flight holds on the
  pair, and byte/batch counters. `SootTelemetry.Ingest.Sequence` reads
  and writes it. `device_id` and `tenant_id` are the ids of the
  authenticated device and its tenant, as `soot_core` knows them.

  Exists in the OLTP store alongside the rest of `soot_core` so operators
  can correlate it with device state without crossing into the OLAP
  system.

  The schema is provided by the `SootTelemetry.Resource.IngestSession`
  extension. This default uses `Ash.DataLayer.Ets`; production
  deployments override with their own resource module backed by
  `AshPostgres.DataLayer` and register it via
  `config :soot_telemetry, ingest_session: MyApp.IngestSession`.
  """

  use Ash.Resource,
    otp_app: :soot_telemetry,
    domain: SootTelemetry.Domain,
    data_layer: Ash.DataLayer.Ets,
    authorizers: [Ash.Policy.Authorizer],
    extensions: [SootTelemetry.Resource.IngestSession]

  ets do
    private? false
  end

  policies do
    bypass actor_attribute_equals(:role, :admin) do
      authorize_if expr(tenant_id == ^actor(:tenant_id))
    end

    policy always() do
      access_type :strict
      authorize_if actor_attribute_equals(:part, :ingest_session_writer)
    end
  end
end
