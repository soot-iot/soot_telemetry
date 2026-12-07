defmodule SootTelemetry.Resource.IngestSession do
  @moduledoc """
  `Ash.Resource` extension that injects the `SootTelemetry` ingest-session
  schema into a consumer-owned resource module.

  Tracks, per (device, stream), the last accepted batch for replay
  protection, the claim of an upload in flight, and byte/batch counters.
  The `claim`, `commit` and `release` actions are conditional updates
  (see `SootTelemetry.IngestSession.Changes`); a data layer backing
  this resource must apply an update's filter and its write as one
  statement, as AshPostgres does.

  Usage and override semantics mirror `SootCore.Resource.Tenant`. Register
  via `config :soot_telemetry, ingest_session: MyApp.IngestSession`.
  """

  use Spark.Dsl.Extension,
    transformers: [SootTelemetry.Resource.IngestSession.Transformers.Inject]
end
