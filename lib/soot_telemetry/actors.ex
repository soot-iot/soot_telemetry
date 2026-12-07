defmodule SootTelemetry.Actors do
  @moduledoc """
  Actor factory for `soot_telemetry`.

  Two System parts originate here:

    * `:registry_sync` — internal stream / schema metadata writes
      and reads (the `Registry`, the ClickHouse writer's stream
      lookup, the ingest plug's stream/schema metadata loads).

    * `:ingest_session_writer` — the ingest plug's bookkeeping on
      `IngestSession` (`SootTelemetry.Ingest.Sequence`): the sequence
      high-water mark, upload claims and counters. These are the
      server's records about a device, so they are written by this
      part and not with the device as actor.

  See [POLICY-SPEC](https://github.com/soot-iot/soot/blob/main/docs/POLICY-SPEC.md)
  in the `soot` repository for the cross-library actor
  contract.
  """

  alias SootTelemetry.Actors.System

  @type system_part :: System.part()

  @doc "Build a `System` actor for an internal subsystem."
  @spec system(system_part()) :: System.t()
  def system(part) when is_atom(part), do: %System{part: part}

  @spec system(system_part(), keyword() | binary() | nil) :: System.t()
  def system(part, tenant_id) when is_atom(part) and is_binary(tenant_id),
    do: %System{part: part, tenant_id: tenant_id}

  def system(part, nil) when is_atom(part), do: %System{part: part}

  def system(part, opts) when is_atom(part) and is_list(opts),
    do: %System{part: part, tenant_id: Keyword.get(opts, :tenant_id)}

  @doc """
  Build a stand-in admin actor for tests.

  StreamRow and Schema are global, so `tenant_id` is informational.
  IngestSession is tenant-scoped — pass the matching `tenant_id` so
  the admin bypass filter accepts it.
  """
  @spec admin() :: %{role: :admin}
  def admin, do: %{role: :admin}

  @spec admin(binary()) :: %{role: :admin, tenant_id: binary()}
  def admin(tenant_id) when is_binary(tenant_id),
    do: %{role: :admin, tenant_id: tenant_id}
end
