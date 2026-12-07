defmodule SootTelemetry.Registry do
  @moduledoc """
  Walks `SootTelemetry.Stream`-using modules and upserts the matching
  `SootTelemetry.Schema` and `SootTelemetry.StreamRow` rows.

  Call `register/1` per module at boot, or `register_all/1` with a list.
  Idempotent: a module whose declaration matches an existing schema
  fingerprint reuses that schema row; a new fingerprint creates a new
  schema row, advances the version counter, and updates the stream's
  `current_schema_id`.

  A stream declared with `paused true` is paused on registration.
  Other stream-row columns (`clickhouse_table`, `retention`,
  `partitioning`) are written when the row is first created and are
  not refreshed by later registrations.

  Resource modules are resolved through `SootTelemetry.schema/0` and
  `SootTelemetry.stream_row/0` so consumer overrides registered via
  app config (`config :soot_telemetry, schema: MyApp.Schema`, etc.) are
  honoured at runtime.
  """

  alias SootTelemetry.Schema.Fingerprint
  alias SootTelemetry.Stream.Info

  @doc """
  Register or update a single stream module.

  Returns `{:ok, %{schema: schema, stream: stream}}`.
  """
  @spec register(module(), keyword()) ::
          {:ok, %{schema: struct(), stream: struct()}} | {:error, term()}
  def register(module, opts \\ []) when is_atom(module) do
    name = Info.name(module)
    fingerprint = Fingerprint.compute(module)
    descriptor = Fingerprint.descriptor(module)

    with {:ok, schema} <- ensure_schema(name, fingerprint, descriptor),
         {:ok, stream} <- upsert_stream(module, name, schema, opts),
         {:ok, stream} <- apply_paused(module, stream) do
      {:ok, %{schema: schema, stream: stream}}
    end
  end

  @doc "Register every module in `modules`. Returns `{:ok, [%{...}, ...]}` or the first error."
  @spec register_all([module()], keyword()) ::
          {:ok, [%{schema: struct(), stream: struct()}]} | {:error, term()}
  def register_all(modules, opts \\ []) do
    Enum.reduce_while(modules, {:ok, []}, fn module, {:ok, acc} ->
      case register(module, opts) do
        {:ok, result} -> {:cont, {:ok, [result | acc]}}
        {:error, _} = err -> {:halt, err}
      end
    end)
    |> case do
      {:ok, acc} -> {:ok, Enum.reverse(acc)}
      err -> err
    end
  end

  defp ensure_schema(name, fingerprint, descriptor) do
    schema_module = SootTelemetry.schema()
    actor = registry_sync()

    case schema_module.get_for_stream_fingerprint(name, fingerprint, actor: actor) do
      {:ok, %_{} = schema} ->
        {:ok, schema}

      {:error, _} ->
        version = next_version(name)
        schema_module.create(name, version, fingerprint, descriptor, actor: actor)
    end
  end

  defp next_version(name) do
    case SootTelemetry.schema().for_stream(name, actor: registry_sync()) do
      {:ok, []} -> 1
      {:ok, schemas} -> (Enum.map(schemas, & &1.version) |> Enum.max()) + 1
      _ -> 1
    end
  end

  defp upsert_stream(module, name, schema, opts) do
    stream_module = SootTelemetry.stream_row()
    actor = registry_sync()

    case stream_module.get_by_name(name, actor: actor) do
      {:ok, %_{} = stream} ->
        if stream.current_schema_id == schema.id do
          {:ok, stream}
        else
          Ash.update(stream, %{current_schema_id: schema.id},
            action: :update,
            actor: actor
          )
        end

      {:error, _} ->
        stream_module.create(
          name,
          module,
          tenant_scope_for(module),
          schema.id,
          %{
            clickhouse_table: Keyword.get(opts, :clickhouse_table, default_table_name(name)),
            retention: retention_map(module),
            partitioning: partition_for(module)
          },
          actor: actor
        )
    end
  end

  # `paused true` in the DSL pauses an active stream. The reverse is
  # deliberately not applied: a stream an operator paused at runtime
  # must not come back just because the node restarted.
  defp apply_paused(module, %{status: :active} = stream) do
    if Info.paused?(module) do
      SootTelemetry.stream_row().pause(stream, actor: registry_sync())
    else
      {:ok, stream}
    end
  end

  defp apply_paused(_module, stream), do: {:ok, stream}

  defp registry_sync, do: SootTelemetry.Actors.system(:registry_sync)

  defp tenant_scope_for(module) do
    if Info.per_tenant?(module), do: :per_tenant, else: :shared
  end

  defp default_table_name(name), do: "telemetry_" <> Atom.to_string(name)

  defp retention_map(module) do
    Info.retention(module) |> Map.new()
  end

  defp partition_for(module) do
    Info.clickhouse(module).partition_by
  end
end
