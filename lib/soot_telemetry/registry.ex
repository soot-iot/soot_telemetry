defmodule SootTelemetry.Registry do
  @moduledoc """
  Turns `SootTelemetry.Stream` declarations into the rows the ingest
  plug works from: a `SootTelemetry.Schema` row per schema version and a
  `SootTelemetry.StreamRow` per stream.

  ## At boot

  List the stream modules in config and start the registry in the host
  application's supervision tree, after whatever the resources need (the
  Repo, for AshPostgres-backed ones):

      # config/config.exs
      config :soot_telemetry,
        streams: [MyApp.Telemetry.Vibration, MyApp.Telemetry.Power]

      # lib/my_app/application.ex
      children = [
        MyApp.Repo,
        SootTelemetry.Registry,
        MyAppWeb.Endpoint
      ]

  `SootTelemetry.Registry` (or `{SootTelemetry.Registry, streams:
  [...]}` to name the modules there) registers every stream and then
  gets out of the way; it is not a running process. If a stream cannot
  be registered the application does not start. `mix
  soot_telemetry.install` sets both up.

  `register/2` and `register_all/2` do the same from code.

  ## What registering does

  For a module whose stream has never been seen: a schema row with
  version 1 and status `:active`, and a stream row pointing at it.

  For a module that is already registered, registering again is how a
  changed declaration takes effect:

    * **Schema.** The declaration's fingerprint is looked up among the
      stream's schema rows. A new fingerprint becomes a new row with the
      next version number. Either way that row is made the stream's
      `current_schema_id` and is `:active`, and the schema that was
      current until then becomes `:deprecated`. The ingest plug accepts
      the current schema's fingerprint only, so from this moment devices
      on the old schema get `409 fingerprint_mismatch` and fetch the new
      contract. Going back to an earlier declaration reactivates its
      row; no version is created twice. A schema an operator set to
      `:retired` is never made current again: registering a module with
      that fingerprint is an error.
    * **Stream row.** `module`, `tenant_scope`, `retention` and
      `partitioning` are rewritten from the declaration every time.
      `clickhouse_table` is set when the row is created (to the
      `:clickhouse_table` option, or `telemetry_<name>`) and afterwards
      only changes when the option is given.
    * **Status.** A stream declared `paused true` is paused. Nothing is
      ever resumed or un-retired by registering: a stream an operator
      paused at runtime stays paused across restarts.

  Registering an unchanged module changes nothing.

  The ClickHouse table is not touched here. Run
  `SootTelemetry.ClickHouse.Migrator` (`mix soot_telemetry.migrate`)
  before the new declaration is registered, so the columns exist when
  the first batch with the new schema arrives.

  Resource modules are resolved through `SootTelemetry.schema/0` and
  `SootTelemetry.stream_row/0`, so overrides registered in app config
  are honoured.
  """

  require Logger

  alias SootTelemetry.Schema.Fingerprint
  alias SootTelemetry.Stream.Info

  @doc """
  Child spec that registers streams during the host's start-up.

  Options: `:streams` — the modules to register (default
  `SootTelemetry.streams/0`).
  """
  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) do
    %{
      id: __MODULE__,
      start: {__MODULE__, :start_link, [opts]},
      type: :worker,
      restart: :temporary
    }
  end

  @doc false
  @spec start_link(keyword()) :: :ignore | {:error, term()}
  def start_link(opts \\ []) do
    modules = Keyword.get(opts, :streams) || SootTelemetry.streams()

    case register_all(modules) do
      {:ok, results} ->
        Logger.info(fn ->
          "soot_telemetry: registered streams " <>
            Enum.map_join(results, ", ", &"#{&1.stream.name} (schema v#{&1.schema.version})")
        end)

        :ignore

      {:error, reason} ->
        {:error, {:stream_registration_failed, reason}}
    end
  end

  @doc """
  Register or update a single stream module.

  Returns `{:ok, %{schema: schema, stream: stream}}`.

  Options: `:clickhouse_table` — the table the stream's rows go to.
  """
  @spec register(module(), keyword()) ::
          {:ok, %{schema: struct(), stream: struct()}} | {:error, term()}
  def register(module, opts \\ []) when is_atom(module) do
    name = Info.name(module)
    fingerprint = Fingerprint.compute(module)
    descriptor = Fingerprint.descriptor(module)

    with {:ok, schema} <- ensure_schema(name, fingerprint, descriptor),
         {:ok, stream, previous_schema_id} <- upsert_stream(module, name, schema, opts),
         :ok <- deprecate_previous(previous_schema_id, schema),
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

  # ─── schema ────────────────────────────────────────────────────────────

  defp ensure_schema(name, fingerprint, descriptor) do
    schema_module = SootTelemetry.schema()
    actor = registry_sync()

    case schema_module.get_for_stream_fingerprint(name, fingerprint, actor: actor) do
      {:ok, %{status: :active} = schema} ->
        {:ok, schema}

      {:ok, %{status: :deprecated} = schema} ->
        schema_module.activate(schema, actor: actor)

      {:ok, %{status: :retired} = schema} ->
        {:error, {:schema_retired, %{stream: name, version: schema.version}}}

      _ ->
        schema_module.create(name, next_version(name), fingerprint, descriptor, actor: actor)
    end
  end

  defp next_version(name) do
    case SootTelemetry.schema().for_stream(name, actor: registry_sync()) do
      {:ok, [_ | _] = schemas} -> (Enum.map(schemas, & &1.version) |> Enum.max()) + 1
      _ -> 1
    end
  end

  # The schema a stream pointed at before this registration stops being
  # active once the stream points elsewhere.
  defp deprecate_previous(nil, _schema), do: :ok
  defp deprecate_previous(id, %{id: id}), do: :ok

  defp deprecate_previous(id, _schema) do
    schema_module = SootTelemetry.schema()
    actor = registry_sync()

    case Ash.get(schema_module, id, actor: actor) do
      {:ok, %{status: :active} = previous} ->
        with {:ok, _} <- schema_module.deprecate(previous, actor: actor), do: :ok

      _ ->
        :ok
    end
  end

  # ─── stream row ────────────────────────────────────────────────────────

  defp upsert_stream(module, name, schema, opts) do
    stream_module = SootTelemetry.stream_row()
    actor = registry_sync()

    case stream_module.get_by_name(name, actor: actor) do
      {:ok, %_{} = stream} ->
        with {:ok, updated} <- refresh(stream, module, schema, opts) do
          {:ok, updated, stream.current_schema_id}
        end

      _ ->
        with {:ok, stream} <-
               stream_module.create(
                 name,
                 module,
                 tenant_scope_for(module),
                 schema.id,
                 %{
                   clickhouse_table:
                     Keyword.get(opts, :clickhouse_table, default_table_name(name)),
                   retention: retention_map(module),
                   partitioning: partition_for(module)
                 },
                 actor: actor
               ) do
          {:ok, stream, nil}
        end
    end
  end

  defp refresh(stream, module, schema, opts) do
    wanted = %{
      module: module,
      tenant_scope: tenant_scope_for(module),
      current_schema_id: schema.id,
      clickhouse_table: Keyword.get(opts, :clickhouse_table, stream.clickhouse_table),
      retention: retention_map(module),
      partitioning: partition_for(module)
    }

    changes = Map.reject(wanted, fn {key, value} -> same?(Map.get(stream, key), value) end)

    if changes == %{} do
      {:ok, stream}
    else
      Ash.update(stream, changes, action: :update, actor: registry_sync())
    end
  end

  # A map column read back from a JSON store has string keys.
  defp same?(stored, wanted) when is_map(stored) and is_map(wanted),
    do: stringify(stored) == stringify(wanted)

  defp same?(stored, wanted), do: stored == wanted

  defp stringify(map), do: Map.new(map, fn {key, value} -> {to_string(key), value} end)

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
