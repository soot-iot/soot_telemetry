defmodule Mix.Tasks.SootTelemetry.Install.Docs do
  @moduledoc false

  def short_doc do
    "Installs soot_telemetry: registers domain, plants default streams (cpu/memory/disk), registers them at boot, wires /ingest"
  end

  def example do
    "mix igniter.install soot_telemetry"
  end

  def long_doc do
    """
    #{short_doc()}

    `SootTelemetry.Domain` ships its `Schema`, `StreamRow`, and
    `IngestSession` resources as concrete library modules. The
    installer registers that domain in the operator's `:ash_domains`
    config rather than generating empty copies.

    Stream **DSL modules** (`use SootTelemetry.Stream.Definition`) are operator-
    owned because they encode each operator's specific schema choices.
    The installer plants three defaults that every IoT deployment
    cares about — `cpu`, `memory`, `disk` — under
    `lib/<app>/telemetry/`.

    With `--example` (the default at the umbrella level), the
    installer also plants `outdoor_temperature` as a worked example of
    a non-default sensor stream, the kind of thing a device-side
    integration target lights up.

    The generated modules are listed under
    `config :soot_telemetry, streams: [...]` and `SootTelemetry.Registry`
    is added to the application's supervision tree (after the Repo, if
    there is one), so the streams are registered every time the
    application starts. `mix soot_telemetry.migrate` creates their
    ClickHouse tables.

    The installer mounts `forward "/ingest", SootTelemetry.Plug.Ingest`
    inside the `:device_mtls` scope created by `soot_core.install`. The
    plug resolves the client certificate to its `soot_core` device.

    Composed by `mix soot.install`; can also be run standalone.

    See `GENERATOR-SPEC.md` in the `soot` package for the full design.

    ## Example

    ```bash
    #{example()}
    ```

    ## Options

      * `--example` / `--no-example` — when set, also generates the
        `outdoor_temperature` example stream module. Default off when
        the task is invoked directly; on when invoked via
        `mix soot.install` (which defaults `--example` to true).
      * `--yes` — answer yes to dependency-fetching prompts.
    """
  end
end

if Code.ensure_loaded?(Igniter) do
  defmodule Mix.Tasks.SootTelemetry.Install do
    @shortdoc "#{__MODULE__.Docs.short_doc()}"
    @moduledoc __MODULE__.Docs.long_doc()

    use Igniter.Mix.Task

    @impl Igniter.Mix.Task
    def info(_argv, _composing_task) do
      %Igniter.Mix.Task.Info{
        group: :soot,
        example: __MODULE__.Docs.example(),
        only: nil,
        composes: [],
        schema: [example: :boolean, yes: :boolean],
        defaults: [example: false, yes: false],
        aliases: [y: :yes, e: :example]
      }
    end

    @impl Igniter.Mix.Task
    def igniter(igniter) do
      options = igniter.args.options

      igniter
      |> Igniter.Project.Formatter.import_dep(:soot_telemetry)
      |> register_domain()
      |> generate_default_streams()
      |> maybe_generate_example_stream(options)
      |> configure_streams(options)
      |> register_streams_at_boot()
      |> mount_ingest_route()
      |> create_clickhouse_migrations_dir()
      |> configure_writer()
      |> configure_clickhouse_url()
      |> note_next_steps(options)
    end

    defp register_domain(igniter) do
      app = Igniter.Project.Application.app_name(igniter)

      Igniter.Project.Config.configure(
        igniter,
        "config.exs",
        app,
        [:ash_domains],
        [SootTelemetry.Domain],
        updater: fn list ->
          Igniter.Code.List.prepend_new_to_list(list, SootTelemetry.Domain)
        end
      )
    end

    defp generate_default_streams(igniter) do
      igniter
      |> generate_stream_module(:cpu, default_stream_body(:cpu))
      |> generate_stream_module(:memory, default_stream_body(:memory))
      |> generate_stream_module(:disk, default_stream_body(:disk))
    end

    defp maybe_generate_example_stream(igniter, options) do
      if options[:example] do
        generate_stream_module(
          igniter,
          :outdoor_temperature,
          default_stream_body(:outdoor_temperature)
        )
      else
        igniter
      end
    end

    # Lists the generated modules under `:soot_telemetry, :streams`,
    # keeping whatever the operator already has there.
    defp configure_streams(igniter, options) do
      names =
        [:cpu, :memory, :disk] ++ if(options[:example], do: [:outdoor_temperature], else: [])

      modules = Enum.map(names, &stream_module_name(igniter, &1))

      Igniter.Project.Config.configure(
        igniter,
        "config.exs",
        :soot_telemetry,
        [:streams],
        modules,
        updater: fn list ->
          Enum.reduce_while(modules, {:ok, list}, fn module, {:ok, list} ->
            case Igniter.Code.List.append_new_to_list(list, module) do
              {:ok, list} -> {:cont, {:ok, list}}
              other -> {:halt, other}
            end
          end)
        end
      )
    end

    # `SootTelemetry.Registry` writes through the stream and schema
    # resources, so it has to start after the Repo backing them.
    defp register_streams_at_boot(igniter) do
      Igniter.Project.Application.add_new_child(igniter, SootTelemetry.Registry,
        after: fn
          module when is_atom(module) -> module |> Module.split() |> List.last() == "Repo"
          _ -> false
        end
      )
    end

    defp generate_stream_module(igniter, name, body) do
      module = stream_module_name(igniter, name)

      {exists?, igniter} = Igniter.Project.Module.module_exists(igniter, module)

      if exists? do
        igniter
      else
        Igniter.Project.Module.create_module(igniter, module, body)
      end
    end

    defp stream_module_name(igniter, name) do
      camel = name |> Atom.to_string() |> Macro.camelize()
      Igniter.Project.Module.module_name(igniter, "Telemetry.#{camel}")
    end

    defp default_stream_body(:cpu) do
      ~s'''
      @moduledoc """
      Default CPU telemetry stream — every IoT deployment cares about
      load and per-mode CPU percentages. Generated by
      `mix soot_telemetry.install`. Operators own this file post-install.
      """

      use SootTelemetry.Stream.Definition

      telemetry_stream do
        name :cpu
        tenant_scope :per_tenant
        retention months: 6

        fields do
          field :ts, :timestamp_us, required: true
          field :ingest_ts, :timestamp_us, server_set: true
          field :device_id, :string, dictionary: true, server_set: true, required: true
          field :tenant_id, :string, dictionary: true, server_set: true, required: true
          field :sequence, :uint64, monotonic: true

          field :load_1m, :float32
          field :load_5m, :float32
          field :load_15m, :float32
          field :user_pct, :float32
          field :system_pct, :float32
          field :iowait_pct, :float32
        end

        clickhouse do
          engine "MergeTree"
          order_by [:tenant_id, :device_id, :ts]
          partition_by "toYYYYMM(ts)"
        end
      end
      '''
    end

    defp default_stream_body(:memory) do
      ~s'''
      @moduledoc """
      Default memory telemetry stream — used/total bytes, swap, cache.
      Generated by `mix soot_telemetry.install`. Operators own this file.
      """

      use SootTelemetry.Stream.Definition

      telemetry_stream do
        name :memory
        tenant_scope :per_tenant
        retention months: 6

        fields do
          field :ts, :timestamp_us, required: true
          field :ingest_ts, :timestamp_us, server_set: true
          field :device_id, :string, dictionary: true, server_set: true, required: true
          field :tenant_id, :string, dictionary: true, server_set: true, required: true
          field :sequence, :uint64, monotonic: true

          field :total_bytes, :uint64
          field :used_bytes, :uint64
          field :available_bytes, :uint64
          field :cached_bytes, :uint64
          field :swap_total_bytes, :uint64
          field :swap_used_bytes, :uint64
        end

        clickhouse do
          engine "MergeTree"
          order_by [:tenant_id, :device_id, :ts]
          partition_by "toYYYYMM(ts)"
        end
      end
      '''
    end

    defp default_stream_body(:disk) do
      ~s'''
      @moduledoc """
      Default disk telemetry stream — per mount point bytes + inodes.
      Generated by `mix soot_telemetry.install`. Operators own this file.
      """

      use SootTelemetry.Stream.Definition

      telemetry_stream do
        name :disk
        tenant_scope :per_tenant
        retention months: 6

        fields do
          field :ts, :timestamp_us, required: true
          field :ingest_ts, :timestamp_us, server_set: true
          field :device_id, :string, dictionary: true, server_set: true, required: true
          field :tenant_id, :string, dictionary: true, server_set: true, required: true
          field :sequence, :uint64, monotonic: true

          field :mount_point, :string, dictionary: true, required: true
          field :total_bytes, :uint64
          field :used_bytes, :uint64
          field :available_bytes, :uint64
          field :inode_total, :uint64
          field :inode_used, :uint64
        end

        clickhouse do
          engine "MergeTree"
          order_by [:tenant_id, :device_id, :mount_point, :ts]
          partition_by "toYYYYMM(ts)"
        end
      end
      '''
    end

    defp default_stream_body(:outdoor_temperature) do
      ~s'''
      @moduledoc """
      Example outdoor-temperature stream demonstrating a non-default
      sensor schema. Generated by `mix soot_telemetry.install --example`.
      Operators own this file post-install — edit fields to match the
      real sensor or delete entirely if not needed.

      The companion device-side example publishes
      `{celsius, humidity_pct, sensor_id}` here on a configurable
      interval (see the device-shadow `weather_*` keys).
      """

      use SootTelemetry.Stream.Definition

      telemetry_stream do
        name :outdoor_temperature
        tenant_scope :per_tenant
        retention months: 24

        fields do
          field :ts, :timestamp_us, required: true
          field :ingest_ts, :timestamp_us, server_set: true
          field :device_id, :string, dictionary: true, server_set: true, required: true
          field :tenant_id, :string, dictionary: true, server_set: true, required: true
          field :sequence, :uint64, monotonic: true

          field :celsius, :float32, required: true
          field :humidity_pct, :float32
          field :sensor_id, :string, dictionary: true
        end

        clickhouse do
          engine "MergeTree"
          order_by [:tenant_id, :device_id, :ts]
          partition_by "toYYYYMM(ts)"
        end
      end
      '''
    end

    # Adds `forward "/ingest", SootTelemetry.Plug.Ingest` inside the
    # `:device_mtls` scope. Idempotent: detects an existing forward to
    # SootTelemetry.Plug.Ingest and leaves the router alone if found.
    defp mount_ingest_route(igniter) do
      {igniter, router} =
        Igniter.Libs.Phoenix.select_router(
          igniter,
          "Which Phoenix router should the /ingest endpoint be mounted in?"
        )

      cond do
        router == nil ->
          Igniter.add_warning(igniter, """
          No Phoenix router found. The /ingest device-facing endpoint
          was not mounted. After your router is set up, re-run
          `mix igniter.install soot_telemetry`.
          """)

        ingest_route_present?(igniter, router) ->
          igniter

        true ->
          Igniter.Libs.Phoenix.append_to_scope(
            igniter,
            "/",
            ~s|forward "/ingest", SootTelemetry.Plug.Ingest|,
            router: router,
            with_pipelines: [:device_mtls]
          )
      end
    end

    defp ingest_route_present?(igniter, router) do
      {_, _source, zipper} = Igniter.Project.Module.find_module!(igniter, router)

      case Igniter.Code.Common.move_to(zipper, fn z ->
             Igniter.Code.Function.function_call?(z, :forward, 2) and
               Igniter.Code.Function.argument_equals?(z, 1, SootTelemetry.Plug.Ingest)
           end) do
        {:ok, _} -> true
        :error -> false
      end
    end

    defp create_clickhouse_migrations_dir(igniter) do
      Igniter.create_new_file(
        igniter,
        "priv/migrations/clickhouse/.gitkeep",
        "",
        on_exists: :skip
      )
    end

    # Wires the consumer's `:soot_telemetry, :writer` to the real
    # ClickHouse writer in `config.exs`. The library default stays
    # `Writer.Noop` so soot_telemetry's own test suite can run with
    # zero infra; consumer projects always boot against ClickHouse,
    # which is mandatory in the soot stack.
    defp configure_writer(igniter) do
      Igniter.Project.Config.configure(
        igniter,
        "config.exs",
        :soot_telemetry,
        [:writer],
        SootTelemetry.Writer.ClickHouse
      )
    end

    defp configure_clickhouse_url(igniter) do
      igniter
      |> Igniter.Project.Config.configure(
        "dev.exs",
        :soot_telemetry,
        [:clickhouse_url],
        "http://localhost:8123"
      )
      |> Igniter.Project.Config.configure(
        "test.exs",
        :soot_telemetry,
        [:clickhouse_url],
        "http://localhost:8123"
      )
    end

    defp note_next_steps(igniter, options) do
      example_lines =
        if options[:example] do
          "  lib/<app>/telemetry/outdoor_temperature.ex   example sensor stream\n"
        else
          ""
        end

      Igniter.add_notice(igniter, """
      soot_telemetry installed.

      Default streams (operator-owned, edit freely):

        lib/<app>/telemetry/cpu.ex                   load + per-mode pct
        lib/<app>/telemetry/memory.ex                used/total/swap bytes
        lib/<app>/telemetry/disk.ex                  per-mount bytes + inodes
      #{example_lines}
      `SootTelemetry.Domain` is registered in `:ash_domains`.
      `/ingest` is mounted under the `:device_mtls` pipeline.

      `:soot_telemetry, :writer` is set to
      `SootTelemetry.Writer.ClickHouse` in `config/config.exs` —
      ingested batches go straight to ClickHouse via the `:ch` pool
      that `SootTelemetry.Application` starts on boot.

      The stream modules are listed under
      `config :soot_telemetry, streams: [...]`, and
      `SootTelemetry.Registry` in your application's supervision tree
      registers them at every boot. Add new stream modules to that list.

      Next steps:

        mix soot_telemetry.migrate          # create / alter the ClickHouse tables
        mix soot_telemetry.gen_migrations --out priv/migrations/clickhouse/telemetry.sql
                                            # or render the DDL to apply yourself

      The `:soot_telemetry, :clickhouse_url` key has been seeded in
      `config/dev.exs` and `config/test.exs`. Override in
      `config/runtime.exs` for production. Tune the writer pool /
      credentials with
      `config :soot_telemetry, SootTelemetry.Writer.ClickHouse, …`.
      """)
    end
  end
else
  defmodule Mix.Tasks.SootTelemetry.Install do
    @shortdoc "#{__MODULE__.Docs.short_doc()} | Install `igniter` to use"
    @moduledoc __MODULE__.Docs.long_doc()

    use Mix.Task

    def run(_argv) do
      Mix.shell().error("""
      The task `soot_telemetry.install` requires igniter. Add
      `{:igniter, "~> 0.9"}` to your project deps and try again, or
      invoke via:

          mix igniter.install soot_telemetry

      For more information, see https://hexdocs.pm/igniter
      """)

      exit({:shutdown, 1})
    end
  end
end
