defmodule Mix.Tasks.SootTelemetry.Install.Docs do
  @moduledoc false

  def short_doc do
    "Installs soot_telemetry: generates Postgres resources and their domain, plants default streams (cpu/memory/disk), registers them at boot, wires /ingest"
  end

  def example do
    "mix igniter.install soot_telemetry"
  end

  def long_doc do
    """
    #{short_doc()}

    The library's own `SootTelemetry.Schema`, `SootTelemetry.StreamRow` and
    `SootTelemetry.IngestSession` run on `Ash.DataLayer.Ets`, which loses
    everything on restart. An application owns them on Postgres instead:

      * composes `soot_core.install` (which composes `ash_pki.install`
        and `ash_postgres.install`): the Repo, the device and PKI
        resources the ingest endpoint authenticates against, and the
        `:device_mtls` router pipeline. Run directly in a project
        without `:ash_postgres`, the dependency is added and fetched
        on the way;
      * generates three AshPostgres-backed resources under `lib/<app>/`:

          * `<App>.TelemetrySchema` — table `telemetry_schemas`
          * `<App>.TelemetryStream` — table `telemetry_streams`
          * `<App>.IngestSession`   — table `telemetry_ingest_sessions`

        and registers them under `config :soot_telemetry, schema:,
        stream_row:, ingest_session:`;
      * generates the domain `<App>.Telemetry` listing those three and
        registers it in `:ash_domains`, so that `mix ash.codegen` finds
        them. The migration it queues is named `install_soot_telemetry`;
      * sets `config :ash, default_string_length_count: :codepoints` if
        unset. A policy SAT solver (`:simple_sat`) comes with
        `:soot_telemetry` itself.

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

    See [GENERATOR-SPEC](https://github.com/soot-iot/soot/blob/main/docs/GENERATOR-SPEC.md)
    in the `soot` repository for the full design.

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
        # Honoured by `mix igniter.install soot_telemetry` only; see
        # `compose_soot_core/1` for a direct `mix soot_telemetry.install`.
        installs: [{:ash_postgres, "~> 2.16"}],
        composes: ["soot_core.install"],
        schema: [example: :boolean, yes: :boolean],
        defaults: [example: false, yes: false],
        aliases: [y: :yes, e: :example]
      }
    end

    @resource_keys [:schema, :stream_row, :ingest_session]
    @codegen_name "install_soot_telemetry"

    @impl Igniter.Mix.Task
    def igniter(igniter) do
      options = igniter.args.options
      {igniter, missing} = missing_resources(igniter)

      igniter
      |> Igniter.Project.Formatter.import_dep(:soot_telemetry)
      |> configure_string_length_count()
      |> compose_soot_core()
      |> name_codegen(missing != [])
      |> generate_consumer_resources()
      |> generate_domain()
      |> register_domain()
      |> register_consumer_resources()
      |> generate_default_streams()
      |> maybe_generate_example_stream(options)
      |> configure_streams(options)
      |> register_streams_at_boot()
      |> mount_ingest_route()
      |> configure_writer()
      |> configure_clickhouse_url()
      |> note_next_steps(options)
    end

    # Ash >= 3.39 refuses to compile a resource until the application
    # has chosen how string lengths are counted, and a dependency's
    # config is not inherited. A value the host already set is kept.
    defp configure_string_length_count(igniter) do
      Igniter.Project.Config.configure_new(
        igniter,
        "config.exs",
        :ash,
        [:default_string_length_count],
        :codepoints
      )
    end

    # The ingest endpoint authenticates soot_core devices by their
    # ash_pki certificates and is mounted in the `:device_mtls` pipeline,
    # and the generated resources need a Repo. `soot_core.install` sets
    # up all of that (composing `ash_pki.install`, which adds and fetches
    # `:ash_postgres` when the project does not have it, and
    # `ash_postgres.install`). All three are idempotent, so it does not
    # matter whether `mix soot.install` already ran them.
    defp compose_soot_core(igniter) do
      argv = if igniter.args.options[:yes], do: ["--yes"], else: []
      Igniter.compose_task(igniter, "soot_core.install", argv)
    end

    defp missing_resources(igniter) do
      Enum.reduce(@resource_keys, {igniter, []}, fn key, {igniter, missing} ->
        {exists?, igniter} =
          Igniter.Project.Module.module_exists(igniter, consumer_module_name(igniter, key))

        {igniter, if(exists?, do: missing, else: [key | missing])}
      end)
    end

    # `ash_postgres.install` queues `mix ash.codegen initialize` every
    # time it is composed. Two installers doing that yield two migrations
    # called `initialize`, and Ecto refuses to run two migrations with
    # one name. So `initialize` is taken out of the queued codegen.
    #
    # `Ash.Igniter.codegen/2` chains the names it is given with `_and_`,
    # which is undone here. One `ash.codegen` run writes one migration
    # holding every pending table, so one name is queued: this
    # installer's when it generated resources (it then stands in for
    # `install_soot_core` and `install_ash_pki`), otherwise the names
    # that were queued are left as they are. ash_pki and soot_core
    # follow the same rule.
    #
    # Nothing is queued unless this run generated resources, so a plain
    # re-run writes no migration. A re-run after some of the generated
    # resources were deleted does generate them again, and a second
    # migration with the name of the first does not run either: see
    # `unique_codegen_name/2`.
    defp name_codegen(igniter, generated?) do
      {codegen, others} = Enum.split_with(igniter.tasks, &match?({"ash.codegen", [_ | _]}, &1))

      queued =
        codegen
        |> Enum.flat_map(fn {_task, [name | _]} -> String.split(name, "_and_") end)
        |> Enum.reject(&(&1 == "initialize"))
        |> Enum.uniq()

      names = if generated?, do: [unique_codegen_name(igniter, @codegen_name)], else: queued

      case names do
        [] ->
          %{igniter | tasks: others}

        names ->
          Igniter.add_task(%{igniter | tasks: others}, "ash.codegen", [Enum.join(names, "_and_")])
      end
    end

    # Ecto refuses to run two migrations with one name. `base` when no
    # migration of the project carries it yet, otherwise the first of
    # `base_2`, `base_3`, ... that is free.
    defp unique_codegen_name(igniter, base) do
      taken = migration_names(igniter)

      1
      |> Stream.iterate(&(&1 + 1))
      |> Stream.map(fn
        1 -> base
        n -> "#{base}_#{n}"
      end)
      |> Enum.find(&(&1 not in taken))
    end

    # The names (file name without timestamp and extension) of the
    # migrations in `priv/<repo>/migrations`. Migrations are written by
    # `mix ash.codegen`, not through Igniter, so outside of Igniter's
    # test mode (where the project is a map of files) they are read
    # from disk.
    defp migration_names(igniter) do
      paths =
        if igniter.assigns[:test_mode?] do
          Map.keys(igniter.assigns[:test_files] || %{})
        else
          Path.wildcard("priv/*/migrations/*.exs")
        end

      for path <- paths,
          [_, name] <- [Regex.run(~r{(?:^|/)priv/[^/]+/migrations/\d+_(.+)\.exs$}, path)],
          do: name
    end

    defp generate_consumer_resources(igniter) do
      Enum.reduce(@resource_keys, igniter, fn key, igniter ->
        module = consumer_module_name(igniter, key)
        {exists?, igniter} = Igniter.Project.Module.module_exists(igniter, module)

        if exists? do
          igniter
        else
          Igniter.Project.Module.create_module(
            igniter,
            module,
            consumer_module_body(igniter, key)
          )
        end
      end)
    end

    defp register_consumer_resources(igniter) do
      Enum.reduce(@resource_keys, igniter, fn key, igniter ->
        Igniter.Project.Config.configure(
          igniter,
          "config.exs",
          :soot_telemetry,
          [key],
          consumer_module_name(igniter, key)
        )
      end)
    end

    # The application's own domain. Resources that name a library domain
    # without being listed in one are invisible to everything that walks
    # `:ash_domains`, `mix ash.codegen` first of all, so they would
    # never get tables.
    defp generate_domain(igniter) do
      domain = domain_module_name(igniter)
      {exists?, igniter} = Igniter.Project.Module.module_exists(igniter, domain)

      if exists? do
        igniter
      else
        resources =
          Enum.map_join(@resource_keys, "\n", fn key ->
            "  resource #{inspect(consumer_module_name(igniter, key))}"
          end)

        Igniter.Project.Module.create_module(igniter, domain, """
        @moduledoc \"\"\"
        Telemetry bookkeeping: the registered streams, their schema
        versions, and one ingest session per device and stream.
        Generated by `mix soot_telemetry.install`. The stream
        declarations themselves live under `#{inspect(domain)}.*`.
        \"\"\"

        use Ash.Domain, otp_app: :#{otp_app(igniter)}

        resources do
        #{resources}
        end
        """)
      end
    end

    defp register_domain(igniter) do
      domain = domain_module_name(igniter)

      Igniter.Project.Config.configure(
        igniter,
        "config.exs",
        otp_app(igniter),
        [:ash_domains],
        [domain],
        updater: fn list ->
          Igniter.Code.List.prepend_new_to_list(list, domain)
        end
      )
    end

    defp otp_app(igniter), do: Igniter.Project.Application.app_name(igniter)

    defp domain_module_name(igniter), do: Igniter.Project.Module.module_name(igniter, "Telemetry")

    defp consumer_module_name(igniter, :schema),
      do: Igniter.Project.Module.module_name(igniter, "TelemetrySchema")

    defp consumer_module_name(igniter, :stream_row),
      do: Igniter.Project.Module.module_name(igniter, "TelemetryStream")

    defp consumer_module_name(igniter, :ingest_session),
      do: Igniter.Project.Module.module_name(igniter, "IngestSession")

    @consumer %{
      schema: %{
        extension: SootTelemetry.Resource.Schema,
        table: "telemetry_schemas",
        about: "One immutable row per version of a stream's schema.",
        policies: """
        bypass actor_attribute_equals(:role, :admin) do
          authorize_if always()
        end

        policy always() do
          access_type :strict
          authorize_if actor_attribute_equals(:part, :registry_sync)
        end
        """
      },
      stream_row: %{
        extension: SootTelemetry.Resource.StreamRow,
        table: "telemetry_streams",
        about: "One row per registered telemetry stream.",
        policies: """
        bypass actor_attribute_equals(:role, :admin) do
          authorize_if always()
        end

        policy always() do
          access_type :strict
          authorize_if actor_attribute_equals(:part, :registry_sync)
        end
        """
      },
      ingest_session: %{
        extension: SootTelemetry.Resource.IngestSession,
        table: "telemetry_ingest_sessions",
        about:
          "One row per device and stream: the last accepted batch and the claim of an upload in flight.",
        policies: """
        bypass actor_attribute_equals(:role, :admin) do
          authorize_if expr(tenant_id == ^actor(:tenant_id))
        end

        policy always() do
          access_type :strict
          authorize_if actor_attribute_equals(:part, :ingest_session_writer)
        end
        """
      }
    }

    defp consumer_module_body(igniter, key) do
      %{extension: extension, table: table, about: about, policies: policies} =
        Map.fetch!(@consumer, key)

      """
      @moduledoc \"\"\"
      #{about}

      AshPostgres-backed resource generated by `mix soot_telemetry.install`;
      this file is yours to edit. Attributes, identities and actions come
      from the `#{inspect(extension)}` extension. Registered via
      `config :soot_telemetry, #{key}: #{inspect(consumer_module_name(igniter, key))}`.
      \"\"\"

      use Ash.Resource,
        otp_app: :#{otp_app(igniter)},
        domain: #{inspect(domain_module_name(igniter))},
        data_layer: AshPostgres.DataLayer,
        authorizers: [Ash.Policy.Authorizer],
        extensions: [#{inspect(extension)}]

      postgres do
        table "#{table}"
        repo #{inspect(Igniter.Project.Module.module_name(igniter, "Repo"))}
      end

      # The same policies as the library's default resource.
      policies do
      #{policies}
      end
      """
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
      Postgres resources (yours to edit), listed in the `<App>.Telemetry`
      domain and registered under `config :soot_telemetry`:

        lib/<app>/telemetry_schema.ex                table telemetry_schemas
        lib/<app>/telemetry_stream.ex                table telemetry_streams
        lib/<app>/ingest_session.ex                  table telemetry_ingest_sessions

      `/ingest` is mounted under the `:device_mtls` pipeline when the
      project has a Phoenix router.

      `:soot_telemetry, :writer` is set to
      `SootTelemetry.Writer.ClickHouse` in `config/config.exs` —
      ingested batches go straight to ClickHouse via the `:ch` pool
      that `SootTelemetry.Application` starts on boot.

      The stream modules are listed under
      `config :soot_telemetry, streams: [...]`, and
      `SootTelemetry.Registry` in your application's supervision tree
      registers them at every boot. Add new stream modules to that list.

      Next steps:

        mix ash.setup                       # create the database, run the generated migration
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
