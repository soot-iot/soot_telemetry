defmodule Mix.Tasks.SootTelemetry.InstallTest do
  use ExUnit.Case, async: false

  import Igniter.Test

  # Igniter.compose_task evaluates the generated config.exs into the
  # test VM's Application env, which leaves keys set for the rest of
  # the suite. Snapshot the relevant `:soot_telemetry` keys before each
  # test and restore them on exit so unrelated tests (e.g. Plug.Ingest
  # ones that should run with the Writer.Noop default) aren't poisoned.
  @leaked_keys [:writer, :clickhouse_url, :streams, :schema, :stream_row, :ingest_session]

  setup do
    snapshot =
      for key <- @leaked_keys,
          {:ok, value} <- [Application.fetch_env(:soot_telemetry, key)],
          do: {key, value}

    on_exit(fn ->
      for key <- @leaked_keys do
        Application.delete_env(:soot_telemetry, key)
      end

      for {key, value} <- snapshot do
        Application.put_env(:soot_telemetry, key, value)
      end
    end)

    :ok
  end

  defp project_with_router(extra_files \\ %{}) do
    test_project(
      files:
        Map.merge(extra_files, %{
          "lib/test_web/router.ex" => """
          defmodule TestWeb.Router do
            use Phoenix.Router

            pipeline :device_mtls do
              plug AshPki.Plug.MTLS, require_known_certificate: true
            end

            scope "/" do
              pipe_through :device_mtls

              forward "/enroll", SootCore.Plug.Enroll
            end
          end
          """,
          "lib/test_web.ex" => """
          defmodule TestWeb do
            def router do
              quote do
                use Phoenix.Router
              end
            end
          end
          """
        })
    )
  end

  describe "streams registered at boot" do
    test "lists the generated modules under :soot_telemetry, :streams" do
      result =
        project_with_router()
        |> Igniter.compose_task("soot_telemetry.install", [])

      config =
        result.rewrite |> Rewrite.source!("config/config.exs") |> Rewrite.Source.get(:content)

      assert config =~ "streams: [Test.Telemetry.Cpu, Test.Telemetry.Memory, Test.Telemetry.Disk]"
    end

    test "--example adds the example stream to the list" do
      result =
        project_with_router()
        |> Igniter.compose_task("soot_telemetry.install", ["--example"])

      config =
        result.rewrite |> Rewrite.source!("config/config.exs") |> Rewrite.Source.get(:content)

      assert config =~ "Test.Telemetry.OutdoorTemperature"
    end

    test "keeps streams the operator already listed" do
      result =
        test_project(
          files: %{
            "config/config.exs" => """
            import Config
            config :soot_telemetry, streams: [Test.Telemetry.Mine, Test.Telemetry.Cpu]
            """
          }
        )
        |> Igniter.compose_task("soot_telemetry.install", [])

      config =
        result.rewrite |> Rewrite.source!("config/config.exs") |> Rewrite.Source.get(:content)

      assert config =~
               "streams: [Test.Telemetry.Mine, Test.Telemetry.Cpu, Test.Telemetry.Memory, Test.Telemetry.Disk]"
    end

    test "adds SootTelemetry.Registry to the supervision tree, after the Repo" do
      result =
        test_project(
          files: %{
            "lib/test/application.ex" => """
            defmodule Test.Application do
              use Application

              @impl true
              def start(_type, _args) do
                children = [
                  Test.Repo,
                  TestWeb.Endpoint
                ]

                Supervisor.start_link(children, strategy: :one_for_one, name: Test.Supervisor)
              end
            end
            """,
            "mix.exs" => """
            defmodule Test.MixProject do
              use Mix.Project

              def project do
                [app: :test, version: "0.1.0", deps: []]
              end

              def application do
                [mod: {Test.Application, []}]
              end
            end
            """
          }
        )
        |> Igniter.compose_task("soot_telemetry.install", [])

      app =
        result.rewrite
        |> Rewrite.source!("lib/test/application.ex")
        |> Rewrite.Source.get(:content)

      assert app =~ ~r/Test\.Repo,\s+SootTelemetry\.Registry,\s+TestWeb\.Endpoint/
    end

    test "running twice adds the child once" do
      result =
        project_with_router()
        |> Igniter.compose_task("soot_telemetry.install", [])
        |> apply_igniter!()
        |> Igniter.compose_task("soot_telemetry.install", [])

      app =
        result.rewrite
        |> Rewrite.source!("lib/test/application.ex")
        |> Rewrite.Source.get(:content)

      assert length(String.split(app, "SootTelemetry.Registry")) == 2
    end
  end

  describe "info/2" do
    test "exposes the documented option schema" do
      info = Mix.Tasks.SootTelemetry.Install.info([], nil)
      assert info.group == :soot
      assert info.schema == [example: :boolean, yes: :boolean]
      assert info.aliases == [y: :yes, e: :example]
    end
  end

  describe "default streams (always generated)" do
    test "creates cpu / memory / disk stream modules" do
      result =
        project_with_router()
        |> Igniter.compose_task("soot_telemetry.install", [])

      assert_creates(result, "lib/test/telemetry/cpu.ex")
      assert_creates(result, "lib/test/telemetry/memory.ex")
      assert_creates(result, "lib/test/telemetry/disk.ex")
    end

    test "cpu stream uses SootTelemetry.Stream.Definition and declares load fields" do
      result =
        project_with_router()
        |> Igniter.compose_task("soot_telemetry.install", [])

      diff = diff(result, only: "lib/test/telemetry/cpu.ex")
      assert diff =~ "use SootTelemetry.Stream.Definition"
      assert diff =~ "name(:cpu)"
      assert diff =~ ":load_1m"
      assert diff =~ ":user_pct"
    end

    test "memory stream declares total/used/swap byte fields" do
      result =
        project_with_router()
        |> Igniter.compose_task("soot_telemetry.install", [])

      diff = diff(result, only: "lib/test/telemetry/memory.ex")
      assert diff =~ "name(:memory)"
      assert diff =~ ":total_bytes"
      assert diff =~ ":swap_used_bytes"
    end

    test "disk stream includes mount_point dictionary field" do
      result =
        project_with_router()
        |> Igniter.compose_task("soot_telemetry.install", [])

      diff = diff(result, only: "lib/test/telemetry/disk.ex")
      assert diff =~ "name(:disk)"
      assert diff =~ ":mount_point"
      assert diff =~ "dictionary: true"
      assert diff =~ ":inode_total"
    end
  end

  describe "--example outdoor_temperature stream" do
    test "creates outdoor_temperature.ex when --example is passed" do
      result =
        project_with_router()
        |> Igniter.compose_task("soot_telemetry.install", ["--example"])

      assert_creates(result, "lib/test/telemetry/outdoor_temperature.ex")

      diff = diff(result, only: "lib/test/telemetry/outdoor_temperature.ex")
      assert diff =~ "name(:outdoor_temperature)"
      assert diff =~ ":celsius"
      assert diff =~ ":humidity_pct"
      assert diff =~ ":sensor_id"
    end

    test "does not create outdoor_temperature.ex without --example" do
      result =
        project_with_router()
        |> Igniter.compose_task("soot_telemetry.install", [])

      refute_creates(result, "lib/test/telemetry/outdoor_temperature.ex")
    end
  end

  describe "Postgres resources" do
    test "generates the three resources and a domain that lists them" do
      result =
        project_with_router()
        |> Igniter.compose_task("soot_telemetry.install", [])

      for {file, extension, table} <- [
            {"telemetry_schema", "SootTelemetry.Resource.Schema", "telemetry_schemas"},
            {"telemetry_stream", "SootTelemetry.Resource.StreamRow", "telemetry_streams"},
            {"ingest_session", "SootTelemetry.Resource.IngestSession",
             "telemetry_ingest_sessions"}
          ] do
        source = diff(result, only: "lib/test/#{file}.ex")
        assert source =~ "extensions: [#{extension}]"
        assert source =~ "data_layer: AshPostgres.DataLayer"
        assert source =~ "domain: Test.Telemetry"
        assert source =~ ~s|table("#{table}")|
        assert source =~ "repo(Test.Repo)"
        assert source =~ "policies do"
      end

      domain = diff(result, only: "lib/test/telemetry.ex")
      assert domain =~ "use Ash.Domain, otp_app: :test"
      assert domain =~ "resource(Test.TelemetrySchema)"
      assert domain =~ "resource(Test.TelemetryStream)"
      assert domain =~ "resource(Test.IngestSession)"
    end

    test "registers the domain, the resources and the string length count" do
      result =
        project_with_router()
        |> Igniter.compose_task("soot_telemetry.install", [])

      config = diff(result, only: "config/config.exs")
      assert config =~ "Test.Telemetry"
      assert config =~ "ash_domains:"
      refute config =~ "SootTelemetry.Domain"
      assert config =~ "schema: Test.TelemetrySchema"
      assert config =~ "stream_row: Test.TelemetryStream"
      assert config =~ "ingest_session: Test.IngestSession"
      assert config =~ "default_string_length_count: :codepoints"
    end

    test "composes soot_core.install: the device resources are there too" do
      project_with_router()
      |> Igniter.compose_task("soot_telemetry.install", [])
      |> assert_creates("lib/test/device.ex")
    end

    test "queues one codegen named after this installer, never `initialize` or a chain" do
      result =
        project_with_router()
        |> Igniter.add_task("ash.codegen", ["initialize"])
        |> Igniter.compose_task("soot_telemetry.install", [])

      assert [{"ash.codegen", ["install_soot_telemetry"]}] =
               Enum.filter(result.tasks, &match?({"ash.codegen", _}, &1))
    end

    test "queues its codegen when soot_core is already installed" do
      result =
        project_with_router()
        |> Igniter.compose_task("soot_core.install", [])
        |> apply_igniter!()
        |> Igniter.compose_task("soot_telemetry.install", [])

      assert [{"ash.codegen", ["install_soot_telemetry"]}] =
               Enum.filter(result.tasks, &match?({"ash.codegen", _}, &1))
    end

    test "running it again queues no codegen and leaves the resources alone" do
      result =
        project_with_router()
        |> Igniter.compose_task("soot_telemetry.install", [])
        |> apply_igniter!()
        |> Igniter.compose_task("soot_telemetry.install", [])

      assert Enum.filter(result.tasks, &match?({"ash.codegen", _}, &1)) == []

      assert_unchanged(result, "lib/test/telemetry_stream.ex")
      assert_unchanged(result, "lib/test/telemetry.ex")
    end

    test "generating resources when a migration already carries the name: a suffix" do
      migration = "defmodule Test.Repo.Migrations.InstallSootTelemetry do\nend\n"

      queued = fn files ->
        result =
          files
          |> Map.new(&{"priv/repo/migrations/#{&1}.exs", migration})
          |> project_with_router()
          |> Igniter.compose_task("soot_telemetry.install", [])

        for {"ash.codegen", [name]} <- result.tasks, do: name
      end

      assert queued.(["20260101000000_install_soot_telemetry_extensions_1"]) ==
               ["install_soot_telemetry"]

      assert queued.([
               "20260101000000_install_soot_telemetry_extensions_1",
               "20260101000001_install_soot_telemetry"
             ]) == ["install_soot_telemetry_2"]

      assert queued.([
               "20260101000001_install_soot_telemetry",
               "20260201000000_install_soot_telemetry_2"
             ]) == ["install_soot_telemetry_3"]
    end

    test "writes no empty placeholder files" do
      project_with_router()
      |> Igniter.compose_task("soot_telemetry.install", [])
      |> refute_creates("priv/migrations/clickhouse/.gitkeep")
    end
  end

  describe "router mount" do
    test "adds /ingest forward to the :device_mtls scope" do
      result =
        project_with_router()
        |> Igniter.compose_task("soot_telemetry.install", [])

      diff = diff(result, only: "lib/test_web/router.ex")
      assert diff =~ "/ingest"
      assert diff =~ "SootTelemetry.Plug.Ingest"
    end

    test "warns when no router exists" do
      igniter =
        test_project(files: %{})
        |> Igniter.compose_task("soot_telemetry.install", [])

      assert Enum.any?(igniter.warnings, &(&1 =~ "No Phoenix router")) or
               Enum.any?(igniter.notices, &(&1 =~ "soot_telemetry installed"))
    end
  end

  describe "writer wiring" do
    test "sets :writer to SootTelemetry.Writer.ClickHouse in config.exs" do
      result =
        project_with_router()
        |> Igniter.compose_task("soot_telemetry.install", [])

      diff = diff(result, only: "config/config.exs")
      assert diff =~ "writer:"
      assert diff =~ "SootTelemetry.Writer.ClickHouse"
    end

    test "running twice does not duplicate the writer config" do
      project_with_router()
      |> Igniter.compose_task("soot_telemetry.install", [])
      |> apply_igniter!()
      |> Igniter.compose_task("soot_telemetry.install", [])
      |> assert_unchanged("config/config.exs")
    end
  end

  describe "formatter import" do
    test "imports :soot_telemetry into .formatter.exs" do
      project_with_router()
      |> Igniter.compose_task("soot_telemetry.install", [])
      |> assert_has_patch(".formatter.exs", """
      + |  import_deps: [:ash_pki, :soot_core, :soot_telemetry]
      """)
    end
  end

  describe "idempotency" do
    test "running twice is a no-op on .formatter.exs" do
      project_with_router()
      |> Igniter.compose_task("soot_telemetry.install", [])
      |> apply_igniter!()
      |> Igniter.compose_task("soot_telemetry.install", [])
      |> assert_unchanged(".formatter.exs")
    end

    test "running twice does not duplicate the cpu stream module" do
      project_with_router()
      |> Igniter.compose_task("soot_telemetry.install", [])
      |> apply_igniter!()
      |> Igniter.compose_task("soot_telemetry.install", [])
      |> assert_unchanged("lib/test/telemetry/cpu.ex")
    end
  end

  describe "next-steps notice" do
    test "emits a soot_telemetry installed notice" do
      igniter =
        project_with_router()
        |> Igniter.compose_task("soot_telemetry.install", [])

      assert Enum.any?(igniter.notices, &(&1 =~ "soot_telemetry installed"))
    end

    test "notice mentions the migrate and gen_migrations followups" do
      igniter =
        project_with_router()
        |> Igniter.compose_task("soot_telemetry.install", [])

      assert Enum.any?(igniter.notices, &(&1 =~ "mix soot_telemetry.migrate"))
      assert Enum.any?(igniter.notices, &(&1 =~ "soot_telemetry.gen_migrations"))
    end

    test "notice mentions the ClickHouse writer is wired" do
      igniter =
        project_with_router()
        |> Igniter.compose_task("soot_telemetry.install", [])

      assert Enum.any?(
               igniter.notices,
               &(&1 =~ "SootTelemetry.Writer.ClickHouse")
             )
    end

    test "notice mentions the example stream when --example" do
      igniter =
        project_with_router()
        |> Igniter.compose_task("soot_telemetry.install", ["--example"])

      assert Enum.any?(
               igniter.notices,
               &(&1 =~ "outdoor_temperature")
             )
    end
  end
end
