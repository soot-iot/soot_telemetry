defmodule SootTelemetry.MixProject do
  use Mix.Project

  @version "0.1.0"
  @source_url "https://github.com/soot-iot/soot_telemetry"

  def project do
    [
      app: :soot_telemetry,
      version: @version,
      elixir: "~> 1.18",
      elixirc_paths: elixirc_paths(Mix.env()),
      # Scripts run by test/integration/generated_app.sh, not by `mix test`.
      test_ignore_filters: [&String.starts_with?(&1, "test/integration/")],
      start_permanent: Mix.env() == :prod,
      consolidate_protocols: Mix.env() == :prod,
      deps: deps(),
      description: description(),
      package: package(),
      source_url: @source_url,
      docs: docs(),
      aliases: aliases(),
      dialyzer: [
        plt_add_apps: [:mix, :ex_unit, :plug, :public_key, :crypto, :ssl],
        plt_core_path: "priv/plts",
        plt_local_path: "priv/plts",
        ignore_warnings: ".dialyzer_ignore.exs",
        list_unused_filters?: true
      ],
      usage_rules: [
        file: "AGENTS.md",
        usage_rules: [:ash, :spark, :igniter, :usage_rules]
      ]
    ]
  end

  def application do
    [
      extra_applications: [:logger, :crypto],
      mod: {SootTelemetry.Application, []}
    ]
  end

  defp elixirc_paths(:test), do: ["lib", "test/support"]
  defp elixirc_paths(_), do: ["lib"]

  defp description do
    "Telemetry stream resources, Arrow-schema DSL, /ingest endpoint, ClickHouse DDL generator."
  end

  defp package do
    [
      licenses: ["MIT"],
      files: ~w(lib .formatter.exs mix.exs README* LICENSE* CHANGELOG*),
      links: %{
        "GitHub" => @source_url,
        "Changelog" => "#{@source_url}/blob/main/CHANGELOG.md"
      }
    ]
  end

  defp docs do
    [
      main: "readme",
      source_ref: "v#{@version}",
      extras: ["README.md", "CHANGELOG.md"]
    ]
  end

  defp aliases do
    [
      format: "format --migrate",
      credo: "credo --strict",
      # Without --config sobelow ignores .sobelow-conf and always exits 0.
      sobelow: "sobelow --config"
    ]
  end

  defp deps do
    [
      {:ash, "~> 3.40"},
      {:spark, "~> 2.7"},
      {:ash_pki, github: "soot-iot/ash_pki", branch: "main"},
      {:soot_core, github: "soot-iot/soot_core", branch: "main"},
      {:plug, "~> 1.20"},
      {:jason, "~> 1.4"},
      {:ch, "~> 0.9"},
      # Pure-Elixir Arrow IPC, used to check request bodies before they
      # are written. 0.2.0 is not on Hex yet.
      {:arrow, github: "lawik/arrow", branch: "main"},
      {:igniter, "~> 0.9", optional: true},

      # Dev / test
      {:credo, "~> 1.7", only: [:dev, :test], runtime: false},
      {:dialyxir, "~> 1.4", only: [:dev, :test], runtime: false},
      {:ex_doc, "~> 0.40", only: [:dev], runtime: false},
      {:mix_audit, "~> 2.1", only: [:dev, :test], runtime: false},
      {:simple_sat, "~> 0.1"},
      {:sobelow, "~> 0.19", only: [:dev, :test], runtime: false},
      {:usage_rules, "~> 1.3", only: [:dev], runtime: false}
    ]
  end
end
