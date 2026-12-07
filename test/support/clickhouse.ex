defmodule SootTelemetry.Test.ClickHouse do
  @moduledoc """
  Where the tests tagged `:clickhouse` find their server.

  They create and drop tables and databases, so the server has to be
  named explicitly in `SOOT_TELEMETRY_TEST_CLICKHOUSE_URL`; without it
  `test/test_helper.exs` excludes the tag. Start a throwaway one with:

      docker run -d --rm --name soot-telemetry-ch -p 127.0.0.1:18123:8123 \\
        -e CLICKHOUSE_DB=default_test -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 \\
        clickhouse/clickhouse-server:25.4-alpine

      SOOT_TELEMETRY_TEST_CLICKHOUSE_URL=http://127.0.0.1:18123 mix test

  The user needs to be allowed to create databases, and a `default_test`
  database has to exist.
  """

  @env "SOOT_TELEMETRY_TEST_CLICKHOUSE_URL"

  @doc "The configured server's URL. Raises when the variable is not set."
  @spec url!() :: String.t()
  def url! do
    case System.get_env(@env) do
      url when url in [nil, ""] ->
        raise "#{@env} is not set. The :clickhouse tests write to the server they are " <>
                "given and have no default; point the variable at a throwaway ClickHouse."

      url ->
        url
    end
  end

  @doc "Connection options (`:scheme`, `:hostname`, `:port`) for the configured server."
  @spec conn_opts!() :: keyword()
  def conn_opts! do
    uri = URI.parse(url!())
    [scheme: uri.scheme, hostname: uri.host, port: uri.port]
  end
end
