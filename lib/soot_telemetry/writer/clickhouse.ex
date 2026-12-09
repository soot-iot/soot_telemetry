defmodule SootTelemetry.Writer.ClickHouse do
  @moduledoc """
  ClickHouse writer for telemetry batches.

  The Arrow body the ingest plug validated is sent to ClickHouse as it
  is: one accepted batch is one `INSERT`. The statement in front of the
  body reads it through ClickHouse's `input()` table function,
  restricted to the columns a device may supply, and adds the
  `server_set` columns (`tenant_id`, `device_id`, `ingest_ts`) from the
  batch metadata. See `SootTelemetry.ClickHouse.Insert` for the
  statement.

  The tables are created and altered by
  `SootTelemetry.ClickHouse.Migrator` (`mix soot_telemetry.migrate`).

  The library's application-env default is `SootTelemetry.Writer.Noop`
  so the soot_telemetry test suite can run with zero infra, but every
  consumer project gets `config :soot_telemetry, :writer,
  SootTelemetry.Writer.ClickHouse` written into `config/config.exs` by
  `mix soot_telemetry.install`.

  ## Configuration

      config :soot_telemetry, SootTelemetry.Writer.ClickHouse,
        scheme: "http",
        hostname: "localhost",
        port: 8123,
        database: "default",
        username: nil,
        password: nil,
        pool_size: 4,
        format: "ArrowStream",
        timeout: 30_000

  All keys except `:format` are forwarded to `Ch.start_link/1`
  (`:name` doubles as the pool name the writer queries). `:format` is
  the ClickHouse input format named in the INSERT statement; it
  defaults to `"ArrowStream"` because devices upload Arrow IPC stream
  batches.

  As an alternative to setting `:scheme` / `:hostname` / `:port`
  individually, the top-level `:clickhouse_url` key is honoured:

      config :soot_telemetry, clickhouse_url: "http://ch.internal:9000"

  The URL is parsed via `URI.parse/1` and its scheme, host, and port
  are folded into the Ch opts only when not already set explicitly on
  this module's keyword config (per-module values win). This is the
  path `mix soot.install` writes to from `SOOT_CH_URL`, so an
  operator can point the backend at a remote ClickHouse without
  recompiling.

  ## Retried inserts

  Every `INSERT` carries an `insert_deduplication_token` derived from
  the device, the stream, the sequence range and a digest of the body
  (`deduplication_token/1`). When the same batch is inserted a second
  time, because a node died after the insert and before the ingest
  session recorded it, or because the insert outlived the session's
  claim, ClickHouse drops the second insert instead of storing the rows
  twice. This needs a table that keeps a deduplication log: a
  `Replicated*MergeTree`, or a plain `MergeTree` with
  `non_replicated_deduplication_window` set, which the generated DDL
  does (`SootTelemetry.ClickHouse.DDL`). ClickHouse remembers a limited
  number of recent inserts per table, so the protection covers retries
  that arrive within that window. A device that retries with different
  bytes for the same rows (re-encoded, or with rows appended) is not
  recognised.

  The insert also sets `deduplicate_blocks_in_dependent_materialized_views`.
  Without it a plain `MergeTree` table drops the repeated batch and
  still passes it to every materialized view that reads from the table,
  so a rollup (a `soot_segments` segment) would count the batch twice.
  With it the view's target table checks the token as well, provided it
  keeps a deduplication log of its own (`soot_segments` creates its
  tables with `non_replicated_deduplication_window`).

  ## Failure surface

  ClickHouse rejections (HTTP errors, schema mismatch, table missing,
  malformed body) are NOT silently swallowed. Every failed insert is
  logged at error level with stream / table / device / tenant /
  fingerprint / byte-size context, and the writer returns
  `{:error, {:clickhouse_insert_failed, reason}}` so the ingest plug
  surfaces a 500 to the device.
  """

  @behaviour SootTelemetry.Writer

  require Logger

  alias SootTelemetry.ClickHouse.Insert

  @default_format "ArrowStream"
  @default_pool_size 4

  @doc """
  Child spec for the underlying `Ch` connection pool.

  Add this to your supervision tree (or let `SootTelemetry.Application`
  start it for you when this module is the configured writer):

      children = [SootTelemetry.Writer.ClickHouse]
  """
  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) do
    ch_opts =
      opts
      |> connection_options()
      |> Keyword.put_new(:name, pool_name())
      |> Keyword.put_new(:pool_size, @default_pool_size)

    %{
      id: __MODULE__,
      start: {ch_module(), :start_link, [ch_opts]},
      type: :worker,
      restart: :permanent,
      shutdown: 5_000
    }
  end

  @doc """
  The `Ch.start_link/1` options for the configured ClickHouse: this
  module's config with `:clickhouse_url` folded in, without the pool
  name. `SootTelemetry.ClickHouse.Migrator` connects with them.
  """
  @spec connection_options(keyword()) :: keyword()
  def connection_options(overrides \\ []) do
    {ch_opts, _writer_opts} = split_opts(Keyword.merge(runtime_config(), overrides))

    ch_opts
    |> apply_clickhouse_url()
    |> then(&if(overrides[:name], do: &1, else: Keyword.delete(&1, :name)))
  end

  @impl true
  def write(%{body: body, stream: stream_name} = batch) do
    format = configured_format()

    with {:ok, table} <- resolve_table(stream_name),
         {:ok, statement} <- statement(table, batch, format) do
      case ch_module().query(pool_name(), statement, body,
             encode: false,
             command: :insert,
             settings: [
               insert_deduplicate: 1,
               insert_deduplication_token: deduplication_token(batch),
               deduplicate_blocks_in_dependent_materialized_views: 1
             ]
           ) do
        {:ok, _result} ->
          :ok

        {:error, reason} ->
          log_failure(stream_name, table, format, body, batch, reason)
          {:error, {:clickhouse_insert_failed, reason}}
      end
    else
      {:error, reason} ->
        log_failure(
          stream_name,
          default_table_or_unknown(stream_name),
          format,
          body,
          batch,
          reason
        )

        {:error, reason}
    end
  end

  @doc """
  The `insert_deduplication_token` of a batch: the same for every
  attempt to insert the same bytes as the same rows of the same device
  and stream, different for anything else.
  """
  @spec deduplication_token(SootTelemetry.Writer.batch()) :: String.t()
  def deduplication_token(%{body: body} = batch) do
    identity =
      Enum.map_join(
        [:tenant_id, :device_id, :stream, :fingerprint, :sequence_start, :sequence_end],
        "\n",
        &to_string(Map.get(batch, &1))
      )

    :crypto.hash(:sha256, [identity, "\n", :crypto.hash(:sha256, body)])
    |> Base.encode16(case: :lower)
  end

  defp statement(table, batch, format) do
    Insert.statement(
      quote_table(table),
      Map.get(batch, :descriptor),
      Map.take(batch, [:tenant_id, :device_id, :received_at]),
      format
    )
  end

  @doc "The registered name of the connection pool."
  @spec pool_name() :: atom()
  def pool_name do
    Keyword.get(runtime_config(), :name, __MODULE__.Pool)
  end

  @doc "The configured ClickHouse input format (e.g. `\"ArrowStream\"`)."
  @spec configured_format() :: String.t()
  def configured_format do
    Keyword.get(runtime_config(), :format, @default_format)
  end

  # ─── helpers ───────────────────────────────────────────────────────────

  defp runtime_config do
    Application.get_env(:soot_telemetry, __MODULE__, [])
  end

  defp ch_module do
    Application.get_env(:soot_telemetry, :ch_module, Ch)
  end

  defp split_opts(opts) do
    {writer, ch} = Keyword.split(opts, [:format])
    {ch, writer}
  end

  # Folds `:soot_telemetry, :clickhouse_url` into Ch opts. Per-module
  # `:scheme` / `:hostname` / `:port` win over the URL via `put_new`,
  # so an operator who wants finer control can still set them directly.
  defp apply_clickhouse_url(opts) do
    case Application.get_env(:soot_telemetry, :clickhouse_url) do
      url when is_binary(url) and url != "" ->
        uri = URI.parse(url)

        opts
        |> maybe_put_new(:scheme, uri.scheme)
        |> maybe_put_new(:hostname, uri.host)
        |> maybe_put_new(:port, uri.port)

      _ ->
        opts
    end
  end

  defp maybe_put_new(opts, _key, nil), do: opts
  defp maybe_put_new(opts, key, value), do: Keyword.put_new(opts, key, value)

  defp resolve_table(nil), do: {:error, :missing_stream}

  defp resolve_table(stream_name) when is_atom(stream_name) do
    case SootTelemetry.stream_row().get_by_name(stream_name,
           actor: SootTelemetry.Actors.system(:registry_sync)
         ) do
      {:ok, %{clickhouse_table: table}} when is_binary(table) and table != "" ->
        {:ok, table}

      {:ok, %_{}} ->
        {:ok, default_table(stream_name)}

      _ ->
        {:error, {:unknown_stream, stream_name}}
    end
  end

  defp default_table_or_unknown(nil), do: "<unknown>"
  defp default_table_or_unknown(stream_name), do: default_table(stream_name)

  defp default_table(stream_name), do: "telemetry_" <> Atom.to_string(stream_name)

  defp quote_table(table) do
    if String.contains?(table, ".") do
      table
      |> String.split(".", parts: 2)
      |> Enum.map_join(".", &("\"" <> escape_ident(&1) <> "\""))
    else
      "\"" <> escape_ident(table) <> "\""
    end
  end

  defp escape_ident(ident), do: String.replace(ident, "\"", "\"\"")

  defp log_failure(stream_name, table, format, body, batch, reason) do
    Logger.error(fn ->
      "soot_telemetry: ClickHouse insert failed " <>
        "stream=#{inspect(stream_name)} table=#{inspect(table)} format=#{format} " <>
        "device=#{inspect(Map.get(batch, :device_id))} " <>
        "tenant=#{inspect(Map.get(batch, :tenant_id))} " <>
        "fingerprint=#{inspect(Map.get(batch, :fingerprint))} " <>
        "sequence=#{inspect(Map.get(batch, :sequence_start))}.." <>
        "#{inspect(Map.get(batch, :sequence_end))} " <>
        "bytes=#{byte_size(body)} reason=" <> format_reason(reason)
    end)
  end

  defp format_reason(%{__exception__: true} = e), do: Exception.message(e)
  defp format_reason(other), do: inspect(other)
end
