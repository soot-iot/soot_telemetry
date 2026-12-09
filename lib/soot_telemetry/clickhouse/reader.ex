defmodule SootTelemetry.ClickHouse.Reader do
  @moduledoc """
  Read the rows of a registered stream back from ClickHouse: the latest
  rows, how many there are, and when the newest one was written.

      actor = %{role: :admin, tenant_id: tenant_id}

      {:ok, %{columns: columns, rows: rows}} =
        SootTelemetry.ClickHouse.Reader.latest(:vibration, actor: actor, limit: 50)

      {:ok, %{count: count, newest: newest}} =
        SootTelemetry.ClickHouse.Reader.summary(:vibration, actor: actor, device_id: device_id)

  `snapshot/2` returns both in one call. This is a small operator-facing
  read (an admin page, a console check), not a query layer: there is no
  aggregation, no time window and no pagination.

  ## Who may read what

  Every function takes the stream **name** and an `:actor`, and all of
  them go through `authorize/2`, which is the only place the decision is
  made:

    * the stream row and its current schema are read through Ash as the
      actor, so the policies of `SootTelemetry.stream_row/0` and
      `SootTelemetry.schema/0` decide whether the actor may see the
      stream at all (by default: an actor with `role: :admin`).
      Otherwise `{:error, :forbidden}`.
    * when the stream has a `tenant_id` column (every `tenant_scope
      :per_tenant` stream does), the statement is restricted to
      `tenant_id = <the actor's tenant_id>`. An actor without a
      `tenant_id` gets `{:error, :forbidden}`: nobody reads across
      tenants through this module.
    * a `tenant_scope :shared` stream declared without a `tenant_id`
      column has nothing to scope by; whoever may read the stream row
      reads all of its rows.

  ## What goes into the statement

  The table name comes from the stream row and the column names from the
  stream's current schema descriptor, both quoted as identifiers. The
  tenant id, the device id and the limit are sent as ClickHouse query
  parameters (`{tenant_id:String}`), never spliced into the text.

  Rows are ordered by the stream's time column, newest first: the field
  named `ts` when there is one, else the first timestamp or date field,
  else `ingest_ts`. A stream with none of these is returned in table
  order and has no `newest`.

  ## Connection

  Queries run on the ClickHouse writer's pool
  (`SootTelemetry.Writer.ClickHouse`), so they use the database and
  credentials the application is configured with. When that pool is not
  running, or ClickHouse does not answer, the result is
  `{:error, {:clickhouse, message}}`; nothing raises or exits.
  """

  alias SootTelemetry.Schema.Descriptor
  alias SootTelemetry.Writer

  @default_limit 50
  @max_limit 1_000
  @default_timeout 5_000

  @time_types [:timestamp_us, :timestamp_ms, :timestamp_s, :date32]

  @typedoc "A column of the result: the descriptor field's name and Arrow logical type."
  @type column :: %{name: String.t(), type: SootTelemetry.Stream.Field.type()}

  @typedoc "A row: column name to decoded value."
  @type row :: %{optional(String.t()) => term()}

  @typedoc """
  What `authorize/2` resolved for an actor: the stream row, its table
  and columns, the time column, and the tenant the statement is
  restricted to (`nil` only for a stream without a `tenant_id` column).
  """
  @type scope :: %{
          stream: struct(),
          table: String.t(),
          columns: [column()],
          time_column: String.t() | nil,
          tenant_id: String.t() | nil,
          device_column?: boolean()
        }

  @type error ::
          :actor_required
          | :forbidden
          | :unknown_stream
          | :invalid_descriptor
          | :no_device_column
          | {:clickhouse, String.t()}

  @type option ::
          {:actor, term()}
          | {:device_id, String.t() | nil}
          | {:limit, pos_integer()}
          | {:timeout, timeout()}

  @doc """
  The latest rows of `stream_name`, newest first.

  Options: `:actor` (required), `:device_id` (only that device's rows),
  `:limit` (default #{@default_limit}, at most #{@max_limit}), `:timeout`
  in milliseconds (default #{@default_timeout}).
  """
  @spec latest(atom() | String.t(), [option()]) ::
          {:ok, %{columns: [column()], rows: [row()]}} | {:error, error()}
  def latest(stream_name, opts) do
    with {:ok, scope} <- authorize(stream_name, Keyword.get(opts, :actor)),
         {:ok, rows} <- latest_rows(scope, opts) do
      {:ok, %{columns: scope.columns, rows: rows}}
    end
  end

  @doc """
  How many rows `stream_name` has for the actor, and the time of the
  newest one (`nil` when there are none or the stream has no time
  column).

  Options: `:actor` (required), `:device_id`, `:timeout`.
  """
  @spec summary(atom() | String.t(), [option()]) ::
          {:ok, %{count: non_neg_integer(), newest: term()}} | {:error, error()}
  def summary(stream_name, opts) do
    with {:ok, scope} <- authorize(stream_name, Keyword.get(opts, :actor)) do
      summarize(scope, opts)
    end
  end

  @doc """
  `summary/2` and `latest/2` together:
  `%{columns: ..., rows: ..., count: ..., newest: ...}`.
  """
  @spec snapshot(atom() | String.t(), [option()]) ::
          {:ok, %{columns: [column()], rows: [row()], count: non_neg_integer(), newest: term()}}
          | {:error, error()}
  def snapshot(stream_name, opts) do
    with {:ok, scope} <- authorize(stream_name, Keyword.get(opts, :actor)),
         {:ok, summary} <- summarize(scope, opts),
         {:ok, rows} <- latest_rows(scope, opts) do
      {:ok, Map.merge(summary, %{columns: scope.columns, rows: rows})}
    end
  end

  @doc """
  Decide what `actor` may read of `stream_name`. Every read in this
  module starts here; see "Who may read what" in the module
  documentation.
  """
  @spec authorize(atom() | String.t(), term()) :: {:ok, scope()} | {:error, error()}
  def authorize(_stream_name, nil), do: {:error, :actor_required}

  def authorize(stream_name, actor) do
    with {:ok, stream} <- read_stream(stream_name, actor),
         {:ok, fields} <- read_fields(stream, actor),
         {:ok, tenant_id} <- tenant_restriction(fields, actor) do
      {:ok,
       %{
         stream: stream,
         table: table_of(stream),
         columns: Enum.map(fields, &Map.take(&1, [:name, :type])),
         time_column: time_column(fields),
         tenant_id: tenant_id,
         device_column?: Enum.any?(fields, &(&1.name == "device_id"))
       }}
    end
  end

  # ─── authorization ─────────────────────────────────────────────────────

  defp read_stream(stream_name, actor) do
    case SootTelemetry.stream_row().get_by_name(stream_name,
           actor: actor,
           not_found_error?: false
         ) do
      {:ok, %_{} = stream} -> {:ok, stream}
      {:ok, nil} -> {:error, :unknown_stream}
      {:error, error} -> {:error, classify(error, :unknown_stream)}
    end
  end

  defp read_fields(stream, actor) do
    case Ash.get(SootTelemetry.schema(), stream.current_schema_id,
           actor: actor,
           not_found_error?: false
         ) do
      {:ok, %_{descriptor: descriptor}} ->
        with {:error, _} <- Descriptor.fields(descriptor), do: {:error, :invalid_descriptor}

      {:ok, nil} ->
        {:error, :invalid_descriptor}

      {:error, error} ->
        {:error, classify(error, :invalid_descriptor)}
    end
  end

  defp classify(%Ash.Error.Forbidden{}, _otherwise), do: :forbidden
  defp classify(_error, otherwise), do: otherwise

  # The tenant the statement is restricted to. A table with a
  # `tenant_id` column is only ever read for one tenant, the actor's.
  defp tenant_restriction(fields, actor) do
    if Enum.any?(fields, &(&1.name == "tenant_id")) do
      case actor_tenant(actor) do
        nil -> {:error, :forbidden}
        tenant_id -> {:ok, tenant_id}
      end
    else
      {:ok, nil}
    end
  end

  defp actor_tenant(%{tenant_id: tenant_id}) when is_binary(tenant_id) and tenant_id != "",
    do: tenant_id

  defp actor_tenant(_actor), do: nil

  defp table_of(%{clickhouse_table: table}) when is_binary(table) and table != "", do: table
  defp table_of(%{name: name}), do: "telemetry_" <> to_string(name)

  defp time_column(fields) do
    by_name = fn name -> Enum.find(fields, &(&1.name == name)) end

    case by_name.("ts") || Enum.find(fields, &(&1.type in @time_types)) || by_name.("ingest_ts") do
      nil -> nil
      field -> field.name
    end
  end

  # ─── statements ────────────────────────────────────────────────────────

  defp latest_rows(scope, opts) do
    with {:ok, {where, params}} <- where(scope, opts) do
      columns = Enum.map_join(scope.columns, ", ", &quote_ident(&1.name))

      order =
        if scope.time_column, do: " ORDER BY #{quote_ident(scope.time_column)} DESC", else: ""

      statement =
        "SELECT #{columns} FROM #{quote_table(scope.table)}#{where}#{order} LIMIT {limit:UInt32}"

      with {:ok, result} <- query(statement, Map.put(params, "limit", limit(opts)), opts) do
        names = Enum.map(scope.columns, & &1.name)
        {:ok, Enum.map(result.rows, &Map.new(Enum.zip(names, &1)))}
      end
    end
  end

  defp summarize(scope, opts) do
    with {:ok, {where, params}} <- where(scope, opts) do
      newest = if scope.time_column, do: ", max(#{quote_ident(scope.time_column)})", else: ""
      statement = "SELECT count()#{newest} FROM #{quote_table(scope.table)}#{where}"

      with {:ok, result} <- query(statement, params, opts), do: summary_of(result.rows)
    end
  end

  defp summary_of([[0 | _]]), do: {:ok, %{count: 0, newest: nil}}
  defp summary_of([[count, newest]]), do: {:ok, %{count: count, newest: newest}}
  defp summary_of([[count]]), do: {:ok, %{count: count, newest: nil}}

  defp summary_of(other),
    do: {:error, {:clickhouse, "unexpected result: " <> inspect(other)}}

  defp where(scope, opts) do
    tenant =
      if scope.tenant_id,
        do: [{"`tenant_id` = {tenant_id:String}", "tenant_id", scope.tenant_id}],
        else: []

    case {Keyword.get(opts, :device_id), scope.device_column?} do
      {nil, _} ->
        {:ok, render_where(tenant)}

      {device_id, true} when is_binary(device_id) ->
        {:ok,
         render_where(tenant ++ [{"`device_id` = {device_id:String}", "device_id", device_id}])}

      {_device_id, _} ->
        {:error, :no_device_column}
    end
  end

  defp render_where([]), do: {"", %{}}

  defp render_where(conditions) do
    {" WHERE " <> Enum.map_join(conditions, " AND ", &elem(&1, 0)),
     Map.new(conditions, fn {_sql, name, value} -> {name, value} end)}
  end

  defp limit(opts) do
    case Keyword.get(opts, :limit, @default_limit) do
      n when is_integer(n) and n >= 1 -> min(n, @max_limit)
      _ -> @default_limit
    end
  end

  defp quote_table(table) do
    table |> String.split(".", parts: 2) |> Enum.map_join(".", &quote_ident/1)
  end

  defp quote_ident(name) do
    "`" <> (name |> String.replace("\\", "\\\\") |> String.replace("`", "\\`")) <> "`"
  end

  # ─── ClickHouse ────────────────────────────────────────────────────────

  defp query(statement, params, opts) do
    timeout = Keyword.get(opts, :timeout, @default_timeout)

    case ch_module().query(Writer.ClickHouse.pool_name(), statement, params, timeout: timeout) do
      {:ok, %{rows: rows} = result} when is_list(rows) -> {:ok, result}
      {:ok, other} -> {:error, {:clickhouse, "unexpected result: " <> inspect(other)}}
      {:error, reason} -> {:error, {:clickhouse, message(reason)}}
    end
  rescue
    error -> {:error, {:clickhouse, message(error)}}
  catch
    :exit, {:noproc, _} ->
      {:error,
       {:clickhouse,
        "the ClickHouse connection pool is not running " <>
          "(is `config :soot_telemetry, writer: SootTelemetry.Writer.ClickHouse` set?)"}}

    :exit, reason ->
      {:error, {:clickhouse, "query exited: " <> inspect(reason)}}
  end

  # DBConnection appends a paragraph of pool-tuning advice; the first
  # sentence says what happened.
  defp message(%DBConnection.ConnectionError{message: message}) do
    "no connection to ClickHouse: " <> (message |> String.split(~r/\.\s/, parts: 2) |> hd())
  end

  defp message(%{__exception__: true} = error), do: Exception.message(error)
  defp message(other), do: inspect(other)

  defp ch_module, do: Application.get_env(:soot_telemetry, :ch_module, Ch)
end
