defmodule SootTelemetry.ClickHouse.Reader do
  @moduledoc """
  Read the rows of a registered stream back from ClickHouse: the latest
  rows, how many there are, and when the newest one was written.

      actor = %{role: :admin, tenant_id: tenant_id}

      {:ok, %{columns: columns, rows: rows}} =
        SootTelemetry.ClickHouse.Reader.latest(:vibration, actor: actor, limit: 50)

      {:ok, %{count: count, newest: newest}} =
        SootTelemetry.ClickHouse.Reader.summary(:vibration, actor: actor, device_id: device_id)

  `snapshot/2` returns both in one call. `series/2` reads numeric columns
  over a time range as one value per time bucket, for a chart:

      {:ok, %{bucket: 300, series: [%{device_id: id, points: points} | _]}} =
        SootTelemetry.ClickHouse.Reader.series(:vibration,
          actor: actor,
          columns: ["axis_x"],
          from: ~U[2026-04-27 00:00:00Z],
          until: ~U[2026-04-28 00:00:00Z]
        )

  This is a small operator-facing read (an admin page, a console check),
  not a query layer: there is no pagination and no free-form filter, and
  the only aggregation is the fixed one of `series/2`.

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
  tenant id, the device id, the limit and, for `series/2`, the time range
  and the bucket width are sent as ClickHouse query parameters
  (`{tenant_id:String}`), never spliced into the text.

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

  @numeric_types [
    :int8,
    :int16,
    :int32,
    :int64,
    :uint8,
    :uint16,
    :uint32,
    :uint64,
    :float32,
    :float64
  ]

  # series/2
  @default_range 3_600
  @max_buckets 500
  @target_buckets 300
  @max_columns 8
  @default_series 8
  @max_series 20
  @ranked_devices 1_000
  @bucket_steps [
    1,
    2,
    5,
    10,
    15,
    30,
    60,
    120,
    300,
    600,
    900,
    1_800,
    3_600,
    7_200,
    10_800,
    21_600,
    43_200,
    86_400
  ]

  @typedoc "A column of the result: the descriptor field's name and Arrow logical type."
  @type column :: %{name: String.t(), type: SootTelemetry.Stream.Field.type()}

  @typedoc "A row: column name to decoded value."
  @type row :: %{optional(String.t()) => term()}

  @typedoc """
  What `authorize/2` resolved for an actor: the stream row, its table
  and columns, the time column, the tenant the statement is restricted
  to (`nil` only for a stream without a `tenant_id` column), and the
  names of the columns declared `monotonic`.
  """
  @type scope :: %{
          stream: struct(),
          table: String.t(),
          columns: [column()],
          time_column: String.t() | nil,
          tenant_id: String.t() | nil,
          device_column?: boolean(),
          monotonic_columns: [String.t()]
        }

  @type error ::
          :actor_required
          | :forbidden
          | :unknown_stream
          | :invalid_descriptor
          | :no_device_column
          | :no_time_column
          | :no_columns
          | :too_many_columns
          | :invalid_range
          | :too_many_buckets
          | {:unknown_column, String.t()}
          | {:not_numeric, String.t()}
          | {:clickhouse, String.t()}

  @typedoc """
  One time bucket of one series. `at` is the start of the bucket (UTC);
  `values` has, per requested column, the average, minimum and maximum
  of the non-`NULL` values in the bucket and how many there were. A
  column with no value in the bucket is left out.
  """
  @type point :: %{
          at: DateTime.t(),
          values: %{
            optional(String.t()) => %{
              avg: number(),
              min: number(),
              max: number(),
              count: pos_integer()
            }
          }
        }

  @type series :: %{
          device_id: String.t() | nil,
          rows: non_neg_integer(),
          points: [point()]
        }

  @type series_result :: %{
          from: DateTime.t(),
          until: DateTime.t(),
          bucket: pos_integer(),
          time_column: String.t(),
          columns: [column()],
          series: [series()],
          other_devices: non_neg_integer()
        }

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
  The numeric columns of `stream_name` over a time range, aggregated in
  ClickHouse into time buckets: per bucket and column the average,
  minimum and maximum of the values and their number. Nothing is
  interpolated; a bucket without rows is absent from `points`.

  Options:

    * `:actor` (required).
    * `:columns` (required) — names of numeric columns of the stream's
      schema (see `numeric_columns/1`), at most #{@max_columns}.
    * `:until` — end of the range, exclusive. Default: now.
    * `:from` — start of the range, inclusive. Default: an hour before
      `:until`.
    * `:bucket` — bucket width in seconds. Default: the smallest of
      #{Enum.join(Enum.take(@bucket_steps, 4), ", ")}, ... seconds, up to a day, that covers the range in at
      most #{@target_buckets} buckets. A range may have at most #{@max_buckets} buckets.
    * `:device_id` — only that device: one series.
    * `:group` — `:device` (default for a stream with a `device_id`
      column) gives one series per device, for the `:max_series`
      devices with the most rows in the range; `:none` one series over
      all rows the actor may read.
    * `:max_series` — default #{@default_series}, at most #{@max_series}.
    * `:timeout`.

  Buckets are aligned to the Unix epoch in UTC, and `from` is moved back
  to the start of its bucket and `until` forward to the end of its
  bucket; the result says what was read. Rows are assigned by the
  stream's time column (see the module documentation) at second
  precision.

  `series` is ordered by row count, most first; `other_devices` is how
  many more devices have rows in the range than were returned (counted
  up to #{@ranked_devices} devices).
  """
  @spec series(atom() | String.t(), keyword()) :: {:ok, series_result()} | {:error, error()}
  def series(stream_name, opts) do
    with {:ok, scope} <- authorize(stream_name, Keyword.get(opts, :actor)),
         {:ok, time_column} <- fetch_time_column(scope),
         {:ok, columns} <- series_columns(scope, Keyword.get(opts, :columns)),
         {:ok, window} <- window(opts),
         {:ok, {where, params}} <- where(scope, opts) do
      read_series(scope, time_column, columns, window, {where, params}, opts)
    end
  end

  @doc """
  The columns of a scope (or of a `latest/2` result) that `series/2`
  can aggregate: integer and float fields, without the server-set and
  bookkeeping ones (`tenant_id`, `device_id`, and any `monotonic`
  sequence number, which is a row counter and not a measurement).
  """
  @spec numeric_columns(scope() | [column()]) :: [column()]
  def numeric_columns(%{columns: columns} = scope) do
    monotonic = Map.get(scope, :monotonic_columns, [])
    columns |> numeric_columns() |> Enum.reject(&(&1.name in monotonic))
  end

  def numeric_columns(columns) when is_list(columns) do
    Enum.filter(columns, &(&1.type in @numeric_types and &1.name not in ~w(tenant_id device_id)))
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
         device_column?: Enum.any?(fields, &(&1.name == "device_id")),
         monotonic_columns: for(%{monotonic: true, name: name} <- fields, do: name)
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

  # ─── series ────────────────────────────────────────────────────────────

  defp fetch_time_column(%{time_column: nil}), do: {:error, :no_time_column}
  defp fetch_time_column(%{time_column: column}), do: {:ok, column}

  defp series_columns(_scope, columns) when columns in [nil, []], do: {:error, :no_columns}

  defp series_columns(scope, columns) when is_list(columns) do
    names = columns |> Enum.map(&to_string/1) |> Enum.uniq()

    if length(names) > @max_columns,
      do: {:error, :too_many_columns},
      else: numeric_columns_named(scope, names, [])
  end

  defp series_columns(_scope, _columns), do: {:error, :no_columns}

  defp numeric_columns_named(_scope, [], acc), do: {:ok, Enum.reverse(acc)}

  defp numeric_columns_named(scope, [name | rest], acc) do
    case Enum.find(scope.columns, &(&1.name == name)) do
      nil ->
        {:error, {:unknown_column, name}}

      %{type: type} = column when type in @numeric_types ->
        numeric_columns_named(scope, rest, [column | acc])

      _ ->
        {:error, {:not_numeric, name}}
    end
  end

  # The range as whole buckets: `{from, until, bucket}` in Unix seconds.
  defp window(opts) do
    until = Keyword.get(opts, :until) || DateTime.utc_now()
    from = Keyword.get(opts, :from) || DateTime.add(until, -@default_range, :second)

    with {:ok, from} <- unix(from),
         {:ok, until} <- unix(until),
         true <- until > from || {:error, :invalid_range},
         {:ok, bucket} <- bucket(Keyword.get(opts, :bucket), until - from) do
      from = div(from, bucket) * bucket
      until = div(until + bucket - 1, bucket) * bucket

      if div(until - from, bucket) > @max_buckets,
        do: {:error, :too_many_buckets},
        else: {:ok, {from, until, bucket}}
    end
  end

  defp unix(%DateTime{} = at) do
    case DateTime.to_unix(at) do
      seconds when seconds >= 0 and seconds < 4_294_967_296 -> {:ok, seconds}
      _ -> {:error, :invalid_range}
    end
  end

  defp unix(_other), do: {:error, :invalid_range}

  defp bucket(nil, span) do
    {:ok,
     Enum.find(
       @bucket_steps,
       List.last(@bucket_steps),
       &(div(span + &1 - 1, &1) <= @target_buckets)
     )}
  end

  defp bucket(seconds, _span) when is_integer(seconds) and seconds >= 1 and seconds <= 31_536_000,
    do: {:ok, seconds}

  defp bucket(_other, _span), do: {:error, :invalid_range}

  defp read_series(scope, time_column, columns, {from, until, bucket}, {where, params}, opts) do
    time = quote_ident(time_column)

    range =
      "#{time} >= toDateTime({from:UInt32}, 'UTC') AND #{time} < toDateTime({until:UInt32}, 'UTC')"

    where = if where == "", do: " WHERE " <> range, else: where <> " AND " <> range
    params = Map.merge(params, %{"from" => from, "until" => until})
    by_device? = by_device?(scope, opts)

    with {:ok, devices, others} <- ranked_devices(scope, by_device?, where, params, opts),
         {:ok, rows} <-
           bucket_rows(
             scope,
             {time, bucket},
             columns,
             by_device? && devices,
             {where, params},
             opts
           ) do
      {:ok,
       %{
         from: DateTime.from_unix!(from),
         until: DateTime.from_unix!(until),
         bucket: bucket,
         time_column: time_column,
         columns: columns,
         series: assemble(rows, columns, devices, by_device?),
         other_devices: others
       }}
    end
  end

  defp by_device?(scope, opts) do
    scope.device_column? and Keyword.get(opts, :group, :device) != :none
  end

  # The devices that get a series: those with the most rows in the
  # range. `nil` when the series are not per device.
  defp ranked_devices(_scope, false, _where, _params, _opts), do: {:ok, nil, 0}

  defp ranked_devices(scope, true, where, params, opts) do
    statement =
      "SELECT `device_id`, count() AS n FROM #{quote_table(scope.table)}#{where} " <>
        "GROUP BY `device_id` ORDER BY n DESC, `device_id` ASC LIMIT {limit:UInt32}"

    with {:ok, result} <- query(statement, Map.put(params, "limit", @ranked_devices), opts),
         {:ok, devices} <- device_counts(result.rows) do
      {kept, rest} = Enum.split(devices, max_series(opts))
      {:ok, kept, length(rest)}
    end
  end

  defp device_counts(rows) do
    if Enum.all?(rows, &match?([id, count] when is_binary(id) and is_integer(count), &1)),
      do: {:ok, Enum.map(rows, fn [id, count] -> {id, count} end)},
      else: {:error, {:clickhouse, "unexpected result: " <> inspect(Enum.take(rows, 3))}}
  end

  defp max_series(opts) do
    case Keyword.get(opts, :max_series, @default_series) do
      n when is_integer(n) and n >= 1 -> min(n, @max_series)
      _ -> @default_series
    end
  end

  # `devices` is `false` for one series over all rows.
  defp bucket_rows(_scope, _time, _columns, [], _where, _opts), do: {:ok, []}

  defp bucket_rows(scope, {time, bucket}, columns, devices, {where, params}, opts) do
    aggregates =
      Enum.map_join(columns, ", ", fn %{name: name} ->
        column = quote_ident(name)
        "avg(#{column}), min(#{column}), max(#{column}), count(#{column})"
      end)

    {device, group, where, params} =
      if devices do
        {"`device_id`", "b, `device_id`", where <> " AND `device_id` IN {devices:Array(String)}",
         Map.put(params, "devices", Enum.map(devices, &elem(&1, 0)))}
      else
        {"''", "b", where, params}
      end

    statement =
      "SELECT intDiv(toUnixTimestamp(toDateTime(#{time}, 'UTC')), {bucket:UInt32}) * {bucket:UInt32} AS b, " <>
        "#{device} AS d, count(), #{aggregates} FROM #{quote_table(scope.table)}#{where} " <>
        "GROUP BY #{group} ORDER BY b ASC"

    width = 3 + 4 * length(columns)

    with {:ok, result} <- query(statement, Map.put(params, "bucket", bucket), opts) do
      if Enum.all?(result.rows, &match?([b | _] when is_integer(b) and length(&1) == width, &1)),
        do: {:ok, result.rows},
        else: {:error, {:clickhouse, "unexpected result: " <> inspect(Enum.take(result.rows, 1))}}
    end
  end

  defp assemble(rows, columns, devices, by_device?) do
    names = Enum.map(columns, & &1.name)
    by_series = Enum.group_by(rows, &Enum.at(&1, 1))

    if by_device? do
      for {device_id, count} <- devices do
        %{device_id: device_id, rows: count, points: points(by_series[device_id] || [], names)}
      end
    else
      all = by_series[""] || []

      [
        %{
          device_id: nil,
          rows: all |> Enum.map(&Enum.at(&1, 2)) |> Enum.sum(),
          points: points(all, names)
        }
      ]
    end
  end

  defp points(rows, names) do
    for [bucket, _device, _rows | aggregates] <- rows do
      values =
        for {name, [avg, min, max, count]} <- Enum.zip(names, Enum.chunk_every(aggregates, 4)),
            is_number(avg) and is_number(min) and is_number(max) and count > 0,
            into: %{},
            do: {name, %{avg: avg, min: min, max: max, count: count}}

      %{at: DateTime.from_unix!(bucket), values: values}
    end
  end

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

  # DBConnection puts the pool's supervisor in front (`[Elixir.Some.Sup] `)
  # and appends a paragraph of pool-tuning advice; the first sentence
  # says what happened.
  defp message(%DBConnection.ConnectionError{message: message}) do
    "no connection to ClickHouse: " <>
      (message
       |> String.replace(~r/^\[[^\]]*\]\s*/, "")
       |> String.split(~r/\.\s/, parts: 2)
       |> hd())
  end

  defp message(%{__exception__: true} = error), do: Exception.message(error)
  defp message(other), do: inspect(other)

  defp ch_module, do: Application.get_env(:soot_telemetry, :ch_module, Ch)
end
