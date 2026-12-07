defmodule SootTelemetry.Plug.Ingest do
  @moduledoc """
  `POST /ingest/<stream>` — telemetry batch endpoint.

  Mount it behind whatever authenticates the device. With mTLS that is
  `AshPki.Plug.MTLS` followed by `SootCore.Plug.MTLS.Resolver`; the
  stream is either a path parameter named `stream_name` or the one path
  segment left after a `forward` (what `mix soot_telemetry.install`
  generates):

      # Phoenix router, inside a pipeline that runs the two plugs above
      forward "/ingest", SootTelemetry.Plug.Ingest

      # Plug.Router
      forward "/ingest/:stream_name", to: Plug.Builder.compile([
        {AshPki.Plug.MTLS, [require_known_certificate: true]},
        SootCore.Plug.MTLS.Resolver,
        SootTelemetry.Plug.Ingest
      ])

  ## Who is writing

  The plug takes the authenticated device from `conn.assigns` and needs
  two things from it, an `:id` and a `:tenant_id`; see
  `SootTelemetry.Ingest.Device` for the contract and for what happens
  when only `AshPki.Plug.MTLS` ran. The `device_id` and `tenant_id`
  columns of the stored rows, the sequence high-water mark and the rate
  limits all come from that device, never from the request body.

  A stream declared `tenant_scope :per_tenant` only accepts devices that
  belong to a tenant (`403 tenant_required` otherwise). A `:shared`
  stream accepts any authenticated device.

  ## Request

  Headers:

    * `x-stream`              — the stream name; must equal the stream
                                in the URL path.
    * `x-schema-fingerprint`  — must match the fingerprint of the
                                stream's current schema; otherwise the
                                response is `409` with the expected
                                fingerprint and a hint to re-fetch the
                                contract bundle.
    * `x-sequence-start`, `x-sequence-end` — the sequence numbers of
                                the first and last row in the body,
                                non-negative integers, `end >= start`.

  The body is an Arrow IPC stream holding the device-supplied columns
  of the schema. It is decoded and checked in full before anything is
  written — column names and types, no nulls in `required` columns, no
  `server_set` columns, and agreement between the rows and the sequence
  headers. `SootTelemetry.Ingest.Batch` lists every rule and its error
  code. A body that fails is a `400 invalid_body`; it never reaches the
  writer.

  ## Sequence numbers, retries and replays

  Per (device, stream) the server remembers the start and end of the
  last batch it accepted. A batch that starts above that end is new and
  is written. A batch with the same start is a retry: if it also has the
  same end it is acknowledged with `204` and not written again; if it
  ends later, only its rows above the stored end are written. Anything
  else at or below the stored end is a `409 sequence_regression`
  carrying `seen_high_water`. Two uploads of the same batch racing each
  other cannot both be written: the second gets
  `503 upload_in_progress`. `SootTelemetry.Ingest.Sequence` has the
  details.

  What this asks of a device:

    * number rows per stream with strictly increasing integers, and
      persist the last number it used;
    * after a failed or unanswered upload, retry with the same
      `x-sequence-start` and the same rows under the same numbers (more
      rows may be appended), until it gets a response;
    * on `409 sequence_regression`, continue numbering above
      `seen_high_water`.

  ## Responses

    * `204` — the batch is stored (now, or by an earlier request that
              this one repeats).
    * `400` — a header is missing or malformed, `x-stream` does not
              match the path, `x-sequence-end < x-sequence-start`
              (`error` names which), or the body failed validation
              (`error: "invalid_body"`, with `code` and details).
    * `401` — `device_required`: nothing on the connection identifies a
              device.
    * `403` — `unknown_device`: the client certificate is valid but
              belongs to no device. `device_not_operational`: the
              device is bootstrapped, quarantined or retired.
              `tenant_required`: the device has no tenant and the
              stream is per-tenant.
    * `404` — unknown stream name.
    * `405` — not a `POST`.
    * `409` — `fingerprint_mismatch` or `sequence_regression`.
    * `413` — body larger than `:max_body_bytes`.
    * `423` — stream paused or retired (`status` says which).
    * `429` — a rate limit is exhausted (`retry-after` set).
    * `500` — the writer failed (`writer_error`; nothing was recorded,
              retry), or the stream's current schema is missing or not
              `:active` (`no_active_schema`).
    * `503` — `upload_in_progress`: another upload from this device to
              this stream is being written (`retry-after` set).

  Error responses are JSON objects with an `error` code.

  ## Options

    * `:device_assign` — the `conn.assigns` key holding the
      authenticated device (default `:soot_core_device`).
    * `:max_body_bytes` — largest accepted body (default 16 MiB).
    * `:max_rows` — most rows one record batch in the body may declare
      (default 1,000,000).
    * `:claim_lease_ms` — how long one upload may hold the (device,
      stream) pair while its rows are being written (default 60 s);
      keep it above the writer's timeout.
    * rate-limit overrides — see `SootTelemetry.RateLimiter.take/3`.
  """

  @behaviour Plug
  import Plug.Conn
  require Logger

  alias SootTelemetry.Ingest.{Batch, Device, Sequence}
  alias SootTelemetry.{RateLimiter, Writer}

  @default_max_body_bytes 16 * 1024 * 1024

  @impl true
  def init(opts), do: opts

  @impl true
  def call(%Plug.Conn{method: "POST"} = conn, opts) do
    with {:ok, device} <- Device.fetch(conn, opts),
         {:ok, stream_name} <- stream_name(conn),
         {:ok, stream_atom} <- resolve_stream_name(stream_name),
         {:ok, stream} <- load_stream(stream_atom),
         :ok <- ensure_active(stream),
         :ok <- check_tenant_scope(stream, device),
         {:ok, schema} <- load_current_schema(stream),
         :ok <- check_fingerprint(conn, schema),
         {:ok, seq_start, seq_end} <- read_sequence_headers(conn),
         :ok <- check_rate_limits(device, stream, opts),
         {:ok, body} <- read_request_body(conn, opts),
         {:ok, _summary} <- check_body(body, schema, seq_start, seq_end, opts),
         {:ok, decision} <- Sequence.begin(device, stream, seq_start, seq_end, opts),
         :ok <- store(decision, body, stream, schema, device, opts) do
      send_resp(conn, 204, "") |> halt()
    else
      {:error, reason} -> error_response(conn, reason)
    end
  end

  def call(conn, _opts), do: error_response(conn, :method_not_allowed)

  # ─── lookups ────────────────────────────────────────────────────────────

  # The stream comes from the URL — a `stream_name` path parameter, or
  # the single path segment left after a `forward "/ingest"` — and the
  # `x-stream` header has to agree with it. Mounted at a fixed path with
  # neither, the header alone names the stream.
  defp stream_name(conn) do
    case {path_stream(conn), header(conn, "x-stream")} do
      {nil, nil} -> {:error, :missing_stream_name}
      {nil, from_header} -> {:ok, from_header}
      {_from_path, nil} -> {:error, {:missing_header, "x-stream"}}
      {name, name} -> {:ok, name}
      {from_path, from_header} -> {:error, {:stream_mismatch, from_path, from_header}}
    end
  end

  defp path_stream(%Plug.Conn{path_params: %{"stream_name" => name}}), do: name
  defp path_stream(%Plug.Conn{path_info: [name]}), do: name
  defp path_stream(_), do: nil

  defp header(conn, name) do
    case get_req_header(conn, name) do
      [v | _] -> v
      _ -> nil
    end
  end

  defp resolve_stream_name(name) when is_binary(name) do
    {:ok, String.to_existing_atom(name)}
  rescue
    ArgumentError -> {:error, {:unknown_stream, name}}
  end

  defp load_stream(name) do
    case SootTelemetry.stream_row().get_by_name(name, actor: registry_sync()) do
      {:ok, %_{} = stream} -> {:ok, stream}
      _ -> {:error, {:unknown_stream, name}}
    end
  end

  defp ensure_active(%{status: :active}), do: :ok
  defp ensure_active(%{status: status}), do: {:error, {:stream_unavailable, status}}

  # A per-tenant stream stores every row under the writing device's
  # tenant, so a device without one has nowhere to write. A shared
  # stream takes any authenticated device.
  defp check_tenant_scope(%{tenant_scope: :per_tenant}, %Device{tenant_id: nil}),
    do: {:error, :tenant_required}

  defp check_tenant_scope(_stream, _device), do: :ok

  defp load_current_schema(%{current_schema_id: id}) do
    case Ash.get(SootTelemetry.schema(), id, actor: registry_sync()) do
      {:ok, %{status: :active} = schema} -> {:ok, schema}
      _ -> {:error, :no_active_schema}
    end
  end

  # ─── header validation ─────────────────────────────────────────────────

  defp check_fingerprint(conn, %{fingerprint: expected}) do
    case header(conn, "x-schema-fingerprint") do
      nil ->
        {:error, :missing_fingerprint_header}

      ^expected ->
        :ok

      provided ->
        {:error, {:fingerprint_mismatch, %{expected: expected, provided: provided}}}
    end
  end

  defp read_sequence_headers(conn) do
    with {:ok, start} <- parse_int_header(conn, "x-sequence-start"),
         {:ok, finish} <- parse_int_header(conn, "x-sequence-end") do
      if finish < start do
        {:error, :sequence_end_before_start}
      else
        {:ok, start, finish}
      end
    end
  end

  # The high-water mark is kept in a signed 64-bit integer column.
  @max_sequence 0x7FFF_FFFF_FFFF_FFFF

  defp parse_int_header(conn, name) do
    case header(conn, name) do
      nil ->
        {:error, {:missing_header, name}}

      raw ->
        case Integer.parse(raw) do
          {n, ""} when n >= 0 and n <= @max_sequence -> {:ok, n}
          _ -> {:error, {:invalid_header, name, raw}}
        end
    end
  end

  # ─── rate limits ───────────────────────────────────────────────────────

  defp check_rate_limits(device, stream, opts) do
    with {:ok, _} <- RateLimiter.take({:device_stream, device.id, stream.id}, 1, opts),
         {:ok, _} <- take_tenant_token(stream, device, opts) do
      :ok
    else
      {:rate_limited, %{retry_after_ms: ms}} -> {:error, {:rate_limited, ms}}
    end
  end

  # The tenant bucket is the aggregate cap of one tenant on a
  # per-tenant stream. A shared stream is not accounted by tenant.
  defp take_tenant_token(%{tenant_scope: :per_tenant} = stream, %Device{tenant_id: tenant}, opts),
    do: RateLimiter.take({:tenant_stream, tenant, stream.id}, 1, opts)

  defp take_tenant_token(_stream, _device, _opts), do: {:ok, :not_limited}

  # ─── body ──────────────────────────────────────────────────────────────

  defp max_body_bytes(opts), do: Keyword.get(opts, :max_body_bytes, @default_max_body_bytes)

  defp read_request_body(conn, opts) do
    limit = max_body_bytes(opts)

    case Plug.Conn.read_body(conn, length: limit) do
      {:ok, body, _conn} when byte_size(body) <= limit -> {:ok, body}
      {:ok, _, _} -> {:error, :body_too_large}
      {:more, _, _} -> {:error, :body_too_large}
      {:error, _} -> {:error, :body_read_failed}
    end
  end

  defp batch_opts(opts) do
    opts
    |> Keyword.take([:max_rows])
    |> Keyword.put(:max_message_bytes, max_body_bytes(opts))
  end

  defp check_body(body, schema, seq_start, seq_end, opts) do
    case Batch.check(body, schema.descriptor, seq_start, seq_end, batch_opts(opts)) do
      {:ok, summary} -> {:ok, summary}
      {:error, :invalid_descriptor} -> {:error, :no_active_schema}
      {:error, {:invalid_body, _, _}} = error -> error
    end
  end

  # ─── storing ───────────────────────────────────────────────────────────

  defp store(:duplicate, _body, _stream, _schema, _device, _opts), do: :ok

  defp store({:write, claim}, body, stream, schema, device, opts) do
    result =
      try do
        with {:ok, rows, seq_start} <- new_rows(claim, body, schema, opts) do
          write_batch(rows, stream, schema, device, seq_start, claim.sequence_end)
        end
      rescue
        exception ->
          Sequence.release(claim)
          reraise exception, __STACKTRACE__
      end

    case result do
      :ok ->
        # The rows are stored whether or not the session row could be
        # advanced; `commit/2` logs when it could not.
        _ = Sequence.commit(claim, byte_size(body))
        :ok

      {:error, _} = error ->
        Sequence.release(claim)
        error
    end
  end

  # A retry that carries more rows than the batch it repeats: keep only
  # the rows the server does not have yet.
  defp new_rows(%{write_after: nil} = claim, body, _schema, _opts),
    do: {:ok, body, claim.sequence_start}

  defp new_rows(%{write_after: high_water} = claim, body, schema, opts) do
    Batch.drop_through(
      body,
      schema.descriptor,
      claim.sequence_start,
      high_water,
      batch_opts(opts)
    )
  end

  defp write_batch(body, stream, schema, device, seq_start, seq_end) do
    case Writer.write(%{
           body: body,
           stream: stream.name,
           fingerprint: schema.fingerprint,
           descriptor: schema.descriptor,
           sequence_start: seq_start,
           sequence_end: seq_end,
           device_id: device.id,
           tenant_id: device.tenant_id,
           received_at: DateTime.utc_now()
         }) do
      :ok -> :ok
      {:error, reason} -> {:error, {:writer_error, reason}}
    end
  end

  defp registry_sync, do: SootTelemetry.Actors.system(:registry_sync)

  # ─── responses ─────────────────────────────────────────────────────────

  defp error_response(conn, reason) do
    {status, code, headers, body} = response_for(reason)

    conn = Enum.reduce(headers, conn, fn {k, v}, c -> put_resp_header(c, k, v) end)

    conn
    |> put_resp_content_type("application/json")
    |> send_resp(status, Jason.encode!(Map.put(body, :error, code)))
    |> halt()
  end

  defp response_for(:method_not_allowed), do: {405, "method_not_allowed", [], %{}}
  defp response_for(:unauthenticated), do: {401, "device_required", [], %{}}
  defp response_for(:unknown_device), do: {403, "unknown_device", [], %{}}
  defp response_for(:tenant_required), do: {403, "tenant_required", [], %{}}

  defp response_for({:device_not_operational, state}),
    do: {403, "device_not_operational", [], %{state: Atom.to_string(state)}}

  defp response_for(:invalid_device) do
    Logger.error(
      "soot_telemetry: the device assigned to the connection does not meet the " <>
        "SootTelemetry.Ingest.Device contract"
    )

    {500, "internal_error", [], %{}}
  end

  defp response_for(:missing_stream_name), do: {400, "missing_stream_name", [], %{}}

  defp response_for({:stream_mismatch, from_path, from_header}),
    do: {400, "stream_mismatch", [], %{path: from_path, header: from_header}}

  defp response_for({:unknown_stream, name}),
    do: {404, "unknown_stream", [], %{stream: to_string(name)}}

  defp response_for({:stream_unavailable, status}),
    do: {423, "stream_unavailable", [], %{status: Atom.to_string(status)}}

  defp response_for(:no_active_schema), do: {500, "no_active_schema", [], %{}}
  defp response_for(:missing_fingerprint_header), do: {400, "missing_fingerprint", [], %{}}

  defp response_for({:fingerprint_mismatch, %{expected: e, provided: p}}),
    do:
      {409, "fingerprint_mismatch", [],
       %{
         expected: e,
         provided: p,
         hint: "GET /.well-known/soot/contract for the current schema descriptor"
       }}

  defp response_for({:missing_header, name}), do: {400, "missing_header", [], %{header: name}}

  defp response_for({:invalid_header, name, raw}),
    do: {400, "invalid_header", [], %{header: name, value: raw}}

  defp response_for(:sequence_end_before_start),
    do: {400, "sequence_end_before_start", [], %{}}

  defp response_for({:invalid_body, code, details}),
    do: {400, "invalid_body", [], Map.put(details, :code, code)}

  defp response_for({:sequence_regression, %{seen: seen, got: got}}),
    do: {409, "sequence_regression", [], %{seen_high_water: seen, batch_start: got}}

  defp response_for(:upload_in_progress),
    do: {503, "upload_in_progress", [{"retry-after", "1"}], %{}}

  defp response_for({:session_error, reason}) do
    Logger.error(fn -> "soot_telemetry: ingest session unavailable: " <> inspect(reason) end)
    {500, "internal_error", [], %{}}
  end

  defp response_for({:rate_limited, ms}),
    do: {429, "rate_limited", [{"retry-after", retry_after_seconds(ms)}], %{retry_after_ms: ms}}

  defp response_for(:body_too_large), do: {413, "body_too_large", [], %{}}
  defp response_for(:body_read_failed), do: {400, "body_read_failed", [], %{}}

  defp response_for({:writer_error, reason}) do
    Logger.error(fn -> "soot_telemetry: writer rejected batch: " <> inspect(reason) end)
    {500, "writer_error", [], %{}}
  end

  defp response_for(_), do: {500, "internal_error", [], %{}}

  defp retry_after_seconds(:infinity), do: "3600"
  defp retry_after_seconds(ms), do: max(1, div(ms, 1_000)) |> Integer.to_string()
end
