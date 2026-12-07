# Shared by generated_app_check.exs and generated_app_restart.exs, which
# run inside the generated application (see generated_app.sh).
defmodule Check do
  @moduledoc false
  import Plug.Conn, only: [put_req_header: 3]

  alias Arrow.Type
  alias SootTelemetry.Plug.Ingest
  alias SootTelemetry.Schema.Fingerprint
  alias SootTelemetry.Writer.ClickHouse

  def check(label, condition) do
    if condition do
      IO.puts("    ok: #{label}")
    else
      IO.puts("    FAILED: #{label}")
      System.halt(1)
    end
  end

  def csr(name) do
    X509.PrivateKey.new_ec(:secp256r1) |> X509.CSR.new("/CN=#{name}") |> X509.CSR.to_pem()
  end

  # A request that passed TLS with the given client certificate, run
  # through the application's certificate check.
  def authenticated(method, path, certificate_pem, body) do
    der = certificate_pem |> X509.Certificate.from_pem!() |> X509.Certificate.to_der()

    Plug.Test.conn(method, path, body)
    |> Plug.Test.put_peer_data(%{address: {203, 0, 113, 9}, port: 4711, ssl_cert: der})
    |> AshPki.Plug.MTLS.call(AshPki.Plug.MTLS.init([]))
  end

  @doc "An Arrow IPC stream for the installer's `cpu` stream (or one shaped like it)."
  def body(range, load \\ 0.5) do
    sequences = Enum.to_list(range)
    ts = Type.timestamp(:microsecond, "UTC")

    columns = [
      {Arrow.field("ts", ts, nullable: false), Enum.map(sequences, &(epoch() + &1 * 1_000_000))},
      {Arrow.field("sequence", Type.uint64()), sequences},
      {Arrow.field("load_1m", Type.float32()), Enum.map(sequences, fn _ -> load end)}
    ]

    schema = Arrow.schema(Enum.map(columns, &elem(&1, 0)))

    batch =
      Arrow.record_batch(
        schema,
        Enum.map(columns, fn {field, values} -> Arrow.Array.from_list(field, values) end)
      )

    Arrow.Ipc.Stream.encode(schema, [batch], %{}, [])
  end

  # Recent timestamps: the installed streams have a TTL, and ClickHouse
  # drops rows older than it on insert. Fixed for the life of the VM so
  # that the same rows encode to the same bytes.
  defp epoch do
    case :persistent_term.get({__MODULE__, :epoch}, nil) do
      nil ->
        epoch = System.os_time(:microsecond) - 3_600_000_000
        :persistent_term.put({__MODULE__, :epoch}, epoch)
        epoch

      epoch ->
        epoch
    end
  end

  @doc """
  POST a batch the way a device does: client certificate, then the
  `:device_mtls` plugs the installer sets up, then the ingest plug as
  mounted by `forward "/ingest"`. Returns `{status, decoded body}`.
  """
  def upload(certificate_pem, stream_module, range, body, opts \\ []) do
    stream = SootTelemetry.Stream.Info.name(stream_module)

    conn =
      authenticated(:post, "/#{stream}", certificate_pem, body)
      |> put_req_header("content-type", "application/vnd.apache.arrow.stream")
      |> put_req_header("x-stream", to_string(stream))
      |> put_req_header("x-schema-fingerprint", Fingerprint.compute(stream_module))
      |> put_req_header("x-sequence-start", Integer.to_string(range.first))
      |> put_req_header("x-sequence-end", Integer.to_string(range.last))

    conn =
      if conn.halted do
        conn
      else
        conn
        |> SootCore.Plug.MTLS.Resolver.call(
          SootCore.Plug.MTLS.Resolver.init(require_device: :assign_only)
        )
        |> Ingest.call(Ingest.init(opts))
      end

    {conn.status, if(conn.resp_body in ["", nil], do: nil, else: Jason.decode!(conn.resp_body))}
  end

  @doc "Like `upload/5`, waiting out `503 upload_in_progress` the way a device does."
  def upload_until_answered(certificate_pem, stream_module, range, body, opts \\ []) do
    case upload(certificate_pem, stream_module, range, body, opts) do
      {503, _} ->
        Process.sleep(5)
        upload_until_answered(certificate_pem, stream_module, range, body, opts)

      answer ->
        answer
    end
  end

  def at_once(funs) do
    tasks =
      for fun <- funs do
        Task.async(fn ->
          receive do
            :go -> fun.()
          end
        end)
      end

    Enum.each(tasks, &send(&1.pid, :go))
    Task.await_many(tasks, 120_000)
  end

  def clickhouse do
    case Process.get(:check_clickhouse) do
      nil ->
        {:ok, conn} = Ch.start_link(ClickHouse.connection_options())
        Process.put(:check_clickhouse, conn)
        conn

      conn ->
        conn
    end
  end

  @doc "The sequence numbers stored for a device in a stream's table, sorted, duplicates kept."
  def stored(stream_module, device_id) do
    table = SootTelemetry.ClickHouse.DDL.table_name(stream_module)

    Ch.query!(
      clickhouse(),
      "SELECT sequence FROM #{table} WHERE device_id = {device:String} ORDER BY sequence",
      %{"device" => device_id}
    ).rows
    |> List.flatten()
  end

  def session(stream_module, device_id) do
    registry = SootTelemetry.Actors.system(:registry_sync)
    writer = SootTelemetry.Actors.system(:ingest_session_writer)
    name = SootTelemetry.Stream.Info.name(stream_module)
    {:ok, stream} = SootTelemetry.stream_row().get_by_name(name, actor: registry)

    {:ok, session} =
      SootTelemetry.ingest_session().for_device_stream(device_id, stream.id, actor: writer)

    session
  end
end
