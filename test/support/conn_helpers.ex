defmodule SootTelemetry.Test.Ingest do
  @moduledoc "Builds ingest requests for the plug tests."

  import Plug.Conn
  import Plug.Test

  alias SootTelemetry.Plug.Ingest

  @doc "A value meeting the `SootTelemetry.Ingest.Device` contract."
  def device(overrides \\ []) do
    Map.merge(
      %{id: Ash.UUID.generate(), tenant_id: Ash.UUID.generate()},
      Map.new(overrides)
    )
  end

  @doc "The four required headers for `stream` and the sequence `range`."
  def headers(schema, range, stream \\ "vibration") do
    [
      {"x-stream", to_string(stream)},
      {"x-schema-fingerprint", schema.fingerprint},
      {"x-sequence-start", Integer.to_string(range.first)},
      {"x-sequence-end", Integer.to_string(range.last)},
      {"content-type", "application/vnd.apache.arrow.stream"}
    ]
  end

  @doc "Replace one header (or drop it with `nil`)."
  def put_header(headers, name, nil), do: Enum.reject(headers, fn {k, _} -> k == name end)
  def put_header(headers, name, value), do: put_header(headers, name, nil) ++ [{name, value}]

  @doc "POST `body` to the plug as `device`, forwarded-mount style."
  def post(device, stream, body, headers, opts \\ []) do
    conn(:post, "/#{stream}", body)
    |> assign_device(device)
    |> then(&Enum.reduce(headers, &1, fn {k, v}, c -> put_req_header(c, k, v) end))
    |> Ingest.call(Ingest.init(opts))
  end

  defp assign_device(conn, nil), do: conn
  defp assign_device(conn, device), do: assign(conn, :soot_core_device, device)

  @doc "The decoded JSON error body."
  def error(conn), do: Jason.decode!(conn.resp_body)
end
