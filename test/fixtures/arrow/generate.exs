# Regenerates the Arrow IPC stream fixtures in this directory:
#
#     elixir test/fixtures/arrow/generate.exs test/fixtures/arrow
#
# They are produced with the pure-Elixir `arrow` library, the same one
# devices use to encode telemetry batches, so the ClickHouse tests
# exercise the real wire format. soot_telemetry itself never decodes
# Arrow and does not depend on the library; this script is the only
# place it is used.
#
#   * vibration_client_columns.arrows      what a well-behaved device
#     sends for the `Vibration` fixture stream: every field except the
#     `server_set` ones. Three rows, sequence 1..3, one NULL in axis_x.
#   * vibration_with_server_columns.arrows the same rows plus
#     `tenant_id` ("evil") and `ingest_ts` columns a device has no
#     business sending.
Mix.install([{:arrow, github: "lawik/arrow"}])
alias Arrow.{Array, Type}
[out] = System.argv()
ts = Type.timestamp(:microsecond, "UTC")

base = [
  {Arrow.field("ts", ts, nullable: false),
   [1_777_291_200_000_000, 1_777_291_201_000_000, 1_777_291_202_000_000]},
  {Arrow.field("device_id", Type.utf8()), ["dev-arrow", "dev-arrow", "dev-arrow"]},
  {Arrow.field("axis_x", Type.float32()), [1.5, 2.5, nil]},
  {Arrow.field("axis_y", Type.float32()), [0.0, 0.0, 0.0]},
  {Arrow.field("axis_z", Type.float32()), [0.25, 0.5, 0.75]},
  {Arrow.field("sequence", Type.uint64()), [1, 2, 3]}
]

spoof =
  base ++
    [
      {Arrow.field("tenant_id", Type.utf8()), ["evil", "evil", "evil"]},
      {Arrow.field("ingest_ts", ts), [1, 2, 3]}
    ]

write = fn name, cols ->
  schema = Arrow.schema(Enum.map(cols, &elem(&1, 0)))
  batch = Arrow.record_batch(schema, Enum.map(cols, fn {f, v} -> Array.from_list(f, v) end))
  File.write!(Path.join(out, name), Arrow.Ipc.Stream.encode(schema, [batch]))
end

write.("vibration_client_columns.arrows", base)
write.("vibration_with_server_columns.arrows", spoof)
