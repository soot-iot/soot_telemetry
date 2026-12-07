# Run by generated_app.sh in a new BEAM after generated_app_check.exs:
# what a node finds when it starts on the Postgres and ClickHouse state
# the previous one left.
Code.require_file("generated_app_support.exs", __DIR__)

check = &Check.check/2

[state_file] = System.argv()
%{d1: d1} = state_file |> File.read!() |> :erlang.binary_to_term()

alias TelemetryHost.Telemetry.Cpu

registry = SootTelemetry.Actors.system(:registry_sync)
session_writer = SootTelemetry.Actors.system(:ingest_session_writer)
probe = "zz_generated_app_probe"

exists? = fn name ->
  try do
    String.to_existing_atom(name)
    true
  rescue
    ArgumentError -> false
  end
end

check.(
  "the probe stream's name and module are not atoms in this VM",
  not exists?.(probe) and not exists?.("Elixir.Check.Probe")
)

# Rows naming a stream whose module this VM has never loaded (or that
# was deleted since) must still load.
streams = Ash.read!(SootTelemetry.stream_row(), actor: registry)
schemas = Ash.read!(SootTelemetry.schema(), actor: registry)
sessions = Ash.read!(SootTelemetry.ingest_session(), actor: session_writer)

check.(
  "stream, schema and session rows of a stream unknown to this VM load from Postgres",
  Enum.sort(Enum.map(streams, &to_string(&1.name))) == ["cpu", "disk", "memory", probe] and
    Enum.any?(streams, &(to_string(&1.module) == "Elixir.Check.Probe")) and
    Enum.any?(schemas, &(to_string(&1.stream_name) == probe)) and
    Enum.any?(sessions, &(to_string(&1.stream_name) == probe))
)

check.(
  "the registry ran again at boot without adding schema versions",
  schemas |> Enum.filter(&(&1.stream_name == :cpu)) |> Enum.map(& &1.version) == [1]
)

# The session state survived: the device's last batch (6..8 was recorded
# through the session actions) is known, a new one is taken.
before = Check.stored(Cpu, d1.id)
{status, error} = Check.upload(d1.pem, Cpu, 1..5, Check.body(1..5))

check.(
  "a batch from before the restart is still refused by its sequence numbers",
  {status, error["error"], error["seen_high_water"]} == {409, "sequence_regression", 8} and
    Check.stored(Cpu, d1.id) == before
)

check.(
  "the device carries on above the high-water mark",
  Check.upload(d1.pem, Cpu, 9..12, Check.body(9..12)) == {204, nil} and
    Check.stored(Cpu, d1.id) == before ++ [9, 10, 11, 12] and
    Check.session(Cpu, d1.id).sequence_high_water == 12
)
