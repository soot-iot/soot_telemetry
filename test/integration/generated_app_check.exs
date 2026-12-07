# Run inside the generated application by generated_app.sh, after the
# installer, the Postgres migration and `mix soot_telemetry.migrate`.
# Everything goes through the application's own Postgres-backed
# resources and the configured ClickHouse.
Code.require_file("generated_app_support.exs", __DIR__)

check = &Check.check/2
require Logger
require Ash.Query

[state_file] = System.argv()

alias TelemetryHost.Telemetry.Cpu

stream_row = SootTelemetry.stream_row()
schema = SootTelemetry.schema()
ingest_session = SootTelemetry.ingest_session()

registry = SootTelemetry.Actors.system(:registry_sync)
session_writer = SootTelemetry.Actors.system(:ingest_session_writer)
seed = SootCore.Actors.system(:seed)
enroller = SootCore.Actors.system(:enroller)
issuer = SootCore.Actors.system(:issuer)
pki_admin = AshPki.Actors.admin()

# -- what the installer generated ----------------------------------------
for {module, default, name} <- [
      {schema, SootTelemetry.Schema, TelemetryHost.TelemetrySchema},
      {stream_row, SootTelemetry.StreamRow, TelemetryHost.TelemetryStream},
      {ingest_session, SootTelemetry.IngestSession, TelemetryHost.IngestSession}
    ] do
  check.(
    "#{inspect(name)} is configured, Postgres-backed, in TelemetryHost.Telemetry, with policies",
    module == name and module != default and
      Ash.DataLayer.data_layer(module) == AshPostgres.DataLayer and
      Ash.Resource.Info.domain(module) == TelemetryHost.Telemetry and
      Ash.Resource.Info.authorizers(module) == [Ash.Policy.Authorizer] and
      length(Ash.Policy.Info.policies(module)) == length(Ash.Policy.Info.policies(default))
  )
end

check.(
  "the writer is ClickHouse",
  SootTelemetry.Writer.configured() == SootTelemetry.Writer.ClickHouse
)

# -- the registry ran at boot ----------------------------------------------
streams = Ash.read!(stream_row, actor: registry)

check.(
  "the three installed streams were registered at boot, each with an active schema",
  Enum.sort(Enum.map(streams, & &1.name)) == [:cpu, :disk, :memory] and
    Enum.all?(streams, fn stream ->
      Ash.get!(schema, stream.current_schema_id, actor: registry).status == :active
    end)
)

check.(
  "policies are evaluated (a SAT solver is present): no actor, no rows",
  match?({:error, %Ash.Error.Forbidden{}}, Ash.read(stream_row, actor: nil))
)

# -- a fleet ---------------------------------------------------------------
ca = AshPki.certificate_authority()
cert = AshPki.certificate()
tenant = SootCore.tenant()
device = SootCore.device()
token = SootCore.enrollment_token()

root = ca.create_root!("root", "/CN=telemetry root", %{}, actor: pki_admin)

intermediate =
  ca.create_intermediate!("intermediate", root.id, "/CN=telemetry intermediate", %{},
    actor: pki_admin
  )

acme = tenant.create!("acme", "Acme Inc", %{issuing_ca_id: intermediate.id}, actor: seed)

# A device that went through the real enrollment endpoint. Returns its
# row and its operational certificate.
enroll = fn serial ->
  dev = device.create_unprovisioned!(acme.id, serial, actor: seed)

  bootstrap_cert =
    cert.issue!(intermediate.id, Check.csr("bootstrap #{serial}"), %{template: :client},
      actor: issuer
    )

  dev = device.bootstrap!(dev, bootstrap_cert.id, actor: enroller)
  valid_until = DateTime.add(DateTime.utc_now(), 600, :second)
  minted = token.mint!(dev.tenant_id, dev.id, valid_until, actor: enroller)
  plaintext = Ash.Resource.get_metadata(minted, :plaintext_token)

  conn =
    Check.authenticated(
      :post,
      "/",
      bootstrap_cert.certificate_pem,
      Jason.encode!(%{"token" => plaintext, "csr_pem" => Check.csr("operational")})
    )
    |> Plug.Conn.put_req_header("content-type", "application/json")
    |> SootCore.Plug.Enroll.call([])

  %{"state" => "operational", "certificate_pem" => pem} = Jason.decode!(conn.resp_body)
  %{id: dev.id, tenant_id: dev.tenant_id, pem: pem, bootstrap_pem: bootstrap_cert.certificate_pem}
end

d1 = enroll.("TELEMETRY-0001")

# -- one batch, end to end --------------------------------------------------
answer = Check.upload(d1.pem, Cpu, 1..5, Check.body(1..5))

check.(
  "an enrolled device uploads an Arrow batch: 204 (#{inspect(answer)})",
  answer == {204, nil}
)

[[tenant_id, device_id, rows, loads]] =
  Ch.query!(
    Check.clickhouse(),
    "SELECT any(tenant_id), any(device_id), count(), sum(load_1m) FROM telemetry_cpu " <>
      "WHERE device_id = {device:String}",
    %{"device" => d1.id}
  ).rows

check.(
  "ClickHouse has its five rows under the device's and the tenant's soot_core ids",
  {tenant_id, device_id, rows, loads} == {acme.id, d1.id, 5, 2.5}
)

session = Check.session(Cpu, d1.id)

check.(
  "the ingest session is in Postgres: high-water 5, one batch, no claim left",
  {session.sequence_high_water, session.last_sequence_start, session.batch_count,
   session.claim_token, session.stream_name, session.tenant_id} ==
    {5, 1, 1, nil, :cpu, acme.id}
)

check.(
  "the same batch again is acknowledged and not stored again",
  Check.upload(d1.pem, Cpu, 1..5, Check.body(1..5)) == {204, nil} and
    Check.stored(Cpu, d1.id) == Enum.to_list(1..5)
)

{status, error} = Check.upload(d1.pem, Cpu, 3..8, Check.body(3..8))

check.(
  "an overlapping batch is a 409 carrying the high-water mark",
  {status, error["error"], error["seen_high_water"]} == {409, "sequence_regression", 5}
)

{status, error} = Check.upload(d1.bootstrap_pem, Cpu, 6..8, Check.body(6..8))

check.(
  "the bootstrap certificate of an enrolled device does not get in (#{status} #{error["error"]})",
  status in [401, 403]
)

{status, error} = Check.upload(d1.pem, Cpu, 6..8, "not arrow")
check.("a body that is not Arrow is a 400", {status, error["error"]} == {400, "invalid_body"})

# -- the claim is a conditional UPDATE --------------------------------------
# No lock is taken on this data layer (see SootTelemetry.Ingest.Sequence),
# so what follows holds for any number of nodes on one database: every
# task below is in the position of another node.
check.(
  "sessions are on a data layer that gets no node-local lock",
  Ash.DataLayer.data_layer(ingest_session) != Ash.DataLayer.Ets
)

stale? = fn
  {:error, %Ash.Error.Invalid{errors: errors}} ->
    Enum.any?(errors, &match?(%Ash.Error.Changes.StaleRecord{}, &1))

  _ ->
    false
end

session = Check.session(Cpu, d1.id)

results =
  Check.at_once(
    for n <- 1..30 do
      fn -> {n, ingest_session.claim(session, "token-#{n}", 60_000, actor: session_writer)} end
    end
  )

{[{winner, {:ok, claimed}}], losers} = Enum.split_with(results, &match?({_, {:ok, _}}, &1))

check.(
  "30 claims on one row as each of them read it: one wins, 29 are stale",
  length(losers) == 29 and Enum.all?(losers, fn {_, result} -> stale?.(result) end) and
    Check.session(Cpu, d1.id).claim_token == "token-#{winner}"
)

check.(
  "a claimed row answers 503 upload_in_progress to an upload",
  match?(
    {503, %{"error" => "upload_in_progress"}},
    Check.upload(d1.pem, Cpu, 6..8, Check.body(6..8))
  )
)

check.(
  "commit and release with a token that does not hold the claim are stale",
  stale?.(ingest_session.commit(claimed, "token-other", 6, 8, 10, actor: session_writer)) and
    stale?.(ingest_session.release(claimed, "token-other", actor: session_writer)) and
    Check.session(Cpu, d1.id).sequence_high_water == 5
)

{:ok, _} = ingest_session.release(claimed, "token-#{winner}", actor: session_writer)

session = Check.session(Cpu, d1.id)
{:ok, expiring} = ingest_session.claim(session, "token-expiring", 1, actor: session_writer)
Process.sleep(20)
{:ok, taken_over} = ingest_session.claim(expiring, "token-next", 60_000, actor: session_writer)

check.(
  "an expired claim can be taken over, and its holder can no longer commit",
  stale?.(ingest_session.commit(expiring, "token-expiring", 6, 8, 10, actor: session_writer))
)

{:ok, _} = ingest_session.commit(taken_over, "token-next", 6, 8, 10, actor: session_writer)
session = Check.session(Cpu, d1.id)

check.(
  "a claim taken against an older high-water mark is stale",
  session.sequence_high_water == 8 and
    stale?.(ingest_session.claim(taken_over, "token-late", 60_000, actor: session_writer))
)

# -- concurrent uploads through the plug ------------------------------------
# Counts what reaches the store, in front of the real writer.
defmodule Check.CountingWriter do
  @behaviour SootTelemetry.Writer

  def reset, do: :persistent_term.put(__MODULE__, :counters.new(1, []))
  def count, do: :counters.get(:persistent_term.get(__MODULE__), 1)

  @impl true
  def write(batch) do
    :counters.add(:persistent_term.get(__MODULE__), 1, 1)
    SootTelemetry.Writer.ClickHouse.write(batch)
  end
end

Application.put_env(:soot_telemetry, :writer, Check.CountingWriter)

d2 = enroll.("TELEMETRY-0002")
Check.CountingWriter.reset()
body = Check.body(1..10)
answers = Check.at_once(for _ <- 1..30, do: fn -> Check.upload(d2.pem, Cpu, 1..10, body) end)
statuses = answers |> Enum.map(&elem(&1, 0)) |> Enum.frequencies()
session = Check.session(Cpu, d2.id)

check.(
  "30 uploads of one first batch at once (#{inspect(statuses)}): one insert, ten rows, one session",
  Map.get(statuses, 204, 0) >= 1 and Map.keys(statuses) -- [204, 503] == [] and
    Check.CountingWriter.count() == 1 and Check.stored(Cpu, d2.id) == Enum.to_list(1..10) and
    {session.sequence_high_water, session.batch_count} == {10, 1} and
    Ash.count!(Ash.Query.filter(ingest_session, device_id == ^d2.id), actor: session_writer) == 1
)

# Twenty batches in order, each sent by eight senders at once (the same
# request reaching several nodes), each sender waiting out 503s.
d3 = enroll.("TELEMETRY-0003")
Check.CountingWriter.reset()

answers =
  for k <- 1..20 do
    range = (k * 3 - 2)..(k * 3)
    body = Check.body(range)

    Check.at_once(
      for _ <- 1..8, do: fn -> Check.upload_until_answered(d3.pem, Cpu, range, body) end
    )
  end

session = Check.session(Cpu, d3.id)

check.(
  "20 batches x 8 senders: all answered 204, 20 inserts, 60 rows, none twice",
  Enum.all?(List.flatten(answers), &(&1 == {204, nil})) and
    Check.CountingWriter.count() == 20 and Check.stored(Cpu, d3.id) == Enum.to_list(1..60) and
    {session.sequence_high_water, session.last_sequence_start, session.batch_count} ==
      {60, 58, 20}
)

# Twelve different batches at once, three senders each. Which of them
# win is up to the race (a batch below one already stored is a 409 by
# design); what must hold is that every acknowledged batch is stored
# exactly once and nothing else is.
d4 = enroll.("TELEMETRY-0004")
Check.CountingWriter.reset()
ranges = for k <- 1..12, do: (k * 5 - 4)..(k * 5)

answers =
  Check.at_once(
    for range <- Enum.shuffle(ranges ++ ranges ++ ranges) do
      fn -> {range, Check.upload_until_answered(d4.pem, Cpu, range, Check.body(range))} end
    end
  )

accepted =
  for {range, {204, _}} <- answers, uniq: true do
    range
  end

refused = for {range, {status, _}} <- answers, status != 204, do: {range, status}
session = Check.session(Cpu, d4.id)
high_water = accepted |> Enum.map(& &1.last) |> Enum.max()

check.(
  "12 different batches at once: #{length(accepted)} accepted, each stored once, the rest 409",
  Check.stored(Cpu, d4.id) == accepted |> Enum.flat_map(&Enum.to_list/1) |> Enum.sort() and
    Check.CountingWriter.count() == length(accepted) and
    session.batch_count == length(accepted) and
    session.sequence_high_water == high_water and
    Enum.all?(refused, fn {range, status} ->
      status == 409 and (range in accepted or range.first <= high_water)
    end)
)

# -- retried inserts ---------------------------------------------------------
# The node "dies" after ClickHouse took the rows and before the session
# recorded them: the writer stores the batch and then reports a failure.
defmodule Check.LostAnswerWriter do
  @behaviour SootTelemetry.Writer

  @impl true
  def write(batch) do
    :ok = Check.CountingWriter.write(batch)
    {:error, :answer_lost}
  end
end

d5 = enroll.("TELEMETRY-0005")
Check.CountingWriter.reset()
body = Check.body(1..7)
previous_level = Logger.level()
Logger.configure(level: :emergency)
Application.put_env(:soot_telemetry, :writer, Check.LostAnswerWriter)
{status, error} = Check.upload(d5.pem, Cpu, 1..7, body)
Application.put_env(:soot_telemetry, :writer, Check.CountingWriter)

check.(
  "a batch stored but not recorded: 500, rows in ClickHouse, high-water unmoved",
  {status, error["error"]} == {500, "writer_error"} and length(Check.stored(Cpu, d5.id)) == 7 and
    Check.session(Cpu, d5.id).sequence_high_water == 0
)

check.(
  "its retry is inserted again and ClickHouse keeps one copy (deduplication token)",
  Check.upload(d5.pem, Cpu, 1..7, body) == {204, nil} and Check.CountingWriter.count() == 2 and
    Check.stored(Cpu, d5.id) == Enum.to_list(1..7) and
    Check.session(Cpu, d5.id).sequence_high_water == 7
)

# An insert that outlives its claim: the second upload takes the expired
# claim and inserts the same batch while the first is still writing.
defmodule Check.SlowWriter do
  @behaviour SootTelemetry.Writer

  @impl true
  def write(batch) do
    Process.sleep(1_000)
    Check.CountingWriter.write(batch)
  end
end

d6 = enroll.("TELEMETRY-0006")
Check.CountingWriter.reset()
body = Check.body(1..4)
Application.put_env(:soot_telemetry, :writer, Check.SlowWriter)
slow = Task.async(fn -> Check.upload(d6.pem, Cpu, 1..4, body, claim_lease_ms: 50) end)

# Wait until the first upload holds the claim, then until it has expired.
Enum.find(1..2_000, fn _ ->
  Process.sleep(5)

  match?(
    {:ok, [%{claim_token: token}]} when is_binary(token),
    Ash.read(Ash.Query.filter(ingest_session, device_id == ^d6.id), actor: session_writer)
  )
end) || raise "the slow upload never claimed its session"

Process.sleep(100)
Application.put_env(:soot_telemetry, :writer, Check.CountingWriter)
second = Check.upload(d6.pem, Cpu, 1..4, body)
first = Task.await(slow, 30_000)
Logger.configure(level: previous_level)

check.(
  "an insert that outlives its claim: both uploads insert, ClickHouse keeps one copy",
  {first, second} == {{204, nil}, {204, nil}} and Check.CountingWriter.count() == 2 and
    Check.stored(Cpu, d6.id) == Enum.to_list(1..4) and
    Check.session(Cpu, d6.id).sequence_high_water == 4
)

Application.put_env(:soot_telemetry, :writer, SootTelemetry.Writer.ClickHouse)

# -- a stream this VM knows and the next one will not ------------------------
# Its name and module are atoms that only exist while this script runs.
defmodule Check.Probe do
  use SootTelemetry.Stream.Definition

  telemetry_stream do
    name :zz_generated_app_probe
    tenant_scope :per_tenant

    fields do
      field :ts, :timestamp_us, required: true
      field :tenant_id, :string, server_set: true, required: true
      field :device_id, :string, server_set: true, required: true
      field :sequence, :uint64, monotonic: true
      field :load_1m, :float32
    end

    clickhouse do
      order_by [:tenant_id, :device_id, :ts]
    end
  end
end

{:ok, _} = SootTelemetry.Registry.register(Check.Probe)
[%{action: :create}] = SootTelemetry.ClickHouse.Migrator.migrate!([Check.Probe])

check.(
  "a stream registered at runtime takes a batch",
  Check.upload(d1.pem, Check.Probe, 1..2, Check.body(1..2)) == {204, nil} and
    Check.stored(Check.Probe, d1.id) == [1, 2]
)

File.write!(state_file, :erlang.term_to_binary(%{d1: d1}))
