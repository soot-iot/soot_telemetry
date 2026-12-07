defmodule SootTelemetry.Ingest.Sequence do
  @moduledoc """
  Replay protection for `SootTelemetry.Plug.Ingest`.

  Every batch carries the sequence numbers of its first and last row
  (`x-sequence-start`, `x-sequence-end`). For each (device, stream) the
  `IngestSession` row remembers the last accepted batch: its start
  (`last_sequence_start`) and its end, the high-water mark
  (`sequence_high_water`).

  ## What a batch `[start, end]` gets

  | batch                                                 | outcome |
  |-------------------------------------------------------|---------|
  | nothing accepted yet, or `start > high-water`         | written whole |
  | `start == last start` and `end == high-water`         | `:duplicate`: acknowledged, nothing written |
  | `start == last start` and `end > high-water`          | rows above the high-water mark are written, the rest dropped |
  | anything else at or below the high-water mark         | `{:sequence_regression, ...}` |

  The second and third rows are a device retrying: it did not see the
  response to a batch the server stored, so it sends the batch again
  from the same start, possibly with rows that accumulated since. A
  retry is recognised by its start alone, which is why a device must
  not change the first sequence number of a batch it has sent until it
  sees a response for it.

  Sequence numbers may have gaps between batches (`start > high-water +
  1`); a device that drops rows it could not send simply moves on.

  ## Atomicity

  Deciding and writing are separated by the insert into the store, which
  can take seconds, so the row is *claimed* first:

    1. `begin/4` reads the row, decides, and for a batch that needs
       writing takes a claim with one conditional update that matches
       only while the high-water mark is unchanged and no other claim is
       alive. Of two concurrent uploads of the same batch exactly one
       gets the claim; the other is told `:upload_in_progress`.
    2. The caller writes the rows, then `commit/2` advances the
       high-water mark and drops the claim, again conditionally on the
       claim still being the caller's. If the write failed, `release/1`
       drops the claim and leaves the mark where it was, so the device's
       retry is written.

  A claim expires after `:claim_lease_ms` (default 60 s) so that a node
  that died between the two steps does not block the device forever. A
  batch whose node died there may or may not have reached the store; the
  retry inserts it again. The same happens when an insert takes longer
  than the lease. `SootTelemetry.Writer.ClickHouse` makes that second
  insert harmless: it sends the batch with a deduplication token, and
  ClickHouse drops an insert whose token it has seen recently (see the
  writer's "Retried inserts"). What remains is a retry that ClickHouse
  cannot recognise: one that arrives after the table's deduplication
  window has moved on, one whose bytes differ from the first attempt
  (the device appended rows or re-encoded the batch), or a table without
  a deduplication log. Only then are rows stored twice.

  ## Data layers

  Correctness rests on the conditional update alone: the data layer
  must apply the filter and the write as one statement, as AshPostgres
  does (`UPDATE ... WHERE`; a row that no longer matches updates
  nothing and the action fails as stale). That holds across any number
  of nodes sharing the database, and no lock is taken.

  `Ash.DataLayer.Ets`, the default, checks the filter and writes in two
  steps. For that data layer only, `begin/4` holds a node-local lock on
  the (device, stream) pair around its read and claim. ETS tables live
  on one node, so that is sufficient there.
  """

  require Logger

  alias Ash.Error.Changes.StaleRecord
  alias SootTelemetry.Ingest.Device

  @default_lease_ms 60_000
  @claim_attempts 3

  @typedoc "A held claim; pass it to `commit/2` or `release/1`."
  @type claim :: %{
          session: struct(),
          token: String.t(),
          sequence_start: non_neg_integer(),
          sequence_end: non_neg_integer(),
          write_after: non_neg_integer() | nil
        }

  @type rejection ::
          {:sequence_regression, %{seen: non_neg_integer(), got: non_neg_integer()}}
          | :upload_in_progress
          | {:session_error, term()}

  @doc """
  Decide what to do with the batch `[seq_start, seq_end]` from `device`
  on `stream` (a `StreamRow`).

    * `{:ok, :duplicate}` — already stored; acknowledge it.
    * `{:ok, {:write, claim}}` — write it, then `commit/2` (or
      `release/1`). When `claim.write_after` is an integer only rows
      with a sequence number above it are new.
    * `{:error, rejection}`.

  Options: `:claim_lease_ms`.
  """
  @spec begin(Device.t(), struct(), non_neg_integer(), non_neg_integer(), keyword()) ::
          {:ok, :duplicate} | {:ok, {:write, claim()}} | {:error, rejection()}
  def begin(%Device{} = device, stream, seq_start, seq_end, opts \\ []) do
    lease_ms = Keyword.get(opts, :claim_lease_ms, @default_lease_ms)

    locked(device, stream, fn ->
      attempt(device, stream, seq_start, seq_end, lease_ms, @claim_attempts)
    end)
  end

  @doc """
  The pure decision: what the batch `[seq_start, seq_end]` means for a
  session row as it stands at `now`.
  """
  @spec decide(map(), non_neg_integer(), non_neg_integer(), DateTime.t()) ::
          :duplicate
          | :write
          | {:write_after, non_neg_integer()}
          | {:error, :upload_in_progress}
          | {:error, {:sequence_regression, map()}}
  def decide(session, seq_start, seq_end, now \\ DateTime.utc_now()) do
    %{sequence_high_water: high_water, last_sequence_start: last_start} = session

    cond do
      claimed?(session, now) -> {:error, :upload_in_progress}
      is_nil(last_start) or seq_start > high_water -> :write
      seq_start == last_start and seq_end == high_water -> :duplicate
      seq_start == last_start and seq_end > high_water -> {:write_after, high_water}
      true -> {:error, {:sequence_regression, %{seen: high_water, got: seq_start}}}
    end
  end

  @doc """
  Record the claimed batch as accepted: the high-water mark becomes its
  end. `bytes` is added to the session's byte counter.
  """
  @spec commit(claim(), non_neg_integer()) :: :ok | {:error, term()}
  def commit(%{session: session, token: token} = claim, bytes) do
    case session_module().commit(session, token, claim.sequence_start, claim.sequence_end, bytes,
           actor: actor()
         ) do
      {:ok, _session} ->
        :ok

      {:error, reason} ->
        # The rows are stored. Losing the claim means the lease ran out
        # while the store was still writing, and another upload may have
        # moved the mark since.
        Logger.warning(fn ->
          "soot_telemetry: batch #{claim.sequence_start}..#{claim.sequence_end} was written " <>
            "but its ingest session could not be advanced: " <> inspect(reason)
        end)

        {:error, reason}
    end
  end

  @doc "Give the claim back without recording a batch."
  @spec release(claim()) :: :ok
  def release(%{session: session, token: token}) do
    case session_module().release(session, token, actor: actor()) do
      {:ok, _session} ->
        :ok

      {:error, reason} ->
        # Stale means the claim is no longer ours to give back.
        stale?(reason) || log_release_failure(reason)
        :ok
    end
  end

  defp log_release_failure(reason) do
    Logger.warning(fn ->
      "soot_telemetry: could not release an ingest session claim: " <> inspect(reason)
    end)
  end

  # ─── claiming ──────────────────────────────────────────────────────────

  defp attempt(_device, _stream, _seq_start, _seq_end, _lease_ms, 0),
    do: {:error, :upload_in_progress}

  defp attempt(device, stream, seq_start, seq_end, lease_ms, attempts) do
    with {:ok, session} <- ensure_session(device, stream) do
      case decide(session, seq_start, seq_end) do
        :duplicate ->
          {:ok, :duplicate}

        {:error, _} = rejection ->
          rejection

        decision ->
          claim(session, decision, {device, stream, seq_start, seq_end, lease_ms, attempts})
      end
    end
  end

  defp claim(session, decision, {device, stream, seq_start, seq_end, lease_ms, attempts}) do
    token = Ash.UUID.generate()

    case session_module().claim(session, token, lease_ms, actor: actor()) do
      {:ok, claimed} ->
        {:ok,
         {:write,
          %{
            session: claimed,
            token: token,
            sequence_start: seq_start,
            sequence_end: seq_end,
            write_after: write_after(decision)
          }}}

      {:error, reason} ->
        if stale?(reason) do
          # Someone else moved the row between our read and our write.
          # Look again.
          attempt(device, stream, seq_start, seq_end, lease_ms, attempts - 1)
        else
          {:error, {:session_error, reason}}
        end
    end
  end

  defp write_after(:write), do: nil
  defp write_after({:write_after, high_water}), do: high_water

  defp claimed?(%{claim_token: token, claim_expires_at: %DateTime{} = expires}, now)
       when is_binary(token),
       do: DateTime.compare(expires, now) == :gt

  defp claimed?(_session, _now), do: false

  defp ensure_session(device, stream) do
    case fetch_session(device, stream) do
      {:ok, session} ->
        {:ok, session}

      :none ->
        case session_module().create(
               device.id,
               device.tenant_id,
               stream.id,
               stream.name,
               DateTime.utc_now(),
               actor: actor()
             ) do
          {:ok, session} -> {:ok, session}
          {:error, reason} -> created_elsewhere(device, stream, reason)
        end
    end
  end

  # Another node can create the row between our read and our insert; the
  # unique (device, stream) identity then refuses ours.
  defp created_elsewhere(device, stream, reason) do
    case fetch_session(device, stream) do
      {:ok, session} -> {:ok, session}
      :none -> {:error, {:session_error, reason}}
    end
  end

  defp fetch_session(device, stream) do
    case session_module().for_device_stream(device.id, stream.id, actor: actor()) do
      {:ok, %_{} = session} -> {:ok, session}
      _ -> :none
    end
  end

  defp locked(device, stream, fun) do
    if Ash.DataLayer.data_layer(session_module()) == Ash.DataLayer.Ets do
      :global.trans({{__MODULE__, device.id, stream.id}, self()}, fun, [node()])
    else
      fun.()
    end
  end

  defp stale?(%StaleRecord{}), do: true
  defp stale?(%{errors: errors}) when is_list(errors), do: Enum.any?(errors, &stale?/1)
  defp stale?(_), do: false

  defp session_module, do: SootTelemetry.ingest_session()
  defp actor, do: SootTelemetry.Actors.system(:ingest_session_writer)
end
