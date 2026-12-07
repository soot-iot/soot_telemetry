defmodule SootTelemetry.IngestSessionTest do
  use ExUnit.Case, async: false

  alias SootTelemetry.IngestSession
  alias SootTelemetry.Test.Factories

  setup do
    Factories.reset!()

    device_id = Ecto.UUID.generate()
    tenant_id = Ecto.UUID.generate()
    stream_id = Ecto.UUID.generate()

    {:ok, session} =
      IngestSession.create(
        device_id,
        tenant_id,
        stream_id,
        :vibration,
        DateTime.utc_now(),
        authorize?: false
      )

    {:ok, %{session: session, device_id: device_id, stream_id: stream_id, tenant_id: tenant_id}}
  end

  describe "create" do
    test "fills the audited fields and zeroes counters", ctx do
      assert ctx.session.device_id == ctx.device_id
      assert ctx.session.tenant_id == ctx.tenant_id
      assert ctx.session.stream_id == ctx.stream_id
      assert ctx.session.stream_name == :vibration
      assert ctx.session.batch_count == 0
      assert ctx.session.byte_count == 0
      assert ctx.session.sequence_high_water == 0
    end

    test "rejects a duplicate (device_id, stream_id) pair", ctx do
      assert {:error, %Ash.Error.Invalid{}} =
               IngestSession.create(
                 ctx.device_id,
                 ctx.tenant_id,
                 ctx.stream_id,
                 :vibration,
                 DateTime.utc_now(),
                 authorize?: false
               )
    end
  end

  describe "claim / commit / release" do
    defp stale?({:error, %{errors: errors}}),
      do: Enum.any?(errors, &match?(%Ash.Error.Changes.StaleRecord{}, &1))

    defp stale?(_), do: false

    test "claim marks the row and commit records the batch", ctx do
      {:ok, claimed} = IngestSession.claim(ctx.session, "token-a", 60_000, authorize?: false)
      assert claimed.claim_token == "token-a"
      assert DateTime.compare(claimed.claim_expires_at, DateTime.utc_now()) == :gt
      assert claimed.sequence_high_water == 0

      {:ok, committed} = IngestSession.commit(claimed, "token-a", 5, 9, 64, authorize?: false)
      assert committed.claim_token == nil
      assert committed.claim_expires_at == nil
      assert committed.last_sequence_start == 5
      assert committed.sequence_high_water == 9
      assert committed.batch_count == 1
      assert committed.byte_count == 64
      assert committed.last_batch_at != nil
    end

    test "a live claim cannot be taken by someone else", ctx do
      {:ok, _} = IngestSession.claim(ctx.session, "token-a", 60_000, authorize?: false)
      assert stale?(IngestSession.claim(ctx.session, "token-b", 60_000, authorize?: false))
    end

    test "an expired claim can", ctx do
      {:ok, _} = IngestSession.claim(ctx.session, "token-a", 1, authorize?: false)
      Process.sleep(5)
      assert {:ok, taken} = IngestSession.claim(ctx.session, "token-b", 60_000, authorize?: false)
      assert taken.claim_token == "token-b"

      # ... and the first holder can no longer commit or release.
      assert stale?(IngestSession.commit(taken, "token-a", 1, 3, 10, authorize?: false))
      assert stale?(IngestSession.release(taken, "token-a", authorize?: false))
    end

    test "a claim taken from a stale read of the high-water mark is refused", ctx do
      {:ok, claimed} = IngestSession.claim(ctx.session, "token-a", 60_000, authorize?: false)
      {:ok, _} = IngestSession.commit(claimed, "token-a", 1, 3, 10, authorize?: false)

      # `ctx.session` still says the mark is 0.
      assert stale?(IngestSession.claim(ctx.session, "token-b", 60_000, authorize?: false))
    end

    test "release drops the claim and leaves the counters alone", ctx do
      {:ok, claimed} = IngestSession.claim(ctx.session, "token-a", 60_000, authorize?: false)
      {:ok, released} = IngestSession.release(claimed, "token-a", authorize?: false)

      assert released.claim_token == nil
      assert released.sequence_high_water == 0
      assert released.last_sequence_start == nil
      assert released.batch_count == 0
      assert {:ok, _} = IngestSession.claim(released, "token-b", 60_000, authorize?: false)
    end
  end

  describe "for_device_stream" do
    test "returns the matching session", ctx do
      assert {:ok, %IngestSession{id: id}} =
               IngestSession.for_device_stream(ctx.device_id, ctx.stream_id, authorize?: false)

      assert id == ctx.session.id
    end

    test "returns {:error, _} when no match", _ctx do
      assert {:error, _} =
               IngestSession.for_device_stream(
                 Ecto.UUID.generate(),
                 Ecto.UUID.generate(),
                 authorize?: false
               )
    end
  end

  describe "for_stream" do
    test "returns every session for a stream", ctx do
      other_device = Ecto.UUID.generate()

      {:ok, _} =
        IngestSession.create(
          other_device,
          ctx.tenant_id,
          ctx.stream_id,
          :vibration,
          DateTime.utc_now(),
          authorize?: false
        )

      {:ok, sessions} = IngestSession.for_stream(ctx.stream_id, authorize?: false)
      assert length(sessions) == 2
    end
  end
end
