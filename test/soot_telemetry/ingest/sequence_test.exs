defmodule SootTelemetry.Ingest.SequenceTest do
  use ExUnit.Case, async: false

  alias SootTelemetry.Ingest.{Device, Sequence}
  alias SootTelemetry.{IngestSession, Registry}
  alias SootTelemetry.Test.Factories
  alias SootTelemetry.Test.Fixtures.Vibration

  @now ~U[2026-05-01 12:00:00.000000Z]

  defp row(overrides \\ []) do
    Map.merge(
      %{
        sequence_high_water: 0,
        last_sequence_start: nil,
        claim_token: nil,
        claim_expires_at: nil
      },
      Map.new(overrides)
    )
  end

  describe "decide/4" do
    test "nothing accepted yet: anything is new" do
      assert Sequence.decide(row(), 0, 0, @now) == :write
      assert Sequence.decide(row(), 1, 5, @now) == :write
      assert Sequence.decide(row(), 1_000, 1_005, @now) == :write
    end

    test "after a batch 10..20" do
      last = row(sequence_high_water: 20, last_sequence_start: 10)
      regression = fn start -> {:error, {:sequence_regression, %{seen: 20, got: start}}} end

      table = [
        # new batches, with or without a gap
        {21..30, :write},
        {25..25, :write},
        # the same batch again
        {10..20, :duplicate},
        # the same batch with rows appended
        {10..21, {:write_after, 20}},
        {10..500, {:write_after, 20}},
        # the same start but shorter: not something a retry produces
        {10..19, regression.(10)},
        {10..10, regression.(10)},
        # anything else at or below the mark
        {0..9, regression.(0)},
        {5..20, regression.(5)},
        {5..25, regression.(5)},
        {11..20, regression.(11)},
        {11..30, regression.(11)},
        {20..20, regression.(20)},
        {20..30, regression.(20)}
      ]

      for {range, expected} <- table do
        assert Sequence.decide(last, range.first, range.last, @now) == expected,
               "batch #{inspect(range)}"
      end
    end

    test "a single-row batch and its retry" do
      last = row(sequence_high_water: 7, last_sequence_start: 7)
      assert Sequence.decide(last, 7, 7, @now) == :duplicate
      assert Sequence.decide(last, 7, 9, @now) == {:write_after, 7}
      assert Sequence.decide(last, 8, 8, @now) == :write
    end

    test "a live claim wins over everything; an expired one is ignored" do
      live = row(claim_token: "t", claim_expires_at: DateTime.add(@now, 1, :second))
      assert Sequence.decide(live, 1, 3, @now) == {:error, :upload_in_progress}

      held = %{live | sequence_high_water: 3, last_sequence_start: 1}
      assert Sequence.decide(held, 1, 3, @now) == {:error, :upload_in_progress}

      expired = row(claim_token: "t", claim_expires_at: DateTime.add(@now, -1, :second))
      assert Sequence.decide(expired, 1, 3, @now) == :write
    end
  end

  describe "begin/5, commit/2, release/1" do
    setup do
      Factories.reset!()
      {:ok, %{stream: stream}} = Registry.register(Vibration)
      device = %Device{id: Ash.UUID.generate(), tenant_id: Ash.UUID.generate()}
      {:ok, stream: stream, device: device}
    end

    defp session(ctx) do
      {:ok, session} =
        IngestSession.for_device_stream(ctx.device.id, ctx.stream.id, authorize?: false)

      session
    end

    test "the first batch creates the session and claims it", ctx do
      assert {:ok, {:write, claim}} = Sequence.begin(ctx.device, ctx.stream, 1, 3)
      assert claim.write_after == nil
      assert {claim.sequence_start, claim.sequence_end} == {1, 3}
      assert session(ctx).claim_token == claim.token

      assert {:error, :upload_in_progress} = Sequence.begin(ctx.device, ctx.stream, 1, 3)
      assert {:error, :upload_in_progress} = Sequence.begin(ctx.device, ctx.stream, 4, 6)

      assert :ok = Sequence.commit(claim, 100)
      assert %{sequence_high_water: 3, last_sequence_start: 1, claim_token: nil} = session(ctx)

      assert {:ok, :duplicate} = Sequence.begin(ctx.device, ctx.stream, 1, 3)
    end

    test "release leaves the mark so the retry is written", ctx do
      {:ok, {:write, claim}} = Sequence.begin(ctx.device, ctx.stream, 1, 3)
      assert :ok = Sequence.release(claim)
      assert :ok = Sequence.release(claim)

      assert {:ok, {:write, again}} = Sequence.begin(ctx.device, ctx.stream, 1, 3)
      assert again.write_after == nil
    end

    test "an extended retry keeps the original start on record", ctx do
      {:ok, {:write, first}} = Sequence.begin(ctx.device, ctx.stream, 1, 3)
      :ok = Sequence.commit(first, 10)

      assert {:ok, {:write, %{write_after: 3} = extended}} =
               Sequence.begin(ctx.device, ctx.stream, 1, 5)

      :ok = Sequence.commit(extended, 10)
      assert %{sequence_high_water: 5, last_sequence_start: 1} = session(ctx)
      assert {:ok, :duplicate} = Sequence.begin(ctx.device, ctx.stream, 1, 5)
      assert {:ok, {:write, %{write_after: 5}}} = Sequence.begin(ctx.device, ctx.stream, 1, 6)
    end

    test "many processes claiming at once: exactly one gets it", ctx do
      results =
        1..50
        |> Task.async_stream(fn _ -> Sequence.begin(ctx.device, ctx.stream, 1, 3) end,
          max_concurrency: 50
        )
        |> Enum.map(fn {:ok, result} -> result end)

      assert [{:ok, {:write, claim}}] = Enum.filter(results, &match?({:ok, _}, &1))
      assert Enum.count(results, &(&1 == {:error, :upload_in_progress})) == 49
      assert session(ctx).claim_token == claim.token
    end

    test "a claim whose lease ran out can be taken over, and then cannot commit", ctx do
      {:ok, {:write, stuck}} = Sequence.begin(ctx.device, ctx.stream, 1, 3, claim_lease_ms: 1)
      Process.sleep(5)

      {:ok, {:write, taken}} = Sequence.begin(ctx.device, ctx.stream, 1, 3)
      assert :ok = Sequence.commit(taken, 10)

      assert {:error, _} =
               ExUnit.CaptureLog.with_log(fn -> Sequence.commit(stuck, 10) end) |> elem(0)

      assert %{sequence_high_water: 3, batch_count: 1} = session(ctx)
    end
  end
end
