defmodule SootTelemetry.IngestSession.Changes do
  @moduledoc """
  The three writes `SootTelemetry.Ingest.Sequence` makes to an
  `IngestSession` row. Each one is a conditional update: it carries a
  filter, and a row that no longer matches it makes the action fail
  with `Ash.Error.Changes.StaleRecord` instead of writing.

    * `Claim` — takes the row for one upload. Matches only while the
      high-water mark is still the one the caller read and no other
      claim is alive.
    * `Commit` — records an accepted batch and drops the claim. Matches
      only while the caller's claim is still the one on the row.
    * `Release` — drops the caller's claim without recording anything.
  """

  defmodule Claim do
    @moduledoc false
    use Ash.Resource.Change
    require Ash.Expr

    @impl true
    def change(changeset, _opts, _context) do
      now = DateTime.utc_now()
      seen = changeset.data.sequence_high_water
      lease_ms = Ash.Changeset.get_argument(changeset, :lease_ms)

      changeset
      |> Ash.Changeset.filter(
        Ash.Expr.expr(
          sequence_high_water == ^seen and
            (is_nil(claim_expires_at) or claim_expires_at <= ^now)
        )
      )
      |> Ash.Changeset.force_change_attributes(%{
        claim_token: Ash.Changeset.get_argument(changeset, :token),
        claim_expires_at: DateTime.add(now, lease_ms, :millisecond)
      })
    end
  end

  defmodule Commit do
    @moduledoc false
    use Ash.Resource.Change
    require Ash.Expr

    @impl true
    def change(changeset, _opts, _context) do
      token = Ash.Changeset.get_argument(changeset, :token)
      data = changeset.data

      changeset
      |> Ash.Changeset.filter(Ash.Expr.expr(claim_token == ^token))
      |> Ash.Changeset.force_change_attributes(%{
        claim_token: nil,
        claim_expires_at: nil,
        last_sequence_start: Ash.Changeset.get_argument(changeset, :sequence_start),
        sequence_high_water: Ash.Changeset.get_argument(changeset, :sequence_end),
        batch_count: (data.batch_count || 0) + 1,
        byte_count: (data.byte_count || 0) + Ash.Changeset.get_argument(changeset, :bytes),
        last_batch_at: DateTime.utc_now()
      })
    end
  end

  defmodule Release do
    @moduledoc false
    use Ash.Resource.Change
    require Ash.Expr

    @impl true
    def change(changeset, _opts, _context) do
      token = Ash.Changeset.get_argument(changeset, :token)

      changeset
      |> Ash.Changeset.filter(Ash.Expr.expr(claim_token == ^token))
      |> Ash.Changeset.force_change_attributes(%{claim_token: nil, claim_expires_at: nil})
    end
  end
end
