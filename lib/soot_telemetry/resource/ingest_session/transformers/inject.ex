defmodule SootTelemetry.Resource.IngestSession.Transformers.Inject do
  @moduledoc false
  use Spark.Dsl.Transformer

  alias Ash.Resource.Builder
  alias SootTelemetry.IngestSession.Changes
  alias SootTelemetry.Resource.IngestSession.Preparations
  alias Spark.Dsl.Transformer

  @impl true
  def before?(Ash.Resource.Transformers.CachePrimaryKey), do: true
  def before?(_), do: false

  @impl true
  def transform(dsl_state) do
    domain = Transformer.get_persisted(dsl_state, :domain) || domain_from_dsl(dsl_state)

    with {:ok, dsl_state} <- add_attributes(dsl_state),
         {:ok, dsl_state} <- add_identities(dsl_state, domain),
         {:ok, dsl_state} <- add_actions(dsl_state) do
      add_code_interface(dsl_state)
    end
  end

  defp domain_from_dsl(dsl_state) do
    Transformer.get_option(dsl_state, [:resource], :domain)
  end

  # `unsafe_to_atom?` on stream names and modules: they are stored as
  # text, and Ash turns stored text back into an atom only if the atom
  # already exists. In a VM that has not loaded the stream module yet
  # (lazy code loading, or a row whose module was since deleted) it
  # does not, and the whole read fails. These rows are written by
  # `SootTelemetry.Registry` and by admins, never from device input, so
  # the atoms a table can produce are bounded by the streams that were
  # registered.
  defp add_attributes(dsl_state) do
    with {:ok, dsl_state} <- ensure_uuid_primary_key(dsl_state),
         {:ok, dsl_state} <-
           Builder.add_new_attribute(dsl_state, :device_id, :uuid,
             allow_nil?: false,
             public?: true
           ),
         {:ok, dsl_state} <-
           Builder.add_new_attribute(dsl_state, :tenant_id, :uuid, public?: true),
         {:ok, dsl_state} <-
           Builder.add_new_attribute(dsl_state, :stream_id, :uuid,
             allow_nil?: false,
             public?: true
           ),
         {:ok, dsl_state} <-
           Builder.add_new_attribute(dsl_state, :stream_name, :atom,
             constraints: [unsafe_to_atom?: true],
             allow_nil?: false,
             public?: true
           ),
         {:ok, dsl_state} <-
           Builder.add_new_attribute(dsl_state, :opened_at, :utc_datetime_usec, public?: true),
         {:ok, dsl_state} <-
           Builder.add_new_attribute(dsl_state, :last_batch_at, :utc_datetime_usec, public?: true),
         {:ok, dsl_state} <-
           Builder.add_new_attribute(dsl_state, :batch_count, :integer,
             default: 0,
             public?: true
           ),
         {:ok, dsl_state} <-
           Builder.add_new_attribute(dsl_state, :byte_count, :integer, default: 0, public?: true),
         {:ok, dsl_state} <-
           Builder.add_new_attribute(dsl_state, :sequence_high_water, :integer,
             description: "`x-sequence-end` of the last accepted batch.",
             default: 0,
             allow_nil?: false,
             public?: true
           ),
         {:ok, dsl_state} <-
           Builder.add_new_attribute(dsl_state, :last_sequence_start, :integer,
             description:
               "`x-sequence-start` of the last accepted batch; nil until one is accepted.",
             public?: true
           ),
         {:ok, dsl_state} <-
           Builder.add_new_attribute(dsl_state, :claim_token, :string,
             description: "Set while one upload holds the row; see `claim_expires_at`.",
             public?: true
           ),
         {:ok, dsl_state} <-
           Builder.add_new_attribute(dsl_state, :claim_expires_at, :utc_datetime_usec,
             public?: true
           ),
         {:ok, dsl_state} <- Builder.add_new_create_timestamp(dsl_state, :inserted_at) do
      Builder.add_new_update_timestamp(dsl_state, :updated_at)
    end
  end

  defp ensure_uuid_primary_key(dsl_state) do
    if Ash.Resource.Info.attribute(dsl_state, :id) do
      {:ok, dsl_state}
    else
      Builder.add_new_attribute(dsl_state, :id, :uuid,
        primary_key?: true,
        allow_nil?: false,
        public?: true,
        default: &Ash.UUID.generate/0,
        match_other_defaults?: true
      )
    end
  end

  defp add_identities(dsl_state, domain) do
    Builder.add_new_identity(
      dsl_state,
      :one_per_device_stream,
      [:device_id, :stream_id],
      pre_check_with: domain
    )
  end

  defp add_actions(dsl_state) do
    with {:ok, dsl_state} <-
           Builder.add_new_action(dsl_state, :read, :read, primary?: true),
         {:ok, dsl_state} <-
           Builder.add_new_action(dsl_state, :destroy, :destroy, primary?: true, accept: []),
         {:ok, dsl_state} <-
           Builder.add_new_action(dsl_state, :create, :create,
             primary?: true,
             accept: [:device_id, :tenant_id, :stream_id, :stream_name, :opened_at]
           ),
         {:ok, dsl_state} <-
           Builder.add_new_action(dsl_state, :update, :claim,
             description:
               "Take the row for one upload. Stale unless the high-water mark is unchanged and no claim is alive.",
             accept: [],
             require_atomic?: false,
             arguments: [
               Builder.build_action_argument(:token, :string, allow_nil?: false),
               Builder.build_action_argument(:lease_ms, :integer, allow_nil?: false)
             ],
             changes: [Builder.build_action_change(Changes.Claim)]
           ),
         {:ok, dsl_state} <-
           Builder.add_new_action(dsl_state, :update, :commit,
             description:
               "Record an accepted batch and drop the claim. Stale unless the claim is still the caller's.",
             accept: [],
             require_atomic?: false,
             arguments: [
               Builder.build_action_argument(:token, :string, allow_nil?: false),
               Builder.build_action_argument(:sequence_start, :integer, allow_nil?: false),
               Builder.build_action_argument(:sequence_end, :integer, allow_nil?: false),
               Builder.build_action_argument(:bytes, :integer, allow_nil?: false)
             ],
             changes: [Builder.build_action_change(Changes.Commit)]
           ),
         {:ok, dsl_state} <-
           Builder.add_new_action(dsl_state, :update, :release,
             description: "Drop the caller's claim without recording a batch.",
             accept: [],
             require_atomic?: false,
             arguments: [Builder.build_action_argument(:token, :string, allow_nil?: false)],
             changes: [Builder.build_action_change(Changes.Release)]
           ),
         {:ok, dsl_state} <-
           Builder.add_new_action(dsl_state, :read, :for_device_stream,
             arguments: [
               Builder.build_action_argument(:device_id, :uuid, allow_nil?: false),
               Builder.build_action_argument(:stream_id, :uuid, allow_nil?: false)
             ],
             get?: true,
             preparations: [Builder.build_preparation(Preparations.ForDeviceStream)]
           ) do
      Builder.add_new_action(dsl_state, :read, :for_stream,
        arguments: [
          Builder.build_action_argument(:stream_id, :uuid, allow_nil?: false)
        ],
        preparations: [Builder.build_preparation(Preparations.ForStream)]
      )
    end
  end

  defp add_code_interface(dsl_state) do
    with {:ok, dsl_state} <-
           Builder.add_new_interface(dsl_state, :create,
             args: [:device_id, :tenant_id, :stream_id, :stream_name, :opened_at]
           ),
         {:ok, dsl_state} <-
           Builder.add_new_interface(dsl_state, :claim, args: [:token, :lease_ms]),
         {:ok, dsl_state} <-
           Builder.add_new_interface(dsl_state, :commit,
             args: [:token, :sequence_start, :sequence_end, :bytes]
           ),
         {:ok, dsl_state} <- Builder.add_new_interface(dsl_state, :release, args: [:token]),
         {:ok, dsl_state} <-
           Builder.add_new_interface(dsl_state, :for_device_stream,
             args: [:device_id, :stream_id]
           ) do
      Builder.add_new_interface(dsl_state, :for_stream, args: [:stream_id])
    end
  end
end
