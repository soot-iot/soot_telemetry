defmodule SootTelemetry.Ingest.Device do
  @moduledoc """
  What `SootTelemetry.Plug.Ingest` needs to know about the authenticated
  device, and where it finds it.

  ## The contract

  The plug reads one value from `conn.assigns` — under `:soot_core_device`
  unless the plug's `:device_assign` option names another key — and
  expects a map or struct with:

    * `:id` — the device's stable identity, a UUID string. It must
      survive whatever credential rotation the authentication scheme has
      (a certificate renewal, a new token): sequence high-water marks,
      rate limits and the `device_id` column are keyed on it.
    * `:tenant_id` — the UUID string of the tenant the device belongs
      to, or `nil` when it has none. Fills the `tenant_id` column and
      decides whether the device may write to a `tenant_scope
      :per_tenant` stream.

    * `:state` (optional) — when the value has this key, the device
      must be `:operational`. `SootCore.Device` has it: a bootstrapped
      device may only enroll, and a quarantined or retired one is
      refused. A value without the key is taken as operational.

  Nothing else is read, and the plug does not care how the value got
  there. A `SootCore.Device` (any resource using the
  `SootCore.Resource.Device` extension) satisfies the contract as it is;
  so does a plain `%{id: ..., tenant_id: ...}` map assigned by some
  other authentication plug.

  ## mTLS

  `SootCore.Plug.MTLS.Resolver` assigns `:soot_core_device` from the
  client certificate `AshPki.Plug.MTLS` verified. When the default
  assign is absent the ingest plug runs that resolver itself, so a
  pipeline with only `AshPki.Plug.MTLS` in front of it works too. With a
  custom `:device_assign` nothing is resolved on the plug's behalf.
  """

  @enforce_keys [:id]
  defstruct [:id, :tenant_id]

  @type t :: %__MODULE__{id: String.t(), tenant_id: String.t() | nil}

  @default_assign :soot_core_device

  @doc "The assign the device is read from when `:device_assign` is not given."
  @spec default_assign() :: atom()
  def default_assign, do: @default_assign

  @doc """
  Fetch the authenticated device from the connection.

    * `{:error, :unauthenticated}` — nothing identifies the caller.
    * `{:error, :unknown_device}` — a client certificate was verified
      but no device row matches it.
    * `{:error, {:device_not_operational, state}}` — the device exists
      but is not in the `:operational` state.
    * `{:error, :invalid_device}` — the assigned value does not meet
      the contract.
  """
  @spec fetch(Plug.Conn.t(), keyword()) ::
          {:ok, t()}
          | {:error,
             :unauthenticated
             | :unknown_device
             | :invalid_device
             | {:device_not_operational, atom()}}
  def fetch(%Plug.Conn{} = conn, opts \\ []) do
    key = Keyword.get(opts, :device_assign, @default_assign)

    case conn.assigns do
      %{^key => device} when not is_nil(device) -> from_term(device)
      %{ash_pki_actor: actor} when key == @default_assign and not is_nil(actor) -> resolve(conn)
      _ -> {:error, :unauthenticated}
    end
  end

  @doc "Check a value against the contract."
  @spec from_term(term()) ::
          {:ok, t()} | {:error, :invalid_device | {:device_not_operational, atom()}}
  def from_term(%{id: id} = device) when is_binary(id) and id != "" do
    with :ok <- operational(device) do
      case Map.get(device, :tenant_id) do
        nil ->
          {:ok, %__MODULE__{id: id}}

        tenant_id when is_binary(tenant_id) and tenant_id != "" ->
          {:ok, %__MODULE__{id: id, tenant_id: tenant_id}}

        _ ->
          {:error, :invalid_device}
      end
    end
  end

  def from_term(_), do: {:error, :invalid_device}

  defp operational(%{state: :operational}), do: :ok

  defp operational(%{state: state}) when is_atom(state),
    do: {:error, {:device_not_operational, state}}

  defp operational(%{state: _}), do: {:error, :invalid_device}
  defp operational(_device), do: :ok

  defp resolve(conn) do
    case SootCore.Plug.MTLS.Resolver.call(conn, require_device: :assign_only) do
      %Plug.Conn{assigns: %{@default_assign => device}} when not is_nil(device) ->
        from_term(device)

      _ ->
        {:error, :unknown_device}
    end
  end
end
