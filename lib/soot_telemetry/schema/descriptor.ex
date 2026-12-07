defmodule SootTelemetry.Schema.Descriptor do
  @moduledoc """
  Reads a stored schema descriptor (`SootTelemetry.Schema.descriptor`,
  as built by `SootTelemetry.Schema.Fingerprint.descriptor/1`).

  A descriptor arrives with atom keys and values (the ETS data layer
  keeps the terms as written) or with string keys and values (a JSON
  column). `fields/1` reads both into one shape. Field names stay
  strings, so a stored descriptor never has to exist as atoms in this
  VM.
  """

  alias SootTelemetry.Stream.Field

  @typedoc "One field of a descriptor."
  @type field :: %{
          name: String.t(),
          type: Field.type(),
          required: boolean(),
          dictionary: boolean(),
          server_set: boolean(),
          monotonic: boolean()
        }

  @doc "The descriptor's fields, in declaration order."
  @spec fields(term()) ::
          {:ok, [field(), ...]}
          | {:error, :invalid_descriptor | {:invalid_descriptor_field, term()}}
  def fields(descriptor) do
    case get(descriptor, :fields) do
      [_ | _] = raw_fields -> normalise(raw_fields, [])
      _ -> {:error, :invalid_descriptor}
    end
  end

  @doc "The tenant scope recorded in the descriptor (`:per_tenant` when absent)."
  @spec tenant_scope(term()) :: :per_tenant | :shared
  def tenant_scope(descriptor) do
    if to_string(get(descriptor, :tenant_scope)) == "shared", do: :shared, else: :per_tenant
  end

  defp normalise([], acc), do: {:ok, Enum.reverse(acc)}

  defp normalise([raw | rest], acc) do
    with {:ok, field} <- field(raw), do: normalise(rest, [field | acc])
  end

  defp field(raw) when is_map(raw) do
    name = get(raw, :name)
    type = known_type(get(raw, :type))

    if name in [nil, ""] or is_nil(type) do
      {:error, {:invalid_descriptor_field, raw}}
    else
      {:ok,
       %{
         name: to_string(name),
         type: type,
         required: get(raw, :required) == true,
         dictionary: get(raw, :dictionary) == true,
         server_set: get(raw, :server_set) == true,
         monotonic: get(raw, :monotonic) == true
       }}
    end
  end

  defp field(raw), do: {:error, {:invalid_descriptor_field, raw}}

  defp known_type(type) do
    wanted = to_string(type)
    Enum.find(Field.types(), &(Atom.to_string(&1) == wanted))
  end

  defp get(map, key) when is_map(map) do
    case Map.fetch(map, key) do
      {:ok, value} -> value
      :error -> Map.get(map, Atom.to_string(key))
    end
  end

  defp get(_, _), do: nil
end
