defmodule SootTelemetry.Stream.Transformers.ValidateStream do
  @moduledoc """
  Compile-time checks for a `telemetry_stream` declaration.

  This is a transformer rather than a verifier, although it changes
  nothing, because Spark reports verifier errors as warnings and a
  stream that fails these checks must not compile.

  Everything rejected here would otherwise surface later as a ClickHouse
  error (an illegal `CREATE TABLE`) or as a flag that silently does
  nothing:

    * field names are unique and at least one field is device-supplied;
    * `server_set: true` is only allowed on the columns the writer can
      fill — `:tenant_id` and `:device_id` (`:string`) and `:ingest_ts`
      (a timestamp);
    * a field named `:tenant_id` or `:device_id` must be
      `server_set: true`: identity comes from the authenticated device,
      never from the request body;
    * a `tenant_scope :per_tenant` stream declares
      `field :tenant_id, :string, server_set: true, required: true` and
      lists `:tenant_id` first in `clickhouse order_by`, so every row
      belongs to exactly one tenant and tenant-filtered reads use the
      primary index; a `tenant_scope :shared` stream may declare
      `:tenant_id`, but not as `required` (a device without a tenant
      may write to it);
    * `dictionary: true` is only allowed on `:string` / `:binary`
      (ClickHouse refuses `LowCardinality` over small fixed-width types
      by default);
    * at most one field is `monotonic: true`, and it is a
      device-supplied integer column;
    * every `clickhouse order_by` column is a declared field with
      `required: true` (ClickHouse refuses nullable sorting keys by
      default);
    * `retention` is a single `days:` / `months:` / `years:` pair with a
      positive integer, and — unless `clickhouse ttl` is given — the
      stream has a `:ts` timestamp or date column for the derived TTL
      to refer to.
  """

  use Spark.Dsl.Transformer

  alias Spark.Dsl.Transformer
  alias Spark.Error.DslError

  @timestamp_types [:timestamp_us, :timestamp_ms, :timestamp_s]
  @server_set_types %{
    tenant_id: [:string],
    device_id: [:string],
    ingest_ts: @timestamp_types
  }
  @identity_fields [:tenant_id, :device_id]
  @integer_types [:int8, :int16, :int32, :int64, :uint8, :uint16, :uint32, :uint64]
  @dictionary_types [:string, :binary]
  @retention_units [:days, :months, :years]

  @impl true
  def transform(dsl_state) do
    with :ok <- validate(dsl_state), do: {:ok, dsl_state}
  end

  defp validate(dsl_state) do
    module = Transformer.get_persisted(dsl_state, :module)
    fields = Transformer.get_entities(dsl_state, [:telemetry_stream, :fields])
    order_by = Transformer.get_option(dsl_state, [:telemetry_stream, :clickhouse], :order_by, [])
    ttl = Transformer.get_option(dsl_state, [:telemetry_stream, :clickhouse], :ttl)
    retention = Transformer.get_option(dsl_state, [:telemetry_stream], :retention, [])
    scope = Transformer.get_option(dsl_state, [:telemetry_stream], :tenant_scope, :per_tenant)

    with :ok <- unique_names(fields, module),
         :ok <- client_fields(fields, module),
         :ok <- each(fields, &server_set(&1, module)),
         :ok <- each(fields, &identity(&1, module)),
         :ok <- each(fields, &dictionary(&1, module)),
         :ok <- single_monotonic(fields, module),
         :ok <- each(order_by, &order_by_column(&1, fields, module)),
         :ok <- tenant_scope(scope, fields, order_by, module) do
      retention(retention, ttl, fields, module)
    end
  end

  defp each(items, fun) do
    Enum.reduce_while(items, :ok, fn item, :ok ->
      case fun.(item) do
        :ok -> {:cont, :ok}
        error -> {:halt, error}
      end
    end)
  end

  defp unique_names(fields, module) do
    names = Enum.map(fields, & &1.name)

    case names -- Enum.uniq(names) do
      [] ->
        :ok

      [dup | _] ->
        error(module, [:fields, dup], "field #{inspect(dup)} is declared more than once")
    end
  end

  defp client_fields(fields, module) do
    if Enum.any?(fields, &(not &1.server_set)) do
      :ok
    else
      error(module, [:fields], "a stream needs at least one field that is not `server_set: true`")
    end
  end

  defp server_set(%{server_set: false}, _module), do: :ok

  defp server_set(%{name: name, type: type}, module) do
    case Map.fetch(@server_set_types, name) do
      {:ok, types} ->
        if type in types do
          :ok
        else
          error(
            module,
            [:fields, name],
            "server_set field #{inspect(name)} must have type #{Enum.map_join(types, " or ", &inspect/1)}, got #{inspect(type)}"
          )
        end

      :error ->
        error(
          module,
          [:fields, name],
          "`server_set: true` is only supported on :tenant_id, :device_id and :ingest_ts; " <>
            "the writer has no value to put in #{inspect(name)}"
        )
    end
  end

  defp identity(%{name: name, server_set: false}, module) when name in @identity_fields do
    error(
      module,
      [:fields, name],
      "#{inspect(name)} must be declared `server_set: true`: it is filled from the " <>
        "authenticated device, and a value taken from the request body could be forged"
    )
  end

  defp identity(_field, _module), do: :ok

  defp dictionary(%{dictionary: true, name: name, type: type}, module)
       when type not in @dictionary_types do
    error(
      module,
      [:fields, name],
      "`dictionary: true` is only supported on :string and :binary fields, " <>
        "#{inspect(name)} is #{inspect(type)}"
    )
  end

  defp dictionary(_field, _module), do: :ok

  defp single_monotonic(fields, module) do
    case Enum.filter(fields, & &1.monotonic) do
      [_, second | _] ->
        error(module, [:fields, second.name], "only one field may be `monotonic: true`")

      [%{name: name, server_set: true}] ->
        error(
          module,
          [:fields, name],
          "the `monotonic: true` field carries the device's sequence numbers and " <>
            "cannot be `server_set: true`"
        )

      [%{name: name, type: type}] when type not in @integer_types ->
        error(
          module,
          [:fields, name],
          "the `monotonic: true` field must be an integer column, " <>
            "#{inspect(name)} is #{inspect(type)}"
        )

      _ ->
        :ok
    end
  end

  defp tenant_scope(:per_tenant, fields, order_by, module) do
    case Enum.find(fields, &(&1.name == :tenant_id)) do
      %{server_set: true, required: true} ->
        if List.first(order_by) == :tenant_id do
          :ok
        else
          error(
            module,
            [:clickhouse, :order_by],
            "a `tenant_scope :per_tenant` stream must list :tenant_id first in `order_by`, " <>
              "got #{inspect(order_by)}"
          )
        end

      _ ->
        error(
          module,
          [:fields],
          "a `tenant_scope :per_tenant` stream must declare " <>
            "`field :tenant_id, :string, server_set: true, required: true`; " <>
            "use `tenant_scope :shared` for a stream that is not divided by tenant"
        )
    end
  end

  defp tenant_scope(:shared, fields, _order_by, module) do
    case Enum.find(fields, &(&1.name == :tenant_id)) do
      %{required: true} ->
        error(
          module,
          [:fields, :tenant_id],
          "a `tenant_scope :shared` stream accepts devices that have no tenant, so " <>
            ":tenant_id cannot be `required: true`"
        )

      _ ->
        :ok
    end
  end

  defp order_by_column(column, fields, module) do
    case Enum.find(fields, &(&1.name == column)) do
      nil ->
        error(
          module,
          [:clickhouse, :order_by],
          "order_by column #{inspect(column)} is not a declared field"
        )

      %{required: false} ->
        error(
          module,
          [:clickhouse, :order_by],
          "order_by column #{inspect(column)} must be declared `required: true`; " <>
            "ClickHouse does not allow nullable sorting-key columns"
        )

      _ ->
        :ok
    end
  end

  defp retention([], _ttl, _fields, _module), do: :ok

  defp retention([{unit, n}], ttl, fields, module)
       when unit in @retention_units and is_integer(n) and n > 0 do
    ts = Enum.find(fields, &(&1.name == :ts))

    cond do
      is_binary(ttl) ->
        :ok

      ts && ts.type in [:date32 | @timestamp_types] ->
        :ok

      true ->
        error(
          module,
          [:retention],
          "retention is compiled to a TTL on the `ts` column; declare a :ts timestamp field " <>
            "or set `clickhouse ttl` explicitly"
        )
    end
  end

  defp retention(other, _ttl, _fields, module) do
    error(
      module,
      [:retention],
      "retention must be a single `days:`, `months:` or `years:` pair with a positive integer, got #{inspect(other)}"
    )
  end

  defp error(module, path, message) do
    {:error,
     DslError.exception(module: module, path: [:telemetry_stream | path], message: message)}
  end
end
