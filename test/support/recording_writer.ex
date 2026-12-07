defmodule SootTelemetry.Test.RecordingWriter do
  @moduledoc """
  A `SootTelemetry.Writer` for tests: every batch is appended to an
  Agent, after running the optional hook installed with `install/1`
  (which may sleep, or return an error instead of `:ok`).
  """
  @behaviour SootTelemetry.Writer

  use Agent

  def start_link(_opts \\ []) do
    Agent.start_link(fn -> %{batches: [], hook: nil} end, name: __MODULE__)
  end

  @doc "Make this the configured writer for the calling test."
  def install(hook \\ nil) do
    previous = Application.get_env(:soot_telemetry, :writer)
    ExUnit.Callbacks.start_supervised!(__MODULE__)
    Agent.update(__MODULE__, &%{&1 | hook: hook})
    Application.put_env(:soot_telemetry, :writer, __MODULE__)

    ExUnit.Callbacks.on_exit(fn ->
      if previous,
        do: Application.put_env(:soot_telemetry, :writer, previous),
        else: Application.delete_env(:soot_telemetry, :writer)
    end)

    :ok
  end

  @doc "Replace the hook."
  def hook(fun), do: Agent.update(__MODULE__, &%{&1 | hook: fun})

  @doc "Batches written so far, oldest first."
  def batches, do: Agent.get(__MODULE__, &Enum.reverse(&1.batches))

  @impl true
  def write(batch) do
    result =
      case Agent.get(__MODULE__, & &1.hook) do
        nil -> :ok
        hook -> hook.(batch)
      end

    if result == :ok, do: Agent.update(__MODULE__, &%{&1 | batches: [batch | &1.batches]})
    result
  end
end
