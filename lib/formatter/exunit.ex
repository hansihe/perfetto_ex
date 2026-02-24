defmodule Perfetto.ExUnitFormatter do
  @moduledoc """
  An ExUnit formatter that emits a Perfetto trace of the test run.

  ## Usage

      mix test --formatter Perfetto.ExUnitFormatter

  Or add to your ExUnit configuration in `test/test_helper.exs`:

      ExUnit.start(formatters: [ExUnit.CLIFormatter, Perfetto.ExUnitFormatter])

  The output can be loaded directly into https://ui.perfetto.dev/

  ## Configuration

  Environment variables (highest priority):

    * `PERFETTO_OUTPUT` - full output file path, skips auto-generated name
    * `PERFETTO_OUTPUT_PREFIX` - prefix for the auto-generated file name
    * `PERFETTO_TRACE_CALLS` - comma-separated list of MFAs to trace,
      e.g. `"Process.sleep/1,:timer.sleep/1"`

  Application config (fallback):

      config :perfetto, Perfetto.ExUnitFormatter,
        output_prefix: "exunit_trace_",
        trace_calls: [{Process, :sleep, 1}, {:timer, :sleep, 1}]
  """

  use GenServer

  require Logger

  alias Perfetto.ExUnitFormatter.Writer

  @default_output_prefix "exunit_trace_"
  @suite_track_uuid 1000

  @impl true
  def init(_opts) do
    {:ok,
     %{
       test_states: %{},
       writer: nil,
       output_path: nil
     }}
  end

  @impl true
  def handle_cast({:suite_started, _opts}, state) do
    mono = now()
    real = System.os_time(:nanosecond)
    offset = real - mono

    trace_config = read_trace_config()
    path = output_path()
    suite_name = "ExUnit: " <> project_name()

    {:ok, writer} =
      Writer.start_link(
        output_path: path,
        realtime_offset: offset,
        suite_track_uuid: @suite_track_uuid,
        suite_name: suite_name,
        trace_config: trace_config
      )

    {:noreply,
     %{
       state
       | test_states: %{},
         writer: writer,
         output_path: path
     }}
  end

  def handle_cast({:module_started, _test_module}, state) do
    # Module discovery is now handled by Writer via Runner traces
    {:noreply, state}
  end

  def handle_cast({:module_finished, test_module}, state) do
    module_name = test_module.name

    # Collect test_states for this module, send to writer
    module_test_states =
      for {{mod, _name} = key, test_state} <- state.test_states,
          mod == module_name,
          into: %{},
          do: {key, test_state}

    Writer.flush_module(state.writer, %{
      module_name: module_name,
      test_states: module_test_states
    })

    # Clean up test_states for this module
    flushed_keys = Map.keys(module_test_states)
    cleaned_test_states = Map.drop(state.test_states, flushed_keys)

    {:noreply, %{state | test_states: cleaned_test_states}}
  end

  def handle_cast({:test_started, _test}, state) do
    {:noreply, state}
  end

  def handle_cast({:test_finished, test}, state) do
    key = {test.module, test.name}
    test_states = Map.put(state.test_states, key, test.state)
    {:noreply, %{state | test_states: test_states}}
  end

  def handle_cast({:suite_finished, _times_us}, state) do
    suite_name = "ExUnit: " <> project_name()

    {:ok, output_path} =
      Writer.flush_suite(state.writer, %{
        suite_name: suite_name
      })

    IO.puts("\nPerfetto trace written to #{output_path}")
    {:noreply, %{state | writer: nil}}
  end

  def handle_cast(_msg, state) do
    {:noreply, state}
  end

  @impl true
  def handle_info(_msg, state) do
    {:noreply, state}
  end

  @impl true
  def terminate(_reason, _state), do: :ok

  # --- Configuration ---

  defp read_trace_config do
    case System.get_env("PERFETTO_TRACE_CALLS") do
      nil -> app_config_trace_calls()
      "" -> []
      env -> parse_trace_calls_env(env)
    end
  end

  defp app_config_trace_calls do
    Application.get_env(:perfetto, __MODULE__, [])
    |> Keyword.get(:trace_calls, [])
  end

  @doc false
  def parse_trace_calls_env(env) do
    env
    |> String.split(",", trim: true)
    |> Enum.map(&String.trim/1)
    |> Enum.flat_map(fn entry ->
      case parse_mfa(entry) do
        {:ok, mfa} -> [mfa]
        :error ->
          Logger.warning("Perfetto: ignoring invalid trace_calls entry: #{inspect(entry)}")
          []
      end
    end)
  end

  defp parse_mfa(entry) do
    case Regex.run(~r/^(.+)\/(\d+)$/, entry) do
      [_, mod_fun, arity_str] ->
        arity = String.to_integer(arity_str)
        parse_mod_fun(mod_fun, arity)

      _ ->
        :error
    end
  end

  defp parse_mod_fun(mod_fun, arity) do
    case Regex.run(~r/^:(\w+)\.(\w+)$/, mod_fun) do
      [_, erlang_mod, fun] ->
        {:ok, {String.to_atom(erlang_mod), String.to_atom(fun), arity}}

      _ ->
        parts = String.split(mod_fun, ".")

        if length(parts) >= 2 do
          {fun_str, mod_parts} = List.pop_at(parts, -1)
          mod_str = Enum.join(mod_parts, ".")
          module = Module.concat([mod_str])
          {:ok, {module, String.to_atom(fun_str), arity}}
        else
          :error
        end
    end
  end

  # --- Helpers ---

  defp output_path do
    cond do
      path = System.get_env("PERFETTO_OUTPUT") -> path
      prefix = System.get_env("PERFETTO_OUTPUT_PREFIX") -> auto_path(prefix)
      true -> auto_path(app_config_prefix())
    end
  end

  defp auto_path(prefix) do
    prefix <> project_name() <> "_" <> timestamp_suffix() <> ".pftrace"
  end

  defp app_config_prefix do
    Application.get_env(:perfetto, __MODULE__, [])
    |> Keyword.get(:output_prefix, @default_output_prefix)
  end

  defp now, do: System.monotonic_time(:nanosecond)

  defp project_name do
    case Mix.Project.get() do
      nil -> "unknown"
      mod -> mod.project()[:app] |> Atom.to_string()
    end
  end

  defp timestamp_suffix do
    {{y, mo, d}, {h, mi, s}} = :calendar.local_time()
    :io_lib.format("~4..0B~2..0B~2..0B_~2..0B~2..0B~2..0B", [y, mo, d, h, mi, s])
    |> IO.iodata_to_binary()
  end
end
