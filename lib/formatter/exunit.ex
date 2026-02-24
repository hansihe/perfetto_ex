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

  @default_output_prefix "exunit_trace_"
  @suite_track_uuid 1000
  @module_track_uuid_start 2000
  @trace_fallback_uuid 999

  @impl true
  def init(_opts) do
    trace_config = read_trace_config()

    {:ok,
     %{
       start_ts: nil,
       end_ts: nil,
       realtime_offset: nil,
       modules: %{},
       tests: %{},
       next_uuid: @module_track_uuid_start,
       pending_tests: %{},
       trace_config: trace_config,
       call_stacks: %{},
       completed_traces: []
     }}
  end

  @impl true
  def handle_cast({:suite_started, _opts}, state) do
    mono = now()
    real = System.os_time(:nanosecond)

    state = %{
      state
      | start_ts: mono,
        end_ts: nil,
        realtime_offset: real - mono,
        modules: %{},
        tests: %{},
        next_uuid: @module_track_uuid_start,
        pending_tests: %{},
        call_stacks: %{},
        completed_traces: []
    }

    state = setup_tracing(state)
    {:noreply, state}
  end

  def handle_cast({:module_started, test_module}, state) do
    uuid = state.next_uuid

    modules =
      Map.put(state.modules, test_module.name, %{start_ts: now(), end_ts: nil, uuid: uuid})

    {:noreply, %{state | modules: modules, next_uuid: uuid + 1}}
  end

  def handle_cast({:module_finished, test_module}, state) do
    modules =
      case Map.get(state.modules, test_module.name) do
        nil -> state.modules
        info -> Map.put(state.modules, test_module.name, %{info | end_ts: now()})
      end

    {:noreply, %{state | modules: modules}}
  end

  def handle_cast({:test_started, test}, state) do
    pending = Map.put(state.pending_tests, {test.module, test.name}, now())
    {:noreply, %{state | pending_tests: pending}}
  end

  def handle_cast({:test_finished, test}, state) do
    key = {test.module, test.name}
    {start_ts, pending} = Map.pop(state.pending_tests, key)

    if start_ts do
      test_data = %{start_ts: start_ts, end_ts: now(), state: test.state}
      tests = Map.put(state.tests, key, test_data)
      {:noreply, %{state | tests: tests, pending_tests: pending}}
    else
      {:noreply, %{state | pending_tests: pending}}
    end
  end

  def handle_cast({:suite_finished, _times_us}, state) do
    teardown_tracing(state)
    state = %{state | end_ts: now()}
    packets = generate_packets(state)
    {:ok, iodata} = Perfetto.encode(packets)
    output_path = output_path()
    File.write!(output_path, iodata)
    IO.puts("\nPerfetto trace written to #{output_path}")
    {:noreply, state}
  end

  def handle_cast(_msg, state) do
    {:noreply, state}
  end

  # --- Trace message handling ---

  @impl true
  def handle_info(
        {:trace_ts, pid, :call, {m, f, args}, stacktrace, ts},
        state
      ) do
    entry = %{
      mfa: {m, f, length(args)},
      start_ts: System.convert_time_unit(ts, :native, :nanosecond),
      stacktrace: stacktrace
    }

    call_stacks = Map.update(state.call_stacks, pid, [entry], &[entry | &1])
    {:noreply, %{state | call_stacks: call_stacks}}
  end

  def handle_info(
        {:trace_ts, pid, :return_from, {m, f, arity}, _result, ts},
        state
      ) do
    end_ts = System.convert_time_unit(ts, :native, :nanosecond)

    case Map.get(state.call_stacks, pid, []) do
      [%{mfa: {^m, ^f, ^arity}} = entry | rest] ->
        completed = %{
          mfa: entry.mfa,
          start_ts: entry.start_ts,
          end_ts: end_ts,
          pid: pid,
          stacktrace: entry.stacktrace
        }

        call_stacks = Map.put(state.call_stacks, pid, rest)
        completed_traces = [completed | state.completed_traces]
        {:noreply, %{state | call_stacks: call_stacks, completed_traces: completed_traces}}

      _ ->
        {:noreply, state}
    end
  end

  def handle_info(_msg, state) do
    {:noreply, state}
  end

  # --- Tracing setup/teardown ---

  defp setup_tracing(%{trace_config: []} = state), do: state

  defp setup_tracing(%{trace_config: trace_config} = state) do
    try do
      for {m, f, a} <- trace_config do
        :erlang.trace_pattern(
          {m, f, a},
          [{:_, [], [{:return_trace}, {:message, {:current_stacktrace, 20}}]}],
          []
        )
      end

      :erlang.trace(:all, true, [:call, :monotonic_timestamp, :set_on_spawn, {:tracer, self()}])
      state
    rescue
      e ->
        Logger.warning("Perfetto: failed to set up tracing: #{inspect(e)}")
        %{state | trace_config: []}
    end
  end

  defp teardown_tracing(%{trace_config: []}), do: :ok

  defp teardown_tracing(%{trace_config: trace_config}) do
    try do
      :erlang.trace(:all, false, [:call])

      for {m, f, a} <- trace_config do
        :erlang.trace_pattern({m, f, a}, false, [])
      end
    rescue
      _ -> :ok
    end

    :ok
  end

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
        # Elixir module: e.g. "Process.sleep" or "MyApp.Mod.func"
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

  # --- Packet Generation ---

  defp generate_packets(state) do
    offset = state.realtime_offset

    module_packets =
      state.modules
      |> Enum.sort_by(fn {_name, info} -> info.start_ts end)
      |> Enum.flat_map(fn {module_name, info} ->
        display = inspect(module_name)

        if info.end_ts do
          [
            Perfetto.describe_slice_track(info.uuid, "test", parent_uuid: @suite_track_uuid),
            Perfetto.begin_slice(info.uuid, info.start_ts + offset, name: display),
            Perfetto.end_slice(info.uuid, info.end_ts + offset)
          ]
        else
          [
            Perfetto.describe_slice_track(info.uuid, "test", parent_uuid: @suite_track_uuid),
            Perfetto.begin_slice(info.uuid, info.start_ts + offset, name: display)
          ]
        end
      end)

    test_packets =
      state.tests
      |> Enum.sort_by(fn {_key, data} -> data.start_ts end)
      |> Enum.flat_map(fn {{module_name, test_name}, data} ->
        case Map.get(state.modules, module_name) do
          nil ->
            []

          module_info ->
            name = format_test_name(test_name, data.state)

            [
              Perfetto.begin_slice(module_info.uuid, data.start_ts + offset, name: name),
              Perfetto.end_slice(module_info.uuid, data.end_ts + offset)
            ]
        end
      end)

    trace_packets = generate_trace_packets(state, offset)

    suite_name = "ExUnit: " <> project_name()

    suite_packets = [
      Perfetto.describe_slice_track(@suite_track_uuid, suite_name),
      Perfetto.begin_slice(@suite_track_uuid, state.start_ts + offset, name: suite_name),
      Perfetto.end_slice(@suite_track_uuid, state.end_ts + offset)
    ]

    suite_packets ++ module_packets ++ test_packets ++ trace_packets
  end

  defp generate_trace_packets(%{completed_traces: []}, _offset), do: []

  defp generate_trace_packets(state, offset) do
    module_names = Map.keys(state.modules)

    {matched, unmatched} =
      state.completed_traces
      |> Enum.sort_by(& &1.start_ts)
      |> Enum.split_with(fn trace ->
        find_test_module(trace.stacktrace, module_names) != nil
      end)

    matched_packets =
      Enum.flat_map(matched, fn trace ->
        module_name = find_test_module(trace.stacktrace, module_names)
        module_info = Map.fetch!(state.modules, module_name)
        name = format_mfa(trace.mfa)
        frames = Perfetto.Stacktrace.from_otp(trace.stacktrace)

        [
          Perfetto.begin_slice(module_info.uuid, trace.start_ts + offset,
            name: name,
            callstack: frames
          ),
          Perfetto.end_slice(module_info.uuid, trace.end_ts + offset)
        ]
      end)

    unmatched_packets =
      case unmatched do
        [] ->
          []

        traces ->
          track_desc =
            Perfetto.describe_slice_track(@trace_fallback_uuid, "Traced Calls",
              parent_uuid: @suite_track_uuid
            )

          spans =
            Enum.flat_map(traces, fn trace ->
              name = format_mfa(trace.mfa)
              frames = Perfetto.Stacktrace.from_otp(trace.stacktrace)

              [
                Perfetto.begin_slice(@trace_fallback_uuid, trace.start_ts + offset,
                  name: name,
                  callstack: frames
                ),
                Perfetto.end_slice(@trace_fallback_uuid, trace.end_ts + offset)
              ]
            end)

          [track_desc | spans]
      end

    matched_packets ++ unmatched_packets
  end

  defp find_test_module(stacktrace, module_names) do
    Enum.find_value(stacktrace, fn {mod, _fun, _arity, _loc} ->
      if mod in module_names, do: mod
    end)
  end

  defp format_mfa({m, f, a}) do
    mod_str =
      case Atom.to_string(m) do
        "Elixir." <> rest -> rest
        erlang_mod -> ":" <> erlang_mod
      end

    "#{mod_str}.#{f}/#{a}"
  end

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

  defp format_test_name(test_name, state) do
    name = test_name |> Atom.to_string() |> String.replace_prefix("test ", "")

    case state do
      nil -> name
      {:failed, _} -> "FAIL: #{name}"
      {:excluded, _} -> "SKIP: #{name}"
      {:skipped, _} -> "SKIP: #{name}"
      {:invalid, _} -> "INVALID: #{name}"
      _ -> name
    end
  end
end
