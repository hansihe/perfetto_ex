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
       test_states: %{},
       trace_config: trace_config,
       call_stacks: %{},
       completed_traces: [],
       spawn_tree: %{},
       proc_spans: %{},
       pid_to_module: %{},
       test_to_pid: %{},
       pid_to_test: %{}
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
        test_states: %{},
        call_stacks: %{},
        completed_traces: [],
        spawn_tree: %{},
        proc_spans: %{},
        pid_to_module: %{},
        test_to_pid: %{},
        pid_to_test: %{}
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

  def handle_cast({:test_started, _test}, state) do
    {:noreply, state}
  end

  def handle_cast({:test_finished, test}, state) do
    key = {test.module, test.name}
    test_states = Map.put(state.test_states, key, test.state)

    # Fallback: if tracing didn't capture this test, use test.time from ExUnit
    tests =
      if Map.has_key?(state.tests, key) do
        state.tests
      else
        end_ts = now()
        duration_ns = (test.time || 0) * 1000
        start_ts = end_ts - duration_ns
        Map.put(state.tests, key, %{start_ts: start_ts, end_ts: end_ts})
      end

    {:noreply, %{state | test_states: test_states, tests: tests}}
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
        {:trace_ts, pid, :call, {ExUnit.Runner, :exec_test, [%{module: mod, name: name} | _]}, ts},
        state
      ) do
    start_ts = System.convert_time_unit(ts, :native, :nanosecond)
    key = {mod, name}
    pid_to_module = Map.put(state.pid_to_module, pid, {mod, :direct})
    test_to_pid = Map.put(state.test_to_pid, key, pid)
    pid_to_test = Map.put(state.pid_to_test, pid, key)
    pending = Map.put(state.pending_tests, key, start_ts)

    {:noreply,
     %{
       state
       | pid_to_module: pid_to_module,
         test_to_pid: test_to_pid,
         pid_to_test: pid_to_test,
         pending_tests: pending
     }}
  end

  def handle_info(
        {:trace_ts, pid, :return_from, {ExUnit.Runner, :exec_test, 2}, _result, ts},
        state
      ) do
    end_ts = System.convert_time_unit(ts, :native, :nanosecond)

    # Find which test this PID was running
    case Map.get(state.pid_to_test, pid) do
      nil ->
        {:noreply, state}

      key ->
        case Map.get(state.pending_tests, key) do
          nil ->
            {:noreply, state}

          start_ts ->
            test_data = %{start_ts: start_ts, end_ts: end_ts}
            tests = Map.put(state.tests, key, test_data)
            pending = Map.delete(state.pending_tests, key)
            {:noreply, %{state | tests: tests, pending_tests: pending}}
        end
    end
  end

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

  def handle_info({:trace_ts, parent_pid, :spawn, child_pid, mfa, ts}, state) do
    spawn_ts = System.convert_time_unit(ts, :native, :nanosecond)
    spawn_tree = Map.put(state.spawn_tree, child_pid, parent_pid)

    proc_spans =
      Map.put(state.proc_spans, child_pid, %{
        spawn_ts: spawn_ts,
        exit_ts: nil,
        spawn_mfa: mfa
      })

    {:noreply, %{state | spawn_tree: spawn_tree, proc_spans: proc_spans}}
  end

  def handle_info({:trace_ts, pid, :exit, _reason, ts}, state) do
    exit_ts = System.convert_time_unit(ts, :native, :nanosecond)

    proc_spans =
      case Map.get(state.proc_spans, pid) do
        nil -> state.proc_spans
        info -> Map.put(state.proc_spans, pid, %{info | exit_ts: exit_ts})
      end

    {:noreply, %{state | proc_spans: proc_spans}}
  end

  def handle_info(_msg, state) do
    {:noreply, state}
  end

  # --- Tracing setup/teardown ---

  defp setup_tracing(%{trace_config: trace_config} = state) do
    try do
      for {m, f, a} <- trace_config do
        :erlang.trace_pattern(
          {m, f, a},
          [{:_, [], [{:return_trace}, {:message, {:current_stacktrace, 20}}]}],
          []
        )
      end

      # Trace ExUnit.Runner.exec_test/2 (private) to map test PIDs to modules
      # and capture precise test start/end timestamps via return_trace
      :erlang.trace_pattern(
        {ExUnit.Runner, :exec_test, 2},
        [{:_, [], [{:return_trace}]}],
        [:local]
      )

      :erlang.trace(:all, true, [
        :call,
        :procs,
        :monotonic_timestamp,
        :set_on_spawn,
        {:tracer, self()}
      ])
      state
    rescue
      e ->
        Logger.warning("Perfetto: failed to set up tracing: #{inspect(e)}")
        %{state | trace_config: []}
    end
  end

  defp teardown_tracing(%{trace_config: trace_config}) do
    try do
      :erlang.trace(:all, false, [:call, :procs])

      :erlang.trace_pattern({ExUnit.Runner, :exec_test, 2}, false, [:local])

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
            test_state = Map.get(state.test_states, {module_name, test_name})
            name = format_test_name(test_name, test_state)
            test_pid = Map.get(state.test_to_pid, {module_name, test_name})

            begin_opts = [name: name] ++
              if(test_pid, do: [debug: %{"pid" => inspect(test_pid)}], else: [])

            [
              Perfetto.begin_slice(module_info.uuid, data.start_ts + offset, begin_opts),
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

  defp generate_trace_packets(%{completed_traces: [], proc_spans: procs}, _offset)
       when map_size(procs) == 0,
       do: []

  defp generate_trace_packets(state, offset) do
    module_names = Map.keys(state.modules)

    sorted_traces = Enum.sort_by(state.completed_traces, & &1.start_ts)

    {matched, unmatched, pid_cache} =
      Enum.reduce(sorted_traces, {[], [], state.pid_to_module}, fn trace,
                                                                    {matched_acc, unmatched_acc,
                                                                     pid_cache} ->
        case resolve_module(trace, module_names, pid_cache, state.spawn_tree) do
          {module_name, kind, new_cache} ->
            {[{trace, module_name, kind} | matched_acc], unmatched_acc, new_cache}

          nil ->
            {matched_acc, [trace | unmatched_acc], pid_cache}
        end
      end)

    matched_traces = Enum.reverse(matched)

    # Direct traces go on the module track
    direct_packets =
      matched_traces
      |> Enum.filter(fn {_trace, _mod, kind} -> kind == :direct end)
      |> Enum.flat_map(fn {trace, module_name, _kind} ->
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

    # Resolve proc_spans to modules using the enriched pid_cache
    resolved_procs =
      Enum.reduce(state.proc_spans, {%{}, pid_cache}, fn {pid, info}, {acc, cache} ->
        case Map.get(cache, pid) do
          {_mod, :direct} ->
            {acc, cache}

          {mod, :spawned} ->
            {Map.put(acc, pid, {mod, info}), cache}

          nil ->
            case find_ancestor_module(pid, state.spawn_tree, cache) do
              nil ->
                {acc, cache}

              mod ->
                new_cache = Map.put(cache, pid, {mod, :spawned})
                {Map.put(acc, pid, {mod, info}), new_cache}
            end
        end
      end)
      |> elem(0)

    # Group spawned traced calls by (module, pid)
    spawned_calls_by_mod_pid =
      matched_traces
      |> Enum.filter(fn {_trace, _mod, kind} -> kind == :spawned end)
      |> Enum.group_by(fn {trace, mod, _} -> {mod, trace.pid} end)

    # All spawned (module, pid) pairs from both proc_spans and traced calls
    proc_mod_pids =
      resolved_procs
      |> Enum.map(fn {pid, {mod, _info}} -> {mod, pid} end)
      |> MapSet.new()

    all_spawned_mod_pids =
      MapSet.union(proc_mod_pids, MapSet.new(Map.keys(spawned_calls_by_mod_pid)))

    # Build unified per-PID tracks with lifetime span + traced calls
    spawned_packets =
      all_spawned_mod_pids
      |> Enum.sort_by(fn {mod, pid} ->
        proc_ts =
          case Map.get(resolved_procs, pid) do
            {_, info} -> info.spawn_ts
            nil -> nil
          end

        call_ts =
          case Map.get(spawned_calls_by_mod_pid, {mod, pid}) do
            [{trace, _, _} | _] -> trace.start_ts
            _ -> nil
          end

        min_non_nil(proc_ts, call_ts)
      end)
      |> Enum.with_index()
      |> Enum.flat_map(fn {{module_name, pid}, idx} ->
        module_info = Map.fetch!(state.modules, module_name)
        track_uuid = @module_track_uuid_start + 100_000 + idx

        track_desc =
          Perfetto.describe_slice_track(track_uuid, inspect(pid),
            parent_uuid: module_info.uuid
          )

        # Process lifetime span
        lifetime_packets =
          case Map.get(resolved_procs, pid) do
            nil ->
              []

            {_mod, info} ->
              name = format_spawn_mfa(info.spawn_mfa)

              begin_p =
                Perfetto.begin_slice(track_uuid, info.spawn_ts + offset, name: name)

              case info.exit_ts do
                nil -> [begin_p]
                exit_ts -> [begin_p, Perfetto.end_slice(track_uuid, exit_ts + offset)]
              end
          end

        # Traced call spans
        call_packets =
          case Map.get(spawned_calls_by_mod_pid, {module_name, pid}) do
            nil ->
              []

            traces ->
              Enum.flat_map(traces, fn {trace, _mod, _kind} ->
                name = format_mfa(trace.mfa)
                frames = Perfetto.Stacktrace.from_otp(trace.stacktrace)

                [
                  Perfetto.begin_slice(track_uuid, trace.start_ts + offset,
                    name: name,
                    callstack: frames
                  ),
                  Perfetto.end_slice(track_uuid, trace.end_ts + offset)
                ]
              end)
          end

        [track_desc | lifetime_packets ++ call_packets]
      end)

    matched_packets = direct_packets ++ spawned_packets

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
            traces
            |> Enum.reverse()
            |> Enum.flat_map(fn trace ->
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

  defp format_spawn_mfa({m, f, a}) when is_list(a), do: format_mfa({m, f, length(a)})
  defp format_spawn_mfa({m, f, a}) when is_integer(a), do: format_mfa({m, f, a})
  defp format_spawn_mfa(other), do: inspect(other)

  defp min_non_nil(nil, b), do: b
  defp min_non_nil(a, nil), do: a
  defp min_non_nil(a, b), do: min(a, b)

  defp resolve_module(trace, module_names, pid_cache, spawn_tree) do
    # Strategy 1: stacktrace match
    case find_test_module(trace.stacktrace, module_names) do
      nil ->
        # Strategy 2: PID cache lookup
        case Map.get(pid_cache, trace.pid) do
          nil ->
            # Strategy 3: walk spawn tree
            case find_ancestor_module(trace.pid, spawn_tree, pid_cache) do
              nil -> nil
              module_name -> {module_name, :spawned, Map.put(pid_cache, trace.pid, {module_name, :spawned})}
            end

          {module_name, kind} ->
            {module_name, kind, pid_cache}
        end

      module_name ->
        {module_name, :direct, Map.put(pid_cache, trace.pid, {module_name, :direct})}
    end
  end

  defp find_ancestor_module(pid, spawn_tree, pid_cache) do
    find_ancestor_module(pid, spawn_tree, pid_cache, MapSet.new())
  end

  defp find_ancestor_module(pid, spawn_tree, pid_cache, visited) do
    if MapSet.member?(visited, pid) do
      nil
    else
      case Map.get(spawn_tree, pid) do
        nil ->
          nil

        parent_pid ->
          case Map.get(pid_cache, parent_pid) do
            nil ->
              find_ancestor_module(parent_pid, spawn_tree, pid_cache, MapSet.put(visited, pid))

            {module_name, _kind} ->
              module_name
          end
      end
    end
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
