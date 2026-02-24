defmodule Perfetto.ExUnitFormatter.Writer do
  @moduledoc false

  # Handles trace message collection, packet building, and file I/O for the
  # ExUnit formatter.  Started by the formatter on suite_started and set as the
  # :erlang.trace tracer target so that high-volume :trace_ts messages never
  # queue behind ExUnit casts in the formatter's mailbox.

  use GenServer

  require Logger

  @suite_track_uuid 1000
  @module_track_uuid_start 2000
  @trace_fallback_uuid 999

  # --- Public API ---

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts)
  end

  @doc """
  Write raw packets (e.g. track descriptors) to the output file.
  """
  def write_packets(writer, packets) do
    GenServer.cast(writer, {:write_packets, packets})
  end

  @doc """
  Flush a finished module's trace data to disk.  Called by the formatter after
  it has collected its own ExUnit-derived timing data.
  """
  def flush_module(writer, payload) do
    GenServer.cast(writer, {:flush_module, payload})
  end

  @doc """
  Synchronously flush suite-level data, write remaining traces, and close the
  file.  Returns `{:ok, output_path}`.
  """
  def flush_suite(writer, payload) do
    GenServer.call(writer, {:flush_suite, payload}, :infinity)
  end

  # --- Callbacks ---

  @impl true
  def init(opts) do
    output_path = Keyword.fetch!(opts, :output_path)
    suite_name = Keyword.fetch!(opts, :suite_name)
    {:ok, fd} = :file.open(output_path, [:write, :raw, :binary])

    do_write_packets(
      [Perfetto.describe_slice_track(@suite_track_uuid, suite_name, sequence_id: @suite_track_uuid)],
      fd
    )

    state = %{
      output_fd: fd,
      output_path: output_path,
      realtime_offset: Keyword.fetch!(opts, :realtime_offset),
      suite_track_uuid: Keyword.fetch!(opts, :suite_track_uuid),
      trace_config: Keyword.fetch!(opts, :trace_config),
      call_stacks: %{},
      completed_traces: [],
      spawn_tree: %{},
      proc_spans: %{},
      pid_to_module: %{},
      pid_to_test: %{},
      test_to_pid: %{},
      next_spawned_uuid: @module_track_uuid_start + 100_000
    }

    state = setup_tracing(state)
    {:ok, state}
  end

  # --- Trace message handling ---

  @impl true
  def handle_info(
        {:trace_ts, pid, :call, {ExUnit.Runner, :exec_test, [%{module: mod, name: name} | _]}, ts},
        state
      ) do
    _start_ts = System.convert_time_unit(ts, :native, :nanosecond)
    key = {mod, name}
    pid_to_module = Map.put(state.pid_to_module, pid, {mod, :direct})
    test_to_pid = Map.put(state.test_to_pid, key, pid)
    pid_to_test = Map.put(state.pid_to_test, pid, key)

    {:noreply,
     %{
       state
       | pid_to_module: pid_to_module,
         test_to_pid: test_to_pid,
         pid_to_test: pid_to_test
     }}
  end

  def handle_info(
        {:trace_ts, _pid, :return_from, {ExUnit.Runner, :exec_test, 2}, _result, _ts},
        state
      ) do
    # Test timing is now handled by the formatter via ExUnit events
    {:noreply, state}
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

  # --- Flush module (async) ---

  @impl true
  def handle_cast({:write_packets, packets}, state) do
    do_write_packets(packets, state.output_fd)
    {:noreply, state}
  end

  def handle_cast({:flush_module, payload}, state) do
    %{
      module_name: module_name,
      module_info: module_info,
      modules: modules,
      tests: tests,
      test_states: test_states
    } = payload

    {packets, state} = flush_module_packets(state, module_name, module_info, modules, tests, test_states)
    do_write_packets(packets, state.output_fd)
    {:noreply, state}
  end

  # --- Flush suite (sync) ---

  @impl true
  def handle_call({:flush_suite, payload}, _from, state) do
    %{
      start_ts: start_ts,
      end_ts: end_ts,
      suite_name: suite_name
    } = payload

    teardown_tracing(state)

    offset = state.realtime_offset
    unmatched_packets = build_unmatched_packets(state.completed_traces, offset)

    suite_packets = [
      Perfetto.begin_slice(@suite_track_uuid, start_ts + offset,
        name: suite_name,
        sequence_id: @suite_track_uuid
      ),
      Perfetto.end_slice(@suite_track_uuid, end_ts + offset, sequence_id: @suite_track_uuid)
    ]

    do_write_packets(suite_packets ++ unmatched_packets, state.output_fd)
    :file.close(state.output_fd)

    {:reply, {:ok, state.output_path}, %{state | output_fd: nil, completed_traces: []}}
  end

  @impl true
  def terminate(_reason, %{output_fd: fd}) when not is_nil(fd), do: :file.close(fd)
  def terminate(_reason, _state), do: :ok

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

  # --- Incremental flush ---

  defp flush_module_packets(state, module_name, module_info, modules, tests, test_states) do
    offset = state.realtime_offset

    # Module begin/end slices
    display = inspect(module_name)

    seq = [sequence_id: module_info.uuid]

    module_packets =
      if module_info.end_ts do
        [
          Perfetto.begin_slice(module_info.uuid, module_info.start_ts + offset, [name: display] ++ seq),
          Perfetto.end_slice(module_info.uuid, module_info.end_ts + offset, seq)
        ]
      else
        [Perfetto.begin_slice(module_info.uuid, module_info.start_ts + offset, [name: display] ++ seq)]
      end

    # Test slices for this module
    test_packets = build_test_packets(tests, test_states, module_name, module_info, state.test_to_pid, offset)

    # Partition traces for this module
    module_name_set = modules |> Map.keys() |> MapSet.new()

    {matched, unmatched, pid_cache} =
      partition_traces_for_module(
        state.completed_traces,
        module_name,
        module_name_set,
        state.pid_to_module,
        state.spawn_tree
      )

    # Direct trace packets
    direct_packets = build_direct_trace_packets(matched, modules, offset)

    # Partition proc_spans for this module
    {matched_procs, remaining_procs, pid_cache} =
      partition_procs_for_module(state.proc_spans, module_name, pid_cache, state.spawn_tree)

    # Spawned call packets
    {spawned_packets, next_spawned_uuid} =
      build_spawned_packets(
        matched,
        matched_procs,
        module_name,
        modules,
        offset,
        state.next_spawned_uuid
      )

    all_packets = module_packets ++ test_packets ++ direct_packets ++ spawned_packets

    state = %{
      state
      | completed_traces: unmatched,
        proc_spans: remaining_procs,
        pid_to_module: pid_cache,
        next_spawned_uuid: next_spawned_uuid
    }

    {all_packets, state}
  end

  defp build_test_packets(tests, test_states, module_name, module_info, test_to_pid, offset) do
    tests
    |> Enum.filter(fn {{mod, _name}, _data} -> mod == module_name end)
    |> Enum.sort_by(fn {_key, data} -> data.start_ts end)
    |> Enum.flat_map(fn {{_module_name, test_name}, data} ->
      test_state = Map.get(test_states, {module_name, test_name})
      name = format_test_name(test_name, test_state)
      test_pid = Map.get(test_to_pid, {module_name, test_name})

      begin_opts =
        [name: name, sequence_id: module_info.uuid] ++
          if(test_pid, do: [debug: %{"pid" => inspect(test_pid)}], else: [])

      [
        Perfetto.begin_slice(module_info.uuid, data.start_ts + offset, begin_opts),
        Perfetto.end_slice(module_info.uuid, data.end_ts + offset, sequence_id: module_info.uuid)
      ]
    end)
  end

  defp partition_traces_for_module(
         completed_traces,
         module_name,
         module_names,
         pid_cache,
         spawn_tree
       ) do
    Enum.reduce(completed_traces, {[], [], pid_cache}, fn trace,
                                                          {matched_acc, unmatched_acc, cache} ->
      case resolve_module(trace, module_names, cache, spawn_tree) do
        {^module_name, kind, new_cache} ->
          {[{trace, module_name, kind} | matched_acc], unmatched_acc, new_cache}

        {_other_module, _kind, new_cache} ->
          {matched_acc, [trace | unmatched_acc], new_cache}

        nil ->
          {matched_acc, [trace | unmatched_acc], cache}
      end
    end)
  end

  defp partition_procs_for_module(proc_spans, module_name, pid_cache, spawn_tree) do
    Enum.reduce(proc_spans, {%{}, %{}, pid_cache}, fn {pid, info},
                                                       {matched_acc, remaining_acc, cache} ->
      case Map.get(cache, pid) do
        {^module_name, :spawned} ->
          {Map.put(matched_acc, pid, info), remaining_acc, cache}

        {^module_name, :direct} ->
          {matched_acc, remaining_acc, cache}

        {_other, _kind} ->
          {matched_acc, Map.put(remaining_acc, pid, info), cache}

        nil ->
          case find_ancestor_module(pid, spawn_tree, cache) do
            ^module_name ->
              new_cache = Map.put(cache, pid, {module_name, :spawned})
              {Map.put(matched_acc, pid, info), remaining_acc, new_cache}

            nil ->
              {matched_acc, Map.put(remaining_acc, pid, info), cache}

            other_mod ->
              new_cache = Map.put(cache, pid, {other_mod, :spawned})
              {matched_acc, Map.put(remaining_acc, pid, info), new_cache}
          end
      end
    end)
  end

  defp build_direct_trace_packets(matched_traces, modules, offset) do
    matched_traces
    |> Enum.filter(fn {_trace, _mod, kind} -> kind == :direct end)
    |> Enum.sort_by(fn {trace, _mod, _kind} -> trace.start_ts end)
    |> Enum.flat_map(fn {trace, module_name, _kind} ->
      module_info = Map.fetch!(modules, module_name)
      name = format_mfa(trace.mfa)
      frames = Perfetto.Stacktrace.from_otp(trace.stacktrace)

      [
        Perfetto.begin_slice(module_info.uuid, trace.start_ts + offset,
          name: name,
          callstack: frames,
          sequence_id: module_info.uuid
        ),
        Perfetto.end_slice(module_info.uuid, trace.end_ts + offset, sequence_id: module_info.uuid)
      ]
    end)
  end

  defp build_spawned_packets(matched_traces, matched_procs, module_name, modules, offset, next_uuid) do
    spawned_calls_by_pid =
      matched_traces
      |> Enum.filter(fn {_trace, _mod, kind} -> kind == :spawned end)
      |> Enum.group_by(fn {trace, _mod, _} -> trace.pid end)

    proc_pids = Map.keys(matched_procs) |> MapSet.new()
    call_pids = Map.keys(spawned_calls_by_pid) |> MapSet.new()
    all_pids = MapSet.union(proc_pids, call_pids)

    if MapSet.size(all_pids) == 0 do
      {[], next_uuid}
    else
      module_info = Map.fetch!(modules, module_name)

      sorted_pids =
        Enum.sort_by(all_pids, fn pid ->
          proc_ts =
            case Map.get(matched_procs, pid) do
              nil -> nil
              info -> info.spawn_ts
            end

          call_ts =
            case Map.get(spawned_calls_by_pid, pid) do
              [{trace, _, _} | _] -> trace.start_ts
              _ -> nil
            end

          min_non_nil(proc_ts, call_ts)
        end)

      {rev_packets, next_uuid} =
        Enum.reduce(sorted_pids, {[], next_uuid}, fn pid, {packets_acc, uuid} ->
          track_uuid = uuid

          track_desc =
            Perfetto.describe_slice_track(track_uuid, inspect(pid),
              parent_uuid: module_info.uuid,
              sequence_id: track_uuid
            )

          lifetime_packets =
            case Map.get(matched_procs, pid) do
              nil ->
                []

              info ->
                name = format_spawn_mfa(info.spawn_mfa)

                begin_p =
                  Perfetto.begin_slice(track_uuid, info.spawn_ts + offset,
                    name: name,
                    sequence_id: track_uuid
                  )

                case info.exit_ts do
                  nil -> [begin_p]
                  exit_ts -> [begin_p, Perfetto.end_slice(track_uuid, exit_ts + offset, sequence_id: track_uuid)]
                end
            end

          call_packets =
            case Map.get(spawned_calls_by_pid, pid) do
              nil ->
                []

              traces ->
                Enum.flat_map(traces, fn {trace, _mod, _kind} ->
                  name = format_mfa(trace.mfa)
                  frames = Perfetto.Stacktrace.from_otp(trace.stacktrace)

                  [
                    Perfetto.begin_slice(track_uuid, trace.start_ts + offset,
                      name: name,
                      callstack: frames,
                      sequence_id: track_uuid
                    ),
                    Perfetto.end_slice(track_uuid, trace.end_ts + offset, sequence_id: track_uuid)
                  ]
                end)
            end

          new_chunk = Enum.reverse([track_desc | lifetime_packets ++ call_packets])
          {new_chunk ++ packets_acc, uuid + 1}
        end)

      {Enum.reverse(rev_packets), next_uuid}
    end
  end

  defp build_unmatched_packets([], _offset), do: []

  defp build_unmatched_packets(traces, offset) do
    track_desc =
      Perfetto.describe_slice_track(@trace_fallback_uuid, "Traced Calls",
        parent_uuid: @suite_track_uuid,
        sequence_id: @trace_fallback_uuid
      )

    spans =
      traces
      |> Enum.sort_by(& &1.start_ts)
      |> Enum.flat_map(fn trace ->
        name = format_mfa(trace.mfa)
        frames = Perfetto.Stacktrace.from_otp(trace.stacktrace)

        [
          Perfetto.begin_slice(@trace_fallback_uuid, trace.start_ts + offset,
            name: name,
            callstack: frames,
            sequence_id: @trace_fallback_uuid
          ),
          Perfetto.end_slice(@trace_fallback_uuid, trace.end_ts + offset,
            sequence_id: @trace_fallback_uuid
          )
        ]
      end)

    [track_desc | spans]
  end

  defp do_write_packets([], _fd), do: :ok

  defp do_write_packets(packets, fd) do
    sorted =
      Enum.sort_by(packets, fn
        %{timestamp: ts} -> {1, ts}
        _ -> {0, 0}
      end)

    {:ok, iodata} = Perfetto.encode(sorted)
    :file.write(fd, iodata)
  end

  # --- Helpers ---

  defp resolve_module(trace, module_names, pid_cache, spawn_tree) do
    case find_test_module(trace.stacktrace, module_names) do
      nil ->
        case Map.get(pid_cache, trace.pid) do
          nil ->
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

  defp find_test_module(stacktrace, module_name_set) do
    Enum.find_value(stacktrace, fn {mod, _fun, _arity, _loc} ->
      if MapSet.member?(module_name_set, mod), do: mod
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

  defp format_spawn_mfa({m, f, a}) when is_list(a), do: format_mfa({m, f, length(a)})
  defp format_spawn_mfa({m, f, a}) when is_integer(a), do: format_mfa({m, f, a})
  defp format_spawn_mfa(other), do: inspect(other)

  defp min_non_nil(nil, b), do: b
  defp min_non_nil(a, nil), do: a
  defp min_non_nil(a, b), do: min(a, b)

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
