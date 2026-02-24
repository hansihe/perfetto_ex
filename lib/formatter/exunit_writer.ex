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
      [
        Perfetto.describe_slice_track(@suite_track_uuid, suite_name,
          sequence_id: @suite_track_uuid,
          child_ordering: :explicit
        )
      ],
      fd
    )

    state = %{
      output_fd: fd,
      output_path: output_path,
      realtime_offset: Keyword.fetch!(opts, :realtime_offset),
      suite_track_uuid: Keyword.fetch!(opts, :suite_track_uuid),
      trace_config: Keyword.fetch!(opts, :trace_config),
      next_uuid: @module_track_uuid_start,
      # Span model
      open_spans: %{},
      completed_spans: [],
      pid_to_module: %{},
      module_uuids: %{},
      # User trace call stacks
      call_stacks: %{},
      completed_traces: [],
      # Process tracking
      spawn_tree: %{},
      proc_spans: %{},
      spawn_events: [],
      pid_to_test: %{},
      test_to_pid: %{},
      next_spawned_uuid: @module_track_uuid_start + 100_000,
      next_flow_id: 1
    }

    state = setup_tracing(state)
    {:ok, state}
  end

  # --- Trace message handling ---

  @impl true
  # Call with message (6-tuple): run_module and exec_test
  def handle_info(
        {:trace_ts, pid, :call, {m, f, _args} = mfa, message, ts},
        state
      ) do
    mfa_key = {m, f, length(elem(mfa, 2))}

    case span_type_for(mfa_key) do
      :module ->
        module_name = message
        start_ts = native_to_ns(ts)

        {uuid, state} = ensure_module_uuid(state, module_name)

        pid_to_module = Map.put(state.pid_to_module, pid, {module_name, :direct})

        span = %{
          type: :module,
          pid: pid,
          start_ts: start_ts,
          end_ts: nil,
          label: inspect(module_name),
          track_uuid: uuid
        }

        open_spans = Map.put(state.open_spans, {pid, :module}, span)

        {:noreply, %{state | open_spans: open_spans, pid_to_module: pid_to_module}}

      :test_body ->
        start_ts = native_to_ns(ts)
        test_struct = message

        # Extract module and name from the test struct
        test_module = Map.get(test_struct, :module)
        test_name = Map.get(test_struct, :name)
        key = {test_module, test_name}

        pid_to_test = Map.put(state.pid_to_test, pid, key)
        test_to_pid = Map.put(state.test_to_pid, key, pid)

        # Associate pid with module if not already
        pid_to_module =
          if Map.has_key?(state.pid_to_module, pid) do
            state.pid_to_module
          else
            Map.put(state.pid_to_module, pid, {test_module, :direct})
          end

        # Find the module UUID for this test's module
        {uuid, state} = ensure_module_uuid(%{state | pid_to_module: pid_to_module}, test_module)

        name = test_name |> Atom.to_string() |> String.replace_prefix("test ", "")

        span = %{
          type: :test_body,
          pid: pid,
          start_ts: start_ts,
          end_ts: nil,
          label: name,
          track_uuid: uuid
        }

        open_spans = Map.put(state.open_spans, {pid, :test_body}, span)

        {:noreply,
         %{
           state
           | open_spans: open_spans,
             pid_to_test: pid_to_test,
             test_to_pid: test_to_pid,
             pid_to_module: pid_to_module
         }}

      nil ->
        # User trace call with message (stacktrace)
        handle_user_trace_call(pid, mfa, message, ts, state)

      _other ->
        # Shouldn't happen — other span types don't have messages
        {:noreply, state}
    end
  end

  # Call without message (5-tuple): run, run_setup_all, exec_test_setup, user traces
  def handle_info(
        {:trace_ts, pid, :call, {m, f, _args} = mfa, ts},
        state
      ) do
    mfa_key = {m, f, length(elem(mfa, 2))}

    case span_type_for(mfa_key) do
      :suite ->
        start_ts = native_to_ns(ts)

        span = %{
          type: :suite,
          pid: pid,
          start_ts: start_ts,
          end_ts: nil,
          label: "Suite",
          track_uuid: @suite_track_uuid
        }

        open_spans = Map.put(state.open_spans, {pid, :suite}, span)
        {:noreply, %{state | open_spans: open_spans}}

      :setup_all ->
        start_ts = native_to_ns(ts)
        module_name = module_name_for_pid(state.pid_to_module, pid)

        {uuid, state} =
          if module_name do
            ensure_module_uuid(state, module_name)
          else
            {nil, state}
          end

        label = "setup_all"

        span = %{
          type: :setup_all,
          pid: pid,
          start_ts: start_ts,
          end_ts: nil,
          label: label,
          track_uuid: uuid
        }

        open_spans = Map.put(state.open_spans, {pid, :setup_all}, span)
        {:noreply, %{state | open_spans: open_spans}}

      :test_setup ->
        start_ts = native_to_ns(ts)
        module_name = module_name_for_pid(state.pid_to_module, pid)

        {uuid, state} =
          if module_name do
            ensure_module_uuid(state, module_name)
          else
            {nil, state}
          end

        span = %{
          type: :test_setup,
          pid: pid,
          start_ts: start_ts,
          end_ts: nil,
          label: "setup",
          track_uuid: uuid
        }

        open_spans = Map.put(state.open_spans, {pid, :test_setup}, span)
        {:noreply, %{state | open_spans: open_spans}}

      nil ->
        # User trace call without message — shouldn't happen with our match specs
        # (user traces have stacktrace messages), but handle gracefully
        {:noreply, state}

      _other ->
        # module/test_body should come with messages
        {:noreply, state}
    end
  end

  # Return from traced function
  def handle_info(
        {:trace_ts, pid, :return_from, {m, f, arity}, _result, ts},
        state
      ) do
    case span_type_for({m, f, arity}) do
      nil ->
        handle_user_trace_return(pid, {m, f, arity}, ts, state)

      span_type ->
        close_span(pid, span_type, ts, state)
    end
  end

  # Exception from traced function
  def handle_info(
        {:trace_ts, pid, :exception_from, {m, f, arity}, _class_value, ts},
        state
      ) do
    case span_type_for({m, f, arity}) do
      nil ->
        handle_user_trace_return(pid, {m, f, arity}, ts, state)

      span_type ->
        close_span(pid, span_type, ts, state)
    end
  end

  # Process spawn
  def handle_info({:trace_ts, parent_pid, :spawn, child_pid, mfa, ts}, state) do
    spawn_ts = native_to_ns(ts)
    spawn_tree = Map.put(state.spawn_tree, child_pid, parent_pid)

    proc_spans =
      Map.put(state.proc_spans, child_pid, %{
        spawn_ts: spawn_ts,
        exit_ts: nil,
        spawn_mfa: mfa
      })

    # Propagate module association from parent to child
    pid_to_module =
      case Map.get(state.pid_to_module, parent_pid) do
        nil ->
          state.pid_to_module

        {module_name, _kind} ->
          Map.put_new(state.pid_to_module, child_pid, {module_name, :spawned})
      end

    # Record spawn event for instant + flow rendering
    flow_id = state.next_flow_id

    spawn_event = %{
      parent_pid: parent_pid,
      child_pid: child_pid,
      ts: spawn_ts,
      flow_id: flow_id
    }

    {:noreply,
     %{
       state
       | spawn_tree: spawn_tree,
         proc_spans: proc_spans,
         pid_to_module: pid_to_module,
         spawn_events: [spawn_event | state.spawn_events],
         next_flow_id: flow_id + 1
     }}
  end

  # Process exit — safety net: close ALL open spans for this pid
  def handle_info({:trace_ts, pid, :exit, _reason, ts}, state) do
    exit_ts = native_to_ns(ts)

    # Close open spans for this pid
    {to_close, remaining} =
      Enum.split_with(state.open_spans, fn {{span_pid, _type}, _span} -> span_pid == pid end)

    closed =
      Enum.map(to_close, fn {_key, span} -> %{span | end_ts: exit_ts} end)

    # Update proc_spans
    proc_spans =
      case Map.get(state.proc_spans, pid) do
        nil -> state.proc_spans
        info -> Map.put(state.proc_spans, pid, %{info | exit_ts: exit_ts})
      end

    {:noreply,
     %{
       state
       | open_spans: Map.new(remaining),
         completed_spans: closed ++ state.completed_spans,
         proc_spans: proc_spans
     }}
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
      test_states: test_states
    } = payload

    {packets, state} = flush_module_packets(state, module_name, test_states)
    do_write_packets(packets, state.output_fd)
    {:noreply, state}
  end

  # --- Flush suite (sync) ---

  @impl true
  def handle_call({:flush_suite, payload}, _from, state) do
    %{suite_name: suite_name} = payload

    teardown_tracing(state)

    offset = state.realtime_offset

    # Find suite span from completed_spans
    suite_span = Enum.find(state.completed_spans, fn s -> s.type == :suite end)

    suite_packets =
      if suite_span do
        [
          Perfetto.begin_slice(@suite_track_uuid, suite_span.start_ts + offset,
            name: suite_name,
            sequence_id: @suite_track_uuid
          ),
          Perfetto.end_slice(@suite_track_uuid, suite_span.end_ts + offset,
            sequence_id: @suite_track_uuid
          )
        ]
      else
        # Fallback: check open_spans for a still-open suite span
        case Enum.find(state.open_spans, fn {{_pid, type}, _} -> type == :suite end) do
          {key, span} ->
            end_ts = System.monotonic_time(:nanosecond)

            state = %{
              state
              | open_spans: Map.delete(state.open_spans, key),
                completed_spans: [%{span | end_ts: end_ts} | state.completed_spans]
            }

            _ = state

            [
              Perfetto.begin_slice(@suite_track_uuid, span.start_ts + offset,
                name: suite_name,
                sequence_id: @suite_track_uuid
              ),
              Perfetto.end_slice(@suite_track_uuid, end_ts + offset,
                sequence_id: @suite_track_uuid
              )
            ]

          nil ->
            []
        end
      end

    # Remaining unmatched user traces
    unmatched_packets = build_unmatched_packets(state.completed_traces, offset)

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
      # Set up user trace patterns with stacktrace capture and exception_trace
      for {m, f, a} <- trace_config do
        :erlang.trace_pattern(
          {m, f, a},
          [{:_, [], [{:exception_trace}, {:message, {:current_stacktrace, 20}}]}],
          []
        )
      end

      # Set up Runner function trace patterns — try all known arities
      # run/2
      try_trace_pattern({ExUnit.Runner, :run, 2}, [{:_, [], [{:exception_trace}]}])

      # run_module — arities 2, 3, 4, 5 (varies by Elixir version)
      # Module name is always arg 2 (index 1)
      try_trace_pattern(
        {ExUnit.Runner, :run_module, 2},
        [{[:_, :"$1"], [], [{:exception_trace}, {:message, :"$1"}]}]
      )

      try_trace_pattern(
        {ExUnit.Runner, :run_module, 3},
        [{[:_, :"$1", :_], [], [{:exception_trace}, {:message, :"$1"}]}]
      )

      try_trace_pattern(
        {ExUnit.Runner, :run_module, 4},
        [{[:_, :"$1", :_, :_], [], [{:exception_trace}, {:message, :"$1"}]}]
      )

      try_trace_pattern(
        {ExUnit.Runner, :run_module, 5},
        [{[:_, :"$1", :_, :_, :_], [], [{:exception_trace}, {:message, :"$1"}]}]
      )

      # run_setup_all — arities 2, 4
      try_trace_pattern(
        {ExUnit.Runner, :run_setup_all, 2},
        [{:_, [], [{:exception_trace}]}]
      )

      try_trace_pattern(
        {ExUnit.Runner, :run_setup_all, 4},
        [{:_, [], [{:exception_trace}]}]
      )

      # exec_test_setup/2
      try_trace_pattern(
        {ExUnit.Runner, :exec_test_setup, 2},
        [{:_, [], [{:exception_trace}]}]
      )

      # exec_test/2 — test struct is arg 1
      try_trace_pattern(
        {ExUnit.Runner, :exec_test, 2},
        [{[:"$1", :_], [], [{:exception_trace}, {:message, :"$1"}]}]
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

  defp try_trace_pattern({m, f, a}, match_spec) do
    case :erlang.trace_pattern({m, f, a}, match_spec, [:local]) do
      0 -> :skip
      n -> n
    end
  rescue
    _ -> :skip
  end

  defp teardown_tracing(%{trace_config: trace_config}) do
    try do
      :erlang.trace(:all, false, [:call, :procs])

      # Clear Runner patterns — all known arities
      for {f, arities} <- [
            run: [2],
            run_module: [2, 3, 4, 5],
            run_setup_all: [2, 4],
            exec_test_setup: [2],
            exec_test: [2]
          ],
          a <- arities do
        :erlang.trace_pattern({ExUnit.Runner, f, a}, false, [:local])
      end

      for {m, f, a} <- trace_config do
        :erlang.trace_pattern({m, f, a}, false, [])
      end
    rescue
      _ -> :ok
    end

    :ok
  end

  # --- Span helpers ---

  defp span_type_for({ExUnit.Runner, :run, _}), do: :suite
  defp span_type_for({ExUnit.Runner, :run_module, _}), do: :module
  defp span_type_for({ExUnit.Runner, :run_setup_all, _}), do: :setup_all
  defp span_type_for({ExUnit.Runner, :exec_test_setup, _}), do: :test_setup
  defp span_type_for({ExUnit.Runner, :exec_test, _}), do: :test_body
  defp span_type_for(_), do: nil

  defp close_span(pid, span_type, ts, state) do
    end_ts = native_to_ns(ts)
    key = {pid, span_type}

    case Map.pop(state.open_spans, key) do
      {nil, _} ->
        {:noreply, state}

      {span, remaining} ->
        completed = %{span | end_ts: end_ts}

        {:noreply,
         %{state | open_spans: remaining, completed_spans: [completed | state.completed_spans]}}
    end
  end

  defp ensure_module_uuid(state, module_name) do
    case Map.get(state.module_uuids, module_name) do
      nil ->
        uuid = state.next_uuid

        state = %{
          state
          | module_uuids: Map.put(state.module_uuids, module_name, uuid),
            next_uuid: uuid + 1
        }

        {uuid, state}

      uuid ->
        {uuid, state}
    end
  end

  defp module_name_for_pid(pid_to_module, pid) do
    case Map.get(pid_to_module, pid) do
      nil -> nil
      {name, _kind} -> name
    end
  end

  defp native_to_ns(ts) do
    System.convert_time_unit(ts, :native, :nanosecond)
  end

  # --- User trace handling ---

  defp handle_user_trace_call(pid, mfa, stacktrace, ts, state) do
    entry = %{
      mfa: {elem(mfa, 0), elem(mfa, 1), length(elem(mfa, 2))},
      start_ts: native_to_ns(ts),
      stacktrace: stacktrace
    }

    call_stacks = Map.update(state.call_stacks, pid, [entry], &[entry | &1])
    {:noreply, %{state | call_stacks: call_stacks}}
  end

  defp handle_user_trace_return(pid, {m, f, arity}, ts, state) do
    end_ts = native_to_ns(ts)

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

  # --- Incremental flush ---

  defp flush_module_packets(state, module_name, test_states) do
    offset = state.realtime_offset

    # Get or create UUID for this module
    {module_uuid, state} = ensure_module_uuid(state, module_name)

    # Track descriptor for this module
    track_desc =
      Perfetto.describe_slice_track(module_uuid, "test",
        parent_uuid: @suite_track_uuid,
        sequence_id: module_uuid,
        sibling_order_rank: 0
      )

    # Partition completed_spans for this module
    {module_spans, remaining_spans} =
      Enum.split_with(state.completed_spans, fn span ->
        span.type != :suite and
          module_for_span(span, state.pid_to_module) == module_name
      end)

    # Build span packets (module, setup_all, test_setup, test_body)
    span_packets =
      module_spans
      |> Enum.sort_by(& &1.start_ts)
      |> Enum.flat_map(fn span ->
        uuid = span.track_uuid || module_uuid

        name =
          case span.type do
            :test_body ->
              # Apply FAIL/SKIP labels from test_states
              test_key = Map.get(state.pid_to_test, span.pid)
              test_state = if test_key, do: Map.get(test_states, test_key)
              format_test_name(span.label, test_state)

            _ ->
              span.label
          end

        begin_opts =
          [name: name, sequence_id: uuid] ++
            if(span.pid, do: [debug: %{"pid" => inspect(span.pid)}], else: [])

        if span.end_ts do
          [
            Perfetto.begin_slice(uuid, span.start_ts + offset, begin_opts),
            Perfetto.end_slice(uuid, span.end_ts + offset, sequence_id: uuid)
          ]
        else
          [Perfetto.begin_slice(uuid, span.start_ts + offset, begin_opts)]
        end
      end)

    # Partition user traces for this module
    module_name_set = MapSet.new([module_name])

    {matched, unmatched, pid_cache} =
      partition_traces_for_module(
        state.completed_traces,
        module_name,
        module_name_set,
        state.pid_to_module,
        state.spawn_tree
      )

    # Build a modules-like map for direct trace packets
    modules_map = %{module_name => %{uuid: module_uuid}}

    direct_packets = build_direct_trace_packets(matched, modules_map, offset)

    # Partition proc_spans for this module
    {matched_procs, remaining_procs, pid_cache} =
      partition_procs_for_module(state.proc_spans, module_name, pid_cache, state.spawn_tree)

    # Partition spawn events for this module (child belongs to this module)
    matched_proc_pids = Map.keys(matched_procs) |> MapSet.new()

    {module_spawn_events, remaining_spawn_events} =
      Enum.split_with(state.spawn_events, fn event ->
        MapSet.member?(matched_proc_pids, event.child_pid)
      end)

    # Spawned call packets
    {spawned_packets, next_spawned_uuid} =
      build_spawned_packets(
        matched,
        matched_procs,
        module_spawn_events,
        module_name,
        module_uuid,
        offset,
        state.next_spawned_uuid
      )

    all_packets = [track_desc | span_packets ++ direct_packets ++ spawned_packets]

    state = %{
      state
      | completed_spans: remaining_spans,
        completed_traces: unmatched,
        proc_spans: remaining_procs,
        pid_to_module: pid_cache,
        spawn_events: remaining_spawn_events,
        next_spawned_uuid: next_spawned_uuid
    }

    {all_packets, state}
  end

  defp module_for_span(span, pid_to_module) do
    module_name_for_pid(pid_to_module, span.pid)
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

  defp build_spawned_packets(
         matched_traces,
         matched_procs,
         spawn_events,
         module_name,
         module_uuid,
         offset,
         next_uuid
       ) do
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
      # Index spawn events by child_pid for flow lookups
      spawn_events_by_child =
        Map.new(spawn_events, fn event -> {event.child_pid, event} end)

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

      # First pass: assign track UUIDs to all pids so we can resolve parent tracks for spawn instants
      {pid_to_track_uuid, next_uuid} =
        Enum.reduce(sorted_pids, {%{}, next_uuid}, fn pid, {acc, uuid} ->
          {Map.put(acc, pid, uuid), uuid + 1}
        end)

      # Second pass: build packets
      rev_packets =
        Enum.reduce(sorted_pids, [], fn pid, packets_acc ->
          track_uuid = Map.fetch!(pid_to_track_uuid, pid)

          track_label = "#{inspect(module_name)} spawned"

          track_desc =
            Perfetto.describe_slice_track(track_uuid, track_label,
              parent_uuid: @suite_track_uuid,
              sequence_id: track_uuid,
              sibling_order_rank: 1
            )

          # Spawn instant on parent track + lifetime slice with terminating flow on child track
          {spawn_instant_packets, lifetime_packets} =
            case Map.get(matched_procs, pid) do
              nil ->
                {[], []}

              info ->
                name = format_spawn_mfa(info.spawn_mfa)
                spawn_event = Map.get(spawn_events_by_child, pid)

                # Lifetime begin_slice with optional terminating flow
                begin_opts =
                  [name: name, sequence_id: track_uuid] ++
                    if(spawn_event, do: [terminating_flow_ids: [spawn_event.flow_id]], else: [])

                begin_p = Perfetto.begin_slice(track_uuid, info.spawn_ts + offset, begin_opts)

                lifetime =
                  case info.exit_ts do
                    nil ->
                      [begin_p]

                    exit_ts ->
                      [
                        begin_p,
                        Perfetto.end_slice(track_uuid, exit_ts + offset, sequence_id: track_uuid)
                      ]
                  end

                # Instant on parent's track
                instant =
                  if spawn_event do
                    parent_track =
                      Map.get(pid_to_track_uuid, spawn_event.parent_pid, module_uuid)

                    [
                      Perfetto.instant(parent_track, info.spawn_ts + offset,
                        name: "spawn #{inspect(pid)}",
                        flow_ids: [spawn_event.flow_id],
                        sequence_id: parent_track
                      )
                    ]
                  else
                    []
                  end

                {instant, lifetime}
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

          new_chunk =
            Enum.reverse(spawn_instant_packets ++ [track_desc | lifetime_packets ++ call_packets])

          new_chunk ++ packets_acc
        end)

      {Enum.reverse(rev_packets), next_uuid}
    end
  end

  defp build_unmatched_packets([], _offset), do: []

  defp build_unmatched_packets(traces, offset) do
    track_desc =
      Perfetto.describe_slice_track(@trace_fallback_uuid, "Traced Calls",
        parent_uuid: @suite_track_uuid,
        sequence_id: @trace_fallback_uuid,
        sibling_order_rank: 2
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
              nil ->
                nil

              module_name ->
                {module_name, :spawned, Map.put(pid_cache, trace.pid, {module_name, :spawned})}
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

  defp format_test_name(label, state) do
    case state do
      nil -> label
      {:failed, _} -> "FAIL: #{label}"
      {:excluded, _} -> "SKIP: #{label}"
      {:skipped, _} -> "SKIP: #{label}"
      {:invalid, _} -> "INVALID: #{label}"
      _ -> label
    end
  end
end
