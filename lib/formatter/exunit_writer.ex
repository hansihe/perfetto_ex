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
      module_uuids: %{},
      # Process identity — single source of truth for pid classification
      # %{pid => %{role: :module | :test | :spawned, module: atom | nil, test_key: {mod, name} | nil}}
      process_info: %{},
      # Reverse index: test_key => pid (for flush_module_packets lookup)
      test_to_pid: %{},
      # User trace call stacks
      call_stacks: %{},
      completed_traces: [],
      # Process tracking
      spawn_tree: %{},
      proc_spans: %{},
      spawn_events: [],
      next_spawned_uuid: @module_track_uuid_start + 100_000,
      next_flow_id: 1
    }

    state =
      if Keyword.get(opts, :start_tracing, true),
        do: setup_tracing(state),
        else: state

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

        state = register_process(state, pid, %{role: :module, module: module_name})
        {uuid, state} = ensure_module_uuid(state, module_name)

        span = %{
          type: :module,
          pid: pid,
          start_ts: start_ts,
          end_ts: nil,
          label: inspect(module_name),
          track_uuid: uuid
        }

        open_spans = Map.put(state.open_spans, {pid, :module}, span)

        {:noreply, %{state | open_spans: open_spans}}

      :test_body ->
        start_ts = native_to_ns(ts)
        test_struct = message

        # Extract module and name from the test struct
        test_module = Map.get(test_struct, :module)
        test_name = Map.get(test_struct, :name)
        test_key = {test_module, test_name}

        # Authoritative: this pid IS a test process for this module/test
        state =
          register_process(state, pid, %{
            role: :test,
            module: test_module,
            test_key: test_key
          })

        # Find the module UUID for this test's module
        {uuid, state} = ensure_module_uuid(state, test_module)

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

        {:noreply, %{state | open_spans: open_spans}}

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

      :test_setup ->
        start_ts = native_to_ns(ts)

        # Authoritative: this pid IS a test process (we may not know which test yet)
        state = register_process(state, pid, %{role: :test})

        module_name = module_name_for_pid(state.process_info, pid)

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

    # Propagate module association from parent to child.
    # Role is :spawned (informational) — will be upgraded to :test or :module
    # if an authoritative trace call arrives for this pid.
    parent_module = module_name_for_pid(state.process_info, parent_pid)

    state =
      if parent_module do
        register_process(%{state | spawn_tree: spawn_tree, proc_spans: proc_spans}, child_pid, %{
          role: :spawned,
          module: parent_module
        })
      else
        %{state | spawn_tree: spawn_tree, proc_spans: proc_spans}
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
       | spawn_events: [spawn_event | state.spawn_events],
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

    # Re-flush any late-arriving data (from spawned processes that outlived
    # their module's flush_module call) back to the correct module tracks.
    {late_packets, state} = flush_late_module_data(state)

    # Anything still unmatched goes to the fallback track
    unmatched_packets = build_unmatched_packets(state.completed_traces, offset)

    do_write_packets(suite_packets ++ late_packets ++ unmatched_packets, state.output_fd)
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

  # --- Process identity ---

  # Register or update process identity.  Authoritative roles (:module, :test)
  # always win over the inferred :spawned role, making arrival order irrelevant.
  defp register_process(state, pid, attrs) do
    current = Map.get(state.process_info, pid, %{role: nil, module: nil, test_key: nil})

    merged = %{
      role: pick_role(current.role, attrs[:role]),
      module: attrs[:module] || current.module,
      test_key: attrs[:test_key] || current.test_key
    }

    new_process_info = Map.put(state.process_info, pid, merged)

    # Maintain test_to_pid reverse index when test_key is set
    new_test_to_pid =
      if merged.test_key && merged.test_key != current.test_key do
        Map.put(state.test_to_pid, merged.test_key, pid)
      else
        state.test_to_pid
      end

    %{state | process_info: new_process_info, test_to_pid: new_test_to_pid}
  end

  # Authoritative roles (:module, :test) always win over :spawned.
  defp pick_role(_, role) when role in [:module, :test], do: role
  defp pick_role(nil, role), do: role
  defp pick_role(existing, nil), do: existing
  defp pick_role(existing, _), do: existing

  defp module_name_for_pid(process_info, pid) do
    case Map.get(process_info, pid) do
      nil -> nil
      %{module: name} -> name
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
          module_for_span(span, state.process_info) == module_name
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
              proc = Map.get(state.process_info, span.pid)
              test_key = if proc, do: proc.test_key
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

    {matched, unmatched, process_info} =
      partition_traces_for_module(
        state.completed_traces,
        module_name,
        module_name_set,
        state.process_info,
        state.spawn_tree
      )

    # Build a modules-like map for direct trace packets
    modules_map = %{module_name => %{uuid: module_uuid}}

    direct_packets = build_direct_trace_packets(matched, modules_map, offset)

    # Partition proc_spans for this module
    {matched_procs, remaining_procs, process_info} =
      partition_procs_for_module(state.proc_spans, module_name, process_info, state.spawn_tree)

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
        process_info: process_info,
        spawn_events: remaining_spawn_events,
        next_spawned_uuid: next_spawned_uuid
    }

    {all_packets, state}
  end

  # Re-flush remaining traces/procs/spawn_events that can be attributed to
  # already-known modules.  This handles the case where a spawned process
  # outlived its module's flush_module call and produced trace events
  # afterwards.  Because the module association was recorded at spawn time
  # (in process_info), we can still route these events to the correct
  # module track.
  defp flush_late_module_data(state) do
    modules = Map.keys(state.module_uuids)

    Enum.reduce(modules, {[], state}, fn module_name, {packets_acc, st} ->
      {packets, st} = flush_module_packets(st, module_name, %{})
      {packets_acc ++ packets, st}
    end)
  end

  defp module_for_span(span, process_info) do
    module_name_for_pid(process_info, span.pid)
  end

  defp partition_traces_for_module(
         completed_traces,
         module_name,
         module_names,
         process_info,
         spawn_tree
       ) do
    Enum.reduce(completed_traces, {[], [], process_info}, fn trace,
                                                             {matched_acc, unmatched_acc, pi} ->
      case resolve_module(trace, module_names, pi, spawn_tree) do
        {^module_name, role, new_pi} ->
          {[{trace, module_name, role} | matched_acc], unmatched_acc, new_pi}

        {_other_module, _role, new_pi} ->
          {matched_acc, [trace | unmatched_acc], new_pi}

        nil ->
          {matched_acc, [trace | unmatched_acc], pi}
      end
    end)
  end

  defp partition_procs_for_module(proc_spans, module_name, process_info, spawn_tree) do
    Enum.reduce(proc_spans, {%{}, %{}, process_info}, fn {pid, info},
                                                         {matched_acc, remaining_acc, pi} ->
      case Map.get(pi, pid) do
        # Only :spawned processes get their own spawned-process tracks.
        # :module and :test processes already have structural spans on the module track.
        %{module: ^module_name, role: :spawned} ->
          {Map.put(matched_acc, pid, info), remaining_acc, pi}

        %{module: ^module_name, role: role} when role in [:module, :test] ->
          {matched_acc, remaining_acc, pi}

        %{module: _other} ->
          {matched_acc, Map.put(remaining_acc, pid, info), pi}

        nil ->
          case find_ancestor_module(pid, spawn_tree, pi) do
            ^module_name ->
              new_pi =
                Map.put(pi, pid, %{role: :spawned, module: module_name, test_key: nil})

              {Map.put(matched_acc, pid, info), remaining_acc, new_pi}

            nil ->
              {matched_acc, Map.put(remaining_acc, pid, info), pi}

            other_mod ->
              new_pi =
                Map.put(pi, pid, %{role: :spawned, module: other_mod, test_key: nil})

              {matched_acc, Map.put(remaining_acc, pid, info), new_pi}
          end
      end
    end)
  end

  defp build_direct_trace_packets(matched_traces, modules, offset) do
    matched_traces
    |> Enum.filter(fn {_trace, _mod, role} -> role in [:module, :test] end)
    |> Enum.sort_by(fn {trace, _mod, _role} -> trace.start_ts end)
    |> Enum.flat_map(fn {trace, module_name, _role} ->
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
      |> Enum.filter(fn {_trace, _mod, role} -> role == :spawned end)
      |> Enum.group_by(fn {trace, _mod, _role} -> trace.pid end)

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

  defp resolve_module(trace, module_names, process_info, spawn_tree) do
    case find_test_module(trace.stacktrace, module_names) do
      nil ->
        case Map.get(process_info, trace.pid) do
          nil ->
            case find_ancestor_module(trace.pid, spawn_tree, process_info) do
              nil ->
                nil

              module_name ->
                new_pi =
                  Map.put(process_info, trace.pid, %{
                    role: :spawned,
                    module: module_name,
                    test_key: nil
                  })

                {module_name, :spawned, new_pi}
            end

          %{module: module_name, role: role} when not is_nil(module_name) ->
            {module_name, role, process_info}

          _ ->
            nil
        end

      module_name ->
        # Stacktrace proves this pid runs code from this module.
        # Use the existing role if known, otherwise infer from context.
        existing = Map.get(process_info, trace.pid)
        role = if existing, do: existing.role || :module, else: :module

        new_pi =
          Map.update(
            process_info,
            trace.pid,
            %{role: :module, module: module_name, test_key: nil},
            fn info -> %{info | module: module_name} end
          )

        {module_name, role, new_pi}
    end
  end

  defp find_ancestor_module(pid, spawn_tree, process_info) do
    find_ancestor_module(pid, spawn_tree, process_info, MapSet.new())
  end

  defp find_ancestor_module(pid, spawn_tree, process_info, visited) do
    if MapSet.member?(visited, pid) do
      nil
    else
      case Map.get(spawn_tree, pid) do
        nil ->
          nil

        parent_pid ->
          case Map.get(process_info, parent_pid) do
            nil ->
              find_ancestor_module(
                parent_pid,
                spawn_tree,
                process_info,
                MapSet.put(visited, pid)
              )

            %{module: module_name} when not is_nil(module_name) ->
              module_name

            _ ->
              find_ancestor_module(
                parent_pid,
                spawn_tree,
                process_info,
                MapSet.put(visited, pid)
              )
          end
      end
    end
  end

  defp find_test_module({:current_stacktrace, frames}, module_name_set),
    do: find_test_module(frames, module_name_set)

  defp find_test_module(stacktrace, module_name_set) when is_list(stacktrace) do
    Enum.find_value(stacktrace, fn {mod, _fun, _arity, _loc} ->
      if MapSet.member?(module_name_set, mod), do: mod
    end)
  end

  defp find_test_module(_other, _module_name_set), do: nil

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
