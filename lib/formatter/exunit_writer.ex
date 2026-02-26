defmodule Perfetto.ExUnitFormatter.Writer do
  @moduledoc false

  # Handles trace message collection, packet building, and file I/O for the
  # ExUnit formatter.  Started by the formatter on suite_started and set as the
  # :erlang.trace tracer target so that high-volume :trace_ts messages never
  # queue behind ExUnit casts in the formatter's mailbox.
  #
  # All trace messages flow through ProcessTracker.handle_trace/2 before any
  # span/indexing logic. The Writer never pattern-matches on trace message types
  # directly in handle_info — it only processes events that handle_trace releases.

  use GenServer

  require Logger

  alias Perfetto.ProcessTracker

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

    stale_threshold = System.convert_time_unit(1, :second, :nanosecond)

    state = %{
      output_fd: fd,
      output_path: output_path,
      realtime_offset: Keyword.fetch!(opts, :realtime_offset),
      suite_track_uuid: Keyword.fetch!(opts, :suite_track_uuid),
      trace_config: Keyword.fetch!(opts, :trace_config),
      next_uuid: @module_track_uuid_start,
      # ProcessTracker — single source of truth for process ancestry & groups
      tracker: ProcessTracker.new(stale_threshold: stale_threshold),
      # Span model — module-indexed
      open_spans: %{},
      completed_spans: %{},
      module_uuids: %{},
      # User trace call stacks (per-pid, not module-indexed)
      call_stacks: %{},
      completed_traces: %{},
      # Process tracking — module-indexed
      proc_spans: %{},
      spawn_events: %{},
      next_spawned_uuid: @module_track_uuid_start + 100_000,
      next_flow_id: 1,
      # Deferred flush
      modules_ready_to_flush: MapSet.new(),
      # Pid roles — tracks whether a pid is a module runner, test runner,
      # or spawned helper. Used during flush to determine rendering target.
      # %{pid => :module | :test | :spawned}
      pid_roles: %{},
      # Set of pids known to descend from a :test-role process.
      # Used to filter spawned tracks to only show test-relevant processes.
      test_descendants: MapSet.new(),
      # Test outcomes (for future phase — eagerly pushed from Formatter)
      test_outcomes: %{},
      pending_outcome_spans: %{}
    }

    state =
      if Keyword.get(opts, :start_tracing, true),
        do: setup_tracing(state),
        else: state

    state =
      Map.merge(state, %{
        trace_msg_count: 0,
        # Debug counters — reported in flush_suite
        dbg_counts: %{
          calls_5tuple: 0,
          calls_6tuple: 0,
          returns: 0,
          spawns: 0,
          exits: 0,
          other: 0,
          seed_suite: 0,
          seed_module: 0,
          seed_test: 0,
          released_batches: 0,
          released_events: 0,
          spans_opened: 0,
          spans_closed: 0,
          user_calls: 0,
          user_returns: 0,
          packets_written: 0
        }
      })

    {:ok, state}
  end

  # --- Trace message handling ---
  # All trace messages go through ProcessTracker first, then released events
  # are processed via process_released_events/2.

  @impl true
  def handle_info({:trace_ts, _, _, _, _} = msg, state) do
    handle_trace_message(msg, state)
  end

  def handle_info({:trace_ts, _, _, _, _, _} = msg, state) do
    handle_trace_message(msg, state)
  end

  def handle_info(msg, state) when is_tuple(msg) and elem(msg, 0) == :trace_ts do
    Logger.debug(
      "Perfetto: unhandled trace_ts tuple size=#{tuple_size(msg)}: #{inspect(elem(msg, 2))}"
    )

    {:noreply, state}
  end

  def handle_info(_msg, state) do
    {:noreply, state}
  end

  defp handle_trace_message(msg, state) do
    count = state.trace_msg_count + 1
    state = %{state | trace_msg_count: count}
    state = bump_msg_type_counter(state, msg)

    {seed_tag, tracker, pid_roles, seed_streams} =
      maybe_register_seed(state.tracker, state.pid_roles, msg)

    state =
      if seed_tag do
        put_in(state.dbg_counts[seed_tag], state.dbg_counts[seed_tag] + 1)
      else
        state
      end

    {tracker, streams, warnings} = ProcessTracker.handle_trace(tracker, msg)
    state = %{state | tracker: tracker, pid_roles: pid_roles}
    state = log_tracker_warnings(state, warnings)
    # Process streams from register_seed first (children unblocked by seed),
    # then streams from handle_trace (the current message + any staleness flushes)
    all_streams = seed_streams ++ streams

    state =
      if all_streams != [] do
        total = all_streams |> Enum.map(fn {_pid, evts} -> length(evts) end) |> Enum.sum()
        dbg = state.dbg_counts

        dbg = %{
          dbg
          | released_batches: dbg.released_batches + 1,
            released_events: dbg.released_events + total
        }

        %{state | dbg_counts: dbg}
      else
        state
      end

    state = Enum.reduce(all_streams, state, &process_released_events/2)
    state = flush_pending_modules(state)
    {:noreply, state}
  end

  defp bump_msg_type_counter(state, msg) do
    key =
      case msg do
        {:trace_ts, _, :call, _mfa, _ts} -> :calls_5tuple
        {:trace_ts, _, :call, _mfa, _message, _ts} -> :calls_6tuple
        {:trace_ts, _, tag, _, _, _} when tag in [:return_from, :exception_from] -> :returns
        {:trace_ts, _, :spawn, _, _, _} -> :spawns
        {:trace_ts, _, :exit, _, _} -> :exits
        {:trace_ts, _, :spawned, _, _, _} -> :spawns
        _ -> :other
      end

    put_in(state.dbg_counts[key], state.dbg_counts[key] + 1)
  end

  # --- Cast handlers ---

  @impl true
  def handle_cast({:write_packets, packets}, state) do
    do_write_packets(packets, state.output_fd)
    {:noreply, state}
  end

  def handle_cast({:test_outcome, test_key, test_state}, state) do
    state = put_in(state.test_outcomes[test_key], test_state)

    # Handle race: if flush already happened for this test's span
    state =
      case Map.pop(state.pending_outcome_spans, test_key) do
        {nil, _} ->
          state

        {%{track_uuid: uuid, end_ts: end_ts}, remaining} ->
          # Emit instant event with outcome debug annotations
          offset = state.realtime_offset

          packets = [
            Perfetto.instant(uuid, end_ts + offset,
              name: "outcome",
              sequence_id: uuid,
              debug: %{"outcome" => format_outcome(test_state)}
            )
          ]

          do_write_packets(packets, state.output_fd)
          %{state | pending_outcome_spans: remaining}
      end

    {:noreply, state}
  end

  # --- Flush suite (sync) ---

  @impl true
  def handle_call({:flush_suite, payload}, _from, state) do
    %{suite_name: suite_name} = payload

    teardown_tracing(state)

    c = state.dbg_counts

    IO.puts(
      "[perfetto] flush_suite: trace_msgs=#{state.trace_msg_count} " <>
        "open_spans=#{map_size(state.open_spans)} " <>
        "completed_spans=#{map_size(state.completed_spans)} " <>
        "completed_traces=#{map_size(state.completed_traces)} " <>
        "proc_spans=#{map_size(state.proc_spans)} " <>
        "tracker_processes=#{map_size(state.tracker.processes)} " <>
        "tracker_pending=#{map_size(state.tracker.pending)} " <>
        "pid_roles=#{map_size(state.pid_roles)}"
    )

    IO.puts(
      "[perfetto] msg_types: calls_5t=#{c.calls_5tuple} calls_6t=#{c.calls_6tuple} " <>
        "returns=#{c.returns} spawns=#{c.spawns} exits=#{c.exits} other=#{c.other}"
    )

    IO.puts("[perfetto] seeds: suite=#{c.seed_suite} module=#{c.seed_module} test=#{c.seed_test}")

    IO.puts(
      "[perfetto] processing: released_batches=#{c.released_batches} " <>
        "released_events=#{c.released_events} " <>
        "spans_opened=#{c.spans_opened} spans_closed=#{c.spans_closed} " <>
        "user_calls=#{c.user_calls} user_returns=#{c.user_returns}"
    )

    # Drain all remaining buffered events from ProcessTracker
    {tracker, streams, warnings} = ProcessTracker.drain(state.tracker)

    if streams != [] do
      drain_events = streams |> Enum.map(fn {_pid, evts} -> length(evts) end) |> Enum.sum()

      IO.puts("[perfetto] drain released #{drain_events} events for #{length(streams)} pids")
    end

    state = %{state | tracker: tracker}
    state = log_tracker_warnings(state, warnings)
    state = Enum.reduce(streams, state, &process_released_events/2)

    # Flush any module buckets that accumulated after per-module flushes
    # (late data from spawned processes that outlived their module's flush)
    all_module_keys =
      MapSet.new()
      |> MapSet.union(state.completed_spans |> Map.keys() |> MapSet.new())
      |> MapSet.union(state.completed_traces |> Map.keys() |> MapSet.new())
      |> MapSet.union(state.proc_spans |> Map.keys() |> MapSet.new())
      |> MapSet.union(state.spawn_events |> Map.keys() |> MapSet.new())
      |> MapSet.delete(:suite)
      |> MapSet.delete(:unmatched)

    state =
      Enum.reduce(all_module_keys, state, fn module_name, st ->
        {packets, st} = do_flush_module(st, module_name)
        do_write_packets(packets, st.output_fd)
        st
      end)

    offset = state.realtime_offset

    # Find suite span from completed_spans[:suite]
    suite_spans = Map.get(state.completed_spans, :suite, [])
    suite_span = Enum.find(suite_spans, fn s -> s.type == :suite end)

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
              | open_spans: Map.delete(state.open_spans, key)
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

    # Flush :unmatched bucket to the fallback track
    unmatched_traces = Map.get(state.completed_traces, :unmatched, [])
    unmatched_packets = build_unmatched_packets(unmatched_traces, offset)

    # Write any remaining pending_outcome_spans without annotations
    state = %{state | pending_outcome_spans: %{}}

    do_write_packets(suite_packets ++ unmatched_packets, state.output_fd)
    :file.close(state.output_fd)

    {:reply, {:ok, state.output_path},
     %{state | output_fd: nil, completed_traces: %{}, completed_spans: %{}}}
  end

  @impl true
  def terminate(_reason, %{output_fd: fd}) when not is_nil(fd), do: :file.close(fd)
  def terminate(_reason, _state), do: :ok

  # --- Seed registration ---
  # Recognizes ExUnit-specific MFAs and registers the pid as a seed process
  # with the appropriate group (module name).

  defp maybe_register_seed(
         tracker,
         pid_roles,
         {:trace_ts, pid, :call, {ExUnit.Runner, :run_module, _args}, module_name, _ts}
       )
       when is_atom(module_name) do
    {tracker, streams} = ProcessTracker.register_seed(tracker, pid, module_name)
    {:seed_module, tracker, put_pid_role(pid_roles, pid, :module), streams}
  end

  defp maybe_register_seed(
         tracker,
         pid_roles,
         {:trace_ts, pid, :call, {ExUnit.Runner, :exec_test, _args}, test_struct, _ts}
       )
       when is_map(test_struct) do
    module = Map.get(test_struct, :module)

    if module do
      {tracker, streams} = ProcessTracker.register_seed(tracker, pid, module)
      {:seed_test, tracker, put_pid_role(pid_roles, pid, :test), streams}
    else
      {nil, tracker, pid_roles, []}
    end
  end

  defp maybe_register_seed(tracker, pid_roles, _msg), do: {nil, tracker, pid_roles, []}

  # Authoritative roles (:module, :test) always win over :spawned.
  defp put_pid_role(pid_roles, pid, role) when role in [:module, :test] do
    Map.put(pid_roles, pid, role)
  end

  defp put_pid_role(pid_roles, pid, role) do
    Map.put_new(pid_roles, pid, role)
  end

  # --- Process released events ---
  # Called for each {pid, events} pair released by ProcessTracker.
  # Contains span open/close, call-stack push/pop, proc_span/spawn_event
  # bookkeeping, and module-indexed insertion logic.

  defp process_released_events({pid, events}, state) do
    group = ProcessTracker.group(state.tracker, pid)

    Enum.reduce(events, state, fn event, st ->
      process_single_event(pid, group, event, st)
    end)
  end

  defp process_single_event(
         pid,
         group,
         {:trace_ts, pid, :call, {m, f, _args} = mfa, message, ts},
         state
       ) do
    mfa_key = {m, f, length(elem(mfa, 2))}

    case span_type_for(mfa_key) do
      :module ->
        state = bump_dbg(state, :spans_opened)
        handle_module_call(pid, group, message, ts, state)

      :test_body ->
        state = bump_dbg(state, :spans_opened)
        handle_test_body_call(pid, group, message, ts, state)

      nil ->
        state = bump_dbg(state, :user_calls)
        handle_user_trace_call(pid, group, mfa, message, ts, state)

      _other ->
        state
    end
  end

  defp process_single_event(pid, group, {:trace_ts, pid, :call, {m, f, _args} = mfa, ts}, state) do
    mfa_key = {m, f, length(elem(mfa, 2))}

    case span_type_for(mfa_key) do
      :suite ->
        state = bump_dbg(state, :spans_opened)
        handle_suite_call(pid, ts, state)

      :test_setup ->
        state = bump_dbg(state, :spans_opened)
        handle_test_setup_call(pid, group, ts, state)

      nil ->
        # User trace call without message — shouldn't happen with our match specs
        state

      _other ->
        state
    end
  end

  defp process_single_event(
         pid,
         group,
         {:trace_ts, pid, :return_from, {m, f, arity}, _result, ts},
         state
       ) do
    case span_type_for({m, f, arity}) do
      nil ->
        state = bump_dbg(state, :user_returns)
        handle_user_trace_return(pid, group, {m, f, arity}, ts, state)

      span_type ->
        state = bump_dbg(state, :spans_closed)
        state = close_span(pid, span_type, group, ts, state)

        # Check if this is return_from run_module — trigger deferred flush
        if span_type == :module do
          %{state | modules_ready_to_flush: MapSet.put(state.modules_ready_to_flush, group)}
        else
          state
        end
    end
  end

  defp process_single_event(
         pid,
         group,
         {:trace_ts, pid, :exception_from, {m, f, arity}, _class_value, ts},
         state
       ) do
    case span_type_for({m, f, arity}) do
      nil ->
        state = bump_dbg(state, :user_returns)
        handle_user_trace_return(pid, group, {m, f, arity}, ts, state)

      span_type ->
        state = bump_dbg(state, :spans_closed)
        state = close_span(pid, span_type, group, ts, state)

        if span_type == :module do
          %{state | modules_ready_to_flush: MapSet.put(state.modules_ready_to_flush, group)}
        else
          state
        end
    end
  end

  defp process_single_event(
         _pid,
         group,
         {:trace_ts, parent_pid, :spawn, child_pid, mfa, ts},
         state
       ) do
    spawn_ts = native_to_ns(ts)

    # Record the child's role as :spawned if not already a seed pid
    pid_roles = Map.put_new(state.pid_roles, child_pid, :spawned)
    child_role = Map.get(pid_roles, child_pid)

    # Only record proc_spans for truly spawned processes (not module/test runners).
    # Module/test runners get their own structural spans on the module track.
    child_group = ProcessTracker.group(state.tracker, child_pid) || group

    state = %{state | pid_roles: pid_roles}

    # Propagate test-descendant status: if parent is a :test pid or itself a
    # test descendant, mark the child as a test descendant too.
    is_test_descendant =
      Map.get(state.pid_roles, parent_pid) == :test or
        MapSet.member?(state.test_descendants, parent_pid)

    state =
      if is_test_descendant,
        do: %{state | test_descendants: MapSet.put(state.test_descendants, child_pid)},
        else: state

    if child_role == :spawned do
      proc_spans =
        add_to_module_map(state.proc_spans, child_group, child_pid, %{
          spawn_ts: spawn_ts,
          exit_ts: nil,
          spawn_mfa: mfa
        })

      flow_id = state.next_flow_id

      spawn_event = %{
        parent_pid: parent_pid,
        child_pid: child_pid,
        ts: spawn_ts,
        flow_id: flow_id
      }

      spawn_events = append_to_module_bucket(state.spawn_events, child_group, spawn_event)
      %{state | proc_spans: proc_spans, spawn_events: spawn_events, next_flow_id: flow_id + 1}
    else
      state
    end
  end

  defp process_single_event(
         _pid,
         _group,
         {:trace_ts, _child, :spawned, _parent, _mfa, _ts},
         state
       ) do
    # :spawned is handled by ProcessTracker for resolution.
    # By the time it's released here, the child is already resolved.
    # Nothing extra to do.
    state
  end

  defp process_single_event(pid, group, {:trace_ts, pid, :exit, _reason, ts}, state) do
    exit_ts = native_to_ns(ts)

    # Close open spans for this pid (safety net)
    {to_close, remaining} =
      Enum.split_with(state.open_spans, fn {{span_pid, _type}, _span} -> span_pid == pid end)

    state =
      Enum.reduce(to_close, %{state | open_spans: Map.new(remaining)}, fn {_key, span}, st ->
        closed = %{span | end_ts: exit_ts}
        bucket = span_group(closed, group)
        %{st | completed_spans: append_to_module_bucket(st.completed_spans, bucket, closed)}
      end)

    # Update proc_spans exit_ts
    state = update_proc_span_exit(state, pid, group, exit_ts)

    state
  end

  defp process_single_event(_pid, _group, _event, state) do
    # Unknown event type — ignore
    state
  end

  # --- Span handling helpers ---

  defp handle_module_call(pid, _group, module_name, ts, state) do
    start_ts = native_to_ns(ts)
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
    %{state | open_spans: open_spans}
  end

  defp handle_test_body_call(pid, group, test_struct, ts, state) do
    start_ts = native_to_ns(ts)
    test_module = Map.get(test_struct, :module)
    test_name = Map.get(test_struct, :name)

    {uuid, state} = ensure_module_uuid(state, test_module || group)
    name = test_name |> Atom.to_string() |> String.replace_prefix("test ", "")

    span = %{
      type: :test_body,
      pid: pid,
      start_ts: start_ts,
      end_ts: nil,
      label: name,
      track_uuid: uuid,
      test_key: {test_module, test_name}
    }

    open_spans = Map.put(state.open_spans, {pid, :test_body}, span)
    %{state | open_spans: open_spans}
  end

  defp handle_suite_call(pid, ts, state) do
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
    %{state | open_spans: open_spans}
  end

  defp handle_test_setup_call(pid, group, ts, state) do
    start_ts = native_to_ns(ts)
    {uuid, state} = ensure_module_uuid(state, group)

    span = %{
      type: :test_setup,
      pid: pid,
      start_ts: start_ts,
      end_ts: nil,
      label: "setup",
      track_uuid: uuid
    }

    open_spans = Map.put(state.open_spans, {pid, :test_setup}, span)
    %{state | open_spans: open_spans}
  end

  defp close_span(pid, span_type, group, ts, state) do
    end_ts = native_to_ns(ts)
    key = {pid, span_type}

    case Map.pop(state.open_spans, key) do
      {nil, _} ->
        state

      {span, remaining} ->
        completed = %{span | end_ts: end_ts}
        bucket = span_group(completed, group)

        %{
          state
          | open_spans: remaining,
            completed_spans: append_to_module_bucket(state.completed_spans, bucket, completed)
        }
    end
  end

  # Determine the bucket for a completed span
  defp span_group(%{type: :suite}, _group), do: :suite
  defp span_group(_span, group), do: group

  # --- User trace handling ---

  defp handle_user_trace_call(pid, _group, mfa, stacktrace, ts, state) do
    entry = %{
      mfa: {elem(mfa, 0), elem(mfa, 1), length(elem(mfa, 2))},
      start_ts: native_to_ns(ts),
      stacktrace: stacktrace
    }

    call_stacks = Map.update(state.call_stacks, pid, [entry], &[entry | &1])
    %{state | call_stacks: call_stacks}
  end

  defp handle_user_trace_return(pid, group, {m, f, arity}, ts, state) do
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
        bucket = group || :unmatched
        completed_traces = append_to_module_bucket(state.completed_traces, bucket, completed)
        %{state | call_stacks: call_stacks, completed_traces: completed_traces}

      _ ->
        state
    end
  end

  # --- Deferred flush ---

  defp flush_pending_modules(state) do
    if MapSet.size(state.modules_ready_to_flush) == 0 do
      state
    else
      modules = state.modules_ready_to_flush
      state = %{state | modules_ready_to_flush: MapSet.new()}

      Enum.reduce(modules, state, fn module_name, st ->
        {packets, st} = do_flush_module(st, module_name)
        do_write_packets(packets, st.output_fd)
        st
      end)
    end
  end

  # --- Module flush (internal) ---

  defp do_flush_module(state, module_name) do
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

    # Pop module bucket from completed_spans
    {module_spans, remaining_spans} = Map.pop(state.completed_spans, module_name, [])
    state = %{state | completed_spans: remaining_spans}

    # Build span packets (module, setup_all, test_setup, test_body)
    span_packets =
      module_spans
      |> Enum.sort_by(& &1.start_ts)
      |> Enum.flat_map(fn span ->
        uuid = span.track_uuid || module_uuid

        name =
          case span.type do
            :test_body ->
              test_key = Map.get(span, :test_key)
              test_state = if test_key, do: Map.get(state.test_outcomes, test_key)
              format_test_name(span.label, test_state)

            _ ->
              span.label
          end

        begin_opts =
          [name: name, sequence_id: uuid] ++
            if(span.pid, do: [debug: %{"pid" => inspect(span.pid)}], else: [])

        end_opts = [sequence_id: uuid]

        # Add outcome debug annotations to end_slice for test spans
        end_opts =
          case span.type do
            :test_body ->
              test_key = Map.get(span, :test_key)
              test_state = if test_key, do: Map.get(state.test_outcomes, test_key)

              if test_state do
                Keyword.put(end_opts, :debug, %{"outcome" => format_outcome(test_state)})
              else
                end_opts
              end

            _ ->
              end_opts
          end

        # Handle pending outcome spans for tests without outcomes yet
        if span.end_ts do
          [
            Perfetto.begin_slice(uuid, span.start_ts + offset, begin_opts),
            Perfetto.end_slice(uuid, span.end_ts + offset, end_opts)
          ]
        else
          [Perfetto.begin_slice(uuid, span.start_ts + offset, begin_opts)]
        end
      end)

    # Record pending outcome spans for test spans that don't have outcomes yet
    state =
      Enum.reduce(module_spans, state, fn span, st ->
        case span.type do
          :test_body ->
            test_key = Map.get(span, :test_key)

            if test_key && !Map.has_key?(st.test_outcomes, test_key) && span.end_ts do
              uuid = span.track_uuid || module_uuid
              put_in(st.pending_outcome_spans[test_key], %{track_uuid: uuid, end_ts: span.end_ts})
            else
              st
            end

          _ ->
            st
        end
      end)

    # Pop user traces for this module
    {module_traces, remaining_traces} = Map.pop(state.completed_traces, module_name, [])
    state = %{state | completed_traces: remaining_traces}

    # Determine roles for traces
    # Direct traces (from module/test pids) go on the module track
    # Spawned traces go on spawned process tracks
    {direct_traces, spawned_traces} =
      Enum.split_with(module_traces, fn trace ->
        Map.get(state.pid_roles, trace.pid) in [:module, :test]
      end)

    # Filter spawned traces to test descendants only
    spawned_traces =
      Enum.filter(spawned_traces, fn trace ->
        MapSet.member?(state.test_descendants, trace.pid)
      end)

    modules_map = %{module_name => %{uuid: module_uuid}}
    direct_packets = build_direct_trace_packets(direct_traces, modules_map, offset)

    # Pop proc_spans for this module, filtering out module/test pids
    # (they get structural spans on the module track, not spawned tracks)
    {all_procs, remaining_procs} = Map.pop(state.proc_spans, module_name, %{})

    matched_procs =
      Map.reject(all_procs, fn {pid, _info} ->
        Map.get(state.pid_roles, pid) in [:module, :test]
      end)

    # Filter to test descendants only — exclude ExUnit infra spawns
    matched_procs =
      Map.filter(matched_procs, fn {pid, _} ->
        MapSet.member?(state.test_descendants, pid)
      end)

    state = %{state | proc_spans: remaining_procs}

    # Pop spawn events for this module, filtering out module/test pids
    {all_spawn_events, remaining_spawn_events} = Map.pop(state.spawn_events, module_name, [])

    module_spawn_events =
      Enum.reject(all_spawn_events, fn event ->
        Map.get(state.pid_roles, event.child_pid) in [:module, :test]
      end)

    # Filter spawn events to test descendants only
    module_spawn_events =
      Enum.filter(module_spawn_events, fn event ->
        MapSet.member?(state.test_descendants, event.child_pid)
      end)

    state = %{state | spawn_events: remaining_spawn_events}

    # Build spawned process packets
    {spawned_packets, next_spawned_uuid} =
      build_spawned_packets(
        spawned_traces,
        matched_procs,
        module_spawn_events,
        module_name,
        module_uuid,
        offset,
        state.next_spawned_uuid
      )

    all_packets = [track_desc | span_packets ++ direct_packets ++ spawned_packets]

    state = %{state | next_spawned_uuid: next_spawned_uuid}

    # Prune pids that belonged to this module from ProcessTracker
    pids_to_prune =
      Map.keys(matched_procs)
      |> Enum.concat(
        module_spans
        |> Enum.filter(&(&1.type == :module))
        |> Enum.map(& &1.pid)
      )
      |> Enum.uniq()

    tracker =
      Enum.reduce(pids_to_prune, state.tracker, fn pid, trk ->
        ProcessTracker.prune(trk, pid)
      end)

    state = %{state | tracker: tracker}

    {all_packets, state}
  end

  # --- Packet building helpers ---

  defp build_direct_trace_packets(traces, modules, offset) do
    traces
    |> Enum.sort_by(& &1.start_ts)
    |> Enum.flat_map(fn trace ->
      # Find the module this trace belongs to
      module_name = find_trace_module(trace, modules)

      case module_name && Map.get(modules, module_name) do
        nil ->
          []

        module_info ->
          name = format_mfa(trace.mfa)
          frames = Perfetto.Stacktrace.from_otp(trace.stacktrace)

          [
            Perfetto.begin_slice(module_info.uuid, trace.start_ts + offset,
              name: name,
              callstack: frames,
              sequence_id: module_info.uuid
            ),
            Perfetto.end_slice(module_info.uuid, trace.end_ts + offset,
              sequence_id: module_info.uuid
            )
          ]
      end
    end)
  end

  defp find_trace_module(_trace, modules) when map_size(modules) == 1 do
    modules |> Map.keys() |> hd()
  end

  defp find_trace_module(_trace, _modules), do: nil

  defp build_spawned_packets(
         spawned_traces,
         matched_procs,
         spawn_events,
         module_name,
         module_uuid,
         offset,
         next_uuid
       ) do
    spawned_calls_by_pid = Enum.group_by(spawned_traces, & &1.pid)

    proc_pids = Map.keys(matched_procs) |> MapSet.new()
    call_pids = Map.keys(spawned_calls_by_pid) |> MapSet.new()
    all_pids = MapSet.union(proc_pids, call_pids)

    if MapSet.size(all_pids) == 0 do
      {[], next_uuid}
    else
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
              [trace | _] -> trace.start_ts
              _ -> nil
            end

          min_non_nil(proc_ts, call_ts)
        end)

      # First pass: assign track UUIDs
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

          {spawn_instant_packets, lifetime_packets} =
            case Map.get(matched_procs, pid) do
              nil ->
                {[], []}

              info ->
                name = format_spawn_mfa(info.spawn_mfa)
                spawn_event = Map.get(spawn_events_by_child, pid)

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
                Enum.flat_map(traces, fn trace ->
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

  # --- Module-indexed map helpers ---

  # For proc_spans: %{module => %{pid => info}}
  defp add_to_module_map(map, group, key, value) do
    Map.update(map, group, %{key => value}, fn inner ->
      Map.put(inner, key, value)
    end)
  end

  # For lists: %{module => [item]}
  defp append_to_module_bucket(map, group, item) do
    Map.update(map, group, [item], fn list -> [item | list] end)
  end

  # Update exit_ts in a module-indexed proc_spans map
  defp update_proc_span_exit(state, pid, group, exit_ts) do
    case get_in(state.proc_spans, [group, pid]) do
      nil ->
        Logger.debug(
          "update_proc_span_exit: pid #{inspect(pid)} not found in expected group #{inspect(group)}, skipping"
        )

        state

      info ->
        updated = %{info | exit_ts: exit_ts}
        put_in(state.proc_spans[group][pid], updated)
    end
  end

  # --- Tracing setup/teardown ---
  #
  # OTP 27 introduced the :trace module with isolated trace sessions.
  # The legacy erlang:trace/3 API operates on a shared "legacy session"
  # that can silently fail (returning 0 processes traced) depending on
  # OTP version and runtime state.  We use :trace.session_create/3 when
  # available and fall back to the legacy API for OTP < 27.

  defp setup_tracing(%{trace_config: trace_config} = state) do
    use_sessions = function_exported?(:trace, :session_create, 3)
    otp_rel = :erlang.system_info(:otp_release) |> List.to_string()

    IO.puts(
      "[perfetto] setup_tracing: use_sessions=#{use_sessions} otp=#{otp_rel} elixir=#{System.version()} trace_module_loaded=#{Code.ensure_loaded?(:trace)}"
    )

    if use_sessions do
      setup_tracing_session(trace_config, state)
    else
      setup_tracing_legacy(trace_config, state)
    end
  rescue
    e ->
      IO.puts(
        "[perfetto] SETUP FAILED: #{Exception.message(e)}\n#{Exception.format_stacktrace(__STACKTRACE__)}"
      )

      %{state | trace_config: []}
  end

  # OTP 27+ : create an isolated trace session
  defp setup_tracing_session(trace_config, state) do
    session = :trace.session_create(:perfetto, self(), [])

    # Ensure modules are loaded before setting trace patterns.
    # :trace.function (and :erlang.trace_pattern) silently return 0
    # when the target module isn't loaded yet.
    Code.ensure_loaded(ExUnit.Runner)

    for {m, _f, _a} <- trace_config do
      Code.ensure_loaded(m)
    end

    # User-configured trace patterns
    # Must use [:local] in OTP 27 sessions — global patterns ([]) are not
    # session-scoped, so trace messages would not be routed to this session's
    # tracer process. :local is a superset that traces both exported and
    # internal calls, which is fine for our purposes.
    for {m, f, a} <- trace_config do
      n =
        :trace.function(
          session,
          {m, f, a},
          [{:_, [], [{:exception_trace}, {:message, {:current_stacktrace, 20}}]}],
          [:local]
        )

      IO.puts("[perfetto] trace pattern #{inspect(m)}.#{f}/#{a} matched #{n} functions")
    end

    # ExUnit.Runner patterns (local)
    try_session_pattern(session, {ExUnit.Runner, :run, 2}, [{:_, [], [{:exception_trace}]}])

    for arity <- [2, 3, 4, 5] do
      match_spec =
        case arity do
          2 -> [{[:_, :"$1"], [], [{:exception_trace}, {:message, :"$1"}]}]
          3 -> [{[:_, :"$1", :_], [], [{:exception_trace}, {:message, :"$1"}]}]
          4 -> [{[:_, :"$1", :_, :_], [], [{:exception_trace}, {:message, :"$1"}]}]
          5 -> [{[:_, :"$1", :_, :_, :_], [], [{:exception_trace}, {:message, :"$1"}]}]
        end

      try_session_pattern(session, {ExUnit.Runner, :run_module, arity}, match_spec)
    end

    try_session_pattern(
      session,
      {ExUnit.Runner, :exec_test_setup, 2},
      [{:_, [], [{:exception_trace}]}]
    )

    try_session_pattern(
      session,
      {ExUnit.Runner, :exec_test, 2},
      [{[:"$1", :_], [], [{:exception_trace}, {:message, :"$1"}]}]
    )

    # Enable tracing on all processes (tracer is bound to the session)
    n =
      :trace.process(session, :all, true, [
        :call,
        :procs,
        :monotonic_timestamp,
        :set_on_spawn
      ])

    IO.puts(
      "[perfetto] session tracing enabled on #{n} processes, session=#{inspect(session)}, tracer=#{inspect(self())}"
    )

    Map.put(state, :trace_session, session)
  end

  defp try_session_pattern(session, {m, f, a}, match_spec) do
    n = :trace.function(session, {m, f, a}, match_spec, [:local])
    IO.puts("[perfetto] local trace pattern #{inspect(m)}.#{f}/#{a} matched #{n} functions")
    n
  rescue
    e ->
      IO.puts(
        "[perfetto] local trace pattern #{inspect(m)}.#{f}/#{a} failed: #{Exception.message(e)}"
      )

      :skip
  end

  # OTP < 27 : legacy erlang:trace/3 API
  defp setup_tracing_legacy(trace_config, state) do
    # Ensure modules are loaded before setting trace patterns.
    # :erlang.trace_pattern silently returns 0 when the target module
    # isn't loaded yet.
    Code.ensure_loaded(ExUnit.Runner)

    for {m, _f, _a} <- trace_config do
      Code.ensure_loaded(m)
    end

    for {m, f, a} <- trace_config do
      n =
        :erlang.trace_pattern(
          {m, f, a},
          [{:_, [], [{:exception_trace}, {:message, {:current_stacktrace, 20}}]}],
          []
        )

      IO.puts("[perfetto] legacy trace pattern #{inspect(m)}.#{f}/#{a} matched #{n} functions")
    end

    try_trace_pattern({ExUnit.Runner, :run, 2}, [{:_, [], [{:exception_trace}]}])

    for arity <- [2, 3, 4, 5] do
      match_spec =
        case arity do
          2 -> [{[:_, :"$1"], [], [{:exception_trace}, {:message, :"$1"}]}]
          3 -> [{[:_, :"$1", :_], [], [{:exception_trace}, {:message, :"$1"}]}]
          4 -> [{[:_, :"$1", :_, :_], [], [{:exception_trace}, {:message, :"$1"}]}]
          5 -> [{[:_, :"$1", :_, :_, :_], [], [{:exception_trace}, {:message, :"$1"}]}]
        end

      try_trace_pattern({ExUnit.Runner, :run_module, arity}, match_spec)
    end

    try_trace_pattern(
      {ExUnit.Runner, :exec_test_setup, 2},
      [{:_, [], [{:exception_trace}]}]
    )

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
  end

  defp try_trace_pattern({m, f, a}, match_spec) do
    case :erlang.trace_pattern({m, f, a}, match_spec, [:local]) do
      0 ->
        IO.puts("[perfetto] legacy local pattern #{inspect(m)}.#{f}/#{a} matched 0 functions")
        :skip

      n ->
        IO.puts("[perfetto] legacy local pattern #{inspect(m)}.#{f}/#{a} matched #{n} functions")
        n
    end
  rescue
    e ->
      IO.puts(
        "[perfetto] legacy local pattern #{inspect(m)}.#{f}/#{a} failed: #{Exception.message(e)}"
      )

      :skip
  end

  defp teardown_tracing(state) do
    case Map.get(state, :trace_session) do
      nil -> teardown_tracing_legacy(state)
      session -> :trace.session_destroy(session)
    end
  rescue
    _ -> :ok
  end

  defp teardown_tracing_legacy(%{trace_config: trace_config}) do
    :erlang.trace(:all, false, [:call, :procs])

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

    :ok
  rescue
    _ -> :ok
  end

  # --- Span helpers ---

  defp span_type_for({ExUnit.Runner, :run, _}), do: :suite
  defp span_type_for({ExUnit.Runner, :run_module, _}), do: :module
  defp span_type_for({ExUnit.Runner, :exec_test_setup, _}), do: :test_setup
  defp span_type_for({ExUnit.Runner, :exec_test, _}), do: :test_body
  defp span_type_for(_), do: nil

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

  defp native_to_ns(ts) do
    System.convert_time_unit(ts, :native, :nanosecond)
  end

  # --- Warning logging ---

  defp log_tracker_warnings(state, []), do: state

  defp log_tracker_warnings(state, warnings) do
    for {:stale_process, pid, age_ns} <- warnings do
      age_ms = div(age_ns, 1_000_000)
      Logger.warning("Perfetto: stale process #{inspect(pid)} (#{age_ms}ms in trace time)")
    end

    state
  end

  # --- Formatting helpers ---

  defp bump_dbg(state, key) do
    put_in(state.dbg_counts[key], state.dbg_counts[key] + 1)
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

  defp format_outcome(nil), do: "passed"
  defp format_outcome({:failed, info}), do: "FAILED: #{inspect(info)}"
  defp format_outcome({:excluded, reason}), do: "EXCLUDED: #{reason}"
  defp format_outcome({:skipped, reason}), do: "SKIPPED: #{reason}"
  defp format_outcome({:invalid, info}), do: "INVALID: #{inspect(info)}"
  defp format_outcome(other), do: inspect(other)
end
