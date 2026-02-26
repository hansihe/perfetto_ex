defmodule Perfetto.ProcessTracker do
  @moduledoc """
  Tracks process ancestry and group propagation from BEAM trace messages,
  providing a sound ordering guarantee: a process's group is always known
  before any of its trace events are delivered to the consumer.

  ## Why this exists

  The BEAM tracing system delivers messages per-process: each process's trace
  events are ordered relative to each other, but there is no ordering guarantee
  *across* processes. When process P spawns child C:

    - P's stream contains `{:trace_ts, P, :spawn, C, mfa, ts}`
    - C's stream contains `{:trace_ts, C, :spawned, P, mfa, ts}`
    - C's stream then contains `:call`, `:return_from`, etc.

  C's `:call` events can arrive at the trace consumer before P's `:spawn`
  message, making group attribution impossible.

  ## Buffering strategy

  When we see a new process (via `:spawned` or other events) and have not yet
  seen the parent's `:spawn` signal, we buffer the child's events. Once the
  parent's `:spawn` arrives, the parent-child link is established, the group
  is propagated, and buffered events are released in order.

  If the parent's `:spawn` arrives first, the child is resolved immediately
  and its subsequent events pass through without buffering.

  This is **transitive**: if C spawns grandchild G while C is still buffered,
  C's `:spawn` of G is recorded as a waiter. When C resolves, its waiters
  are processed, resolving G in turn.

  ## Staleness flushing

  The tracker updates an internal timestamp watermark from each incoming event.
  Periodically it sweeps all entries in `pending` — any whose oldest buffered
  event is older than `stale_threshold` (in trace-time nanoseconds) behind the
  current watermark are force-released into `streams` with an `:unmatched`
  group, and a corresponding `{:stale_process, pid, age_ns}` warning is
  appended. This runs on the trace event timebase, not wall-clock time, so it
  is immune to processing lag from mailbox backlog.

  The sweep is amortized: it runs only when the watermark has advanced by at
  least `sweep_interval` nanoseconds since the last sweep.

  ## Seed processes

  Root processes are registered via `register_seed/3` with a known group,
  which marks them as fully resolved. What constitutes a "seed" is determined
  by the caller.

  ## API

  This module is a pure data structure (no GenServer). The owner feeds in raw
  trace tuples via `handle_trace/2` and gets back `{tracker, streams, warnings}`
  where `streams` is `%{pid => [events]}` — per-process event streams that are
  now safe to process, and `warnings` is a list of `{:stale_process, pid, age_ns}`.

  At teardown, `drain/1` releases all still-pending buffers so their events
  are not lost.
  """

  defstruct processes: %{},
            pending: %{},
            spawn_tree: %{},
            spawn_waiters: %{},
            watermark: 0,
            last_sweep_at: 0,
            stale_threshold: :infinity,
            sweep_interval: :infinity

  @typedoc """
  Per-process tracking state.

  - `:group` — an arbitrary term propagated from parent to child
  - `:spawn_mfa` — the MFA the process was spawned with
  - `:spawn_ts` — timestamp of the spawn
  - `:exit_ts` — timestamp of exit, or nil if still alive
  """
  @type process_info :: %{
          group: term(),
          spawn_mfa: term() | nil,
          spawn_ts: term() | nil,
          exit_ts: term() | nil
        }

  @typedoc """
  Pending (buffered) state for a process awaiting its parent's `:spawn` signal.

  - `:parent` — the parent pid
  - `:mfa` — spawn MFA (from `:spawned` message)
  - `:ts` — spawn timestamp
  - `:buffer` — buffered trace messages in reverse arrival order
  """
  @type pending_info :: %{
          parent: pid(),
          mfa: term(),
          ts: term(),
          buffer: [tuple()]
        }

  @type warning :: {:stale_process, pid(), non_neg_integer()}

  @type t :: %__MODULE__{
          processes: %{pid() => process_info()},
          pending: %{pid() => pending_info()},
          spawn_tree: %{pid() => pid()},
          spawn_waiters: %{pid() => [{pid(), term(), term()}]},
          watermark: non_neg_integer(),
          last_sweep_at: non_neg_integer(),
          stale_threshold: non_neg_integer() | :infinity,
          sweep_interval: non_neg_integer() | :infinity
        }

  @doc """
  Creates a new empty tracker with default options (no staleness flushing).
  """
  @spec new() :: t()
  def new, do: %__MODULE__{}

  @doc """
  Creates a new tracker with options.

  ## Options

  - `:stale_threshold` — nanoseconds of trace time before a pending process
    is considered stale and force-released with `:unmatched` group.
    Default: `:infinity` (no staleness flushing).
  - `:sweep_interval` — nanoseconds of watermark advance between sweeps.
    Default: `stale_threshold / 4` when `stale_threshold` is set, `:infinity` otherwise.
  """
  @spec new(keyword()) :: t()
  def new(opts) when is_list(opts) do
    threshold = Keyword.get(opts, :stale_threshold, :infinity)

    interval =
      Keyword.get_lazy(opts, :sweep_interval, fn ->
        case threshold do
          :infinity -> :infinity
          n when is_integer(n) -> div(n, 4)
        end
      end)

    %__MODULE__{
      stale_threshold: threshold,
      sweep_interval: interval
    }
  end

  @doc """
  Registers a seed process with a known group. Seed processes are the roots of
  the spawn tree and bypass buffering since they have no traced parent.

  If any children of this seed are already pending (their `:spawned` arrived
  before the seed was registered), they are resolved and their buffered events
  are returned in `streams`.

  Returns `{tracker, streams}` (no warnings — seed registration resolves
  children deterministically).
  """
  @spec register_seed(t(), pid(), term()) :: {t(), streams()}
  def register_seed(%__MODULE__{} = tracker, pid, group) do
    info = %{group: group, spawn_mfa: nil, spawn_ts: nil, exit_ts: nil}
    tracker = put_in(tracker.processes[pid], merge_process_info(tracker.processes[pid], info))

    # Resolve any pending children whose parent is this seed.
    # Their :spawned arrived before the seed was registered.
    children =
      for {child_pid, %{parent: ^pid} = pending} <- tracker.pending,
          do: {child_pid, pending}

    Enum.reduce(children, {tracker, %{}}, fn {child_pid, pending}, {trk, acc} ->
      {trk, new_streams} = resolve_child(trk, pid, child_pid, pending.mfa, pending.ts)
      {trk, merge_streams(acc, new_streams)}
    end)
  end

  @typedoc "Per-process streams of released events."
  @type streams :: %{pid() => [tuple()]}

  @doc """
  Feeds a raw trace message into the tracker. Returns `{tracker, streams, warnings}`
  where `streams` is `%{pid => [events]}` — per-process event lists whose
  originating process now has a known group, in stream order; and `warnings`
  is a list of `{:stale_process, pid, age_ns}` for any stale entries flushed.

  Handles these trace message shapes:

  - `{:trace_ts, parent, :spawn, child, mfa, ts}` — parent-side spawn signal;
    resolves the child immediately if the parent is resolved, or registers a
    waiter if the parent is still pending
  - `{:trace_ts, child, :spawned, parent, mfa, ts}` — child-side spawn;
    passes through if child is already resolved, otherwise buffers
  - `{:trace_ts, pid, :exit, reason, ts}` — process exit
  - Any other trace tuple — buffered if pid is pending, passed through otherwise
  """
  @spec handle_trace(t(), tuple()) :: {t(), streams(), [warning()]}
  def handle_trace(%__MODULE__{} = tracker, {:trace_ts, parent, :spawn, child, mfa, ts}) do
    tracker = update_watermark(tracker, ts)
    {tracker, streams} = handle_spawn(tracker, parent, child, mfa, ts)
    maybe_sweep_stale(tracker, streams)
  end

  def handle_trace(%__MODULE__{} = tracker, {:trace_ts, child, :spawned, parent, mfa, ts}) do
    tracker = update_watermark(tracker, ts)
    {tracker, streams} = handle_spawned(tracker, parent, child, mfa, ts)
    maybe_sweep_stale(tracker, streams)
  end

  def handle_trace(%__MODULE__{} = tracker, {:trace_ts, pid, :exit, _reason, ts} = msg) do
    tracker = update_watermark(tracker, ts)

    {tracker, streams} =
      case Map.get(tracker.pending, pid) do
        nil ->
          tracker = record_exit(tracker, pid, ts)
          {tracker, %{pid => [msg]}}

        pending ->
          tracker = put_in(tracker.pending[pid], %{pending | buffer: [msg | pending.buffer]})
          {tracker, %{}}
      end

    maybe_sweep_stale(tracker, streams)
  end

  def handle_trace(%__MODULE__{} = tracker, msg) when is_tuple(msg) and tuple_size(msg) >= 3 do
    ts = elem(msg, tuple_size(msg) - 1)
    tracker = update_watermark(tracker, ts)
    pid = elem(msg, 1)

    {tracker, streams} =
      case Map.get(tracker.pending, pid) do
        nil ->
          {tracker, %{pid => [msg]}}

        pending ->
          tracker = put_in(tracker.pending[pid], %{pending | buffer: [msg | pending.buffer]})
          {tracker, %{}}
      end

    maybe_sweep_stale(tracker, streams)
  end

  def handle_trace(%__MODULE__{} = tracker, _msg) do
    {tracker, %{}, []}
  end

  @doc """
  Returns the group associated with the given pid, or nil if unknown.
  """
  @spec group(t(), pid()) :: term() | nil
  def group(%__MODULE__{} = tracker, pid) do
    case Map.get(tracker.processes, pid) do
      nil -> nil
      %{group: g} -> g
    end
  end

  @doc """
  Returns the full process info for the given pid, or nil.
  """
  @spec get_info(t(), pid()) :: process_info() | nil
  def get_info(%__MODULE__{} = tracker, pid) do
    Map.get(tracker.processes, pid)
  end

  @doc """
  Returns the parent pid for the given pid, or nil.
  """
  @spec parent(t(), pid()) :: pid() | nil
  def parent(%__MODULE__{} = tracker, pid) do
    Map.get(tracker.spawn_tree, pid)
  end

  @doc """
  Drains all pending buffers, releasing their events regardless of state.
  Used at teardown to ensure no events are lost.

  Returns `{tracker, streams, warnings}` where all pending buffers have been
  flushed and the pending map is empty. Warnings include
  `{:stale_process, pid, age_ns}` for each drained pid.
  """
  @spec drain(t()) :: {t(), streams(), [warning()]}
  def drain(%__MODULE__{} = tracker) do
    watermark = tracker.watermark

    {streams, warnings, tracker} =
      Enum.reduce(tracker.pending, {%{}, [], tracker}, fn {child_pid, pending},
                                                          {acc, warns, trk} ->
        trk = ensure_process_entry(trk, child_pid, pending)
        age = oldest_event_age(pending, watermark)
        warns = [{:stale_process, child_pid, age} | warns]
        {Map.put(acc, child_pid, :lists.reverse(pending.buffer)), warns, trk}
      end)

    tracker = %{tracker | pending: %{}, spawn_waiters: %{}}
    {tracker, streams, warnings}
  end

  @doc """
  Removes a process from tracking. Called after all data for this process has
  been consumed. Cleans up `processes`, `spawn_tree`, and `pending`.
  """
  @spec prune(t(), pid()) :: t()
  def prune(%__MODULE__{} = tracker, pid) do
    %{
      tracker
      | processes: Map.delete(tracker.processes, pid),
        spawn_tree: Map.delete(tracker.spawn_tree, pid),
        pending: Map.delete(tracker.pending, pid),
        spawn_waiters: Map.delete(tracker.spawn_waiters, pid)
    }
  end

  # -- Private --

  defp update_watermark(tracker, ts) when is_integer(ts) and ts > 0 do
    if ts > tracker.watermark do
      %{tracker | watermark: ts}
    else
      tracker
    end
  end

  defp update_watermark(tracker, _ts), do: tracker

  # Amortized staleness sweep. Only runs when watermark has advanced by
  # at least sweep_interval since the last sweep.
  defp maybe_sweep_stale(tracker, streams) do
    case tracker.stale_threshold do
      :infinity ->
        {tracker, streams, []}

      threshold ->
        interval = tracker.sweep_interval
        gap = tracker.watermark - tracker.last_sweep_at

        if is_integer(interval) and gap >= interval do
          sweep_stale(tracker, streams, threshold)
        else
          {tracker, streams, []}
        end
    end
  end

  defp sweep_stale(tracker, streams, threshold) do
    watermark = tracker.watermark

    {stale_pids, warnings} =
      Enum.reduce(tracker.pending, {[], []}, fn {pid, pending}, {pids, warns} ->
        age = oldest_event_age(pending, watermark)

        if age >= threshold do
          {[{pid, pending} | pids], [{:stale_process, pid, age} | warns]}
        else
          {pids, warns}
        end
      end)

    if stale_pids == [] do
      tracker = %{tracker | last_sweep_at: watermark}
      {tracker, streams, []}
    else
      {new_streams, tracker} =
        Enum.reduce(stale_pids, {%{}, tracker}, fn {pid, pending}, {acc, trk} ->
          trk = ensure_process_entry_with_group(trk, pid, pending, :unmatched)
          buffer = :lists.reverse(pending.buffer)
          trk = %{trk | pending: Map.delete(trk.pending, pid)}
          {Map.put(acc, pid, buffer), trk}
        end)

      tracker = %{tracker | last_sweep_at: watermark}
      {tracker, merge_streams(streams, new_streams), warnings}
    end
  end

  defp oldest_event_age(%{oldest_ts: oldest_ts}, watermark)
       when is_integer(oldest_ts) and oldest_ts > 0 do
    max(watermark - oldest_ts, 0)
  end

  defp oldest_event_age(_pending, _watermark), do: 0

  defp extract_ts(msg) when is_tuple(msg) do
    elem(msg, tuple_size(msg) - 1)
  end

  defp extract_ts(_), do: 0

  defp handle_spawn(tracker, parent, child, mfa, ts) do
    spawn_msg = {:trace_ts, parent, :spawn, child, mfa, ts}

    cond do
      Map.has_key?(tracker.pending, parent) ->
        # Parent is still pending — buffer the spawn msg and register a waiter.
        # When the parent resolves, the waiter will trigger resolve_child.
        parent_pending = tracker.pending[parent]
        parent_pending = %{parent_pending | buffer: [spawn_msg | parent_pending.buffer]}
        tracker = put_in(tracker.pending[parent], parent_pending)
        waiters = Map.get(tracker.spawn_waiters, parent, [])
        tracker = put_in(tracker.spawn_waiters[parent], [{child, mfa, ts} | waiters])
        {tracker, %{}}

      Map.has_key?(tracker.processes, child) ->
        # Duplicate :spawn — child already resolved
        {tracker, %{}}

      true ->
        # Parent is resolved — resolve child immediately
        {tracker, child_streams} = resolve_child(tracker, parent, child, mfa, ts)
        {tracker, merge_streams(%{parent => [spawn_msg]}, child_streams)}
    end
  end

  defp handle_spawned(tracker, parent, child, mfa, ts) do
    spawned_msg = {:trace_ts, child, :spawned, parent, mfa, ts}

    cond do
      Map.has_key?(tracker.processes, child) ->
        # Child already resolved (:spawn arrived first) — pass through
        {tracker, %{child => [spawned_msg]}}

      Map.has_key?(tracker.pending, child) ->
        # Already pending — just buffer the spawned msg
        pending = tracker.pending[child]

        tracker =
          put_in(tracker.pending[child], %{pending | buffer: [spawned_msg | pending.buffer]})

        {tracker, %{}}

      true ->
        # New child, parent's :spawn not yet seen — create pending entry
        oldest_ts = extract_ts(spawned_msg)
        pending = %{parent: parent, mfa: mfa, ts: ts, buffer: [spawned_msg], oldest_ts: oldest_ts}
        tracker = put_in(tracker.pending[child], pending)
        {tracker, %{}}
    end
  end

  # Resolves a child process: propagates the parent's group, flushes any
  # buffered events, and recursively resolves any waiters (grandchildren
  # whose :spawn was buffered in this child's buffer).
  defp resolve_child(tracker, parent, child, mfa, ts) do
    parent_group = group(tracker, parent)

    # Pop any pending buffer for this child
    {pending, new_pending} = Map.pop(tracker.pending, child)
    tracker = %{tracker | pending: new_pending}

    buffer = if pending, do: :lists.reverse(pending.buffer), else: []
    p_mfa = if pending, do: pending.mfa, else: nil
    p_ts = if pending, do: pending.ts, else: nil

    info = %{
      group: parent_group,
      spawn_mfa: mfa || p_mfa,
      spawn_ts: ts || p_ts,
      exit_ts: nil
    }

    tracker =
      put_in(tracker.processes[child], merge_process_info(tracker.processes[child], info))

    tracker = put_in(tracker.spawn_tree[child], parent)

    streams = if buffer != [], do: %{child => buffer}, else: %{}

    # Recursively resolve waiters — children whose :spawn was buffered
    # in this process's buffer while it was pending
    {waiters, new_sw} = Map.pop(tracker.spawn_waiters, child, [])
    tracker = %{tracker | spawn_waiters: new_sw}

    Enum.reduce(waiters, {tracker, streams}, fn {grandchild, gc_mfa, gc_ts}, {trk, acc} ->
      {trk, new_streams} = resolve_child(trk, child, grandchild, gc_mfa, gc_ts)
      {trk, merge_streams(acc, new_streams)}
    end)
  end

  defp merge_streams(a, b) when map_size(b) == 0, do: a
  defp merge_streams(a, b) when map_size(a) == 0, do: b

  defp merge_streams(a, b) do
    Map.merge(a, b, fn _pid, events_a, events_b -> events_a ++ events_b end)
  end

  defp record_exit(tracker, pid, ts) do
    case Map.get(tracker.processes, pid) do
      nil -> tracker
      info -> put_in(tracker.processes[pid], %{info | exit_ts: ts})
    end
  end

  defp ensure_process_entry(tracker, pid, pending) do
    if Map.has_key?(tracker.processes, pid) do
      tracker
    else
      parent_group = group(tracker, pending.parent)

      info = %{
        group: parent_group,
        spawn_mfa: pending.mfa,
        spawn_ts: pending.ts,
        exit_ts: nil
      }

      tracker = put_in(tracker.processes[pid], info)
      put_in(tracker.spawn_tree[pid], pending.parent)
    end
  end

  defp ensure_process_entry_with_group(tracker, pid, pending, group) do
    if Map.has_key?(tracker.processes, pid) do
      # Update group to the forced value if current group is nil
      case tracker.processes[pid] do
        %{group: nil} = info ->
          put_in(tracker.processes[pid], %{info | group: group})

        _ ->
          tracker
      end
    else
      info = %{
        group: group,
        spawn_mfa: pending.mfa,
        spawn_ts: pending.ts,
        exit_ts: nil
      }

      tracker = put_in(tracker.processes[pid], info)
      put_in(tracker.spawn_tree[pid], pending.parent)
    end
  end

  defp merge_process_info(nil, new), do: new

  defp merge_process_info(existing, new) do
    %{
      group: new.group || existing.group,
      spawn_mfa: new.spawn_mfa || existing.spawn_mfa,
      spawn_ts: new.spawn_ts || existing.spawn_ts,
      exit_ts: new.exit_ts || existing.exit_ts
    }
  end
end
