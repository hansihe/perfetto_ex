defmodule Perfetto.ProcessTrackerTest do
  use ExUnit.Case, async: true

  alias Perfetto.ProcessTracker

  # ---------------------------------------------------------------------------
  # Helpers
  # ---------------------------------------------------------------------------

  defp fake_pid(n), do: :c.pid(0, n, 0)

  defp seed(tracker, pid, group) do
    {tracker, _streams} = ProcessTracker.register_seed(tracker, pid, group)
    tracker
  end

  defp spawn_msg(parent, child, mfa \\ {Mod, :fun, 0}, ts \\ 1000) do
    {:trace_ts, parent, :spawn, child, mfa, ts}
  end

  defp spawned_msg(child, parent, mfa \\ {Mod, :fun, 0}, ts \\ 1000) do
    {:trace_ts, child, :spawned, parent, mfa, ts}
  end

  defp exit_msg(pid, reason \\ :normal, ts \\ 9000) do
    {:trace_ts, pid, :exit, reason, ts}
  end

  defp call_msg(pid, mfa \\ {SomeMod, :work, []}, ts \\ 2000) do
    {:trace_ts, pid, :call, mfa, ts}
  end

  defp return_msg(pid, mfa, ts) do
    {:trace_ts, pid, :return_from, mfa, :ok, ts}
  end

  # Feed a list of trace messages, accumulating all released streams.
  # Converts ordered-list streams back to a map for cross-call accumulation
  # (ordering only matters within a single call).
  defp feed_all(tracker, messages) do
    Enum.reduce(messages, {tracker, %{}}, fn msg, {trk, acc} ->
      {trk, streams, _warnings} = ProcessTracker.handle_trace(trk, msg)
      streams_map = Map.new(streams)
      {trk, merge_streams(acc, streams_map)}
    end)
  end

  defp merge_streams(a, b) when map_size(b) == 0, do: a
  defp merge_streams(a, b) when map_size(a) == 0, do: b

  defp merge_streams(a, b) do
    Map.merge(a, b, fn _pid, events_a, events_b -> events_a ++ events_b end)
  end

  # ---------------------------------------------------------------------------
  # Seed processes
  # ---------------------------------------------------------------------------

  describe "register_seed/3" do
    test "registers a process with known group" do
      {tracker, []} = ProcessTracker.new() |> ProcessTracker.register_seed(fake_pid(1), :group_a)

      assert ProcessTracker.group(tracker, fake_pid(1)) == :group_a
    end

    test "group can be any term" do
      {tracker, []} =
        ProcessTracker.new() |> ProcessTracker.register_seed(fake_pid(1), {"complex", 42})

      assert ProcessTracker.group(tracker, fake_pid(1)) == {"complex", 42}
    end

    test "events for seed processes pass through immediately" do
      pid = fake_pid(1)
      {tracker, []} = ProcessTracker.new() |> ProcessTracker.register_seed(pid, :group_a)
      msg = call_msg(pid)

      {_tracker, streams, []} = ProcessTracker.handle_trace(tracker, msg)
      assert streams == [{pid, [msg]}]
    end

    test "unblocks pending children whose :spawned arrived before seed registration" do
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new()

      spawned = spawned_msg(child, parent)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, spawned)

      child_call = call_msg(child, {Worker, :run, []}, 2000)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, child_call)

      {tracker, streams} = ProcessTracker.register_seed(tracker, parent, :group_a)
      assert List.keyfind(streams, child, 0) == {child, [spawned, child_call]}
      assert ProcessTracker.group(tracker, child) == :group_a
    end

    test "unblocks transitive descendants on seed registration" do
      root = fake_pid(1)
      child = fake_pid(2)
      grandchild = fake_pid(3)

      tracker = ProcessTracker.new()

      {tracker, [], []} = ProcessTracker.handle_trace(tracker, spawned_msg(child, root))
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, spawned_msg(grandchild, child))

      gc_call = call_msg(grandchild, {Deep, :work, []}, 5000)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, gc_call)

      # Child spawns grandchild while pending — buffered + waiter registered
      child_spawn_gc = spawn_msg(child, grandchild, {Deep, :work, 0}, 4000)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, child_spawn_gc)

      child_call = call_msg(child, {Task, :work, []}, 3000)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, child_call)

      # Registering root unblocks child, which transitively unblocks grandchild
      {tracker, streams} = ProcessTracker.register_seed(tracker, root, :group_a)

      assert List.keyfind(streams, child, 0) ==
               {child, [spawned_msg(child, root), child_spawn_gc, child_call]}

      assert List.keyfind(streams, grandchild, 0) ==
               {grandchild, [spawned_msg(grandchild, child), gc_call]}

      assert ProcessTracker.group(tracker, child) == :group_a
      assert ProcessTracker.group(tracker, grandchild) == :group_a
    end
  end

  # ---------------------------------------------------------------------------
  # Basic spawn barrier
  # ---------------------------------------------------------------------------

  describe "spawn first — child resolved immediately" do
    test "child events pass through after :spawn" do
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new() |> seed(parent, :group_a)

      spawn = spawn_msg(parent, child)
      {tracker, streams, []} = ProcessTracker.handle_trace(tracker, spawn)
      assert streams == [{parent, [spawn]}]
      assert ProcessTracker.group(tracker, child) == :group_a

      call = call_msg(child)
      {tracker, streams, []} = ProcessTracker.handle_trace(tracker, call)
      assert streams == [{child, [call]}]

      spawned = spawned_msg(child, parent)
      {_tracker, streams, []} = ProcessTracker.handle_trace(tracker, spawned)
      assert streams == [{child, [spawned]}]
    end

    test "records spawn_tree relationship" do
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new() |> seed(parent, :group_a)

      {tracker, _, []} = ProcessTracker.handle_trace(tracker, spawn_msg(parent, child))
      {tracker, _, []} = ProcessTracker.handle_trace(tracker, spawned_msg(child, parent))

      assert ProcessTracker.parent(tracker, child) == parent
    end

    test "records spawn_mfa and spawn_ts on process info" do
      parent = fake_pid(1)
      child = fake_pid(2)
      mfa = {Task, :start, 1}

      tracker = ProcessTracker.new() |> seed(parent, :group_a)

      {tracker, _, []} = ProcessTracker.handle_trace(tracker, spawn_msg(parent, child, mfa, 5000))

      {tracker, _, []} =
        ProcessTracker.handle_trace(tracker, spawned_msg(child, parent, mfa, 5000))

      info = ProcessTracker.get_info(tracker, child)
      assert info.spawn_mfa == mfa
      assert info.spawn_ts == 5000
    end
  end

  describe "spawned first — buffers until :spawn arrives" do
    test "buffers child events until :spawn arrives" do
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new() |> seed(parent, :group_a)

      spawned = spawned_msg(child, parent)
      {tracker, streams, []} = ProcessTracker.handle_trace(tracker, spawned)
      assert streams == []

      call = call_msg(child)
      {tracker, streams, []} = ProcessTracker.handle_trace(tracker, call)
      assert streams == []

      spawn = spawn_msg(parent, child)
      {_tracker, streams, []} = ProcessTracker.handle_trace(tracker, spawn)
      assert streams == [{parent, [spawn]}, {child, [spawned, call]}]
    end
  end

  # ---------------------------------------------------------------------------
  # Multiple buffered events
  # ---------------------------------------------------------------------------

  describe "buffering multiple events" do
    test "replays all buffered events in stream order" do
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new() |> seed(parent, :group_a)

      spawned = spawned_msg(child, parent)
      {tracker, _, []} = ProcessTracker.handle_trace(tracker, spawned)

      call1 = call_msg(child, {A, :f1, []}, 2000)
      ret1 = return_msg(child, {A, :f1, 0}, 3000)
      call2 = call_msg(child, {A, :f2, []}, 4000)

      {tracker, [], []} = ProcessTracker.handle_trace(tracker, call1)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, ret1)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, call2)

      spawn = spawn_msg(parent, child)
      {_tracker, streams, []} = ProcessTracker.handle_trace(tracker, spawn)
      assert List.keymember?(streams, parent, 0)
      assert List.keyfind(streams, child, 0) == {child, [spawned, call1, ret1, call2]}
    end
  end

  # ---------------------------------------------------------------------------
  # Transitive resolution (P -> C -> G)
  # ---------------------------------------------------------------------------

  describe "transitive resolution" do
    test "grandchild resolves after child resolves" do
      parent = fake_pid(1)
      child = fake_pid(2)
      grandchild = fake_pid(3)

      tracker = ProcessTracker.new() |> seed(parent, :group_a)

      {tracker, [], []} = ProcessTracker.handle_trace(tracker, spawned_msg(child, parent))
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, spawned_msg(grandchild, child))

      gc_call = call_msg(grandchild, {Worker, :run, []}, 5000)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, gc_call)

      # Child spawns grandchild (goes into child's buffer, registers waiter)
      child_spawn = spawn_msg(child, grandchild, {Worker, :run, 0}, 4000)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, child_spawn)

      child_call = call_msg(child, {Task, :work, []}, 3000)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, child_call)

      # Parent's :spawn of child resolves the chain
      p_spawn = spawn_msg(parent, child)
      {tracker, streams, []} = ProcessTracker.handle_trace(tracker, p_spawn)

      # Ordered: parent first, then child, then grandchild
      assert streams == [
               {parent, [p_spawn]},
               {child, [spawned_msg(child, parent), child_spawn, child_call]},
               {grandchild, [spawned_msg(grandchild, child), gc_call]}
             ]

      assert ProcessTracker.group(tracker, child) == :group_a
      assert ProcessTracker.group(tracker, grandchild) == :group_a
    end

    test "deep chain: P -> C -> G -> GG" do
      p = fake_pid(1)
      c = fake_pid(2)
      g = fake_pid(3)
      gg = fake_pid(4)

      tracker = ProcessTracker.new() |> seed(p, :group_a)

      {tracker, [], []} = ProcessTracker.handle_trace(tracker, spawned_msg(c, p))
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, spawned_msg(g, c))
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, spawned_msg(gg, g))

      gg_call = call_msg(gg, {Deep, :work, []}, 8000)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, gg_call)

      g_spawn_gg = spawn_msg(g, gg, {Deep, :work, 0}, 7000)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, g_spawn_gg)

      c_spawn_g = spawn_msg(c, g, {Worker, :start, 0}, 5000)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, c_spawn_g)

      p_spawn_c = spawn_msg(p, c)
      {tracker, streams, []} = ProcessTracker.handle_trace(tracker, p_spawn_c)

      # Ordered: parent first, then child, grandchild, great-grandchild
      assert streams == [
               {p, [p_spawn_c]},
               {c, [spawned_msg(c, p), c_spawn_g]},
               {g, [spawned_msg(g, c), g_spawn_gg]},
               {gg, [spawned_msg(gg, g), gg_call]}
             ]

      assert ProcessTracker.group(tracker, c) == :group_a
      assert ProcessTracker.group(tracker, g) == :group_a
      assert ProcessTracker.group(tracker, gg) == :group_a
    end
  end

  # ---------------------------------------------------------------------------
  # Exit handling
  # ---------------------------------------------------------------------------

  describe "exit handling" do
    test "records exit_ts for resolved process" do
      pid = fake_pid(1)
      tracker = ProcessTracker.new() |> seed(pid, :group_a)

      exit = exit_msg(pid, :normal, 9000)
      {tracker, streams, []} = ProcessTracker.handle_trace(tracker, exit)
      assert streams == [{pid, [exit]}]

      info = ProcessTracker.get_info(tracker, pid)
      assert info.exit_ts == 9000
    end

    test "buffers exit for pending process and releases on resolution" do
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new() |> seed(parent, :group_a)

      spawned = spawned_msg(child, parent)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, spawned)

      child_call = call_msg(child, {Fast, :work, []}, 2000)
      child_exit = exit_msg(child, :normal, 3000)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, child_call)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, child_exit)

      spawn = spawn_msg(parent, child)
      {_tracker, streams, []} = ProcessTracker.handle_trace(tracker, spawn)

      assert streams == [{parent, [spawn]}, {child, [spawned, child_call, child_exit]}]
    end

    test "exit for unknown process passes through" do
      tracker = ProcessTracker.new()
      pid = fake_pid(99)
      msg = exit_msg(pid)

      {_tracker, streams, []} = ProcessTracker.handle_trace(tracker, msg)
      assert streams == [{pid, [msg]}]
    end
  end

  # ---------------------------------------------------------------------------
  # Passthrough for unknown/resolved processes
  # ---------------------------------------------------------------------------

  describe "passthrough" do
    test "events for unknown processes pass through" do
      tracker = ProcessTracker.new()
      pid = fake_pid(99)
      msg = call_msg(pid)

      {_tracker, streams, []} = ProcessTracker.handle_trace(tracker, msg)
      assert streams == [{pid, [msg]}]
    end

    test "events for resolved spawned processes pass through" do
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new() |> seed(parent, :group_a)

      {tracker, _, []} = ProcessTracker.handle_trace(tracker, spawn_msg(parent, child))
      {tracker, _, []} = ProcessTracker.handle_trace(tracker, spawned_msg(child, parent))

      msg = call_msg(child, {SomeMod, :later, []}, 5000)
      {_tracker, streams, []} = ProcessTracker.handle_trace(tracker, msg)
      assert streams == [{child, [msg]}]
    end
  end

  # ---------------------------------------------------------------------------
  # Group propagation
  # ---------------------------------------------------------------------------

  describe "group propagation" do
    test "child inherits parent group" do
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new() |> seed(parent, :group_a)

      {tracker, _, []} = ProcessTracker.handle_trace(tracker, spawn_msg(parent, child))
      {tracker, _, []} = ProcessTracker.handle_trace(tracker, spawned_msg(child, parent))

      assert ProcessTracker.group(tracker, child) == :group_a
    end

    test "child of unregistered parent gets nil group" do
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new()

      {tracker, _, []} = ProcessTracker.handle_trace(tracker, spawn_msg(parent, child))
      {tracker, _, []} = ProcessTracker.handle_trace(tracker, spawned_msg(child, parent))

      assert ProcessTracker.group(tracker, child) == nil
    end

    test "register_seed after spawn resolution does not retroactively update child" do
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new()

      {tracker, _, []} = ProcessTracker.handle_trace(tracker, spawn_msg(parent, child))
      {tracker, _, []} = ProcessTracker.handle_trace(tracker, spawned_msg(child, parent))
      assert ProcessTracker.group(tracker, child) == nil

      {tracker, _} = ProcessTracker.register_seed(tracker, parent, :group_a)
      assert ProcessTracker.group(tracker, parent) == :group_a
      assert ProcessTracker.group(tracker, child) == nil
    end

    test "different seed groups propagate independently" do
      parent_a = fake_pid(1)
      parent_b = fake_pid(2)
      child_a = fake_pid(3)
      child_b = fake_pid(4)

      tracker =
        ProcessTracker.new()
        |> seed(parent_a, :group_a)
        |> seed(parent_b, :group_b)

      {tracker, _, []} = ProcessTracker.handle_trace(tracker, spawn_msg(parent_a, child_a))
      {tracker, _, []} = ProcessTracker.handle_trace(tracker, spawned_msg(child_a, parent_a))
      {tracker, _, []} = ProcessTracker.handle_trace(tracker, spawn_msg(parent_b, child_b))
      {tracker, _, []} = ProcessTracker.handle_trace(tracker, spawned_msg(child_b, parent_b))

      assert ProcessTracker.group(tracker, child_a) == :group_a
      assert ProcessTracker.group(tracker, child_b) == :group_b
    end
  end

  # ---------------------------------------------------------------------------
  # Drain
  # ---------------------------------------------------------------------------

  describe "drain/1" do
    test "releases all pending buffers with warnings" do
      parent = fake_pid(1)
      child1 = fake_pid(2)
      child2 = fake_pid(3)

      tracker = ProcessTracker.new() |> seed(parent, :group_a)

      {tracker, [], []} = ProcessTracker.handle_trace(tracker, spawned_msg(child1, parent))
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, spawned_msg(child2, parent))

      call1 = call_msg(child1, {A, :f, []}, 2000)
      call2 = call_msg(child2, {B, :g, []}, 3000)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, call1)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, call2)

      {tracker, streams, warnings} = ProcessTracker.drain(tracker)
      streams_map = Map.new(streams)

      assert spawned_msg(child1, parent) in streams_map[child1]
      assert call1 in streams_map[child1]
      assert spawned_msg(child2, parent) in streams_map[child2]
      assert call2 in streams_map[child2]
      assert tracker.pending == %{}

      # Should have warnings for both drained pids
      warning_pids = Enum.map(warnings, fn {:stale_process, pid, _age} -> pid end)
      assert child1 in warning_pids
      assert child2 in warning_pids
    end

    test "drain on empty tracker returns no events" do
      tracker = ProcessTracker.new()
      {tracker, streams, warnings} = ProcessTracker.drain(tracker)
      assert streams == []
      assert warnings == []
      assert tracker.pending == %{}
    end

    test "drained processes get entries in processes map" do
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new() |> seed(parent, :group_a)

      {tracker, [], []} = ProcessTracker.handle_trace(tracker, spawned_msg(child, parent))
      {tracker, _, _warnings} = ProcessTracker.drain(tracker)

      info = ProcessTracker.get_info(tracker, child)
      assert info != nil
      assert info.group == :group_a
    end
  end

  # ---------------------------------------------------------------------------
  # Prune
  # ---------------------------------------------------------------------------

  describe "prune/2" do
    test "removes process from all maps" do
      pid = fake_pid(1)
      parent = fake_pid(2)

      tracker =
        ProcessTracker.new()
        |> seed(parent, :group_a)
        |> seed(pid, :group_a)

      tracker = %{tracker | spawn_tree: Map.put(tracker.spawn_tree, pid, parent)}

      tracker = ProcessTracker.prune(tracker, pid)

      assert ProcessTracker.get_info(tracker, pid) == nil
      assert ProcessTracker.parent(tracker, pid) == nil
      assert ProcessTracker.get_info(tracker, parent) != nil
    end
  end

  # ---------------------------------------------------------------------------
  # Duplicate messages
  # ---------------------------------------------------------------------------

  describe "duplicate messages" do
    test "duplicate :spawn is ignored" do
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new() |> seed(parent, :group_a)

      {tracker, _, []} = ProcessTracker.handle_trace(tracker, spawn_msg(parent, child))
      {tracker, streams, []} = ProcessTracker.handle_trace(tracker, spawn_msg(parent, child))
      assert streams == []

      {tracker, _, []} = ProcessTracker.handle_trace(tracker, spawned_msg(child, parent))
      assert ProcessTracker.group(tracker, child) == :group_a
    end

    test "duplicate :spawned is buffered" do
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new() |> seed(parent, :group_a)

      {tracker, [], []} = ProcessTracker.handle_trace(tracker, spawned_msg(child, parent))
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, spawned_msg(child, parent))

      {tracker, _, []} = ProcessTracker.handle_trace(tracker, spawn_msg(parent, child))
      assert ProcessTracker.group(tracker, child) == :group_a
    end
  end

  # ---------------------------------------------------------------------------
  # Concurrent siblings
  # ---------------------------------------------------------------------------

  describe "concurrent siblings" do
    test "two children of same parent resolve independently" do
      parent = fake_pid(1)
      child_a = fake_pid(2)
      child_b = fake_pid(3)

      tracker = ProcessTracker.new() |> seed(parent, :group_a)

      {tracker, [], []} = ProcessTracker.handle_trace(tracker, spawned_msg(child_a, parent))
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, spawned_msg(child_b, parent))

      call_a = call_msg(child_a, {A, :work, []}, 2000)
      call_b = call_msg(child_b, {B, :work, []}, 2500)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, call_a)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, call_b)

      spawn_a = spawn_msg(parent, child_a)
      {tracker, streams, []} = ProcessTracker.handle_trace(tracker, spawn_a)
      assert streams == [{parent, [spawn_a]}, {child_a, [spawned_msg(child_a, parent), call_a]}]
      assert ProcessTracker.group(tracker, child_a) == :group_a

      assert Map.has_key?(tracker.pending, child_b)

      spawn_b = spawn_msg(parent, child_b)
      {tracker, streams, []} = ProcessTracker.handle_trace(tracker, spawn_b)
      assert streams == [{parent, [spawn_b]}, {child_b, [spawned_msg(child_b, parent), call_b]}]
      assert ProcessTracker.group(tracker, child_b) == :group_a
    end
  end

  # ---------------------------------------------------------------------------
  # Integration: realistic trace sequence
  # ---------------------------------------------------------------------------

  describe "realistic trace sequence" do
    test "root spawns worker which spawns a subtask" do
      root = fake_pid(1)
      worker = fake_pid(2)
      subtask = fake_pid(3)

      tracker = ProcessTracker.new() |> seed(root, :my_group)

      events = [
        spawn_msg(root, worker, {MyApp.Worker, :start, 0}, 1000),
        spawned_msg(worker, root, {MyApp.Worker, :start, 0}, 1000),
        call_msg(worker, {MyApp.Worker, :init, [%{}]}, 2000),
        return_msg(worker, {MyApp.Worker, :init, 1}, 3000),
        spawn_msg(worker, subtask, {Task, :start, 1}, 4000),
        spawned_msg(subtask, worker, {Task, :start, 1}, 4000),
        call_msg(subtask, {Process, :sleep, [100]}, 5000),
        return_msg(subtask, {Process, :sleep, 1}, 6000),
        exit_msg(subtask, :normal, 7000),
        exit_msg(worker, :normal, 8000)
      ]

      {tracker, streams} = feed_all(tracker, events)

      assert spawn_msg(root, worker, {MyApp.Worker, :start, 0}, 1000) in streams[root]
      assert spawned_msg(worker, root, {MyApp.Worker, :start, 0}, 1000) in streams[worker]
      assert call_msg(worker, {MyApp.Worker, :init, [%{}]}, 2000) in streams[worker]
      assert spawn_msg(worker, subtask, {Task, :start, 1}, 4000) in streams[worker]
      assert spawned_msg(subtask, worker, {Task, :start, 1}, 4000) in streams[subtask]
      assert call_msg(subtask, {Process, :sleep, [100]}, 5000) in streams[subtask]
      assert exit_msg(subtask, :normal, 7000) in streams[subtask]
      assert exit_msg(worker, :normal, 8000) in streams[worker]

      assert ProcessTracker.group(tracker, root) == :my_group
      assert ProcessTracker.group(tracker, worker) == :my_group
      assert ProcessTracker.group(tracker, subtask) == :my_group

      assert ProcessTracker.parent(tracker, worker) == root
      assert ProcessTracker.parent(tracker, subtask) == worker
    end

    test "out-of-order: child events arrive before parent's :spawn" do
      root = fake_pid(1)
      worker = fake_pid(2)
      subtask = fake_pid(3)

      tracker = ProcessTracker.new() |> seed(root, :my_group)

      events = [
        # Subtask's :spawned arrives first (child stream)
        spawned_msg(subtask, worker, {Task, :start, 1}, 4000),
        call_msg(subtask, {Process, :sleep, [100]}, 5000),

        # Worker's :spawned arrives
        spawned_msg(worker, root, {MyApp.Worker, :start, 0}, 1000),
        call_msg(worker, {MyApp.Worker, :init, [%{}]}, 2000),

        # Worker spawns subtask (buffered in worker's buffer, registered as waiter)
        spawn_msg(worker, subtask, {Task, :start, 1}, 4000),

        # Root's :spawn of worker resolves everything
        spawn_msg(root, worker, {MyApp.Worker, :start, 0}, 1000)
      ]

      {tracker, streams} = feed_all(tracker, events)

      assert call_msg(subtask, {Process, :sleep, [100]}, 5000) in streams[subtask]
      assert call_msg(worker, {MyApp.Worker, :init, [%{}]}, 2000) in streams[worker]

      assert ProcessTracker.group(tracker, worker) == :my_group
      assert ProcessTracker.group(tracker, subtask) == :my_group
    end
  end

  # ---------------------------------------------------------------------------
  # Edge cases
  # ---------------------------------------------------------------------------

  describe "edge cases" do
    test "non-trace messages are dropped" do
      tracker = ProcessTracker.new()
      msg = {:something_else, :data}

      {_tracker, streams, []} = ProcessTracker.handle_trace(tracker, msg)
      assert streams == []
    end

    test "6-tuple trace messages with extra data are handled" do
      tracker = ProcessTracker.new()
      pid = fake_pid(1)
      msg = {:trace_ts, pid, :call, {Mod, :fun, []}, :some_message, 1000}

      {_tracker, streams, []} = ProcessTracker.handle_trace(tracker, msg)
      assert streams == [{pid, [msg]}]
    end

    test "pending process with no events in buffer resolves cleanly" do
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new() |> seed(parent, :group_a)

      spawn = spawn_msg(parent, child)
      {tracker, streams, []} = ProcessTracker.handle_trace(tracker, spawn)
      assert streams == [{parent, [spawn]}]

      spawned = spawned_msg(child, parent)
      {tracker, streams, []} = ProcessTracker.handle_trace(tracker, spawned)
      assert streams == [{child, [spawned]}]
      assert ProcessTracker.group(tracker, child) == :group_a
    end

    test "register_seed merges with existing process info" do
      pid = fake_pid(1)

      {tracker, []} = ProcessTracker.new() |> ProcessTracker.register_seed(pid, :group_a)
      assert ProcessTracker.group(tracker, pid) == :group_a

      # Re-registering with nil group preserves existing
      {tracker, []} = ProcessTracker.register_seed(tracker, pid, nil)
      assert ProcessTracker.group(tracker, pid) == :group_a
    end
  end

  # ---------------------------------------------------------------------------
  # new/1 options
  # ---------------------------------------------------------------------------

  describe "new/1" do
    test "creates tracker with stale_threshold option" do
      tracker = ProcessTracker.new(stale_threshold: 1_000_000)
      assert tracker.stale_threshold == 1_000_000
      assert tracker.sweep_interval == 250_000
    end

    test "creates tracker with custom sweep_interval" do
      tracker = ProcessTracker.new(stale_threshold: 1_000_000, sweep_interval: 100_000)
      assert tracker.stale_threshold == 1_000_000
      assert tracker.sweep_interval == 100_000
    end

    test "default tracker has no staleness flushing" do
      tracker = ProcessTracker.new()
      assert tracker.stale_threshold == :infinity
      assert tracker.sweep_interval == :infinity
    end
  end

  # ---------------------------------------------------------------------------
  # Staleness flushing
  # ---------------------------------------------------------------------------

  describe "staleness flushing" do
    test "stale pending process is force-released with :unmatched group" do
      parent = fake_pid(1)
      child = fake_pid(2)

      # Low threshold for easy testing
      tracker = ProcessTracker.new(stale_threshold: 100, sweep_interval: 25)
      tracker = seed(tracker, parent, :group_a)

      # Child's :spawned arrives at ts=100
      spawned = spawned_msg(child, parent, {Mod, :fun, 0}, 100)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, spawned)

      # Buffer a call at ts=110
      child_call = call_msg(child, {Worker, :run, []}, 110)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, child_call)

      # Now advance watermark past threshold by sending an event from parent
      # at ts=300 (age of child's oldest event = 300 - 100 = 200 >= 100)
      parent_call = call_msg(parent, {Runner, :work, []}, 300)
      {tracker, streams, warnings} = ProcessTracker.handle_trace(tracker, parent_call)
      streams_map = Map.new(streams)

      # Child should have been force-released
      assert Map.has_key?(streams_map, child)
      assert spawned in streams_map[child]
      assert child_call in streams_map[child]

      # Parent's event should also be in streams
      assert Map.has_key?(streams_map, parent)

      # Warning should be emitted
      assert length(warnings) >= 1
      stale_warning = Enum.find(warnings, fn {:stale_process, pid, _age} -> pid == child end)
      assert stale_warning != nil

      # Child should have :unmatched group
      assert ProcessTracker.group(tracker, child) == :unmatched

      # Pending should be cleared
      refute Map.has_key?(tracker.pending, child)
    end

    test "non-stale pending processes are not flushed" do
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new(stale_threshold: 1000, sweep_interval: 250)
      tracker = seed(tracker, parent, :group_a)

      spawned = spawned_msg(child, parent, {Mod, :fun, 0}, 100)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, spawned)

      # Advance watermark just a little (age = 200 < 1000)
      parent_call = call_msg(parent, {Runner, :work, []}, 300)
      {tracker, streams, []} = ProcessTracker.handle_trace(tracker, parent_call)

      # Child should NOT be released
      refute List.keymember?(streams, child, 0)
      assert Map.has_key?(tracker.pending, child)
    end

    test "sweep is amortized by sweep_interval" do
      parent = fake_pid(1)
      child = fake_pid(2)

      # Large threshold, large sweep interval
      tracker = ProcessTracker.new(stale_threshold: 100, sweep_interval: 50)
      tracker = seed(tracker, parent, :group_a)

      spawned = spawned_msg(child, parent, {Mod, :fun, 0}, 100)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, spawned)

      # First event after buffering — watermark at 120, gap from last_sweep (0) = 120 >= 50
      # But age = 120 - 100 = 20 < 100 threshold, so no stale flush
      parent_call1 = call_msg(parent, {Runner, :step1, []}, 120)
      {tracker, _streams, []} = ProcessTracker.handle_trace(tracker, parent_call1)

      # Child still pending
      assert Map.has_key?(tracker.pending, child)

      # Now advance past threshold
      parent_call2 = call_msg(parent, {Runner, :step2, []}, 250)
      {tracker, streams, warnings} = ProcessTracker.handle_trace(tracker, parent_call2)

      # Now age = 250 - 100 = 150 >= 100, should be stale
      assert List.keymember?(streams, child, 0)
      assert length(warnings) >= 1
    end

    test "watermark tracks the highest timestamp seen" do
      tracker = ProcessTracker.new(stale_threshold: 100)
      pid = fake_pid(1)
      tracker = seed(tracker, pid, :group_a)

      {tracker, _, _} = ProcessTracker.handle_trace(tracker, call_msg(pid, {A, :f, []}, 500))
      assert tracker.watermark == 500

      # Earlier timestamp doesn't decrease watermark
      {tracker, _, _} = ProcessTracker.handle_trace(tracker, call_msg(pid, {A, :g, []}, 300))
      assert tracker.watermark == 500

      # Higher timestamp advances it
      {tracker, _, _} = ProcessTracker.handle_trace(tracker, call_msg(pid, {A, :h, []}, 800))
      assert tracker.watermark == 800
    end
  end

  # ---------------------------------------------------------------------------
  # Drain with :unmatched group for truly orphaned processes
  # ---------------------------------------------------------------------------

  describe "drain group assignment" do
    test "orphan with no resolved parent gets nil group from drain" do
      # Parent was never registered — child's group comes from parent (nil)
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new()

      {tracker, [], []} = ProcessTracker.handle_trace(tracker, spawned_msg(child, parent))

      child_call = call_msg(child, {Worker, :run, []}, 2000)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, child_call)

      {tracker, streams, warnings} = ProcessTracker.drain(tracker)

      assert List.keymember?(streams, child, 0)
      assert length(warnings) >= 1

      # Child should have a process entry but group is nil since parent is unknown
      info = ProcessTracker.get_info(tracker, child)
      assert info != nil
      assert info.group == nil
    end

    test "drain clears spawn_waiters" do
      parent = fake_pid(1)
      child = fake_pid(2)
      grandchild = fake_pid(3)

      tracker = ProcessTracker.new()

      {tracker, [], []} = ProcessTracker.handle_trace(tracker, spawned_msg(child, parent))
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, spawned_msg(grandchild, child))

      {tracker, [], []} =
        ProcessTracker.handle_trace(
          tracker,
          spawn_msg(child, grandchild, {Task, :start, 0}, 3000)
        )

      {tracker, _streams, _warnings} = ProcessTracker.drain(tracker)

      assert tracker.pending == %{}
      assert tracker.spawn_waiters == %{}
    end
  end

  # ---------------------------------------------------------------------------
  # Staleness flushing with multiple pending processes
  # ---------------------------------------------------------------------------

  describe "staleness flushing edge cases" do
    test "only stale processes are flushed, fresh ones remain pending" do
      parent = fake_pid(1)
      stale_child = fake_pid(2)
      fresh_child = fake_pid(3)

      # Use a high sweep_interval so the first spawned doesn't trigger a sweep
      tracker = ProcessTracker.new(stale_threshold: 100, sweep_interval: 200)
      tracker = seed(tracker, parent, :group_a)

      # Stale child — old timestamp (ts=100)
      {tracker, [], []} =
        ProcessTracker.handle_trace(
          tracker,
          spawned_msg(stale_child, parent, {Mod, :fun, 0}, 100)
        )

      # Fresh child — newer timestamp (ts=250)
      # watermark goes to 250, gap=250-0=250 >= sweep_interval=200, sweep triggers
      # stale_child age = 250-100 = 150 >= 100 → flushed
      # fresh_child age = 0 (just entered pending) → not flushed
      {tracker, streams, warnings} =
        ProcessTracker.handle_trace(
          tracker,
          spawned_msg(fresh_child, parent, {Mod, :fun, 0}, 250)
        )

      # Stale child should be released
      assert List.keymember?(streams, stale_child, 0)
      assert ProcessTracker.group(tracker, stale_child) == :unmatched

      # Fresh child should still be pending
      assert Map.has_key?(tracker.pending, fresh_child)
      refute List.keymember?(streams, fresh_child, 0)

      # Only one stale warning
      stale_pids = Enum.map(warnings, fn {:stale_process, pid, _} -> pid end)
      assert stale_child in stale_pids
      refute fresh_child in stale_pids
    end

    test "stale process with deep buffer is fully released" do
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new(stale_threshold: 100, sweep_interval: 25)
      tracker = seed(tracker, parent, :group_a)

      {tracker, [], []} =
        ProcessTracker.handle_trace(tracker, spawned_msg(child, parent, {Mod, :fun, 0}, 100))

      # Buffer many events
      events =
        for i <- 1..50 do
          call_msg(child, {Worker, :step, [i]}, 100 + i)
        end

      tracker =
        Enum.reduce(events, tracker, fn msg, trk ->
          {trk, [], []} = ProcessTracker.handle_trace(trk, msg)
          trk
        end)

      # Advance past threshold
      parent_call = call_msg(parent, {Runner, :work, []}, 300)
      {_tracker, streams, _warnings} = ProcessTracker.handle_trace(tracker, parent_call)

      # All buffered events should be released
      streams_map = Map.new(streams)
      assert Map.has_key?(streams_map, child)
      # spawned + 50 calls
      assert length(streams_map[child]) == 51
    end
  end

  # ---------------------------------------------------------------------------
  # Prune edge cases
  # ---------------------------------------------------------------------------

  describe "prune edge cases" do
    test "prune of unknown pid is a no-op" do
      tracker = ProcessTracker.new()
      tracker = ProcessTracker.prune(tracker, fake_pid(999))
      assert tracker.processes == %{}
    end

    test "prune removes spawn_waiters for the pid" do
      parent = fake_pid(1)
      child = fake_pid(2)
      grandchild = fake_pid(3)

      tracker = ProcessTracker.new() |> seed(parent, :group_a)

      {tracker, _, []} = ProcessTracker.handle_trace(tracker, spawn_msg(parent, child))
      {tracker, _, []} = ProcessTracker.handle_trace(tracker, spawned_msg(child, parent))

      # Child spawns grandchild but grandchild is pending
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, spawned_msg(grandchild, child))

      # Waiter registered when child sees spawn of grandchild? No, the spawn goes
      # into child's stream since child is resolved. Let's set up waiters manually.
      tracker = %{
        tracker
        | spawn_waiters: Map.put(tracker.spawn_waiters, child, [{grandchild, {Mod, :f, 0}, 1000}])
      }

      tracker = ProcessTracker.prune(tracker, child)
      refute Map.has_key?(tracker.spawn_waiters, child)
      refute Map.has_key?(tracker.processes, child)
    end
  end

  # ---------------------------------------------------------------------------
  # register_seed returns streams for pending children
  # ---------------------------------------------------------------------------

  describe "register_seed stream correctness" do
    test "returns non-empty streams when children are pending" do
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new()

      # Child's spawned and events arrive before parent is a seed
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, spawned_msg(child, parent))

      child_call = call_msg(child, {Worker, :run, []}, 2000)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, child_call)

      # register_seed should return the child's buffered events
      {tracker, streams} = ProcessTracker.register_seed(tracker, parent, :group_a)

      assert List.keymember?(streams, child, 0), "register_seed must return pending child streams"
      assert List.keyfind(streams, child, 0) == {child, [spawned_msg(child, parent), child_call]}
      assert ProcessTracker.group(tracker, child) == :group_a
    end

    test "register_seed streams include transitively resolved descendants" do
      root = fake_pid(1)
      child = fake_pid(2)
      grandchild = fake_pid(3)

      tracker = ProcessTracker.new()

      {tracker, [], []} = ProcessTracker.handle_trace(tracker, spawned_msg(child, root))
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, spawned_msg(grandchild, child))

      {tracker, [], []} =
        ProcessTracker.handle_trace(
          tracker,
          spawn_msg(child, grandchild, {Task, :start, 0}, 3000)
        )

      gc_call = call_msg(grandchild, {Deep, :work, []}, 4000)
      {tracker, [], []} = ProcessTracker.handle_trace(tracker, gc_call)

      {_tracker, streams} = ProcessTracker.register_seed(tracker, root, :group_a)

      assert List.keymember?(streams, child, 0)
      assert List.keymember?(streams, grandchild, 0)
      {^grandchild, gc_events} = List.keyfind(streams, grandchild, 0)
      assert gc_call in gc_events
    end
  end
end
