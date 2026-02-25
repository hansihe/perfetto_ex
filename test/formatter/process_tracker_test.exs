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
  defp feed_all(tracker, messages) do
    Enum.reduce(messages, {tracker, %{}}, fn msg, {trk, acc} ->
      {trk, streams} = ProcessTracker.handle_trace(trk, msg)
      {trk, merge_streams(acc, streams)}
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
      {tracker, %{}} = ProcessTracker.new() |> ProcessTracker.register_seed(fake_pid(1), :group_a)

      assert ProcessTracker.group(tracker, fake_pid(1)) == :group_a
    end

    test "group can be any term" do
      {tracker, %{}} =
        ProcessTracker.new() |> ProcessTracker.register_seed(fake_pid(1), {"complex", 42})

      assert ProcessTracker.group(tracker, fake_pid(1)) == {"complex", 42}
    end

    test "events for seed processes pass through immediately" do
      pid = fake_pid(1)
      {tracker, %{}} = ProcessTracker.new() |> ProcessTracker.register_seed(pid, :group_a)
      msg = call_msg(pid)

      {_tracker, streams} = ProcessTracker.handle_trace(tracker, msg)
      assert streams == %{pid => [msg]}
    end

    test "unblocks pending children whose :spawned arrived before seed registration" do
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new()

      spawned = spawned_msg(child, parent)
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, spawned)

      child_call = call_msg(child, {Worker, :run, []}, 2000)
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, child_call)

      {tracker, streams} = ProcessTracker.register_seed(tracker, parent, :group_a)
      assert streams[child] == [spawned, child_call]
      assert ProcessTracker.group(tracker, child) == :group_a
    end

    test "unblocks transitive descendants on seed registration" do
      root = fake_pid(1)
      child = fake_pid(2)
      grandchild = fake_pid(3)

      tracker = ProcessTracker.new()

      {tracker, %{}} = ProcessTracker.handle_trace(tracker, spawned_msg(child, root))
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, spawned_msg(grandchild, child))

      gc_call = call_msg(grandchild, {Deep, :work, []}, 5000)
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, gc_call)

      # Child spawns grandchild while pending — buffered + waiter registered
      child_spawn_gc = spawn_msg(child, grandchild, {Deep, :work, 0}, 4000)
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, child_spawn_gc)

      child_call = call_msg(child, {Task, :work, []}, 3000)
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, child_call)

      # Registering root unblocks child, which transitively unblocks grandchild
      {tracker, streams} = ProcessTracker.register_seed(tracker, root, :group_a)

      assert streams[child] == [spawned_msg(child, root), child_spawn_gc, child_call]
      assert streams[grandchild] == [spawned_msg(grandchild, child), gc_call]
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
      {tracker, streams} = ProcessTracker.handle_trace(tracker, spawn)
      assert streams == %{parent => [spawn]}
      assert ProcessTracker.group(tracker, child) == :group_a

      call = call_msg(child)
      {tracker, streams} = ProcessTracker.handle_trace(tracker, call)
      assert streams == %{child => [call]}

      spawned = spawned_msg(child, parent)
      {_tracker, streams} = ProcessTracker.handle_trace(tracker, spawned)
      assert streams == %{child => [spawned]}
    end

    test "records spawn_tree relationship" do
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new() |> seed(parent, :group_a)

      {tracker, _} = ProcessTracker.handle_trace(tracker, spawn_msg(parent, child))
      {tracker, _} = ProcessTracker.handle_trace(tracker, spawned_msg(child, parent))

      assert ProcessTracker.parent(tracker, child) == parent
    end

    test "records spawn_mfa and spawn_ts on process info" do
      parent = fake_pid(1)
      child = fake_pid(2)
      mfa = {Task, :start, 1}

      tracker = ProcessTracker.new() |> seed(parent, :group_a)

      {tracker, _} = ProcessTracker.handle_trace(tracker, spawn_msg(parent, child, mfa, 5000))
      {tracker, _} = ProcessTracker.handle_trace(tracker, spawned_msg(child, parent, mfa, 5000))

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
      {tracker, streams} = ProcessTracker.handle_trace(tracker, spawned)
      assert streams == %{}

      call = call_msg(child)
      {tracker, streams} = ProcessTracker.handle_trace(tracker, call)
      assert streams == %{}

      spawn = spawn_msg(parent, child)
      {_tracker, streams} = ProcessTracker.handle_trace(tracker, spawn)
      assert streams == %{parent => [spawn], child => [spawned, call]}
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
      {tracker, _} = ProcessTracker.handle_trace(tracker, spawned)

      call1 = call_msg(child, {A, :f1, []}, 2000)
      ret1 = return_msg(child, {A, :f1, 0}, 3000)
      call2 = call_msg(child, {A, :f2, []}, 4000)

      {tracker, %{}} = ProcessTracker.handle_trace(tracker, call1)
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, ret1)
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, call2)

      spawn = spawn_msg(parent, child)
      {_tracker, streams} = ProcessTracker.handle_trace(tracker, spawn)
      assert Map.has_key?(streams, parent)
      assert streams[child] == [spawned, call1, ret1, call2]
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

      {tracker, %{}} = ProcessTracker.handle_trace(tracker, spawned_msg(child, parent))
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, spawned_msg(grandchild, child))

      gc_call = call_msg(grandchild, {Worker, :run, []}, 5000)
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, gc_call)

      # Child spawns grandchild (goes into child's buffer, registers waiter)
      child_spawn = spawn_msg(child, grandchild, {Worker, :run, 0}, 4000)
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, child_spawn)

      child_call = call_msg(child, {Task, :work, []}, 3000)
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, child_call)

      # Parent's :spawn of child resolves the chain
      p_spawn = spawn_msg(parent, child)
      {tracker, streams} = ProcessTracker.handle_trace(tracker, p_spawn)

      assert p_spawn in streams[parent]

      assert streams[child] == [
               spawned_msg(child, parent),
               child_spawn,
               child_call
             ]

      assert streams[grandchild] == [
               spawned_msg(grandchild, child),
               gc_call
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

      {tracker, %{}} = ProcessTracker.handle_trace(tracker, spawned_msg(c, p))
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, spawned_msg(g, c))
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, spawned_msg(gg, g))

      gg_call = call_msg(gg, {Deep, :work, []}, 8000)
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, gg_call)

      g_spawn_gg = spawn_msg(g, gg, {Deep, :work, 0}, 7000)
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, g_spawn_gg)

      c_spawn_g = spawn_msg(c, g, {Worker, :start, 0}, 5000)
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, c_spawn_g)

      p_spawn_c = spawn_msg(p, c)
      {tracker, streams} = ProcessTracker.handle_trace(tracker, p_spawn_c)

      assert p_spawn_c in streams[p]
      assert streams[c] == [spawned_msg(c, p), c_spawn_g]
      assert streams[g] == [spawned_msg(g, c), g_spawn_gg]
      assert streams[gg] == [spawned_msg(gg, g), gg_call]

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
      {tracker, streams} = ProcessTracker.handle_trace(tracker, exit)
      assert streams == %{pid => [exit]}

      info = ProcessTracker.get_info(tracker, pid)
      assert info.exit_ts == 9000
    end

    test "buffers exit for pending process and releases on resolution" do
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new() |> seed(parent, :group_a)

      spawned = spawned_msg(child, parent)
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, spawned)

      child_call = call_msg(child, {Fast, :work, []}, 2000)
      child_exit = exit_msg(child, :normal, 3000)
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, child_call)
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, child_exit)

      spawn = spawn_msg(parent, child)
      {_tracker, streams} = ProcessTracker.handle_trace(tracker, spawn)

      assert spawn in streams[parent]
      assert streams[child] == [spawned, child_call, child_exit]
    end

    test "exit for unknown process passes through" do
      tracker = ProcessTracker.new()
      pid = fake_pid(99)
      msg = exit_msg(pid)

      {_tracker, streams} = ProcessTracker.handle_trace(tracker, msg)
      assert streams == %{pid => [msg]}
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

      {_tracker, streams} = ProcessTracker.handle_trace(tracker, msg)
      assert streams == %{pid => [msg]}
    end

    test "events for resolved spawned processes pass through" do
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new() |> seed(parent, :group_a)

      {tracker, _} = ProcessTracker.handle_trace(tracker, spawn_msg(parent, child))
      {tracker, _} = ProcessTracker.handle_trace(tracker, spawned_msg(child, parent))

      msg = call_msg(child, {SomeMod, :later, []}, 5000)
      {_tracker, streams} = ProcessTracker.handle_trace(tracker, msg)
      assert streams == %{child => [msg]}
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

      {tracker, _} = ProcessTracker.handle_trace(tracker, spawn_msg(parent, child))
      {tracker, _} = ProcessTracker.handle_trace(tracker, spawned_msg(child, parent))

      assert ProcessTracker.group(tracker, child) == :group_a
    end

    test "child of unregistered parent gets nil group" do
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new()

      {tracker, _} = ProcessTracker.handle_trace(tracker, spawn_msg(parent, child))
      {tracker, _} = ProcessTracker.handle_trace(tracker, spawned_msg(child, parent))

      assert ProcessTracker.group(tracker, child) == nil
    end

    test "register_seed after spawn resolution does not retroactively update child" do
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new()

      {tracker, _} = ProcessTracker.handle_trace(tracker, spawn_msg(parent, child))
      {tracker, _} = ProcessTracker.handle_trace(tracker, spawned_msg(child, parent))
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

      {tracker, _} = ProcessTracker.handle_trace(tracker, spawn_msg(parent_a, child_a))
      {tracker, _} = ProcessTracker.handle_trace(tracker, spawned_msg(child_a, parent_a))
      {tracker, _} = ProcessTracker.handle_trace(tracker, spawn_msg(parent_b, child_b))
      {tracker, _} = ProcessTracker.handle_trace(tracker, spawned_msg(child_b, parent_b))

      assert ProcessTracker.group(tracker, child_a) == :group_a
      assert ProcessTracker.group(tracker, child_b) == :group_b
    end
  end

  # ---------------------------------------------------------------------------
  # Drain
  # ---------------------------------------------------------------------------

  describe "drain/1" do
    test "releases all pending buffers" do
      parent = fake_pid(1)
      child1 = fake_pid(2)
      child2 = fake_pid(3)

      tracker = ProcessTracker.new() |> seed(parent, :group_a)

      {tracker, %{}} = ProcessTracker.handle_trace(tracker, spawned_msg(child1, parent))
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, spawned_msg(child2, parent))

      call1 = call_msg(child1, {A, :f, []}, 2000)
      call2 = call_msg(child2, {B, :g, []}, 3000)
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, call1)
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, call2)

      {tracker, streams} = ProcessTracker.drain(tracker)

      assert spawned_msg(child1, parent) in streams[child1]
      assert call1 in streams[child1]
      assert spawned_msg(child2, parent) in streams[child2]
      assert call2 in streams[child2]
      assert tracker.pending == %{}
    end

    test "drain on empty tracker returns no events" do
      tracker = ProcessTracker.new()
      {tracker, streams} = ProcessTracker.drain(tracker)
      assert streams == %{}
      assert tracker.pending == %{}
    end

    test "drained processes get entries in processes map" do
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new() |> seed(parent, :group_a)

      {tracker, %{}} = ProcessTracker.handle_trace(tracker, spawned_msg(child, parent))
      {tracker, _} = ProcessTracker.drain(tracker)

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

      {tracker, _} = ProcessTracker.handle_trace(tracker, spawn_msg(parent, child))
      {tracker, streams} = ProcessTracker.handle_trace(tracker, spawn_msg(parent, child))
      assert streams == %{}

      {tracker, _} = ProcessTracker.handle_trace(tracker, spawned_msg(child, parent))
      assert ProcessTracker.group(tracker, child) == :group_a
    end

    test "duplicate :spawned is buffered" do
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new() |> seed(parent, :group_a)

      {tracker, %{}} = ProcessTracker.handle_trace(tracker, spawned_msg(child, parent))
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, spawned_msg(child, parent))

      {tracker, _} = ProcessTracker.handle_trace(tracker, spawn_msg(parent, child))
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

      {tracker, %{}} = ProcessTracker.handle_trace(tracker, spawned_msg(child_a, parent))
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, spawned_msg(child_b, parent))

      call_a = call_msg(child_a, {A, :work, []}, 2000)
      call_b = call_msg(child_b, {B, :work, []}, 2500)
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, call_a)
      {tracker, %{}} = ProcessTracker.handle_trace(tracker, call_b)

      spawn_a = spawn_msg(parent, child_a)
      {tracker, streams} = ProcessTracker.handle_trace(tracker, spawn_a)
      assert spawn_a in streams[parent]
      assert streams[child_a] == [spawned_msg(child_a, parent), call_a]
      assert ProcessTracker.group(tracker, child_a) == :group_a

      assert Map.has_key?(tracker.pending, child_b)

      spawn_b = spawn_msg(parent, child_b)
      {tracker, streams} = ProcessTracker.handle_trace(tracker, spawn_b)
      assert spawn_b in streams[parent]
      assert streams[child_b] == [spawned_msg(child_b, parent), call_b]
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

      {_tracker, streams} = ProcessTracker.handle_trace(tracker, msg)
      assert streams == %{}
    end

    test "6-tuple trace messages with extra data are handled" do
      tracker = ProcessTracker.new()
      pid = fake_pid(1)
      msg = {:trace_ts, pid, :call, {Mod, :fun, []}, :some_message, 1000}

      {_tracker, streams} = ProcessTracker.handle_trace(tracker, msg)
      assert streams == %{pid => [msg]}
    end

    test "pending process with no events in buffer resolves cleanly" do
      parent = fake_pid(1)
      child = fake_pid(2)

      tracker = ProcessTracker.new() |> seed(parent, :group_a)

      spawn = spawn_msg(parent, child)
      {tracker, streams} = ProcessTracker.handle_trace(tracker, spawn)
      assert streams == %{parent => [spawn]}

      spawned = spawned_msg(child, parent)
      {tracker, streams} = ProcessTracker.handle_trace(tracker, spawned)
      assert streams == %{child => [spawned]}
      assert ProcessTracker.group(tracker, child) == :group_a
    end

    test "register_seed merges with existing process info" do
      pid = fake_pid(1)

      {tracker, %{}} = ProcessTracker.new() |> ProcessTracker.register_seed(pid, :group_a)
      assert ProcessTracker.group(tracker, pid) == :group_a

      # Re-registering with nil group preserves existing
      {tracker, %{}} = ProcessTracker.register_seed(tracker, pid, nil)
      assert ProcessTracker.group(tracker, pid) == :group_a
    end
  end
end
