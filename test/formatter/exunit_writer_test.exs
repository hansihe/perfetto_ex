defmodule Perfetto.ExUnitFormatter.WriterTest do
  use ExUnit.Case, async: true

  alias Perfetto.ExUnitFormatter.Writer

  # ---------------------------------------------------------------------------
  # Helpers
  # ---------------------------------------------------------------------------

  defp start_writer(tmp_dir, opts \\ []) do
    path = Path.join(tmp_dir, "trace_#{System.unique_integer([:positive])}.pftrace")

    writer_opts =
      Keyword.merge(
        [
          output_path: path,
          realtime_offset: 0,
          suite_track_uuid: 1000,
          suite_name: "Test Suite",
          trace_config: [],
          start_tracing: false
        ],
        opts
      )

    {:ok, writer} = Writer.start_link(writer_opts)
    {writer, path}
  end

  defp flush_and_decode(writer, path, opts \\ []) do
    suite_name = Keyword.get(opts, :suite_name, "Test Suite")
    {:ok, ^path} = Writer.flush_suite(writer, %{suite_name: suite_name})
    binary = File.read!(path)
    {:ok, trace} = Perfetto.decode(binary)
    trace.packet
  end

  # Monotonic timestamp in native units (same as what :erlang.trace produces)
  defp mono_native(ns) do
    System.convert_time_unit(ns, :nanosecond, :native)
  end

  defp find_track_events(packets) do
    Enum.filter(packets, &match?(%{data: {:track_event, _}}, &1))
  end

  defp find_track_descriptors(packets) do
    Enum.filter(packets, &match?(%{data: {:track_descriptor, _}}, &1))
  end

  defp event_data(%{data: {:track_event, ev}}), do: ev
  defp descriptor_data(%{data: {:track_descriptor, desc}}), do: desc

  defp find_events_by_type(packets, type) do
    packets
    |> find_track_events()
    |> Enum.filter(fn pkt -> event_data(pkt).type == type end)
  end

  defp event_name(%{data: {:track_event, ev}}) do
    case Map.get(ev, :name_field) do
      {:name, name} -> name
      _ -> nil
    end
  end

  # ---------------------------------------------------------------------------
  # Suite span
  # ---------------------------------------------------------------------------

  describe "suite span" do
    @tag :tmp_dir
    test "records suite begin/end from Runner.run trace messages", %{tmp_dir: tmp_dir} do
      {writer, path} = start_writer(tmp_dir)
      pid = self()
      ts1 = mono_native(1_000_000)
      ts2 = mono_native(2_000_000)

      # Simulate :call for ExUnit.Runner.run/2 (5-tuple, no message)
      send(writer, {:trace_ts, pid, :call, {ExUnit.Runner, :run, [nil, nil]}, ts1})
      # Simulate :return_from
      send(writer, {:trace_ts, pid, :return_from, {ExUnit.Runner, :run, 2}, :ok, ts2})

      packets = flush_and_decode(writer, path)
      begins = find_events_by_type(packets, :TYPE_SLICE_BEGIN)
      ends = find_events_by_type(packets, :TYPE_SLICE_END)

      suite_begins =
        Enum.filter(begins, fn pkt ->
          event_data(pkt).track_uuid == 1000 and event_name(pkt) == "Test Suite"
        end)

      suite_ends =
        Enum.filter(ends, fn pkt -> event_data(pkt).track_uuid == 1000 end)

      assert length(suite_begins) == 1
      assert length(suite_ends) == 1
    end
  end

  # ---------------------------------------------------------------------------
  # Module span
  # ---------------------------------------------------------------------------

  describe "module span" do
    @tag :tmp_dir
    test "records module begin/end from run_module trace messages", %{tmp_dir: tmp_dir} do
      {writer, path} = start_writer(tmp_dir)
      pid = self()
      ts1 = mono_native(1_000_000)
      ts2 = mono_native(2_000_000)

      # run_module call with message (module name) — 6-tuple
      send(
        writer,
        {:trace_ts, pid, :call, {ExUnit.Runner, :run_module, [nil, MyApp.SomeTest]},
         MyApp.SomeTest, ts1}
      )

      send(
        writer,
        {:trace_ts, pid, :return_from, {ExUnit.Runner, :run_module, 2}, :ok, ts2}
      )

      packets = flush_and_decode(writer, path)

      # Should have a track descriptor for the module
      descriptors = find_track_descriptors(packets)

      module_descs =
        Enum.filter(descriptors, fn pkt ->
          desc = descriptor_data(pkt)
          desc.static_or_dynamic_name == {:name, "test"}
        end)

      assert length(module_descs) >= 1

      # Should have begin/end events for the module span
      begins = find_events_by_type(packets, :TYPE_SLICE_BEGIN)

      module_begins =
        Enum.filter(begins, fn pkt ->
          event_name(pkt) == "MyApp.SomeTest"
        end)

      assert length(module_begins) == 1
    end
  end

  # ---------------------------------------------------------------------------
  # Test body span with pass/fail/skip labels
  # ---------------------------------------------------------------------------

  describe "test body span" do
    @tag :tmp_dir
    test "records test spans with FAIL/SKIP labels from test_states", %{tmp_dir: tmp_dir} do
      {writer, path} = start_writer(tmp_dir)
      runner_pid = self()
      module = MyApp.LabelTest

      # In real ExUnit, each test runs in a separate spawned process.
      # We need separate pids so pid_to_test maps correctly.
      pid_pass = spawn(fn -> Process.sleep(:infinity) end)
      pid_fail = spawn(fn -> Process.sleep(:infinity) end)
      pid_skip = spawn(fn -> Process.sleep(:infinity) end)

      # First establish the module context
      ts0 = mono_native(500_000)
      ts_mod_end = mono_native(10_000_000)

      send(
        writer,
        {:trace_ts, runner_pid, :call, {ExUnit.Runner, :run_module, [nil, module]}, module, ts0}
      )

      # Passing test
      test_pass = %{module: module, name: :"test passes", state: nil}
      ts1 = mono_native(1_000_000)
      ts2 = mono_native(2_000_000)

      send(
        writer,
        {:trace_ts, pid_pass, :call, {ExUnit.Runner, :exec_test, [test_pass, nil]}, test_pass,
         ts1}
      )

      send(
        writer,
        {:trace_ts, pid_pass, :return_from, {ExUnit.Runner, :exec_test, 2}, :ok, ts2}
      )

      # Failing test
      test_fail = %{module: module, name: :"test fails", state: {:failed, %{}}}
      ts3 = mono_native(3_000_000)
      ts4 = mono_native(4_000_000)

      send(
        writer,
        {:trace_ts, pid_fail, :call, {ExUnit.Runner, :exec_test, [test_fail, nil]}, test_fail,
         ts3}
      )

      send(
        writer,
        {:trace_ts, pid_fail, :return_from, {ExUnit.Runner, :exec_test, 2}, :ok, ts4}
      )

      # Skipped test
      test_skip = %{module: module, name: :"test skipped", state: {:excluded, "reason"}}
      ts5 = mono_native(5_000_000)
      ts6 = mono_native(6_000_000)

      send(
        writer,
        {:trace_ts, pid_skip, :call, {ExUnit.Runner, :exec_test, [test_skip, nil]}, test_skip,
         ts5}
      )

      send(
        writer,
        {:trace_ts, pid_skip, :return_from, {ExUnit.Runner, :exec_test, 2}, :ok, ts6}
      )

      # Send test outcomes eagerly (before module flush)
      GenServer.cast(writer, {:test_outcome, {module, :"test passes"}, nil})
      GenServer.cast(writer, {:test_outcome, {module, :"test fails"}, {:failed, %{}}})
      GenServer.cast(writer, {:test_outcome, {module, :"test skipped"}, {:excluded, "reason"}})

      # Close module span — triggers deferred flush
      send(
        writer,
        {:trace_ts, runner_pid, :return_from, {ExUnit.Runner, :run_module, 2}, :ok, ts_mod_end}
      )

      packets = flush_and_decode(writer, path)
      begins = find_events_by_type(packets, :TYPE_SLICE_BEGIN)
      names = Enum.map(begins, &event_name/1) |> Enum.reject(&is_nil/1)

      assert "passes" in names
      assert "FAIL: fails" in names
      assert "SKIP: skipped" in names

      # Clean up spawned processes
      for p <- [pid_pass, pid_fail, pid_skip], do: Process.exit(p, :kill)
    end
  end

  # ---------------------------------------------------------------------------
  # Test setup span
  # ---------------------------------------------------------------------------

  describe "test setup span" do
    @tag :tmp_dir
    test "records setup span under module", %{tmp_dir: tmp_dir} do
      {writer, path} = start_writer(tmp_dir)
      pid = self()
      module = MyApp.SetupTest

      # Establish module context
      ts0 = mono_native(500_000)

      send(
        writer,
        {:trace_ts, pid, :call, {ExUnit.Runner, :run_module, [nil, module]}, module, ts0}
      )

      # exec_test_setup call (5-tuple, no message)
      ts1 = mono_native(1_000_000)
      ts2 = mono_native(1_500_000)

      send(
        writer,
        {:trace_ts, pid, :call, {ExUnit.Runner, :exec_test_setup, [nil, nil]}, ts1}
      )

      send(
        writer,
        {:trace_ts, pid, :return_from, {ExUnit.Runner, :exec_test_setup, 2}, :ok, ts2}
      )

      # Close module
      send(
        writer,
        {:trace_ts, pid, :return_from, {ExUnit.Runner, :run_module, 2}, :ok,
         mono_native(5_000_000)}
      )

      packets = flush_and_decode(writer, path)

      begins = find_events_by_type(packets, :TYPE_SLICE_BEGIN)
      setup_begins = Enum.filter(begins, fn pkt -> event_name(pkt) == "setup" end)

      assert length(setup_begins) == 1
    end
  end

  # ---------------------------------------------------------------------------
  # User trace calls
  # ---------------------------------------------------------------------------

  describe "user trace calls" do
    @tag :tmp_dir
    test "records user-traced function calls with stacktrace", %{tmp_dir: tmp_dir} do
      {writer, path} = start_writer(tmp_dir, trace_config: [{Process, :sleep, 1}])
      pid = self()
      module = MyApp.UserTraceTest

      # Establish module context
      ts0 = mono_native(500_000)

      send(
        writer,
        {:trace_ts, pid, :call, {ExUnit.Runner, :run_module, [nil, module]}, module, ts0}
      )

      # User trace call (6-tuple with stacktrace message)
      stacktrace = [{MyApp.UserTraceTest, :test_something, 1, [file: ~c"test.exs", line: 10]}]
      ts1 = mono_native(1_000_000)
      ts2 = mono_native(1_800_000)

      send(
        writer,
        {:trace_ts, pid, :call, {Process, :sleep, [100]}, stacktrace, ts1}
      )

      send(
        writer,
        {:trace_ts, pid, :return_from, {Process, :sleep, 1}, :ok, ts2}
      )

      # Close module
      send(
        writer,
        {:trace_ts, pid, :return_from, {ExUnit.Runner, :run_module, 2}, :ok,
         mono_native(5_000_000)}
      )

      packets = flush_and_decode(writer, path)

      begins = find_events_by_type(packets, :TYPE_SLICE_BEGIN)
      user_trace_begins = Enum.filter(begins, fn pkt -> event_name(pkt) == "Process.sleep/1" end)

      assert length(user_trace_begins) == 1
    end

    @tag :tmp_dir
    test "unmatched user traces go to fallback track on suite flush", %{tmp_dir: tmp_dir} do
      {writer, path} = start_writer(tmp_dir, trace_config: [{Process, :sleep, 1}])
      # Use a pid that isn't associated with any module
      other_pid = spawn(fn -> :ok end)
      Process.sleep(1)

      stacktrace = [{SomeOtherModule, :do_thing, 1, [file: ~c"other.exs", line: 5]}]
      ts1 = mono_native(1_000_000)
      ts2 = mono_native(1_500_000)

      send(
        writer,
        {:trace_ts, other_pid, :call, {Process, :sleep, [50]}, stacktrace, ts1}
      )

      send(
        writer,
        {:trace_ts, other_pid, :return_from, {Process, :sleep, 1}, :ok, ts2}
      )

      packets = flush_and_decode(writer, path)

      # Unmatched traces should appear under the fallback track (uuid 999)
      descriptors = find_track_descriptors(packets)

      fallback_descs =
        Enum.filter(descriptors, fn pkt ->
          desc = descriptor_data(pkt)
          desc.static_or_dynamic_name == {:name, "Traced Calls"}
        end)

      assert length(fallback_descs) == 1

      begins = find_events_by_type(packets, :TYPE_SLICE_BEGIN)

      unmatched_begins =
        Enum.filter(begins, fn pkt ->
          event_name(pkt) == "Process.sleep/1" and event_data(pkt).track_uuid == 999
        end)

      assert length(unmatched_begins) == 1
    end
  end

  # ---------------------------------------------------------------------------
  # Exception handling
  # ---------------------------------------------------------------------------

  describe "exception handling" do
    @tag :tmp_dir
    test "exception_from closes spans like return_from", %{tmp_dir: tmp_dir} do
      {writer, path} = start_writer(tmp_dir)
      pid = self()

      # Suite span that ends with an exception
      ts1 = mono_native(1_000_000)
      ts2 = mono_native(2_000_000)

      send(writer, {:trace_ts, pid, :call, {ExUnit.Runner, :run, [nil, nil]}, ts1})

      send(
        writer,
        {:trace_ts, pid, :exception_from, {ExUnit.Runner, :run, 2}, {:error, :boom}, ts2}
      )

      packets = flush_and_decode(writer, path)

      suite_begins =
        find_events_by_type(packets, :TYPE_SLICE_BEGIN)
        |> Enum.filter(fn pkt ->
          event_data(pkt).track_uuid == 1000 and event_name(pkt) == "Test Suite"
        end)

      suite_ends =
        find_events_by_type(packets, :TYPE_SLICE_END)
        |> Enum.filter(fn pkt -> event_data(pkt).track_uuid == 1000 end)

      assert length(suite_begins) == 1
      assert length(suite_ends) == 1
    end

    @tag :tmp_dir
    test "exception_from closes user trace calls", %{tmp_dir: tmp_dir} do
      {writer, path} = start_writer(tmp_dir, trace_config: [{Process, :sleep, 1}])
      pid = self()
      module = MyApp.ExceptionTest

      ts0 = mono_native(500_000)

      send(
        writer,
        {:trace_ts, pid, :call, {ExUnit.Runner, :run_module, [nil, module]}, module, ts0}
      )

      stacktrace = [{MyApp.ExceptionTest, :test_boom, 1, [file: ~c"test.exs", line: 1]}]
      ts1 = mono_native(1_000_000)
      ts2 = mono_native(1_500_000)

      send(writer, {:trace_ts, pid, :call, {Process, :sleep, [100]}, stacktrace, ts1})

      send(
        writer,
        {:trace_ts, pid, :exception_from, {Process, :sleep, 1}, {:error, :timeout}, ts2}
      )

      send(
        writer,
        {:trace_ts, pid, :return_from, {ExUnit.Runner, :run_module, 2}, :ok,
         mono_native(5_000_000)}
      )

      packets = flush_and_decode(writer, path)

      begins = find_events_by_type(packets, :TYPE_SLICE_BEGIN)

      user_trace_begins =
        Enum.filter(begins, fn pkt -> event_name(pkt) == "Process.sleep/1" end)

      assert length(user_trace_begins) == 1
    end
  end

  # ---------------------------------------------------------------------------
  # Spawn tracking
  # ---------------------------------------------------------------------------

  describe "spawn tracking" do
    @tag :tmp_dir
    test "records spawned process lifetime and associates with module", %{tmp_dir: tmp_dir} do
      {writer, path} = start_writer(tmp_dir)
      module_pid = self()
      test_pid = spawn(fn -> :ok end)
      child_pid = spawn(fn -> :ok end)
      Process.sleep(1)
      module = MyApp.SpawnTest

      # Establish module context
      ts0 = mono_native(500_000)

      send(
        writer,
        {:trace_ts, module_pid, :call, {ExUnit.Runner, :run_module, [nil, module]}, module, ts0}
      )

      # Spawn test process from module and seed it as :test
      send(
        writer,
        {:trace_ts, module_pid, :spawn, test_pid, {ExUnit.Runner, :spawn_test_monitor, 4},
         mono_native(600_000)}
      )

      test_struct = %{module: module, name: :"test spawn tracking"}

      send(
        writer,
        {:trace_ts, test_pid, :call, {ExUnit.Runner, :exec_test, [test_struct, nil]}, test_struct,
         mono_native(700_000)}
      )

      # Test process spawns child
      ts_spawn = mono_native(1_000_000)

      send(
        writer,
        {:trace_ts, test_pid, :spawn, child_pid, {Task, :start, 1}, ts_spawn}
      )

      # Exit events
      ts_exit = mono_native(3_000_000)
      send(writer, {:trace_ts, child_pid, :exit, :normal, ts_exit})

      send(
        writer,
        {:trace_ts, test_pid, :return_from, {ExUnit.Runner, :exec_test, 2}, :ok,
         mono_native(4_000_000)}
      )

      send(writer, {:trace_ts, test_pid, :exit, :shutdown, mono_native(4_100_000)})

      # Close module
      send(
        writer,
        {:trace_ts, module_pid, :return_from, {ExUnit.Runner, :run_module, 2}, :ok,
         mono_native(5_000_000)}
      )

      packets = flush_and_decode(writer, path)

      # Should have a spawned track descriptor
      descriptors = find_track_descriptors(packets)

      spawned_descs =
        Enum.filter(descriptors, fn pkt ->
          desc = descriptor_data(pkt)

          case desc.static_or_dynamic_name do
            {:name, name} -> String.contains?(name, "spawned")
            _ -> false
          end
        end)

      assert length(spawned_descs) >= 1

      # Should have begin/end for the spawned process lifetime
      begins = find_events_by_type(packets, :TYPE_SLICE_BEGIN)

      spawned_begins =
        Enum.filter(begins, fn pkt ->
          event_name(pkt) == "Task.start/1"
        end)

      assert length(spawned_begins) == 1
    end
  end

  # ---------------------------------------------------------------------------
  # Process role classification
  # ---------------------------------------------------------------------------

  describe "process role classification" do
    @tag :tmp_dir
    test "test process classified correctly regardless of message arrival order", %{
      tmp_dir: tmp_dir
    } do
      # This test verifies the race condition fix: when exec_test arrives
      # BEFORE the spawn trace, the test process should still be classified
      # as :test (not :spawned or :module), and its user traces should
      # render on the module track, not a spawned process track.
      {writer, path} = start_writer(tmp_dir, trace_config: [{Process, :sleep, 1}])
      module_pid = self()
      test_pid = spawn(fn -> :ok end)
      Process.sleep(1)
      module = MyApp.RaceTest

      # 1. Module process starts
      send(
        writer,
        {:trace_ts, module_pid, :call, {ExUnit.Runner, :run_module, [nil, module]}, module,
         mono_native(500_000)}
      )

      # 2. exec_test arrives BEFORE spawn (simulating the race)
      test_struct = %{module: module, name: :"test race condition"}

      send(
        writer,
        {:trace_ts, test_pid, :call, {ExUnit.Runner, :exec_test, [test_struct, nil]}, test_struct,
         mono_native(1_100_000)}
      )

      # 3. spawn trace arrives late
      send(
        writer,
        {:trace_ts, module_pid, :spawn, test_pid, {ExUnit.Runner, :spawn_test_monitor, 4},
         mono_native(1_000_000)}
      )

      # 4. User trace in the test process
      stacktrace = [{MyApp.RaceTest, :test_race_condition, 1, [file: ~c"test.exs", line: 10]}]

      send(
        writer,
        {:trace_ts, test_pid, :call, {Process, :sleep, [100]}, stacktrace, mono_native(1_200_000)}
      )

      send(
        writer,
        {:trace_ts, test_pid, :return_from, {Process, :sleep, 1}, :ok, mono_native(1_400_000)}
      )

      # 5. Close test body and module
      send(
        writer,
        {:trace_ts, test_pid, :return_from, {ExUnit.Runner, :exec_test, 2}, :ok,
         mono_native(1_500_000)}
      )

      send(
        writer,
        {:trace_ts, test_pid, :exit, :shutdown, mono_native(1_600_000)}
      )

      send(
        writer,
        {:trace_ts, module_pid, :return_from, {ExUnit.Runner, :run_module, 2}, :ok,
         mono_native(2_000_000)}
      )

      packets = flush_and_decode(writer, path)
      begins = find_events_by_type(packets, :TYPE_SLICE_BEGIN)

      # The test body should be on the module track (not a spawned track)
      test_begins =
        Enum.filter(begins, fn pkt -> event_name(pkt) == "race condition" end)

      assert length(test_begins) == 1

      # The user trace (Process.sleep) from the test process should be on
      # the module track (direct trace), NOT on a spawned process track
      sleep_begins =
        Enum.filter(begins, fn pkt -> event_name(pkt) == "Process.sleep/1" end)

      assert length(sleep_begins) == 1
      [sleep_pkt] = sleep_begins
      sleep_uuid = event_data(sleep_pkt).track_uuid

      # Find the module track UUID
      test_pkt = hd(test_begins)
      module_uuid = event_data(test_pkt).track_uuid

      # User trace should be on the same track as the test body (the module track)
      assert sleep_uuid == module_uuid

      # The test process should NOT appear as a spawned process track
      descriptors = find_track_descriptors(packets)

      spawned_descs =
        Enum.filter(descriptors, fn pkt ->
          desc = descriptor_data(pkt)

          case desc.static_or_dynamic_name do
            {:name, name} -> String.contains?(name, "spawned")
            _ -> false
          end
        end)

      # No spawned tracks — the test process is classified as :test, not :spawned
      assert spawned_descs == []

      Process.exit(test_pid, :kill)
    end

    @tag :tmp_dir
    test "spawn before exec_test also classifies correctly", %{tmp_dir: tmp_dir} do
      # Normal order: spawn arrives before exec_test
      {writer, path} = start_writer(tmp_dir, trace_config: [{Process, :sleep, 1}])
      module_pid = self()
      test_pid = spawn(fn -> :ok end)
      Process.sleep(1)
      module = MyApp.NormalOrderTest

      send(
        writer,
        {:trace_ts, module_pid, :call, {ExUnit.Runner, :run_module, [nil, module]}, module,
         mono_native(500_000)}
      )

      # spawn arrives first (normal order)
      send(
        writer,
        {:trace_ts, module_pid, :spawn, test_pid, {ExUnit.Runner, :spawn_test_monitor, 4},
         mono_native(1_000_000)}
      )

      # then exec_test
      test_struct = %{module: module, name: :"test normal order"}

      send(
        writer,
        {:trace_ts, test_pid, :call, {ExUnit.Runner, :exec_test, [test_struct, nil]}, test_struct,
         mono_native(1_100_000)}
      )

      # User trace
      stacktrace = [{MyApp.NormalOrderTest, :test_normal_order, 1, [file: ~c"test.exs", line: 5]}]

      send(
        writer,
        {:trace_ts, test_pid, :call, {Process, :sleep, [50]}, stacktrace, mono_native(1_200_000)}
      )

      send(
        writer,
        {:trace_ts, test_pid, :return_from, {Process, :sleep, 1}, :ok, mono_native(1_400_000)}
      )

      send(
        writer,
        {:trace_ts, test_pid, :return_from, {ExUnit.Runner, :exec_test, 2}, :ok,
         mono_native(1_500_000)}
      )

      send(writer, {:trace_ts, test_pid, :exit, :shutdown, mono_native(1_600_000)})

      send(
        writer,
        {:trace_ts, module_pid, :return_from, {ExUnit.Runner, :run_module, 2}, :ok,
         mono_native(2_000_000)}
      )

      packets = flush_and_decode(writer, path)
      begins = find_events_by_type(packets, :TYPE_SLICE_BEGIN)

      # User trace should be on the module track (same as test body)
      test_begins = Enum.filter(begins, fn pkt -> event_name(pkt) == "normal order" end)
      sleep_begins = Enum.filter(begins, fn pkt -> event_name(pkt) == "Process.sleep/1" end)

      assert length(test_begins) == 1
      assert length(sleep_begins) == 1

      test_uuid = event_data(hd(test_begins)).track_uuid
      sleep_uuid = event_data(hd(sleep_begins)).track_uuid
      assert test_uuid == sleep_uuid

      # No spawned tracks for the test process
      descriptors = find_track_descriptors(packets)

      spawned_descs =
        Enum.filter(descriptors, fn pkt ->
          desc = descriptor_data(pkt)

          case desc.static_or_dynamic_name do
            {:name, name} -> String.contains?(name, "spawned")
            _ -> false
          end
        end)

      assert spawned_descs == []

      Process.exit(test_pid, :kill)
    end
  end

  # ---------------------------------------------------------------------------
  # Process exit closes open spans
  # ---------------------------------------------------------------------------

  describe "process exit" do
    @tag :tmp_dir
    test "exit closes all open spans for a pid", %{tmp_dir: tmp_dir} do
      {writer, path} = start_writer(tmp_dir)
      pid = self()

      # Open a suite span but don't close it with return_from
      ts1 = mono_native(1_000_000)
      send(writer, {:trace_ts, pid, :call, {ExUnit.Runner, :run, [nil, nil]}, ts1})

      # Process exit should close it
      ts2 = mono_native(2_000_000)
      send(writer, {:trace_ts, pid, :exit, :normal, ts2})

      packets = flush_and_decode(writer, path)

      suite_begins =
        find_events_by_type(packets, :TYPE_SLICE_BEGIN)
        |> Enum.filter(fn pkt ->
          event_data(pkt).track_uuid == 1000 and event_name(pkt) == "Test Suite"
        end)

      suite_ends =
        find_events_by_type(packets, :TYPE_SLICE_END)
        |> Enum.filter(fn pkt -> event_data(pkt).track_uuid == 1000 end)

      assert length(suite_begins) == 1
      assert length(suite_ends) == 1
    end
  end

  # ---------------------------------------------------------------------------
  # Multiple modules
  # ---------------------------------------------------------------------------

  describe "multiple modules" do
    @tag :tmp_dir
    test "flushes modules independently without cross-contamination", %{tmp_dir: tmp_dir} do
      {writer, path} = start_writer(tmp_dir)
      pid = self()
      mod_a = MyApp.ModuleATest
      mod_b = MyApp.ModuleBTest

      # Module A
      ts = mono_native(1_000_000)

      send(
        writer,
        {:trace_ts, pid, :call, {ExUnit.Runner, :run_module, [nil, mod_a]}, mod_a, ts}
      )

      test_a = %{module: mod_a, name: :"test a_thing", state: nil}

      send(
        writer,
        {:trace_ts, pid, :call, {ExUnit.Runner, :exec_test, [test_a, nil]}, test_a,
         mono_native(1_500_000)}
      )

      send(
        writer,
        {:trace_ts, pid, :return_from, {ExUnit.Runner, :exec_test, 2}, :ok,
         mono_native(2_000_000)}
      )

      send(
        writer,
        {:trace_ts, pid, :return_from, {ExUnit.Runner, :run_module, 2}, :ok,
         mono_native(2_500_000)}
      )

      # Module B
      send(
        writer,
        {:trace_ts, pid, :call, {ExUnit.Runner, :run_module, [nil, mod_b]}, mod_b,
         mono_native(3_000_000)}
      )

      test_b = %{module: mod_b, name: :"test b_thing", state: nil}

      send(
        writer,
        {:trace_ts, pid, :call, {ExUnit.Runner, :exec_test, [test_b, nil]}, test_b,
         mono_native(3_500_000)}
      )

      send(
        writer,
        {:trace_ts, pid, :return_from, {ExUnit.Runner, :exec_test, 2}, :ok,
         mono_native(4_000_000)}
      )

      send(
        writer,
        {:trace_ts, pid, :return_from, {ExUnit.Runner, :run_module, 2}, :ok,
         mono_native(4_500_000)}
      )

      packets = flush_and_decode(writer, path)
      begins = find_events_by_type(packets, :TYPE_SLICE_BEGIN)
      names = Enum.map(begins, &event_name/1) |> Enum.reject(&is_nil/1)

      assert "a_thing" in names
      assert "b_thing" in names
    end
  end

  # ---------------------------------------------------------------------------
  # Late data from spawned processes
  # ---------------------------------------------------------------------------

  describe "late data from spawned processes" do
    @tag :tmp_dir
    test "trace events from spawned child before module flush are on spawned track",
         %{tmp_dir: tmp_dir} do
      # A spawned child process produces a traced function call before the
      # module flush (triggered by return_from run_module). The event should
      # appear on a spawned track under the module.
      {writer, path} = start_writer(tmp_dir, trace_config: [{Process, :sleep, 1}])
      module_pid = self()
      test_pid = spawn(fn -> :ok end)
      child_pid = spawn(fn -> :ok end)
      Process.sleep(1)
      module = MyApp.LateDataTest

      # 1. Establish module context
      send(
        writer,
        {:trace_ts, module_pid, :call, {ExUnit.Runner, :run_module, [nil, module]}, module,
         mono_native(1_000_000)}
      )

      # 2. Spawn test pid and seed it as :test
      send(
        writer,
        {:trace_ts, module_pid, :spawn, test_pid, {ExUnit.Runner, :spawn_test_monitor, 4},
         mono_native(1_200_000)}
      )

      test_struct = %{module: module, name: :"test late data"}

      send(
        writer,
        {:trace_ts, test_pid, :call, {ExUnit.Runner, :exec_test, [test_struct, nil]}, test_struct,
         mono_native(1_500_000)}
      )

      # 3. Test process spawns the child (associates child_pid with module via ProcessTracker)
      send(
        writer,
        {:trace_ts, test_pid, :spawn, child_pid, {Task, :start, 1}, mono_native(2_000_000)}
      )

      # 4. Child produces a traced call BEFORE module returns
      send(
        writer,
        {:trace_ts, child_pid, :call, {Process, :sleep, [100]},
         {:current_stacktrace, [{Process, :sleep, 1, []}, {Task.Supervised, :invoke_mfa, 2, []}]},
         mono_native(2_500_000)}
      )

      send(
        writer,
        {:trace_ts, child_pid, :return_from, {Process, :sleep, 1}, :ok, mono_native(2_800_000)}
      )

      # 5. Child exits, test closes
      send(writer, {:trace_ts, child_pid, :exit, :normal, mono_native(2_900_000)})

      send(
        writer,
        {:trace_ts, test_pid, :return_from, {ExUnit.Runner, :exec_test, 2}, :ok,
         mono_native(2_950_000)}
      )

      send(writer, {:trace_ts, test_pid, :exit, :shutdown, mono_native(2_960_000)})

      # 6. Close the module span — triggers deferred flush
      send(
        writer,
        {:trace_ts, module_pid, :return_from, {ExUnit.Runner, :run_module, 2}, :ok,
         mono_native(3_000_000)}
      )

      # 6. Flush suite
      packets = flush_and_decode(writer, path)

      begins = find_events_by_type(packets, :TYPE_SLICE_BEGIN)
      sleep_events = Enum.filter(begins, fn pkt -> event_name(pkt) == "Process.sleep/1" end)

      assert length(sleep_events) == 1, "Expected exactly one Process.sleep/1 slice"

      [sleep_event] = sleep_events
      sleep_track_uuid = event_data(sleep_event).track_uuid

      # Verify that the track is NOT the fallback track (UUID 999)
      descriptors = find_track_descriptors(packets)

      fallback_descs =
        Enum.filter(descriptors, fn pkt ->
          desc = descriptor_data(pkt)

          case desc.static_or_dynamic_name do
            {:name, "Traced Calls"} -> true
            _ -> false
          end
        end)

      fallback_uuids = Enum.map(fallback_descs, fn pkt -> descriptor_data(pkt).uuid end)

      refute sleep_track_uuid in fallback_uuids,
             "Spawned trace should NOT be on the fallback track"

      # Verify the sleep event is on a spawned track parented to the module
      spawned_descs =
        Enum.filter(descriptors, fn pkt ->
          desc = descriptor_data(pkt)

          case desc.static_or_dynamic_name do
            {:name, name} -> String.contains?(name, "spawned")
            _ -> false
          end
        end)

      spawned_uuids = Enum.map(spawned_descs, fn pkt -> descriptor_data(pkt).uuid end)

      assert sleep_track_uuid in spawned_uuids,
             "Spawned trace should be on a spawned process track"
    end

    @tag :tmp_dir
    test "late trace events after module flush go to fallback track",
         %{tmp_dir: tmp_dir} do
      # After return_from run_module triggers flush and prunes pids, any late
      # events from those pids enter ProcessTracker as unknown pids and end up
      # in the :unmatched/fallback bucket during drain.
      {writer, path} = start_writer(tmp_dir, trace_config: [{Process, :sleep, 1}])
      module_pid = self()
      test_pid = spawn(fn -> :ok end)
      child_pid = spawn(fn -> :ok end)
      Process.sleep(1)
      module = MyApp.LateDataFallbackTest

      # 1. Establish module context
      send(
        writer,
        {:trace_ts, module_pid, :call, {ExUnit.Runner, :run_module, [nil, module]}, module,
         mono_native(1_000_000)}
      )

      # 2. Spawn test pid and seed as :test
      send(
        writer,
        {:trace_ts, module_pid, :spawn, test_pid, {ExUnit.Runner, :spawn_test_monitor, 4},
         mono_native(1_200_000)}
      )

      test_struct = %{module: module, name: :"test late fallback"}

      send(
        writer,
        {:trace_ts, test_pid, :call, {ExUnit.Runner, :exec_test, [test_struct, nil]}, test_struct,
         mono_native(1_500_000)}
      )

      # 3. Test spawns the child
      send(
        writer,
        {:trace_ts, test_pid, :spawn, child_pid, {Task, :start, 1}, mono_native(2_000_000)}
      )

      # 4. Close test and module — triggers flush and prunes child_pid
      send(
        writer,
        {:trace_ts, test_pid, :return_from, {ExUnit.Runner, :exec_test, 2}, :ok,
         mono_native(2_500_000)}
      )

      send(writer, {:trace_ts, test_pid, :exit, :shutdown, mono_native(2_600_000)})

      send(
        writer,
        {:trace_ts, module_pid, :return_from, {ExUnit.Runner, :run_module, 2}, :ok,
         mono_native(3_000_000)}
      )

      # 4. AFTER flush, child produces a traced call (late data from pruned pid)
      send(
        writer,
        {:trace_ts, child_pid, :call, {Process, :sleep, [100]},
         {:current_stacktrace, [{Process, :sleep, 1, []}, {Task.Supervised, :invoke_mfa, 2, []}]},
         mono_native(4_000_000)}
      )

      send(
        writer,
        {:trace_ts, child_pid, :return_from, {Process, :sleep, 1}, :ok, mono_native(5_000_000)}
      )

      # 5. Child exits
      send(writer, {:trace_ts, child_pid, :exit, :normal, mono_native(6_000_000)})

      # 6. Flush suite — late data goes to fallback since pid was pruned
      packets = flush_and_decode(writer, path)

      begins = find_events_by_type(packets, :TYPE_SLICE_BEGIN)
      sleep_events = Enum.filter(begins, fn pkt -> event_name(pkt) == "Process.sleep/1" end)

      assert length(sleep_events) == 1, "Expected exactly one Process.sleep/1 slice"

      [sleep_event] = sleep_events
      sleep_track_uuid = event_data(sleep_event).track_uuid

      # Late data from pruned pids goes to fallback track
      descriptors = find_track_descriptors(packets)

      fallback_descs =
        Enum.filter(descriptors, fn pkt ->
          desc = descriptor_data(pkt)

          case desc.static_or_dynamic_name do
            {:name, "Traced Calls"} -> true
            _ -> false
          end
        end)

      fallback_uuids = Enum.map(fallback_descs, fn pkt -> descriptor_data(pkt).uuid end)

      assert sleep_track_uuid in fallback_uuids,
             "Late trace from pruned pid should be on fallback track"
    end

    @tag :tmp_dir
    test "truly unresolvable traces still go to the fallback track", %{tmp_dir: tmp_dir} do
      # A trace from a process with no module association should still land
      # on the fallback "Traced Calls" track.
      {writer, path} = start_writer(tmp_dir, trace_config: [{Process, :sleep, 1}])
      unknown_pid = spawn(fn -> :ok end)
      Process.sleep(1)

      # Traced call from a pid that was never associated with any module
      send(
        writer,
        {:trace_ts, unknown_pid, :call, {Process, :sleep, [100]},
         {:current_stacktrace, [{Process, :sleep, 1, []}]}, mono_native(1_000_000)}
      )

      send(
        writer,
        {:trace_ts, unknown_pid, :return_from, {Process, :sleep, 1}, :ok, mono_native(2_000_000)}
      )

      packets = flush_and_decode(writer, path)

      begins = find_events_by_type(packets, :TYPE_SLICE_BEGIN)
      sleep_events = Enum.filter(begins, fn pkt -> event_name(pkt) == "Process.sleep/1" end)

      assert length(sleep_events) == 1

      [sleep_event] = sleep_events
      sleep_track_uuid = event_data(sleep_event).track_uuid

      descriptors = find_track_descriptors(packets)

      fallback_descs =
        Enum.filter(descriptors, fn pkt ->
          desc = descriptor_data(pkt)

          case desc.static_or_dynamic_name do
            {:name, "Traced Calls"} -> true
            _ -> false
          end
        end)

      fallback_uuids = Enum.map(fallback_descs, fn pkt -> descriptor_data(pkt).uuid end)
      assert sleep_track_uuid in fallback_uuids, "Unresolvable trace should be on fallback track"
    end
  end

  # ---------------------------------------------------------------------------
  # Test outcome race: flush before outcome arrives
  # ---------------------------------------------------------------------------

  describe "test outcome race" do
    @tag :tmp_dir
    test "flush before outcome — records pending_outcome_spans, late outcome emits instant",
         %{tmp_dir: tmp_dir} do
      # Reproduce the race where return_from run_module (and thus flush) fires
      # BEFORE the Formatter's {:test_outcome} cast arrives at the Writer.
      {writer, path} = start_writer(tmp_dir)
      module_pid = self()
      test_pid = spawn(fn -> :ok end)
      Process.sleep(1)
      module = MyApp.OutcomeRaceTest

      # 1. Module context
      send(
        writer,
        {:trace_ts, module_pid, :call, {ExUnit.Runner, :run_module, [nil, module]}, module,
         mono_native(1_000_000)}
      )

      # 2. Spawn the test pid and exec_test
      send(
        writer,
        {:trace_ts, module_pid, :spawn, test_pid, {ExUnit.Runner, :spawn_test_monitor, 4},
         mono_native(1_500_000)}
      )

      test_struct = %{module: module, name: :"test outcome race"}

      send(
        writer,
        {:trace_ts, test_pid, :call, {ExUnit.Runner, :exec_test, [test_struct, nil]}, test_struct,
         mono_native(2_000_000)}
      )

      send(
        writer,
        {:trace_ts, test_pid, :return_from, {ExUnit.Runner, :exec_test, 2}, :ok,
         mono_native(3_000_000)}
      )

      send(
        writer,
        {:trace_ts, test_pid, :exit, :shutdown, mono_native(3_100_000)}
      )

      # 3. Close module — triggers flush WITHOUT any test_outcome cast yet
      send(
        writer,
        {:trace_ts, module_pid, :return_from, {ExUnit.Runner, :run_module, 2}, :ok,
         mono_native(4_000_000)}
      )

      # Give writer time to process all messages before sending outcome
      Process.sleep(50)

      # 4. NOW send the late test_outcome (simulating Formatter backlog)
      GenServer.cast(writer, {:test_outcome, {module, :"test outcome race"}, {:failed, %{}}})

      # Give writer time to handle the cast
      Process.sleep(50)

      packets = flush_and_decode(writer, path)

      # The test body slice should exist (without outcome in its name since
      # outcome wasn't available at flush time)
      begins = find_events_by_type(packets, :TYPE_SLICE_BEGIN)
      test_begins = Enum.filter(begins, fn pkt -> event_name(pkt) == "outcome race" end)
      assert length(test_begins) == 1, "Test body slice should exist without FAIL prefix"

      # An instant event should have been emitted for the late outcome
      instants = find_events_by_type(packets, :TYPE_INSTANT)

      outcome_instants =
        Enum.filter(instants, fn pkt -> event_name(pkt) == "outcome" end)

      assert length(outcome_instants) == 1,
             "Late outcome should produce an instant event"

      Process.exit(test_pid, :kill)
    end

    @tag :tmp_dir
    test "outcome arrives before flush — normal annotation path", %{tmp_dir: tmp_dir} do
      {writer, path} = start_writer(tmp_dir)
      module_pid = self()
      test_pid = spawn(fn -> :ok end)
      Process.sleep(1)
      module = MyApp.OutcomeNormalTest

      send(
        writer,
        {:trace_ts, module_pid, :call, {ExUnit.Runner, :run_module, [nil, module]}, module,
         mono_native(1_000_000)}
      )

      send(
        writer,
        {:trace_ts, module_pid, :spawn, test_pid, {ExUnit.Runner, :spawn_test_monitor, 4},
         mono_native(1_500_000)}
      )

      test_struct = %{module: module, name: :"test outcome normal"}

      send(
        writer,
        {:trace_ts, test_pid, :call, {ExUnit.Runner, :exec_test, [test_struct, nil]}, test_struct,
         mono_native(2_000_000)}
      )

      send(
        writer,
        {:trace_ts, test_pid, :return_from, {ExUnit.Runner, :exec_test, 2}, :ok,
         mono_native(3_000_000)}
      )

      send(
        writer,
        {:trace_ts, test_pid, :exit, :shutdown, mono_native(3_100_000)}
      )

      # Send outcome BEFORE module flush
      GenServer.cast(writer, {:test_outcome, {module, :"test outcome normal"}, {:failed, %{}}})
      Process.sleep(20)

      # Now close module
      send(
        writer,
        {:trace_ts, module_pid, :return_from, {ExUnit.Runner, :run_module, 2}, :ok,
         mono_native(4_000_000)}
      )

      packets = flush_and_decode(writer, path)
      begins = find_events_by_type(packets, :TYPE_SLICE_BEGIN)
      test_begins = Enum.filter(begins, fn pkt -> event_name(pkt) == "FAIL: outcome normal" end)

      assert length(test_begins) == 1,
             "Test name should have FAIL prefix when outcome arrives first"

      # No instant events needed — outcome was applied directly
      instants = find_events_by_type(packets, :TYPE_INSTANT)
      outcome_instants = Enum.filter(instants, fn pkt -> event_name(pkt) == "outcome" end)
      assert outcome_instants == [], "No instant event when outcome arrives before flush"

      Process.exit(test_pid, :kill)
    end

    @tag :tmp_dir
    test "pending_outcome_spans cleaned up during flush_suite", %{tmp_dir: tmp_dir} do
      # Tests that never receive an outcome (e.g., killed test) still get
      # their pending_outcome_spans cleaned up during flush_suite.
      {writer, path} = start_writer(tmp_dir)
      module_pid = self()
      test_pid = spawn(fn -> :ok end)
      Process.sleep(1)
      module = MyApp.OrphanOutcomeTest

      send(
        writer,
        {:trace_ts, module_pid, :call, {ExUnit.Runner, :run_module, [nil, module]}, module,
         mono_native(1_000_000)}
      )

      send(
        writer,
        {:trace_ts, module_pid, :spawn, test_pid, {ExUnit.Runner, :spawn_test_monitor, 4},
         mono_native(1_500_000)}
      )

      test_struct = %{module: module, name: :"test orphan outcome"}

      send(
        writer,
        {:trace_ts, test_pid, :call, {ExUnit.Runner, :exec_test, [test_struct, nil]}, test_struct,
         mono_native(2_000_000)}
      )

      send(
        writer,
        {:trace_ts, test_pid, :return_from, {ExUnit.Runner, :exec_test, 2}, :ok,
         mono_native(3_000_000)}
      )

      send(
        writer,
        {:trace_ts, test_pid, :exit, :shutdown, mono_native(3_100_000)}
      )

      # Close module WITHOUT ever sending test_outcome
      send(
        writer,
        {:trace_ts, module_pid, :return_from, {ExUnit.Runner, :run_module, 2}, :ok,
         mono_native(4_000_000)}
      )

      # flush_suite should complete cleanly despite missing outcome
      packets = flush_and_decode(writer, path)

      begins = find_events_by_type(packets, :TYPE_SLICE_BEGIN)
      test_begins = Enum.filter(begins, fn pkt -> event_name(pkt) == "orphan outcome" end)
      assert length(test_begins) == 1, "Test body slice should exist"

      Process.exit(test_pid, :kill)
    end
  end

  # ---------------------------------------------------------------------------
  # exception_from on run_module
  # ---------------------------------------------------------------------------

  describe "exception_from on run_module" do
    @tag :tmp_dir
    test "exception_from run_module triggers deferred module flush", %{tmp_dir: tmp_dir} do
      {writer, path} = start_writer(tmp_dir)
      pid = self()
      module = MyApp.ExceptionModuleTest

      send(
        writer,
        {:trace_ts, pid, :call, {ExUnit.Runner, :run_module, [nil, module]}, module,
         mono_native(1_000_000)}
      )

      test_struct = %{module: module, name: :"test in exception module"}

      send(
        writer,
        {:trace_ts, pid, :call, {ExUnit.Runner, :exec_test, [test_struct, nil]}, test_struct,
         mono_native(2_000_000)}
      )

      send(
        writer,
        {:trace_ts, pid, :return_from, {ExUnit.Runner, :exec_test, 2}, :ok,
         mono_native(3_000_000)}
      )

      # Module exits via exception rather than normal return
      send(
        writer,
        {:trace_ts, pid, :exception_from, {ExUnit.Runner, :run_module, 2}, {:error, :boom},
         mono_native(4_000_000)}
      )

      packets = flush_and_decode(writer, path)
      begins = find_events_by_type(packets, :TYPE_SLICE_BEGIN)
      names = Enum.map(begins, &event_name/1) |> Enum.reject(&is_nil/1)

      assert "in exception module" in names,
             "Test span should appear even when module exits via exception"

      assert "MyApp.ExceptionModuleTest" in names or
               inspect(module) in names,
             "Module span should appear"
    end
  end

  # ---------------------------------------------------------------------------
  # register_seed streams handling
  # ---------------------------------------------------------------------------

  describe "register_seed stream handling" do
    @tag :tmp_dir
    test "child events buffered before seed registration are not lost", %{tmp_dir: tmp_dir} do
      # Reproduce the bug where register_seed returns streams that are
      # discarded in maybe_register_seed. A child's :spawned arrives BEFORE
      # the parent is registered as a seed.
      {writer, path} = start_writer(tmp_dir, trace_config: [{Process, :sleep, 1}])
      module_pid = self()
      test_pid = spawn(fn -> :ok end)
      Process.sleep(1)
      module = MyApp.SeedStreamTest

      # 1. Child's :spawned arrives BEFORE parent is known as a seed
      send(
        writer,
        {:trace_ts, test_pid, :spawned, module_pid, {ExUnit.Runner, :spawn_test_monitor, 4},
         mono_native(900_000)}
      )

      # 2. Child is seeded as :test via exec_test (also while buffered)
      test_struct = %{module: module, name: :"test seed stream"}

      send(
        writer,
        {:trace_ts, test_pid, :call, {ExUnit.Runner, :exec_test, [test_struct, nil]}, test_struct,
         mono_native(920_000)}
      )

      # 3. Child produces a traced call while buffered
      stacktrace = [{MyApp.SeedStreamTest, :test_seed, 1, [file: ~c"test.exs", line: 10]}]

      send(
        writer,
        {:trace_ts, test_pid, :call, {Process, :sleep, [100]}, stacktrace, mono_native(950_000)}
      )

      # 4. Now the parent's :call for run_module arrives — this triggers
      #    register_seed, which should release the child's buffered events
      send(
        writer,
        {:trace_ts, module_pid, :call, {ExUnit.Runner, :run_module, [nil, module]}, module,
         mono_native(1_000_000)}
      )

      # 5. Child returns from traced call
      send(
        writer,
        {:trace_ts, test_pid, :return_from, {Process, :sleep, 1}, :ok, mono_native(1_100_000)}
      )

      # 6. Now parent spawns child (spawn-side, may arrive after spawned)
      send(
        writer,
        {:trace_ts, module_pid, :spawn, test_pid, {ExUnit.Runner, :spawn_test_monitor, 4},
         mono_native(900_000)}
      )

      # 7. Close test and module
      send(
        writer,
        {:trace_ts, test_pid, :return_from, {ExUnit.Runner, :exec_test, 2}, :ok,
         mono_native(1_150_000)}
      )

      send(
        writer,
        {:trace_ts, test_pid, :exit, :shutdown, mono_native(1_200_000)}
      )

      send(
        writer,
        {:trace_ts, module_pid, :return_from, {ExUnit.Runner, :run_module, 2}, :ok,
         mono_native(2_000_000)}
      )

      packets = flush_and_decode(writer, path)
      begins = find_events_by_type(packets, :TYPE_SLICE_BEGIN)
      sleep_begins = Enum.filter(begins, fn pkt -> event_name(pkt) == "Process.sleep/1" end)

      # BUG: This will fail if register_seed streams are discarded.
      # The Process.sleep call was buffered in the child's pending buffer,
      # and register_seed should have released it via streams.
      assert length(sleep_begins) >= 1,
             "Buffered child events released by register_seed should not be lost"

      Process.exit(test_pid, :kill)
    end
  end

  # ---------------------------------------------------------------------------
  # Concurrent modules with separate pids
  # ---------------------------------------------------------------------------

  describe "concurrent modules" do
    @tag :tmp_dir
    test "two modules running on different pids flush independently", %{tmp_dir: tmp_dir} do
      {writer, path} = start_writer(tmp_dir)
      pid_a = spawn(fn -> Process.sleep(:infinity) end)
      pid_b = spawn(fn -> Process.sleep(:infinity) end)
      Process.sleep(1)
      mod_a = MyApp.ConcurrentA
      mod_b = MyApp.ConcurrentB

      # Both modules start
      send(
        writer,
        {:trace_ts, pid_a, :call, {ExUnit.Runner, :run_module, [nil, mod_a]}, mod_a,
         mono_native(1_000_000)}
      )

      send(
        writer,
        {:trace_ts, pid_b, :call, {ExUnit.Runner, :run_module, [nil, mod_b]}, mod_b,
         mono_native(1_000_000)}
      )

      # Tests in each module
      test_a = %{module: mod_a, name: :"test concurrent_a"}
      test_b = %{module: mod_b, name: :"test concurrent_b"}

      send(
        writer,
        {:trace_ts, pid_a, :call, {ExUnit.Runner, :exec_test, [test_a, nil]}, test_a,
         mono_native(1_500_000)}
      )

      send(
        writer,
        {:trace_ts, pid_b, :call, {ExUnit.Runner, :exec_test, [test_b, nil]}, test_b,
         mono_native(1_500_000)}
      )

      send(
        writer,
        {:trace_ts, pid_a, :return_from, {ExUnit.Runner, :exec_test, 2}, :ok,
         mono_native(2_000_000)}
      )

      send(
        writer,
        {:trace_ts, pid_b, :return_from, {ExUnit.Runner, :exec_test, 2}, :ok,
         mono_native(2_000_000)}
      )

      # Module A finishes first
      send(
        writer,
        {:trace_ts, pid_a, :return_from, {ExUnit.Runner, :run_module, 2}, :ok,
         mono_native(3_000_000)}
      )

      # Module B finishes later
      send(
        writer,
        {:trace_ts, pid_b, :return_from, {ExUnit.Runner, :run_module, 2}, :ok,
         mono_native(4_000_000)}
      )

      packets = flush_and_decode(writer, path)
      begins = find_events_by_type(packets, :TYPE_SLICE_BEGIN)
      names = Enum.map(begins, &event_name/1) |> Enum.reject(&is_nil/1)

      assert "concurrent_a" in names
      assert "concurrent_b" in names

      # Each module should have its own track descriptor
      descriptors = find_track_descriptors(packets)

      test_descs =
        Enum.filter(descriptors, fn pkt ->
          descriptor_data(pkt).static_or_dynamic_name == {:name, "test"}
        end)

      # Two separate module tracks
      assert length(test_descs) >= 2

      for p <- [pid_a, pid_b], do: Process.exit(p, :kill)
    end
  end

  # ---------------------------------------------------------------------------
  # Spawned child with transitive grandchild
  # ---------------------------------------------------------------------------

  describe "transitive spawn tracking" do
    @tag :tmp_dir
    test "grandchild spawned by child is associated with same module", %{tmp_dir: tmp_dir} do
      {writer, path} = start_writer(tmp_dir)
      module_pid = self()
      test_pid = spawn(fn -> :ok end)
      child_pid = spawn(fn -> :ok end)
      grandchild_pid = spawn(fn -> :ok end)
      Process.sleep(1)
      module = MyApp.TransitiveSpawnTest

      # Module context
      send(
        writer,
        {:trace_ts, module_pid, :call, {ExUnit.Runner, :run_module, [nil, module]}, module,
         mono_native(1_000_000)}
      )

      # Spawn test pid and seed as :test
      send(
        writer,
        {:trace_ts, module_pid, :spawn, test_pid, {ExUnit.Runner, :spawn_test_monitor, 4},
         mono_native(1_200_000)}
      )

      test_struct = %{module: module, name: :"test transitive spawn"}

      send(
        writer,
        {:trace_ts, test_pid, :call, {ExUnit.Runner, :exec_test, [test_struct, nil]}, test_struct,
         mono_native(1_500_000)}
      )

      # Test spawns child
      send(
        writer,
        {:trace_ts, test_pid, :spawn, child_pid, {Task, :start, 1}, mono_native(2_000_000)}
      )

      # Child spawns grandchild (transitive test descendant)
      send(
        writer,
        {:trace_ts, child_pid, :spawn, grandchild_pid, {Task, :start, 1}, mono_native(2_500_000)}
      )

      # All exit
      send(writer, {:trace_ts, grandchild_pid, :exit, :normal, mono_native(3_000_000)})
      send(writer, {:trace_ts, child_pid, :exit, :normal, mono_native(3_500_000)})

      send(
        writer,
        {:trace_ts, test_pid, :return_from, {ExUnit.Runner, :exec_test, 2}, :ok,
         mono_native(3_600_000)}
      )

      send(writer, {:trace_ts, test_pid, :exit, :shutdown, mono_native(3_700_000)})

      # Close module
      send(
        writer,
        {:trace_ts, module_pid, :return_from, {ExUnit.Runner, :run_module, 2}, :ok,
         mono_native(4_000_000)}
      )

      packets = flush_and_decode(writer, path)
      descriptors = find_track_descriptors(packets)

      # Both child and grandchild should produce spawned tracks under the module
      spawned_descs =
        Enum.filter(descriptors, fn pkt ->
          desc = descriptor_data(pkt)

          case desc.static_or_dynamic_name do
            {:name, name} -> String.contains?(name, "spawned")
            _ -> false
          end
        end)

      assert length(spawned_descs) >= 2,
             "Both child and grandchild should have spawned track descriptors"
    end
  end

  # ---------------------------------------------------------------------------
  # Test-descendant filtering
  # ---------------------------------------------------------------------------

  describe "test-descendant filtering" do
    @tag :tmp_dir
    test "non-test-descendant spawned process is filtered out", %{tmp_dir: tmp_dir} do
      # A spawned child of a :module-role pid (simulating setup_all or infra spawn)
      # should NOT get a spawned track.
      {writer, path} = start_writer(tmp_dir)
      module_pid = self()
      infra_pid = spawn(fn -> :ok end)
      Process.sleep(1)
      module = MyApp.FilterTest

      send(
        writer,
        {:trace_ts, module_pid, :call, {ExUnit.Runner, :run_module, [nil, module]}, module,
         mono_native(1_000_000)}
      )

      # Module spawns infra process directly (not from a test pid)
      send(
        writer,
        {:trace_ts, module_pid, :spawn, infra_pid, {ExUnit.Runner, :setup_all, 1},
         mono_native(1_500_000)}
      )

      send(writer, {:trace_ts, infra_pid, :exit, :normal, mono_native(2_500_000)})

      send(
        writer,
        {:trace_ts, module_pid, :return_from, {ExUnit.Runner, :run_module, 2}, :ok,
         mono_native(3_000_000)}
      )

      packets = flush_and_decode(writer, path)
      descriptors = find_track_descriptors(packets)

      spawned_descs =
        Enum.filter(descriptors, fn pkt ->
          desc = descriptor_data(pkt)

          case desc.static_or_dynamic_name do
            {:name, name} -> String.contains?(name, "spawned")
            _ -> false
          end
        end)

      # No spawned tracks — infra process is not a test descendant
      assert spawned_descs == [],
             "Non-test-descendant spawned process should not get a track"
    end

    @tag :tmp_dir
    test "transitive test descendant gets a spawned track", %{tmp_dir: tmp_dir} do
      # Test pid spawns child, child spawns grandchild. Both child and
      # grandchild should appear as spawned tracks (transitive test descendants).
      {writer, path} = start_writer(tmp_dir)
      module_pid = self()
      test_pid = spawn(fn -> :ok end)
      child_pid = spawn(fn -> :ok end)
      grandchild_pid = spawn(fn -> :ok end)
      Process.sleep(1)
      module = MyApp.TransitiveFilterTest

      send(
        writer,
        {:trace_ts, module_pid, :call, {ExUnit.Runner, :run_module, [nil, module]}, module,
         mono_native(1_000_000)}
      )

      send(
        writer,
        {:trace_ts, module_pid, :spawn, test_pid, {ExUnit.Runner, :spawn_test_monitor, 4},
         mono_native(1_200_000)}
      )

      test_struct = %{module: module, name: :"test transitive filter"}

      send(
        writer,
        {:trace_ts, test_pid, :call, {ExUnit.Runner, :exec_test, [test_struct, nil]}, test_struct,
         mono_native(1_500_000)}
      )

      # Test spawns child
      send(
        writer,
        {:trace_ts, test_pid, :spawn, child_pid, {Task, :start, 1}, mono_native(2_000_000)}
      )

      # Child spawns grandchild
      send(
        writer,
        {:trace_ts, child_pid, :spawn, grandchild_pid, {Task, :start, 1}, mono_native(2_500_000)}
      )

      # All exit
      send(writer, {:trace_ts, grandchild_pid, :exit, :normal, mono_native(3_000_000)})
      send(writer, {:trace_ts, child_pid, :exit, :normal, mono_native(3_500_000)})

      send(
        writer,
        {:trace_ts, test_pid, :return_from, {ExUnit.Runner, :exec_test, 2}, :ok,
         mono_native(3_600_000)}
      )

      send(writer, {:trace_ts, test_pid, :exit, :shutdown, mono_native(3_700_000)})

      send(
        writer,
        {:trace_ts, module_pid, :return_from, {ExUnit.Runner, :run_module, 2}, :ok,
         mono_native(4_000_000)}
      )

      packets = flush_and_decode(writer, path)
      descriptors = find_track_descriptors(packets)

      spawned_descs =
        Enum.filter(descriptors, fn pkt ->
          desc = descriptor_data(pkt)

          case desc.static_or_dynamic_name do
            {:name, name} -> String.contains?(name, "spawned")
            _ -> false
          end
        end)

      assert length(spawned_descs) >= 2,
             "Both child and grandchild (transitive test descendants) should have spawned tracks"
    end
  end

  # ---------------------------------------------------------------------------
  # ProcessTracker drain with :unmatched group
  # ---------------------------------------------------------------------------

  describe "drain and unmatched group" do
    @tag :tmp_dir
    test "orphaned spawned process events surface in drain as unmatched", %{tmp_dir: tmp_dir} do
      {writer, path} = start_writer(tmp_dir, trace_config: [{Process, :sleep, 1}])
      orphan_parent = spawn(fn -> :ok end)
      orphan_child = spawn(fn -> :ok end)
      Process.sleep(1)

      # orphan_child's :spawned arrives — parent never registered as seed
      send(
        writer,
        {:trace_ts, orphan_child, :spawned, orphan_parent, {Task, :start, 1},
         mono_native(1_000_000)}
      )

      # Traced call from orphan child
      stacktrace = [{SomeModule, :do_thing, 1, []}]

      send(
        writer,
        {:trace_ts, orphan_child, :call, {Process, :sleep, [100]}, stacktrace,
         mono_native(1_500_000)}
      )

      send(
        writer,
        {:trace_ts, orphan_child, :return_from, {Process, :sleep, 1}, :ok, mono_native(2_000_000)}
      )

      # flush_suite should drain these orphaned events
      packets = flush_and_decode(writer, path)
      begins = find_events_by_type(packets, :TYPE_SLICE_BEGIN)
      sleep_begins = Enum.filter(begins, fn pkt -> event_name(pkt) == "Process.sleep/1" end)

      # Events should surface somewhere (either unmatched or fallback)
      assert length(sleep_begins) >= 1,
             "Orphaned child events should surface after drain"
    end
  end
end
