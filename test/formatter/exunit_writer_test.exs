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

      # Flush the module so its spans get written
      Writer.flush_module(writer, %{
        module_name: MyApp.SomeTest,
        test_states: %{}
      })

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

      # Close module span
      send(
        writer,
        {:trace_ts, runner_pid, :return_from, {ExUnit.Runner, :run_module, 2}, :ok, ts_mod_end}
      )

      # Flush module with test states
      Writer.flush_module(writer, %{
        module_name: module,
        test_states: %{
          {module, :"test passes"} => nil,
          {module, :"test fails"} => {:failed, %{}},
          {module, :"test skipped"} => {:excluded, "reason"}
        }
      })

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

      Writer.flush_module(writer, %{module_name: module, test_states: %{}})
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

      Writer.flush_module(writer, %{module_name: module, test_states: %{}})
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

      Writer.flush_module(writer, %{module_name: module, test_states: %{}})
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
      parent_pid = self()
      child_pid = spawn(fn -> :ok end)
      Process.sleep(1)
      module = MyApp.SpawnTest

      # Establish module context
      ts0 = mono_native(500_000)

      send(
        writer,
        {:trace_ts, parent_pid, :call, {ExUnit.Runner, :run_module, [nil, module]}, module, ts0}
      )

      # Spawn event
      ts_spawn = mono_native(1_000_000)

      send(
        writer,
        {:trace_ts, parent_pid, :spawn, child_pid, {Task, :start, 1}, ts_spawn}
      )

      # Exit event
      ts_exit = mono_native(3_000_000)
      send(writer, {:trace_ts, child_pid, :exit, :normal, ts_exit})

      # Close module
      send(
        writer,
        {:trace_ts, parent_pid, :return_from, {ExUnit.Runner, :run_module, 2}, :ok,
         mono_native(5_000_000)}
      )

      Writer.flush_module(writer, %{module_name: module, test_states: %{}})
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

      Writer.flush_module(writer, %{
        module_name: module,
        test_states: %{{module, :"test race condition"} => nil}
      })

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

      Writer.flush_module(writer, %{
        module_name: module,
        test_states: %{{module, :"test normal order"} => nil}
      })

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

      Writer.flush_module(writer, %{
        module_name: mod_a,
        test_states: %{{mod_a, :"test a_thing"} => nil}
      })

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

      Writer.flush_module(writer, %{
        module_name: mod_b,
        test_states: %{{mod_b, :"test b_thing"} => nil}
      })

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
    test "trace events arriving after flush_module are attributed to the correct module track",
         %{tmp_dir: tmp_dir} do
      # A spawned process outlives its module's flush_module call and later
      # produces a traced function call.  The late event should still appear
      # on the module's track (not the fallback "Traced Calls" track).
      {writer, path} = start_writer(tmp_dir, trace_config: [{Process, :sleep, 1}])
      module_pid = self()
      child_pid = spawn(fn -> :ok end)
      Process.sleep(1)
      module = MyApp.LateDataTest

      # 1. Establish module context
      send(
        writer,
        {:trace_ts, module_pid, :call, {ExUnit.Runner, :run_module, [nil, module]}, module,
         mono_native(1_000_000)}
      )

      # 2. Spawn the child (associates child_pid with module via process_info)
      send(
        writer,
        {:trace_ts, module_pid, :spawn, child_pid, {Task, :start, 1}, mono_native(2_000_000)}
      )

      # 3. Close the module span
      send(
        writer,
        {:trace_ts, module_pid, :return_from, {ExUnit.Runner, :run_module, 2}, :ok,
         mono_native(3_000_000)}
      )

      # 4. Flush the module — at this point the child hasn't produced any
      #    traced calls yet, so its data won't be included.
      Writer.flush_module(writer, %{module_name: module, test_states: %{}})

      # 5. AFTER flush_module, the child produces a traced call (late data).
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

      # 6. Child exits
      send(writer, {:trace_ts, child_pid, :exit, :normal, mono_native(6_000_000)})

      # 7. Flush suite — this should re-partition late data to the module track
      packets = flush_and_decode(writer, path)

      # The late Process.sleep call should appear as a slice on a spawned track
      # under the module (not on the fallback "Traced Calls" track).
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
      refute sleep_track_uuid in fallback_uuids, "Late trace should NOT be on the fallback track"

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
      assert sleep_track_uuid in spawned_uuids, "Late trace should be on a spawned process track"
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
end
